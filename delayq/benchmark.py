"""两种调度队列的确定性对比基准（不依赖 DB / HTTP，可独立运行）。

方法论（保证对照有效）：
1. 先用固定随机种子离线生成一份与队列实现无关的“操作脚本” ops：
   每个采样时刻要注入/取消/改期哪些任务，全部预先确定；
2. 再把同一份 ops 分别喂给 heap / wheel，两队列消费的输入逐字节相同；
3. 量化两个互相影响的维度：
   - 触发时间优先级：每个交付批次内相对 fire_at 的相邻逆序数；
   - 取消及时性：取消后旧计划在物理结构中的滞留延迟、物理规模峰值。

运行：python -m delayq.benchmark
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .queues import Entry, HeapQueue, WheelQueue

SCHEDULED, READY, CANCELED, DONE = "SCHEDULED", "READY", "CANCELED", "DONE"
STEP = 0.5  # 到期扫描采样间隔（虚拟秒，亚秒级以暴露时间轮同槽排序差异）


@dataclass
class ShadowTask:
    tid: str
    fire_at: float
    version: int
    state: str
    canceled_at: float | None = None


@dataclass
class RunResult:
    kind: str
    delivered: list[str] = field(default_factory=list)
    stale_intercepted: int = 0
    inversions: int = 0
    max_physical: int = 0
    cancel_cleanup_delay_avg: float | None = None
    cancel_cleanup_delay_max: float | None = None
    pushes: int = 0
    eager_removes: int = 0
    lazy_cancels_resident: int = 0
    end_physical: int = 0
    end_live: int = 0


def build_script(seed: int, seconds: int, cancel_ratio: float,
                 reschedule_ratio: float, load_per_sec: int) -> list[dict]:
    """离线生成与队列实现无关的确定性操作脚本。

    每个元素：{"at": 虚拟时刻, "ops": [("schedule", tid, fire) |
    ("cancel", tid) | ("reschedule", tid, new_fire, new_version)]}
    任务是否被取消/改期只取决于它“是否仍处于 SCHEDULED 的脚本意图”，
    与任何队列的实际交付节奏无关，从而保证两队列输入完全一致。
    """
    rng = random.Random(seed)
    script: list[dict] = []
    intent: dict[str, dict] = {}   # tid -> {fire, version, alive}
    seq = 0

    def new_id() -> str:
        nonlocal seq
        seq += 1
        return f"T{seq:05d}"

    steps = int(seconds / STEP)
    for s in range(steps + 1):
        now_f = round(s * STEP, 3)
        if s % 2 != 0:  # 仅整秒产生操作
            continue
        ops: list[tuple] = []
        for _ in range(load_per_sec):
            tid = new_id()
            fire = now_f + rng.randint(1, 30) + round(rng.random(), 3)
            intent[tid] = {"fire": fire, "version": 1, "alive": True}
            ops.append(("schedule", tid, fire))
        for tid, meta in list(intent.items()):
            if not meta["alive"]:
                continue
            roll = rng.random()
            if roll < cancel_ratio:
                meta["alive"] = False
                ops.append(("cancel", tid))
            elif roll < cancel_ratio + reschedule_ratio:
                new_fire = max(
                    now_f + 1.0,
                    meta["fire"] + rng.choice([-3, -1, 2, 5]) + round(rng.random(), 3) - 0.5,
                )
                meta["version"] += 1
                meta["fire"] = new_fire
                ops.append(("reschedule", tid, new_fire, meta["version"]))
        if ops:
            script.append({"at": now_f, "ops": ops})
    return script


def run_one(kind: str, script: list[dict], seconds: int) -> RunResult:
    """让一种队列消费固定脚本，产出指标。"""
    q = WheelQueue(anchor=0.0) if kind == "wheel" else HeapQueue()
    # 影子状态：仅用于版本围栏判定，不参与操作生成
    shadow: dict[str, ShadowTask] = {}
    cleanup_delays: list[float] = []
    res = RunResult(kind=kind)
    op_index = 0

    steps = int(seconds / STEP)
    for s in range(steps + 1):
        now_f = round(s * STEP, 3)

        # 1) 应用本时刻的脚本操作
        while op_index < len(script) and script[op_index]["at"] <= now_f:
            for op in script[op_index]["ops"]:
                if op[0] == "schedule":
                    _, tid, fire = op
                    shadow[tid] = ShadowTask(tid, fire, 1, SCHEDULED)
                    q.push(Entry(tid, fire, 1))
                elif op[0] == "cancel":
                    _, tid = op
                    if tid in shadow and shadow[tid].state == SCHEDULED:
                        shadow[tid].state = CANCELED
                        shadow[tid].canceled_at = now_f
                        q.remove(tid)
                elif op[0] == "reschedule":
                    _, tid, new_fire, new_version = op
                    if tid in shadow and shadow[tid].state == SCHEDULED:
                        shadow[tid].fire_at = new_fire
                        shadow[tid].version = new_version
                        q.push(Entry(tid, new_fire, new_version))
            op_index += 1

        # 2) 到期处理（与 engine.tick 同口径：版本围栏统一拦截）
        valid_batch: list[Entry] = []
        for e in q.pop_due(now_f):
            t = shadow.get(e.task_id)
            if t is None or t.state != SCHEDULED or t.version != e.version:
                res.stale_intercepted += 1
                if t is not None and t.state == CANCELED and t.canceled_at is not None:
                    cleanup_delays.append(now_f - t.canceled_at)
                continue
            valid_batch.append(e)

        # 3) 触发优先级：本批次内相对 fire_at 的相邻逆序数
        for a, b in zip(valid_batch, valid_batch[1:]):
            if a.fire_at > b.fire_at:
                res.inversions += 1

        for e in valid_batch:
            shadow[e.task_id].state = READY
            res.delivered.append(e.task_id)
        for t in shadow.values():  # worker 在本步内消费完
            if t.state == READY:
                t.state = DONE

        res.max_physical = max(res.max_physical, q.size())

    res.pushes = q.stats()["pushes"]
    res.eager_removes = q.stats()["eager_removes"]
    res.end_physical = q.stats()["physical_size"]
    res.end_live = q.stats()["live_size"]
    res.lazy_cancels_resident = max(0, res.end_physical - res.end_live)
    if cleanup_delays:
        res.cancel_cleanup_delay_avg = round(sum(cleanup_delays) / len(cleanup_delays), 3)
        res.cancel_cleanup_delay_max = round(max(cleanup_delays), 3)
    else:
        res.cancel_cleanup_delay_avg = 0.0
        res.cancel_cleanup_delay_max = 0.0
    return res


def compare(seed: int = 20261126, seconds: int = 240,
            cancel_ratio: float = 0.08, reschedule_ratio: float = 0.05,
            load_per_sec: int = 6) -> dict:
    """同一份固定脚本对比两种队列，并校验交付集合等价。"""
    script = build_script(seed, seconds, cancel_ratio, reschedule_ratio, load_per_sec)
    heap_res = run_one("heap", script, seconds)
    wheel_res = run_one("wheel", script, seconds)

    # 等价性只校验“交付了哪些任务”（集合）；交付顺序的差异由逆序数指标度量，
    # 顺序不同正是时间轮“同槽不严格排序”取舍的体现，不应判为正确性错误。
    heap_set, wheel_set = set(heap_res.delivered), set(wheel_res.delivered)
    same_delivery = heap_set == wheel_set
    assert same_delivery, "两种队列有效交付集合不一致，实现存在正确性问题"
    assert len(heap_res.delivered) == len(wheel_res.delivered), "有效交付次数不一致"

    heap_better_priority = wheel_res.inversions > heap_res.inversions
    wheel_better_cancel = wheel_res.end_physical <= heap_res.end_physical

    if not heap_better_priority and wheel_better_cancel:
        verdict = "wheel"
        reason = "取消即时摘除、物理规模更小，且本负载下时间轮无同槽逆序，全面占优"
    elif heap_better_priority and wheel_res.eager_removes > 0:
        verdict = "tradeoff"
        reason = "堆严格保证触发顺序但取消残留；时间轮取消及时但存在同槽逆序，按业务侧重选择"
    else:
        verdict = "heap"
        reason = "取消稀少且对触发顺序敏感时，最小堆的严格优先级更合适"

    return {
        "params": {
            "seed": seed, "seconds": seconds, "cancel_ratio": cancel_ratio,
            "reschedule_ratio": reschedule_ratio, "load_per_sec": load_per_sec,
            "wheel_tick": STEP,
        },
        "equivalence": {
            "same_delivery_set": same_delivery,
            "heap_delivered": len(heap_res.delivered),
            "wheel_delivered": len(wheel_res.delivered),
        },
        "heap": _as_dict(heap_res),
        "wheel": _as_dict(wheel_res),
        "verdict": verdict,
        "reason": reason,
        "selection_rule": (
            "1) 取消/改期频繁、物理内存敏感、允许槽粒度（0.5s）内不严格排序 → wheel；"
            "2) 取消稀少、要求严格最早到期优先、可接受旧条目惰性滞留 → heap；"
            "3) 两者之间按 cancel_ratio 与可接受逆序率权衡（本基准给出同负载证据）。"
        ),
    }


def _as_dict(r: RunResult) -> dict:
    return {
        "kind": r.kind,
        "stale_intercepted": r.stale_intercepted,
        "delivery_inversions": r.inversions,
        "max_physical_size": r.max_physical,
        "end_physical_size": r.end_physical,
        "end_live_size": r.end_live,
        "lazy_cancel_resident": r.lazy_cancels_resident,
        "eager_removes": r.eager_removes,
        "pushes": r.pushes,
        "cancel_cleanup_delay_avg_s": r.cancel_cleanup_delay_avg,
        "cancel_cleanup_delay_max_s": r.cancel_cleanup_delay_max,
    }


if __name__ == "__main__":
    import json
    print(json.dumps(compare(), ensure_ascii=False, indent=2))
