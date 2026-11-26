"""确定性竞态 / 跨日 / 重启场景脚本（驱动真实 Engine，时钟暂停后逐秒推进）。

每个场景先 reset，再按“虚拟时间线”执行预约、改期、取消、领取、开始、完成，
冲突操作捕获后连同任务确切状态一并记录，供页面按实际时序渲染。
"""

from __future__ import annotations

from .clock import EPOCH_BASE
from .engine import (
    Conflict, Engine, EV_CANCEL, EV_CANCEL_REJECTED, EV_DUE, EV_STALE,
    EV_LEASE_RECOVERED, EV_WORKER_LOST, EV_START, EV_START_REJECTED, EV_CLAIM,
)
from . import store as store_mod

SCENARIOS = [
    "cancel_race",
    "reschedule_race",
    "claim_cancel",
    "executing_exact_state",
    "cross_day",
    "restart_recovery",
]

# 一天的秒数，用于跨日样例
DAY_SECONDS = 86400


def run_scenario(name: str, engine: Engine, restart_callback) -> dict:
    if name not in SCENARIOS:
        raise ValueError(f"未知场景: {name}")
    runner = globals()[f"_scn_{name}"]
    return runner(engine, restart_callback)


def _try(fn, *args, **kwargs) -> dict:
    try:
        out = fn(*args, **kwargs)
        return {"ok": True, "state": out["state"] if out else None}
    except Conflict as exc:
        return {
            "ok": False,
            "error": str(exc),
            "state": exc.task["state"] if exc.task else None,
        }


def _step(engine: Engine, seconds: float) -> list:
    engine.clock.advance(seconds)
    return engine.tick()


def _summary(engine: Engine) -> dict:
    snap = engine.snapshot()
    return {"metrics": snap["metrics"], "tasks": snap["tasks"], "events": snap["events"]}


# ---------------- 场景 1：取消与到期点的竞态 ----------------
def _scn_cancel_race(engine: Engine, _restart) -> dict:
    engine.reset_demo(engine.queue_kind)
    t0 = engine.clock.now()
    a = engine.schedule({"name": "订单超时关单"}, t0 + 5)
    _step(engine, 2)                      # t=2
    engine.cancel(a["id"])               # t=2 取消
    _step(engine, 4)                     # t=6 跨过原触发点 t=5
    return {
        "title": "取消 vs 到期：旧计划拦截（堆惰性 / 时间轮即时）",
        "narrative": [
            "t=0 预约 A 在 t=5 触发；t=2 取消；时钟推进到 t=6。",
            "heap：旧条目滞留到 t=5 才被版本围栏拦截（STALE_INTERCEPTED，含清理延迟）。",
            "wheel：取消时经索引即时摘除，物理槽无残留，因此没有 STALE 事件。",
            "两种结构下 A 的最终状态都确定为 CANCELED，绝不会被误执行。",
        ],
        **_summary(engine),
    }


# ---------------- 场景 2：改期与旧版本计划的竞态 ----------------
def _scn_reschedule_race(engine: Engine, _restart) -> dict:
    engine.reset_demo(engine.queue_kind)
    t0 = engine.clock.now()
    b = engine.schedule({"name": "支付提醒"}, t0 + 8)
    _step(engine, 3)                      # t=3
    engine.reschedule(b["id"], t0 + 10)  # 改期到 t=10，version 1→2
    _step(engine, 5)                     # t=8：旧版本条目到期
    _step(engine, 3)                     # t=11：新版本在 t=10 正常触发
    return {
        "title": "改期 vs 旧计划：版本围栏拦截旧版本",
        "narrative": [
            "t=0 预约 B(t=8)；t=3 改期到 t=10，version 递增。",
            "t=8 旧版本条目被取出，但 DB 中 version 已变 → 拦截，不会提前触发。",
            "t=10 新版本条目正常到期转 READY，任务只执行一次。",
        ],
        **_summary(engine),
    }


# ---------------- 场景 3：已领取任务的取消 ----------------
def _scn_claim_cancel(engine: Engine, _restart) -> dict:
    engine.reset_demo(engine.queue_kind)
    t0 = engine.clock.now()
    c = engine.schedule({"name": "推送 C"}, t0 + 2)
    _step(engine, 3)                      # t=3 → C 变 READY
    engine.claim()                        # 领取 C → CLAIMED
    cancel_res = _try(engine.cancel, c["id"])      # 领取后仍可取消
    start_res = _try(engine.start, c["id"])        # 已取消，开始被拒，返回确切状态
    return {
        "title": "领取后取消：租约保护期内可撤销，执行端拿到确切状态",
        "narrative": [
            "C 到期被领取（CLAIMED，120 虚拟秒租约）。",
            "取消成功：状态转 CANCELED，执行端再调用 start 被拒并看到确切状态 CANCELED。",
            f"cancel={cancel_res}，start={start_res}",
        ],
        **_summary(engine),
    }


# ---------------- 场景 4：进入执行后不可取消，返回确切状态 ----------------
def _scn_executing_exact_state(engine: Engine, _restart) -> dict:
    engine.reset_demo(engine.queue_kind)
    t0 = engine.clock.now()
    d = engine.schedule({"name": "扣款 D"}, t0 + 2)
    _step(engine, 3)
    engine.claim()
    engine.start(d["id"])                 # → EXECUTING
    cancel_res = _try(engine.cancel, d["id"])     # 拒绝，确切状态 EXECUTING
    status = engine.get_status(d["id"])           # 任意时刻可查询确切状态
    engine.complete(d["id"], True, {"charged": 88.0})
    cancel_again = _try(engine.cancel, d["id"])   # 终态再取消仍返回确切状态
    return {
        "title": "已进入执行：取消被拒，全程返回确切状态",
        "narrative": [
            "D 领取后 start → EXECUTING，此时取消被拒（CANCEL_REJECTED）。",
            f"拒绝时返回的确切状态：{cancel_res['state']}；查询接口状态：{status['state']}。",
            f"执行完成转 SUCCEEDED 后再取消：{cancel_again['state']}（终态幂等拒绝）。",
        ],
        **_summary(engine),
    }


# ---------------- 场景 5：跨日触发 ----------------
def _scn_cross_day(engine: Engine, _restart) -> dict:
    engine.reset_demo(engine.queue_kind)
    # 先重置到起点，再把虚拟时钟拨到 2026-11-26 23:59:30
    engine.clock.advance(DAY_SECONDS - 30)
    now = engine.clock.now()
    fire = now + 40                       # 2026-11-27 00:00:10
    e = engine.schedule({"name": "跨日对账"}, fire)
    # 精确步进 40 秒到触发点（再补 10 秒观察触发后的稳定状态）
    due = _step(engine, 40)
    assert due and due[0]["id"] == e["id"], "跨日任务未在 00:00:10 准时到期"
    _step(engine, 10)
    return {
        "title": "跨日触发：虚拟时钟跨过午夜，次日 00:00:10 准时到期",
        "narrative": [
            "时钟拨到 23:59:30，预约 40 秒后（次日 00:00:10）执行对账。",
            "步进 40 秒跨过午夜：任务在新一天 00:00:10 准时转 READY，时间戳可在事件流核对。",
        ],
        **_summary(engine),
    }


# ---------------- 场景 6：进程重启恢复（含租约回收） ----------------
def _scn_restart_recovery(engine: Engine, restart_callback) -> dict:
    engine.reset_demo(engine.queue_kind)
    t0 = engine.clock.now()
    r1 = engine.schedule({"name": "远期任务 R1"}, t0 + 100)
    r2 = engine.schedule({"name": "近到期 R2"}, t0 + 2)
    r3 = engine.schedule({"name": "执行中失联 R3"}, t0 + 2)
    _step(engine, 3)                      # R2/R3 变 READY
    engine.claim()                        # 领取 R2（按 fire_at 最早）
    engine.claim()                        # 领取 R3
    engine.start(r3["id"])                # R3 进入 EXECUTING

    # 模拟进程崩溃后重启：同一份 DB 上重建 Engine（队列从任务表恢复）
    restart_callback()
    engine_after = restart_callback.engine
    rebuilt_queue_size = engine_after.queue.size()

    # 时钟越过租约（120s）：CLAIMED 的 R2 回收 READY；失联的 R3 判 FAILED
    _step(engine_after, 200)
    final = {
        "title": "重启恢复：队列从持久化重建，租约决定 CLAIMED/EXECUTING 命运",
        "narrative": [
            "重启前：R1 仍 SCHEDULED，R2 已 CLAIMED，R3 已 EXECUTING。",
            f"重启后内存队列从 DB 重建，SCHEDULED 条目数={rebuilt_queue_size}（R1 被恢复）。",
            "时钟越过 120s 租约：R2 回收为 READY（LEASE_RECOVERED）；",
            "R3 因 worker 失联判 FAILED（WORKER_LOST）；R1 在 t=100 正常到期。",
        ],
        **_summary(engine_after),
    }
    return final
