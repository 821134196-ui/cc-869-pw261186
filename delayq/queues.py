"""两种可插拔的内存调度队列。

共同接口（队列只负责“何时通知到期”，不持有任务状态，状态在 engine/DB）：
- push(entry)            预约或改期后放入新版本
- pop_due(now)           取出所有到期条目（由 engine 用版本围栏判定有效性）
- remove(task_id)        取消 / 改期时主动摘除（能否即时摘除是两种结构的关键差异）
- size()                 物理条目数
- stats()                指标快照

条目：Entry(task_id, fire_at, version)。version 为 DB 中的任务版本围栏，
旧版本条目即使到期被取出，也会被 engine 识别为“过期计划”并拦截。

设计取舍（本模块要回答的问题：触发时间优先级 vs 取消及时性）：
1) HeapQueue  最小堆 + 惰性删除
   - push/pop 都是 O(log n)，堆顶永远是最早到期 → 触发时间优先级严格最优；
   - 取消只标记版本，旧条目要等到“原本的触发时刻”才被识别并清理 →
     物理堆里残留过期计划，取消及时性差，堆规模随“取消速率”膨胀。
2) WheelQueue 时间轮（单轮，rounds 计数）+ task_id→位置索引
   - push/取消均摊 O(1)，取消时经索引即时摘除 → 物理槽里几乎无残留，取消及时；
   - 同一桶（秒级槽）内不维护全局顺序，同秒任务可能逆触发序交付 →
     触发时间优先级只精确到槽粒度（tick 粒度，本实现为 1 秒）。
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class Entry:
    task_id: str
    fire_at: float
    version: int


# 时间轮槽粒度（秒）：到期通知的精度，也是触发优先级的精度下限
WHEEL_TICK = 0.5
# 时间轮槽位数（单轮，超过一圈用 rounds 表达）
WHEEL_SIZE = 120


class BaseQueue:
    name = "base"

    def push(self, entry: Entry) -> None:
        raise NotImplementedError

    def pop_due(self, now: float) -> list[Entry]:
        raise NotImplementedError

    def remove(self, task_id: str) -> Optional[Entry]:
        raise NotImplementedError

    def size(self) -> int:
        raise NotImplementedError

    def stats(self) -> dict:
        raise NotImplementedError


class HeapQueue(BaseQueue):
    """最小堆 + 惰性删除。

    取消/改期时不主动摘除旧条目，只靠 engine 的 version 围栏在到期点拦截。
    """

    name = "heap"

    def __init__(self) -> None:
        # 堆元素为 (fire_at, 单调序号, Entry)：同 fire_at 按入队序 FIFO，确定且无需比较 Entry
        self._heap: list[tuple[float, int, Entry]] = []
        self._seq = 0
        self._latest: dict[str, Entry] = {}  # task_id -> 当前最新版本条目
        self.max_physical = 0                # 堆中曾出现的最大条目数
        self.stale_popped = 0                # 惰性清理的过期条目数（取消及时性反向指标）
        self.pushes = 0
        self.removes = 0
        self.eager_removes = 0

    def push(self, entry: Entry) -> None:
        heapq.heappush(self._heap, (entry.fire_at, self._seq, entry))
        self._seq += 1
        self._latest[entry.task_id] = entry
        self.pushes += 1
        if len(self._heap) > self.max_physical:
            self.max_physical = len(self._heap)

    def pop_due(self, now: float) -> list[Entry]:
        """原样取出所有到期条目（含旧版本残留），版本围栏由 engine 统一判定。"""
        due: list[Entry] = []
        while self._heap and self._heap[0][0] <= now:
            _, _, entry = heapq.heappop(self._heap)
            latest = self._latest.get(entry.task_id)
            if latest is not None and latest.version == entry.version:
                self._latest.pop(entry.task_id, None)
            due.append(entry)
        return due

    def remove(self, task_id: str) -> Optional[Entry]:
        """取消/改期：仅摘除索引，堆内旧条目残留到原触发时刻（惰性）。"""
        entry = self._latest.pop(task_id, None)
        if entry is not None:
            self.removes += 1
        return entry

    def size(self) -> int:
        return len(self._heap)

    def live_count(self) -> int:
        return len(self._latest)

    def stats(self) -> dict:
        return {
            "name": self.name,
            "physical_size": len(self._heap),
            "live_size": len(self._latest),
            "max_physical": self.max_physical,
            "stale_popped": self.stale_popped,
            "eager_removes": self.eager_removes,
            "pushes": self.pushes,
            "removes": self.removes,
        }


class WheelQueue(BaseQueue):
    """经典时间轮：固定锚点 + 绝对 tick 游标 + 槽位取模 + 到期 tick 判定 + 位置索引。

    取消/改期时通过索引 O(1) 即时摘除，物理槽中不残留旧计划；
    代价是同槽（WHEEL_TICK 粒度）内不保证按 fire_at 严格排序。

    实现要点（避免“圈数递减”在多圈场景提前归零的经典错误）：
    - 每个条目直接记录其绝对到期 tick _due_tick，槽位 = due_tick % SIZE；
    - 游标单调推进，扫描某槽时只判断 due_tick 是否 <= 当前 tick，
      未到圈的条目原样留在桶中，不做任何圈数递减；
    - 因此条目跨越任意圈数都不会提前或延迟，正确性与 WHEEL_SIZE 无关。
    """

    name = "wheel"

    def __init__(self, anchor: float) -> None:
        self._anchor = float(anchor)
        self._buckets: list[list[Entry]] = [[] for _ in range(WHEEL_SIZE)]
        self._index: dict[str, tuple[int, int]] = {}  # task_id -> (槽位, 桶内下标)
        self._due_tick: dict[str, int] = {}           # task_id -> 绝对到期 tick
        self._cursor = 0                  # 下一个待扫描的绝对 tick（相对固定 anchor）
        self.max_physical = 0
        self.stale_popped = 0
        self.pushes = 0
        self.removes = 0
        self.eager_removes = 0

    def _tick_for(self, fire_at: float) -> int:
        return max(0, int((fire_at - self._anchor) / WHEEL_TICK + 1e-9))

    def push(self, entry: Entry) -> None:
        # 同一任务改期重入：先即时摘除旧版本
        if entry.task_id in self._index:
            self.remove(entry.task_id)
        tick = self._tick_for(entry.fire_at)
        if tick < self._cursor:
            # 目标 tick 已被扫过（晚到任务）：挂到游标当前 tick，下一次 pop 即到期
            tick = self._cursor
        slot = tick % WHEEL_SIZE
        self._due_tick[entry.task_id] = tick
        bucket = self._buckets[slot]
        pos = len(bucket)
        bucket.append(entry)
        self._index[entry.task_id] = (slot, pos)
        self.pushes += 1
        total = self.size()
        if total > self.max_physical:
            self.max_physical = total

    def remove(self, task_id: str) -> Optional[Entry]:
        loc = self._index.pop(task_id, None)
        if loc is None:
            return None
        slot, pos = loc
        bucket = self._buckets[slot]
        entry = bucket[pos]
        last = bucket.pop()
        if pos < len(bucket):
            # 末元素换到被删位置，更新其索引
            bucket[pos] = last
            self._index[last.task_id] = (slot, pos)
        self._due_tick.pop(task_id, None)
        self.removes += 1
        self.eager_removes += 1
        return entry

    def pop_due(self, now: float) -> list[Entry]:
        """游标逐 tick 推进；扫描槽位时按绝对到期 tick 判定，未到圈者原样留桶。"""
        due: list[Entry] = []
        target = self._tick_for(now)
        while self._cursor <= target:
            slot = self._cursor % WHEEL_SIZE
            bucket = self._buckets[slot]
            # 亚秒边界：本槽有到期 tick 已到、但真实 fire_at 尚晚于 now 的条目，游标停住
            if any(
                self._due_tick.get(e.task_id) == self._cursor and e.fire_at > now
                for e in bucket
            ):
                break
            survivors: list[Entry] = []
            for entry in bucket:
                due_tick = self._due_tick.get(entry.task_id)
                if due_tick is None:
                    continue
                if due_tick > self._cursor:
                    # 还没到它的绝对 tick（未来某一圈）：原样留桶，不递减任何状态
                    survivors.append(entry)
                elif entry.fire_at <= now:
                    self._index.pop(entry.task_id, None)
                    self._due_tick.pop(entry.task_id, None)
                    due.append(entry)
                else:
                    # 到期 tick 已到但亚秒级未到点：留桶，游标已在上方 break 停住
                    survivors.append(entry)
            bucket.clear()
            for i, entry in enumerate(survivors):
                bucket.append(entry)
                self._index[entry.task_id] = (slot, i)
            self._cursor += 1
        return due

    def size(self) -> int:
        return sum(len(b) for b in self._buckets)

    def live_count(self) -> int:
        return len(self._index)

    def stats(self) -> dict:
        return {
            "name": self.name,
            "physical_size": self.size(),
            "live_size": len(self._index),
            "max_physical": self.max_physical,
            "stale_popped": self.stale_popped,
            "eager_removes": self.eager_removes,
            "pushes": self.pushes,
            "removes": self.removes,
        }


def make_queue(kind: str, anchor: float) -> BaseQueue:
    if kind == "heap":
        return HeapQueue()
    if kind == "wheel":
        return WheelQueue(anchor)
    raise ValueError(f"未知队列类型: {kind}（支持 heap / wheel）")
