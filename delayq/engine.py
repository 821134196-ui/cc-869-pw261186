"""延迟任务引擎：状态机 + 版本围栏 + 租约 + 重启恢复。

关键不变量：
1. DB 任务表是唯一事实来源，内存队列仅保存“到期通知条目 (task_id, fire_at, version)”。
2. 每次改期 version+1；旧版本条目到期被取出时，由本引擎用 DB 中的当前 version/state
   做权威校验并拦截（STALE_INTERCEPTED），即“即将取出的旧计划能被拦下”。
3. 一旦进入 EXECUTING 即不可取消，任何操作都返回任务的确切状态。
4. 进程重启后从任务表重建队列；CLAIMED/EXECUTING 按租约做恢复。
"""

from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from typing import Optional

from . import store as store_mod
from .clock import EPOCH_BASE, VirtualClock
from .queues import BaseQueue, Entry, HeapQueue, WheelQueue, make_queue

# 事件类型
EV_SCHEDULE = "SCHEDULE"
EV_RESCHEDULE = "RESCHEDULE"
EV_CANCEL = "CANCEL"
EV_CANCEL_REJECTED = "CANCEL_REJECTED"
EV_DUE = "DUE"
EV_STALE = "STALE_INTERCEPTED"
EV_CLAIM = "CLAIM"
EV_START = "START"
EV_START_REJECTED = "START_REJECTED"
EV_COMPLETE = "COMPLETE"
EV_LEASE_RECOVERED = "LEASE_RECOVERED"
EV_WORKER_LOST = "WORKER_LOST"
EV_RESET = "RESET"
EV_QUEUE_SWITCH = "QUEUE_SWITCH"

# 租约时长（虚拟秒）：领取后未开始/未完成，超过即回收
LEASE_SECONDS = 120.0


class Conflict(Exception):
    """操作与任务当前状态冲突，携带确切状态。"""

    def __init__(self, message: str, task: Optional[dict] = None):
        super().__init__(message)
        self.task = task


class NotFound(Exception):
    pass


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class Engine:
    def __init__(self, store: "store_mod.Store", clock: VirtualClock, queue_kind: str = "heap"):
        self.store = store
        self.clock = clock
        self._lock = threading.RLock()
        self.queue_kind = queue_kind
        self.queue: BaseQueue = make_queue(queue_kind, clock.now())
        # 引擎级指标
        self.stale_intercepted = 0
        self.deliveries = 0
        self.inversions = 0
        self.cancel_cleanup_delays: list[float] = []  # 取消→物理清理延迟（虚拟秒）
        self._rebuild_queue()
        self._recover_pending(self.clock.now())

    # ------------------------------------------------------------------ 内部工具
    def _ev(self, now: float, kind: str, task_id: Optional[str], detail: dict | None = None) -> None:
        self.store.append_event(now, kind, task_id, detail)

    def _task_or_404(self, task_id: str) -> dict:
        t = self.store.get_task(task_id)
        if t is None:
            raise NotFound(f"任务不存在: {task_id}")
        return t

    def _rebuild_queue(self) -> None:
        """从持久化任务表重建内存队列（仅 SCHEDULED 任务有条目）。"""
        now = self.clock.now()
        self.queue = make_queue(self.queue_kind, now)
        for t in self.store.tasks_by_state(store_mod.SCHEDULED):
            if t["fire_at"] > now:
                self.queue.push(Entry(t["id"], t["fire_at"], t["version"]))
            else:
                # 重启前已到期但尚未转 READY：直接置 READY
                self.store.update_task(t["id"], state=store_mod.READY, updated_at=now)

    def _recover_pending(self, now: float) -> None:
        """租约恢复：过期 CLAIMED 回收为 READY；失联 EXECUTING 判 FAILED。"""
        for t in self.store.list_tasks():
            if t["lease_until"] is None:
                continue
            if t["state"] == store_mod.CLAIMED and t["lease_until"] <= now:
                self.store.update_task(
                    t["id"], state=store_mod.READY, lease_until=None, updated_at=now
                )
                self._ev(now, EV_LEASE_RECOVERED, t["id"], {"lease_until": t["lease_until"]})
            elif t["state"] == store_mod.EXECUTING and t["lease_until"] <= now:
                self.store.update_task(
                    t["id"],
                    state=store_mod.FAILED,
                    lease_until=None,
                    result=json.dumps({"error": "worker_lost_on_restart"}),
                    updated_at=now,
                )
                self._ev(now, EV_WORKER_LOST, t["id"], {})

    def _expire_leases(self, now: float) -> None:
        self._recover_pending(now)

    # ------------------------------------------------------------------ 写操作
    def schedule(self, payload: dict, fire_at: float) -> dict:
        with self._lock:
            now = self.clock.now()
            if fire_at < now:
                raise Conflict("触发时刻不能早于当前虚拟时间")
            task_id = uuid.uuid4().hex[:12]
            task = {
                "id": task_id,
                "payload": json.dumps(payload, ensure_ascii=False),
                "fire_at": float(fire_at),
                "version": 1,
                "state": store_mod.SCHEDULED,
                "attempts": 0,
                "lease_until": None,
                "result": None,
                "created_at": now,
                "updated_at": now,
            }
            self.store.insert_task(task)
            if fire_at > now:
                self.queue.push(Entry(task_id, float(fire_at), 1))
            else:
                self.store.update_task(task_id, state=store_mod.READY)
            self._ev(now, EV_SCHEDULE, task_id, {"fire_at": fire_at, "payload": payload})
            return self.store.get_task(task_id)

    def reschedule(self, task_id: str, new_fire_at: float) -> dict:
        with self._lock:
            now = self.clock.now()
            t = self._task_or_404(task_id)
            if t["state"] in store_mod.TERMINAL_STATES:
                raise Conflict(f"任务已终态（{t['state']}），不可改期", t)
            if t["state"] == store_mod.EXECUTING:
                self._ev(now, EV_CANCEL_REJECTED, task_id, {"op": "RESCHEDULE", "state": t["state"]})
                raise Conflict("任务已开始执行，不可改期", t)
            if t["state"] == store_mod.CLAIMED:
                raise Conflict("任务已被领取（租约保护中），不可改期；可取消后重新预约", t)
            if new_fire_at < now:
                raise Conflict("新触发时刻不能早于当前虚拟时间")
            old_fire, old_version = t["fire_at"], t["version"]
            new_version = old_version + 1
            self.store.update_task(
                task_id,
                fire_at=float(new_fire_at),
                version=new_version,
                state=store_mod.SCHEDULED,
                updated_at=now,
            )
            if new_fire_at > now:
                # 新版本入队；wheel 会即时摘除旧版本，heap 保留旧条目直到旧触发点
                self.queue.push(Entry(task_id, float(new_fire_at), new_version))
            else:
                self.store.update_task(task_id, state=store_mod.READY)
            self._ev(
                now, EV_RESCHEDULE, task_id,
                {"old_fire_at": old_fire, "new_fire_at": new_fire_at,
                 "old_version": old_version, "new_version": new_version},
            )
            return self.store.get_task(task_id)

    def cancel(self, task_id: str) -> dict:
        with self._lock:
            now = self.clock.now()
            t = self._task_or_404(task_id)
            if t["state"] in store_mod.TERMINAL_STATES:
                raise Conflict(f"任务已终态（{t['state']}），无需取消", t)
            if t["state"] == store_mod.EXECUTING:
                # 已经进入执行：拒绝并返回确切状态
                self._ev(now, EV_CANCEL_REJECTED, task_id, {"op": "CANCEL", "state": t["state"]})
                raise Conflict("任务已开始执行，无法取消", t)
            self.store.update_task(
                task_id, state=store_mod.CANCELED, lease_until=None, updated_at=now
            )
            removed = self.queue.remove(task_id)
            detail: dict = {"previous_state": t["state"], "eager_removed": removed is not None}
            self._ev(now, EV_CANCEL, task_id, detail)
            return self.store.get_task(task_id)

    def tick(self) -> list[dict]:
        """推进到期处理：取出到期条目 → 版本围栏拦截旧计划 → 有效者转 READY。"""
        with self._lock:
            now = self.clock.now()
            self._expire_leases(now)
            raw = self.queue.pop_due(now)
            valid: list[Entry] = []
            for e in raw:
                t = self.store.get_task(e.task_id)
                if t is None:
                    self.stale_intercepted += 1
                    self._ev(now, EV_STALE, e.task_id, {"reason": "MISSING", "entry_version": e.version})
                    continue
                if t["state"] != store_mod.SCHEDULED or t["version"] != e.version:
                    self.stale_intercepted += 1
                    reason = "CANCELED" if t["state"] == store_mod.CANCELED else (
                        "RESCHEDULED" if t["version"] != e.version else t["state"]
                    )
                    delay = now - t["updated_at"]
                    if reason == "CANCELED":
                        self.cancel_cleanup_delays.append(delay)
                    self._ev(now, EV_STALE, e.task_id, {
                        "reason": reason,
                        "entry_version": e.version,
                        "current_version": t["version"],
                        "current_state": t["state"],
                        "cleanup_delay": round(delay, 3),
                    })
                    continue
                valid.append(e)
            # 触发优先级指标：交付顺序相对 fire_at 升序的相邻逆序数
            for a, b in zip(valid, valid[1:]):
                if a.fire_at > b.fire_at:
                    self.inversions += 1
            due_tasks: list[dict] = []
            for e in valid:
                self.store.update_task(e.task_id, state=store_mod.READY, updated_at=now)
                self.deliveries += 1
                self._ev(now, EV_DUE, e.task_id, {"fire_at": e.fire_at, "version": e.version})
                due_tasks.append(self.store.get_task(e.task_id))
            return due_tasks

    def claim(self) -> Optional[dict]:
        with self._lock:
            now = self.clock.now()
            self._expire_leases(now)
            t = self.store.claim_next_ready(now)
            if t is None:
                return None
            lease = now + LEASE_SECONDS
            self.store.update_task(
                t["id"], state=store_mod.CLAIMED, attempts=t["attempts"] + 1,
                lease_until=lease, updated_at=now,
            )
            self._ev(now, EV_CLAIM, t["id"], {"lease_until": lease})
            return self.store.get_task(t["id"])

    def start(self, task_id: str) -> dict:
        with self._lock:
            now = self.clock.now()
            t = self._task_or_404(task_id)
            if t["state"] != store_mod.CLAIMED:
                self._ev(now, EV_START_REJECTED, task_id, {"state": t["state"]})
                raise Conflict(f"仅 CLAIMED 任务可开始执行，当前为 {t['state']}", t)
            if t["lease_until"] is not None and t["lease_until"] <= now:
                raise Conflict("租约已过期，任务已被回收", t)
            self.store.update_task(task_id, state=store_mod.EXECUTING, updated_at=now)
            self._ev(now, EV_START, task_id, {})
            return self.store.get_task(task_id)

    def complete(self, task_id: str, ok: bool = True, result: dict | None = None) -> dict:
        with self._lock:
            now = self.clock.now()
            t = self._task_or_404(task_id)
            if t["state"] != store_mod.EXECUTING:
                raise Conflict(f"仅 EXECUTING 任务可完成，当前为 {t['state']}", t)
            new_state = store_mod.SUCCEEDED if ok else store_mod.FAILED
            self.store.update_task(
                task_id, state=new_state, lease_until=None,
                result=json.dumps(result or {}, ensure_ascii=False), updated_at=now,
            )
            self._ev(now, EV_COMPLETE, task_id, {"ok": ok, "result": result or {}})
            return self.store.get_task(task_id)

    def get_status(self, task_id: str) -> dict:
        with self._lock:
            return self._task_or_404(task_id)

    # ------------------------------------------------------------------ 管理/观测
    def switch_queue(self, kind: str) -> None:
        with self._lock:
            if kind not in ("heap", "wheel"):
                raise ValueError("队列类型仅支持 heap / wheel")
            if kind == self.queue_kind:
                return
            self.queue_kind = kind
            self._rebuild_queue()
            self._ev(self.clock.now(), EV_QUEUE_SWITCH, None, {"queue": kind})

    def reset_demo(self, queue_kind: str = "heap") -> None:
        with self._lock:
            self.store.wipe()
            self.clock.reset_to_base()
            now = self.clock.now()
            self.queue_kind = queue_kind
            self.queue = make_queue(queue_kind, now)
            self.stale_intercepted = 0
            self.deliveries = 0
            self.inversions = 0
            self.cancel_cleanup_delays = []
            self._ev(now, EV_RESET, None, {"queue": queue_kind})

    def metrics(self) -> dict:
        with self._lock:
            qs = self.queue.stats()
            tasks = self.store.list_tasks()
            by_state: dict[str, int] = {}
            for t in tasks:
                by_state[t["state"]] = by_state.get(t["state"], 0) + 1
            delays = self.cancel_cleanup_delays
            return {
                "queue": qs,
                "stale_intercepted": self.stale_intercepted,
                "deliveries": self.deliveries,
                "delivery_inversions": self.inversions,
                "cancel_cleanup_delay_avg": round(sum(delays) / len(delays), 3) if delays else None,
                "cancel_cleanup_delay_max": round(max(delays), 3) if delays else None,
                "tasks_by_state": by_state,
                "total_tasks": len(tasks),
            }

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "clock": self.clock.snapshot(),
                "queue_kind": self.queue_kind,
                "metrics": self.metrics(),
                "tasks": [self._public_task(t) for t in self.store.list_tasks()],
                "events": self.store.list_events(1000),
            }

    @staticmethod
    def _public_task(t: dict) -> dict:
        return {
            "id": t["id"],
            "payload": json.loads(t["payload"]),
            "fire_at": t["fire_at"],
            "version": t["version"],
            "state": t["state"],
            "attempts": t["attempts"],
            "lease_until": t["lease_until"],
            "result": json.loads(t["result"]) if t["result"] else None,
            "created_at": t["created_at"],
            "updated_at": t["updated_at"],
        }
