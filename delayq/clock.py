"""可调虚拟时钟。

- 暂停时：时间冻结，可步进（advance）或直接设定（set_now），用于确定性竞态演示。
- 运行时：按 speed 倍速跟随真实墙钟推进。
- 状态持久化到 SQLite meta 表；进程重启后一律以“暂停”态恢复，避免演示失控。
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone

# 演示用固定起点：2026-11-26 00:00:00 UTC，方便构造“跨日”样例
EPOCH_BASE = datetime(2026, 11, 26, 0, 0, 0, tzinfo=timezone.utc).timestamp()


class VirtualClock:
    def __init__(self, store):
        self._lock = threading.Lock()
        self.store = store
        raw = store.get_meta("clock")
        if raw:
            data = json.loads(raw)
            self._frozen = float(data["now"])
            self._speed = float(data.get("speed", 1))
        else:
            self._frozen = EPOCH_BASE
            self._speed = 1.0
        # 重启后强制暂停，保证确定性
        self._running = False
        self._wall0 = 0.0
        self._virt0 = self._frozen
        self._persist_locked()

    # ---- 基本读数 ----
    def now(self) -> float:
        with self._lock:
            if self._running:
                return self._virt0 + (time.monotonic() - self._wall0) * self._speed
            return self._frozen

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "now": self.now_locked(),
                "running": self._running,
                "speed": self._speed,
                "base": EPOCH_BASE,
            }

    def now_locked(self) -> float:
        if self._running:
            return self._virt0 + (time.monotonic() - self._wall0) * self._speed
        return self._frozen

    # ---- 状态变更 ----
    def start(self, speed: float = 1.0) -> None:
        with self._lock:
            if speed <= 0:
                raise ValueError("speed 必须为正数")
            self._virt0 = self.now_locked()
            self._wall0 = time.monotonic()
            self._speed = float(speed)
            self._running = True
            self._persist_locked()

    def pause(self) -> None:
        with self._lock:
            if self._running:
                self._frozen = self.now_locked()
                self._running = False
            self._persist_locked()

    def advance(self, seconds: float) -> float:
        with self._lock:
            if self._running:
                raise RuntimeError("时钟运行中请先暂停，再步进")
            if seconds < 0:
                raise ValueError("不允许把时钟往回拨")
            self._frozen += float(seconds)
            self._persist_locked()
            return self._frozen

    def set_now(self, ts: float) -> None:
        with self._lock:
            if self._running:
                raise RuntimeError("时钟运行中请先暂停，再设定时刻")
            self._frozen = float(ts)
            self._persist_locked()

    def reset_to_base(self) -> None:
        with self._lock:
            self._running = False
            self._frozen = EPOCH_BASE
            self._speed = 1.0
            self._virt0 = EPOCH_BASE
            self._persist_locked()

    def _persist_locked(self) -> None:
        self.store.set_meta(
            "clock",
            json.dumps(
                {"now": self.now_locked(), "running": False, "speed": self._speed}
            ),
        )
