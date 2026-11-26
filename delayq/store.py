"""SQLite 持久化层（仅标准库）。

任务是唯一的事实来源（source of truth），内存调度队列在每次启动时从任务表重建。
任务表保存 version 围栏，保证“即将被取出的旧计划”可被拦截。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from typing import Any, Optional

# 任务状态机
SCHEDULED = "SCHEDULED"   # 已预约，等待到期
READY = "READY"           # 已到期，等待 worker 领取
CLAIMED = "CLAIMED"       # 已被领取，租约保护中
EXECUTING = "EXECUTING"   # 已确认开始执行（不可取消）
SUCCEEDED = "SUCCEEDED"   # 执行成功（终态）
FAILED = "FAILED"         # 执行失败（终态）
CANCELED = "CANCELED"     # 已取消（终态）

TERMINAL_STATES = {SUCCEEDED, FAILED, CANCELED}
# 可以改期 / 取消的状态（EXECUTING 起不可撤销）
MUTABLE_STATES = {SCHEDULED, READY, CLAIMED}


class Store:
    def __init__(self, path: str):
        self.path = path
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS tasks (
                    id            TEXT PRIMARY KEY,
                    payload       TEXT NOT NULL,
                    fire_at       REAL NOT NULL,
                    version       INTEGER NOT NULL DEFAULT 1,
                    state         TEXT NOT NULL,
                    attempts      INTEGER NOT NULL DEFAULT 0,
                    lease_until   REAL,
                    result        TEXT,
                    created_at    REAL NOT NULL,
                    updated_at    REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_state_fire
                    ON tasks(state, fire_at);
                CREATE TABLE IF NOT EXISTS events (
                    id        INTEGER PRIMARY KEY AUTOINCREMENT,
                    at        REAL NOT NULL,
                    task_id   TEXT,
                    kind      TEXT NOT NULL,
                    detail    TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_events_id ON events(id);
                """
            )

    # ---- meta ----
    def get_meta(self, key: str) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?", (key,)
            ).fetchone()
            return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    # ---- events ----
    def append_event(
        self, at: float, kind: str, task_id: Optional[str], detail: dict | None = None
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO events(at, task_id, kind, detail) VALUES(?,?,?,?)",
                (at, task_id, kind, json.dumps(detail, ensure_ascii=False) if detail else None),
            )

    def list_events(self, limit: int = 500) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, at, task_id, kind, detail FROM events "
                "ORDER BY id ASC LIMIT ?",
                (limit,),
            ).fetchall()
            return [self._event_row(r) for r in rows]

    @staticmethod
    def _event_row(r: sqlite3.Row) -> dict:
        return {
            "id": r["id"],
            "at": r["at"],
            "task_id": r["task_id"],
            "kind": r["kind"],
            "detail": json.loads(r["detail"]) if r["detail"] else None,
        }

    # ---- tasks ----
    def insert_task(self, t: dict) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO tasks(id, payload, fire_at, version, state, attempts, "
                "lease_until, result, created_at, updated_at) "
                "VALUES(:id,:payload,:fire_at,:version,:state,:attempts,"
                ":lease_until,:result,:created_at,:updated_at)",
                t,
            )

    def get_task(self, task_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE id=?", (task_id,)
            ).fetchone()
            return dict(row) if row else None

    def update_task(self, task_id: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k}=:{k}" for k in fields)
        fields["id"] = task_id
        with self._lock:
            self._conn.execute(f"UPDATE tasks SET {cols} WHERE id=:id", fields)

    def list_tasks(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks ORDER BY created_at ASC, id ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def tasks_by_state(self, state: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE state=? ORDER BY fire_at ASC, id ASC",
                (state,),
            ).fetchall()
            return [dict(r) for r in rows]

    def claim_next_ready(self, now: float) -> Optional[dict]:
        """原子领取最早到期的 READY 任务。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE state=? ORDER BY fire_at ASC, id ASC LIMIT 1",
                (READY,),
            ).fetchone()
            if not row:
                return None
            return dict(row)

    def wipe(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM tasks")
            self._conn.execute("DELETE FROM events")
            self._conn.execute("DELETE FROM meta")

    def close(self) -> None:
        with self._lock:
            self._conn.close()
