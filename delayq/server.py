"""标准库 HTTP 服务：REST API + 静态页面 + 后台 dispatcher + 进程内重启钩子。

dispatcher 只在时钟“运行”态工作（周期性 tick + 自动领取模拟 worker）；
时钟暂停时完全由页面按钮驱动，保证竞态演示的确定性。
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from .clock import VirtualClock
from .engine import Conflict, Engine, NotFound
from .scenarios import SCENARIOS, run_scenario
from .store import Store

STATIC_DIR = Path(__file__).parent / "static"
DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "delayq.db")


class AppContext:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.store = Store(db_path)
        self.clock = VirtualClock(self.store)
        kind = self.store.get_meta("queue_kind") or "heap"
        self.engine = Engine(self.store, self.clock, kind)
        self._dispatcher_stop = threading.Event()
        self._dispatcher = threading.Thread(
            target=self._dispatch_loop, name="dispatcher", daemon=True
        )
        self._dispatcher.start()

    def _dispatch_loop(self) -> None:
        """运行态后台：到期转 READY，并自动领取/执行，模拟真实 worker。"""
        while not self._dispatcher_stop.wait(0.2):
            try:
                if not self.clock.snapshot()["running"]:
                    continue
                with self.engine._lock:
                    due = self.engine.tick()
                    for _ in due:
                        t = self.engine.claim()
                        if t is None:
                            break
                        self.engine.start(t["id"])
                        # 执行耗时用虚拟时间无法 sleep，这里立即完成
                        self.engine.complete(t["id"], True, {"auto": True})
            except Exception:  # 后台线程不能因单次异常退出
                pass

    def restart_engine(self) -> Engine:
        """模拟进程重启：丢弃内存引擎，用同一 DB 文件重建（演示恢复）。"""
        new_store = Store(self.db_path)
        new_clock = VirtualClock(new_store)   # 重启后强制暂停
        kind = new_store.get_meta("queue_kind") or self.engine.queue_kind
        self.engine = Engine(new_store, new_clock, kind)
        self.clock = new_clock
        self.store = new_store
        return self.engine

    def shutdown(self) -> None:
        self._dispatcher_stop.set()


CTX: AppContext | None = None


class Handler(BaseHTTPRequestHandler):
    server_version = "DelayQueue/1.0"

    def log_message(self, fmt, *args):  # 安静一点
        pass

    # ---- 工具 ----
    def _json(self, obj, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if not length:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def _err(self, exc: Exception, status: int) -> None:
        task = getattr(exc, "task", None)
        self._json(
            {"error": str(exc), "task": CTX.engine._public_task(task) if task else None},
            status,
        )

    # ---- 路由 ----
    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path, qs = parsed.path, parse_qs(parsed.query)
        try:
            if path in ("/", "/index.html"):
                return self._static("index.html")
            if path == "/static/app.js":
                return self._static("app.js", "application/javascript; charset=utf-8")
            if path == "/static/styles.css":
                return self._static("styles.css", "text/css; charset=utf-8")
            if path == "/api/snapshot":
                return self._json(CTX.engine.snapshot())
            if path == "/api/tasks":
                return self._json({"tasks": CTX.engine.snapshot()["tasks"]})
            if path.startswith("/api/tasks/"):
                tid = path.split("/")[-1]
                t = CTX.engine.get_status(tid)
                return self._json(CTX.engine._public_task(t))
            if path == "/api/benchmark":
                from .benchmark import compare
                return self._json(compare())
            if path == "/api/scenarios":
                return self._json({"scenarios": SCENARIOS})
            self._json({"error": "not found"}, 404)
        except NotFound as e:
            self._err(e, 404)
        except Exception as e:
            self._err(e, 500)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        eng = CTX.engine
        try:
            data = self._read_json()
            if path == "/api/tasks":
                delay = float(data.get("delay_seconds", 10))
                t = eng.schedule(data.get("payload", {}), eng.clock.now() + delay)
                return self._json({"task": eng._public_task(t)}, 201)
            if path == "/api/clock/advance":
                secs = float(data.get("seconds", 1))
                eng.clock.advance(secs)
                due = eng.tick()
                return self._json({"clock": eng.clock.snapshot(),
                                   "due": [eng._public_task(t) for t in due]})
            if path == "/api/clock/start":
                eng.clock.start(float(data.get("speed", 1)))
                return self._json({"clock": eng.clock.snapshot()})
            if path == "/api/clock/pause":
                eng.clock.pause()
                return self._json({"clock": eng.clock.snapshot()})
            if path == "/api/clock/reset":
                eng.clock.reset_to_base()
                return self._json({"clock": eng.clock.snapshot()})
            if path == "/api/tick":
                due = eng.tick()
                return self._json({"due": [eng._public_task(t) for t in due]})
            if path == "/api/claim":
                t = eng.claim()
                return self._json({"task": eng._public_task(t) if t else None})
            if path == "/api/reset":
                kind = data.get("queue", eng.queue_kind)
                CTX.store.set_meta("queue_kind", kind)
                eng.reset_demo(kind)
                return self._json(eng.snapshot())
            if path == "/api/queue":
                kind = data["kind"]
                CTX.store.set_meta("queue_kind", kind)
                eng.switch_queue(kind)
                return self._json(eng.snapshot())
            if path == "/api/restart":
                new_eng = CTX.restart_engine()
                return self._json({"restarted": True, "snapshot": new_eng.snapshot()})
            if path == "/api/scenarios/run":
                name = data["name"]
                result = run_scenario(name, CTX.engine, _RestartHook(CTX))
                return self._json(result)
            # 带 id 的动作
            parts = [p for p in path.split("/") if p]
            if len(parts) == 4 and parts[:2] == ["api", "tasks"]:
                tid, action = parts[2], parts[3]
                if action == "reschedule":
                    t = eng.reschedule(tid, eng.clock.now() + float(data["delay_seconds"]))
                elif action == "cancel":
                    t = eng.cancel(tid)
                elif action == "start":
                    t = eng.start(tid)
                elif action == "complete":
                    t = eng.complete(tid, bool(data.get("ok", True)), data.get("result"))
                else:
                    return self._json({"error": f"未知动作 {action}"}, 400)
                return self._json({"task": eng._public_task(t)})
            self._json({"error": "not found"}, 404)
        except Conflict as e:
            self._err(e, 409)
        except NotFound as e:
            self._err(e, 404)
        except (ValueError, KeyError) as e:
            self._json({"error": str(e)}, 400)
        except Exception as e:
            self._err(e, 500)

    def _static(self, name: str, ctype: str = "text/html; charset=utf-8") -> None:
        f = STATIC_DIR / name
        if not f.exists():
            return self._json({"error": "静态资源缺失"}, 404)
        body = f.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class _RestartHook:
    """场景脚本用的重启回调：重启后通过 .engine 访问新引擎。"""

    def __init__(self, ctx: AppContext):
        self.ctx = ctx
        self.engine: Engine | None = None

    def __call__(self) -> Engine:
        self.engine = self.ctx.restart_engine()
        return self.engine


def serve(host: str = "127.0.0.1", port: int = 8000) -> None:
    global CTX
    CTX = AppContext()
    httpd = ThreadingHTTPServer((host, port), Handler)
    print(f"DelayQueue 演示服务: http://{host}:{port}  (DB: {CTX.db_path})")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        CTX.shutdown()
        httpd.server_close()


if __name__ == "__main__":
    serve()
