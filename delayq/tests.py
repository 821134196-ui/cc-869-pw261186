"""核心不变量测试（标准库 unittest，零依赖）。

运行：python -m unittest delayq.tests -v
"""

from __future__ import annotations

import os
import tempfile
import unittest

from delayq import store as store_mod
from delayq.benchmark import compare
from delayq.clock import VirtualClock
from delayq.engine import Conflict, Engine
from delayq.queues import Entry, HeapQueue, WheelQueue


class QueueContractTest(unittest.TestCase):
    def _contract(self, q):
        q.push(Entry("a", 5.0, 1))
        q.push(Entry("b", 2.0, 1))
        q.push(Entry("c", 8.0, 1))
        # 未到期不取
        self.assertEqual(q.pop_due(1.0), [])
        # 到期按结构规则取出
        due = q.pop_due(5.0)
        self.assertEqual({e.task_id for e in due}, {"a", "b"})
        # 剩余 c
        self.assertEqual([e.task_id for e in q.pop_due(9.0)], ["c"])
        self.assertEqual(q.size(), 0)

    def test_heap_contract(self):
        self._contract(HeapQueue())

    def test_wheel_contract(self):
        self._contract(WheelQueue(anchor=0.0))

    def test_heap_lazy_residue(self):
        q = HeapQueue()
        q.push(Entry("a", 10.0, 1))
        q.remove("a")                 # 逻辑摘除，物理残留
        self.assertEqual(q.size(), 1)  # 旧条目仍在堆里
        popped = q.pop_due(10.0)
        self.assertEqual(len(popped), 1)  # 到旧触发点才物理弹出（由 engine 拦截）

    def test_wheel_eager_remove(self):
        q = WheelQueue(anchor=0.0)
        q.push(Entry("a", 10.0, 1))
        q.remove("a")
        self.assertEqual(q.size(), 0)   # 即时摘除，无残留
        self.assertEqual(q.pop_due(10.0), [])

    def test_wheel_reschedule_eager(self):
        q = WheelQueue(anchor=0.0)
        q.push(Entry("a", 5.0, 1))
        q.push(Entry("a", 20.0, 2))    # 改期重入即时摘除旧版本
        self.assertEqual(q.size(), 1)
        self.assertEqual(q.pop_due(6.0), [])
        self.assertEqual([e.version for e in q.pop_due(20.0)], [2])

    def test_heap_strict_order(self):
        q = HeapQueue()
        for i, t in enumerate([3.0, 1.0, 2.0]):
            q.push(Entry(f"t{i}", t, 1))
        self.assertEqual([e.fire_at for e in q.pop_due(3.0)], [1.0, 2.0, 3.0])


class EngineInvariantTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = os.path.join(self.tmp, "t.db")
        self.store = store_mod.Store(self.db)
        self.clock = VirtualClock(self.store)
        self.engine = Engine(self.store, self.clock, "heap")

    def tearDown(self):
        self.store.close()

    def test_stale_plan_intercepted_after_reschedule(self):
        t0 = self.clock.now()
        t = self.engine.schedule({"x": 1}, t0 + 8)
        self.clock.advance(3)
        self.engine.reschedule(t["id"], t0 + 20)
        self.clock.advance(6)   # 跨过旧触发点 t=8
        due = self.engine.tick()
        self.assertEqual(due, [])                       # 旧版本被拦截
        self.assertEqual(self.engine.stale_intercepted, 1)
        self.assertEqual(self.engine.get_status(t["id"])["state"], store_mod.SCHEDULED)
        self.clock.advance(20)
        due = self.engine.tick()
        self.assertEqual(len(due), 1)                  # 新版本正常触发一次

    def test_cancel_blocks_old_plan(self):
        t0 = self.clock.now()
        t = self.engine.schedule({"x": 1}, t0 + 5)
        self.clock.advance(2)
        self.engine.cancel(t["id"])
        self.clock.advance(10)
        self.engine.tick()
        self.assertEqual(self.engine.claim(), None)    # 绝不会被领取执行
        self.assertEqual(self.engine.get_status(t["id"])["state"], store_mod.CANCELED)

    def test_cancel_executing_returns_exact_state(self):
        t0 = self.clock.now()
        t = self.engine.schedule({"x": 1}, t0 + 1)
        self.clock.advance(2)
        self.engine.tick()
        claimed = self.engine.claim()
        self.engine.start(claimed["id"])
        with self.assertRaises(Conflict) as cm:
            self.engine.cancel(t["id"])
        self.assertEqual(cm.exception.task["state"], store_mod.EXECUTING)
        self.engine.complete(t["id"], True)
        with self.assertRaises(Conflict) as cm2:
            self.engine.cancel(t["id"])
        self.assertEqual(cm2.exception.task["state"], store_mod.SUCCEEDED)

    def test_claimed_cancel_then_start_rejected(self):
        t0 = self.clock.now()
        t = self.engine.schedule({"x": 1}, t0 + 1)
        self.clock.advance(2)
        self.engine.tick()
        claimed = self.engine.claim()
        self.assertEqual(claimed["state"], store_mod.CLAIMED)
        self.engine.cancel(t["id"])
        with self.assertRaises(Conflict):
            self.engine.start(t["id"])

    def test_persistence_and_restart_rebuild(self):
        t0 = self.clock.now()
        keep = self.engine.schedule({"name": "keep"}, t0 + 100)
        gone = self.engine.schedule({"name": "gone"}, t0 + 1)
        self.clock.advance(2)
        self.engine.tick()
        # 模拟重启：新 Store/Clock/Engine 指向同一 DB 文件
        store2 = store_mod.Store(self.db)
        clock2 = VirtualClock(store2)
        eng2 = Engine(store2, clock2, "heap")
        self.assertEqual(eng2.queue.size(), 1)          # 只有未到期的 keep 被重建
        self.assertEqual(eng2.get_status(gone["id"])["state"], store_mod.READY)

    def test_lease_recovery_on_restart(self):
        t0 = self.clock.now()
        a = self.engine.schedule({"n": "a"}, t0 + 1)
        b = self.engine.schedule({"n": "b"}, t0 + 1)
        self.clock.advance(2)
        self.engine.tick()
        ta = self.engine.claim()
        tb = self.engine.claim()
        self.engine.start(tb["id"])                     # b 执行中
        # 重启后时钟越过租约
        store2 = store_mod.Store(self.db)
        clock2 = VirtualClock(store2)
        eng2 = Engine(store2, clock2, "heap")
        clock2.advance(200)
        eng2.tick()
        self.assertEqual(eng2.get_status(ta["id"])["state"], store_mod.READY)
        self.assertEqual(eng2.get_status(tb["id"])["state"], store_mod.FAILED)

    def test_queue_switch_keeps_state(self):
        t0 = self.clock.now()
        t = self.engine.schedule({"n": 1}, t0 + 30)
        self.engine.switch_queue("wheel")
        self.assertEqual(self.engine.queue_kind, "wheel")
        self.assertEqual(self.engine.queue.size(), 1)
        self.assertEqual(self.engine.get_status(t["id"])["state"], store_mod.SCHEDULED)

    def test_wheel_no_stale_event_on_cancel(self):
        store = store_mod.Store(os.path.join(self.tmp, "w.db"))
        clock = VirtualClock(store)
        eng = Engine(store, clock, "wheel")
        t0 = clock.now()
        t = eng.schedule({"n": 1}, t0 + 5)
        clock.advance(2)
        eng.cancel(t["id"])
        clock.advance(10)
        eng.tick()
        self.assertEqual(eng.stale_intercepted, 0)      # 即时摘除，无拦截事件
        store.close()


class BenchmarkTest(unittest.TestCase):
    def test_equivalence_and_verdict(self):
        r = compare(seconds=60, load_per_sec=4)
        self.assertTrue(r["equivalence"]["same_delivery_set"])
        self.assertEqual(r["equivalence"]["heap_delivered"], r["equivalence"]["wheel_delivered"])
        # heap 严格优先级：逆序为 0；取消残留：物理条目 >= 有效条目
        self.assertEqual(r["heap"]["delivery_inversions"], 0)
        self.assertGreaterEqual(
            r["heap"]["end_physical_size"], r["heap"]["end_live_size"]
        )
        # wheel 即时摘除：结束时物理与有效条目一致
        self.assertEqual(
            r["wheel"]["end_physical_size"], r["wheel"]["end_live_size"]
        )
        self.assertIn(r["verdict"], ("heap", "wheel", "tradeoff"))


if __name__ == "__main__":
    unittest.main()
