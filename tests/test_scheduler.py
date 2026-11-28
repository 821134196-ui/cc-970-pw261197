"""调度器行为测试（标准库 unittest，无需额外依赖）。

运行：``python3 -m unittest discover -s tests -v``
"""

from __future__ import annotations

import unittest

from jobsched import (
    BLOCKED,
    CANCELLED,
    DONE,
    PENDING,
    RUNNING,
    AlreadyWaitingError,
    CycleError,
    DependencyError,
    DuplicateTaskError,
    Scheduler,
    StateError,
    UnknownTaskError,
)


class BasicTests(unittest.TestCase):
    def test_dependency_blocks_until_done(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 2, deps=("a",))
        self.assertEqual(s.task("b").state, BLOCKED)
        self.assertEqual(s.ready(), ["a"])
        s.run("a")
        s.complete("a")
        self.assertEqual(s.task("b").state, PENDING)

    def test_dependency_on_cancelled_task_rejected(self):
        s = Scheduler()
        s.add("a", 1)
        s.cancel("a")
        with self.assertRaises(DependencyError):
            s.add("b", 1, deps=("a",))

    def test_unknown_and_duplicate(self):
        s = Scheduler()
        with self.assertRaises(UnknownTaskError):
            s.add("b", 1, deps=("nope",))
        s.add("a", 1)
        with self.assertRaises(DuplicateTaskError):
            s.add("a", 2)

    def test_self_dependency_rejected(self):
        s = Scheduler()
        s.add("a", 1)
        with self.assertRaises(CycleError):
            s.add("b", 1, deps=("b",))

    def test_run_requires_pending(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1, deps=("a",))
        with self.assertRaises(StateError):
            s.run("b")
        with self.assertRaises(StateError):
            s.complete("a")  # 还没运行


class PriorityInheritanceTests(unittest.TestCase):
    def test_transitive_inheritance(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.add("later", 0)
        s.run("low")
        s.wait_on("low", "later")
        s.wait_on("urgent", "low")
        self.assertEqual(s.effective_priority("low"), 10)
        self.assertEqual(s.effective_priority("later"), 10)
        self.assertEqual(s.inherited_from("later"), frozenset({"urgent"}))

    def test_inheritance_released_on_completion(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.add("later", 0)
        s.run("low")
        s.wait_on("low", "later")
        s.wait_on("urgent", "low")
        s.run("later")
        s.complete("later")
        self.assertEqual(s.effective_priority("low"), 10)  # 仍在等 urgent
        self.assertEqual(s.effective_priority("later"), 0)  # 已结束，无继承
        self.assertEqual(s.task("low").wait_target, None)

    def test_inheritance_released_on_unwait(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.add("later", 0)
        s.run("low")
        s.wait_on("low", "later")
        s.wait_on("urgent", "low")
        s.cancel_wait("urgent")
        self.assertEqual(s.effective_priority("low"), 1)
        self.assertEqual(s.effective_priority("later"), 1)  # 仍继承 low
        self.assertEqual(s.inherited_from("low"), frozenset())

    def test_never_lower_than_base(self):
        s = Scheduler()
        s.add("low", 1)
        s.add("mid", 5)
        s.run("low")
        s.wait_on("low", "mid")
        self.assertEqual(s.effective_priority("mid"), 5)  # low 不会压低 mid

    def test_dual_chain_merge_keeps_max(self):
        s = Scheduler()
        s.add("urgent_a", 10)
        s.add("urgent_b", 7)
        s.add("low", 1)
        s.add("shared", 0)
        s.run("low")
        s.wait_on("low", "shared")
        s.wait_on("urgent_a", "low")
        s.wait_on("urgent_b", "shared")
        self.assertEqual(s.effective_priority("shared"), 10)
        # 只有真正决定当前生效优先级的链根会被列出
        self.assertEqual(s.inherited_from("shared"), frozenset({"urgent_a"}))
        # 撤回其中一条链，另一条仍在，优先级回落到 7 而不是 0
        s.cancel_wait("urgent_a")
        self.assertEqual(s.effective_priority("shared"), 7)
        self.assertEqual(s.inherited_from("shared"), frozenset({"urgent_b"}))

    def test_dependency_edge_also_inherits(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("base", 1)
        s.add("runner", 0, deps=("base",))
        s.wait_on("urgent", "runner")
        self.assertEqual(s.effective_priority("base"), 10)
        self.assertEqual(s.effective_priority("runner"), 10)

    def test_refresh_is_driven_only_by_state_changes(self):
        """继承只由状态变更驱动：读取生效优先级不会改变它。"""
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.run("low")
        s.wait_on("urgent", "low")
        before = s.effective_priority("low")
        _ = s.effective_priority("low")
        self.assertEqual(s.effective_priority("low"), before)
        self.assertEqual(before, 10)


class CycleTests(unittest.TestCase):
    def test_cycle_rejected_and_state_unchanged(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1)
        s.run("a")
        s.run("b")
        s.wait_on("a", "b")
        before = s.waits()
        with self.assertRaises(CycleError) as ctx:
            s.wait_on("b", "a")
        self.assertEqual(ctx.exception.path, ("b", "a", "b"))
        self.assertEqual(s.waits(), before)

    def test_long_cycle_rejected(self):
        s = Scheduler()
        for name in ("a", "b", "c"):
            s.add(name, 1)
            s.run(name)
        s.wait_on("a", "b")
        s.wait_on("b", "c")
        before = s.waits()
        with self.assertRaises(CycleError) as ctx:
            s.wait_on("c", "a")
        self.assertEqual(ctx.exception.path, ("c", "a", "b", "c"))
        self.assertEqual(s.waits(), before)

    def test_cycle_through_dependency_edge(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1, deps=("a",))
        s.run("a")
        with self.assertRaises(CycleError):
            s.wait_on("a", "b")

    def test_diamond_is_not_a_cycle(self):
        s = Scheduler()
        s.add("top", 1)
        s.add("left", 1, deps=("top",))
        s.add("right", 1, deps=("top",))
        s.add("bottom", 1, deps=("left", "right"))
        s.run("top")
        s.complete("top")
        # 兄弟节点之间新增等待，不会因为共享祖先而误报环
        s.wait_on("left", "right")
        self.assertEqual(s.waits(), {"left": "right"})
        self.assertEqual(s.task("bottom").state, BLOCKED)


class WaitTests(unittest.TestCase):
    def test_wait_on_self_rejected(self):
        s = Scheduler()
        s.add("a", 1)
        s.run("a")
        with self.assertRaises(CycleError):
            s.wait_on("a", "a")

    def test_double_wait_rejected(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1)
        s.add("c", 1)
        s.run("a")
        s.wait_on("a", "b")
        with self.assertRaises(AlreadyWaitingError):
            s.wait_on("a", "c")

    def test_cancel_wait_without_wait(self):
        s = Scheduler()
        s.add("a", 1)
        with self.assertRaises(StateError):
            s.cancel_wait("a")

    def test_wait_target_completion_releases_waiter(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1)
        s.run("a")
        s.wait_on("a", "b")
        s.run("b")
        s.complete("b")
        self.assertIsNone(s.task("a").wait_target)
        self.assertEqual(s.task("a").state, RUNNING)  # 运行中的等待者继续运行

    def test_queued_waiter_becomes_pending_after_release(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1)
        s.wait_on("a", "b")
        self.assertEqual(s.task("a").state, BLOCKED)
        s.run("b")
        s.complete("b")
        self.assertEqual(s.task("a").state, PENDING)


class CancellationTests(unittest.TestCase):
    def test_cancel_releases_waiters_without_killing_them(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.run("low")
        s.wait_on("urgent", "low")
        cancelled = s.cancel("low")
        self.assertEqual(cancelled, ["low"])
        self.assertEqual(s.task("low").state, CANCELLED)
        self.assertEqual(s.task("urgent").state, PENDING)
        self.assertIsNone(s.task("urgent").wait_target)
        self.assertEqual(s.effective_priority("urgent"), 10)

    def test_cancel_cascades_to_dependents(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1, deps=("a",))
        cancelled = s.cancel("a")
        self.assertEqual(cancelled, ["a", "b"])
        self.assertEqual(s.task("b").state, CANCELLED)

    def test_cancel_without_cascade_protects_dependents(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 1, deps=("a",))
        with self.assertRaises(DependencyError):
            s.cancel("a", cascade=False)
        self.assertEqual(s.task("a").state, PENDING)

    def test_inherited_task_exits_midway(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.add("later", 0)
        s.add("bystander", 5)
        s.run("low")
        s.wait_on("low", "later")
        s.wait_on("urgent", "low")
        s.cancel("urgent")
        self.assertEqual(s.effective_priority("later"), 1)
        self.assertEqual(s.next_task(), "bystander")

    def test_cancel_already_finished_rejected(self):
        s = Scheduler()
        s.add("a", 1)
        s.run("a")
        s.complete("a")
        with self.assertRaises(StateError):
            s.cancel("a")


class SchedulingOrderTests(unittest.TestCase):
    def test_highest_effective_first(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 10)
        s.add("c", 5)
        self.assertEqual(s.next_task(), "b")

    def test_fifo_within_equal_priority(self):
        s = Scheduler()
        s.add("a", 5)
        s.add("b", 5)
        self.assertEqual(s.next_task(), "a")

    def test_inherited_priority_changes_order(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.add("later", 0)
        s.add("mid", 5)
        s.run("low")
        s.wait_on("low", "later")
        s.wait_on("urgent", "low")
        self.assertEqual(s.next_task(), "later")

    def test_aging_prevents_starvation(self):
        s = Scheduler(aging_step=1)
        s.add("normal", 1)
        picks = []
        for i in range(20):
            s.add(f"urgent{i}", 10)
            chosen = s.next_task()
            picks.append(chosen)
            if chosen != "normal":
                s.run(chosen)
                s.complete(chosen)
        self.assertIn("normal", picks)

    def test_no_aging_starves(self):
        s = Scheduler(aging_step=0)
        s.add("normal", 1)
        picks = []
        for i in range(20):
            s.add(f"urgent{i}", 10)
            chosen = s.next_task()
            picks.append(chosen)
            s.run(chosen)
            s.complete(chosen)
        self.assertNotIn("normal", picks)

    def test_next_task_none_when_nothing_ready(self):
        s = Scheduler()
        self.assertIsNone(s.next_task())
        s.add("a", 1)
        s.run("a")  # 已运行，不在就绪队列
        s.add("b", 1, deps=("a",))  # 阻塞在 a 上
        self.assertEqual(s.ready(), [])
        self.assertIsNone(s.next_task())


class EventTests(unittest.TestCase):
    def test_events_monotonic(self):
        s = Scheduler()
        s.add("a", 1)
        s.add("b", 2, deps=("a",))
        s.run("a")
        s.complete("a")
        seqs = [e.seq for e in s.events]
        self.assertEqual(seqs, sorted(seqs))
        self.assertEqual(len(seqs), len(set(seqs)))

    def test_events_since(self):
        s = Scheduler()
        s.add("a", 1)
        cut = s.events[-1].seq
        s.add("b", 2)
        later = s.events_since(cut)
        self.assertTrue(later)
        self.assertTrue(all(e.seq > cut for e in later))

    def test_priority_event_records_sources(self):
        s = Scheduler()
        s.add("urgent", 10)
        s.add("low", 1)
        s.run("low")
        s.wait_on("urgent", "low")
        priority_events = [e for e in s.events if e.kind == "priority"]
        self.assertTrue(priority_events)
        self.assertEqual(priority_events[-1].data["sources"], ["urgent"])


if __name__ == "__main__":
    unittest.main()
