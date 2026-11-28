"""任务依赖、等待关系与优先级继承的核心调度器。

模型说明
--------
一条任务可能有两种“需要”关系：

* ``deps``       静态依赖：任务开始运行前，依赖必须全部完成。
* ``wait_target`` 动态等待：任务已经申领了资源，但需要另一个任务先完成
  （例如低优先级任务正在占用资源，而它又在等后面的任务）。

两种关系合成一张“需要图”。优先级沿需要图**反向**传播：如果 X 需要 Y，
则 Y 至少继承 X 的优先级；继承会沿链路继续传递。任何一个等待者撤回等待、
完成或取消后，被继承的优先级都会在下一次结算时立刻收回。
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Iterable

PENDING = "pending"
BLOCKED = "blocked"
RUNNING = "running"
DONE = "done"
CANCELLED = "cancelled"

ACTIVE_STATES = (PENDING, BLOCKED, RUNNING)
TERMINAL_STATES = (DONE, CANCELLED)


class SchedulerError(Exception):
    """所有调度器错误的基类。"""


class UnknownTaskError(SchedulerError):
    pass


class DuplicateTaskError(SchedulerError):
    pass


class StateError(SchedulerError):
    pass


class DependencyError(SchedulerError):
    pass


class AlreadyWaitingError(SchedulerError):
    pass


class CycleError(SchedulerError):
    """加入一条需要边会形成循环等待；图保持不变。"""

    def __init__(self, path: Iterable[str]):
        self.path = tuple(path)
        super().__init__("检测到循环等待：" + " → ".join(self.path))


@dataclass
class Event:
    seq: int
    kind: str
    task: str | None
    message: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Task:
    id: str
    priority: int
    deps: tuple[str, ...]
    seq: int
    state: str
    wait_target: str | None = None
    effective: int = 0
    inherited: int | None = None
    sources: frozenset[str] = frozenset()
    wait_rounds: int = 0

    @property
    def active(self) -> bool:
        return self.state in ACTIVE_STATES


class Scheduler:
    """确定性的单资源调度器。

    ``aging_step`` > 0 时，每次 :meth:`next_task` 会给所有就绪但没被选中的
    任务累积一个“等待轮次”，调度键变为 ``生效优先级 + 等待轮次 * aging_step``。
    这能保证普通任务不会在高优先级任务持续积压时被无限期压住。
    默认 0 表示关闭老化，只看生效优先级（同优先级按加入顺序 FIFO）。
    """

    def __init__(self, *, aging_step: int = 0):
        if aging_step < 0:
            raise ValueError("aging_step 不能为负数")
        self.aging_step = aging_step
        self._tasks: dict[str, Task] = {}
        self._seq = 0
        self._events: list[Event] = []
        self._event_seq = 0

    # ------------------------------------------------------------------ 查询
    @property
    def events(self) -> list[Event]:
        return list(self._events)

    def events_since(self, seq: int) -> list[Event]:
        return [e for e in self._events if e.seq > seq]

    def task(self, task_id: str) -> Task:
        return self._task(task_id)

    def tasks(self) -> list[Task]:
        return sorted(self._tasks.values(), key=lambda t: t.seq)

    def ready(self) -> list[str]:
        """就绪任务，按调度优先级从高到低、加入顺序从早到晚。"""
        return [t.id for t in self._ready_tasks()]

    def effective_priority(self, task_id: str) -> int:
        return self._task(task_id).effective

    def inherited_from(self, task_id: str) -> frozenset[str]:
        """当前把优先级传上来的任务集合（可能为空）。"""
        return self._task(task_id).sources

    def dependencies(self) -> dict[str, tuple[str, ...]]:
        return {t.id: t.deps for t in self._tasks.values()}

    def waits(self) -> dict[str, str]:
        return {
            t.id: t.wait_target
            for t in self._tasks.values()
            if t.wait_target is not None and t.active
        }

    # ------------------------------------------------------------------ 变更
    def add(self, task_id: str, priority: int = 0, deps: Iterable[str] = ()) -> Task:
        if task_id in self._tasks:
            raise DuplicateTaskError(f"任务已存在：{task_id}")
        deps = tuple(deps)
        if task_id in deps:
            raise CycleError((task_id, task_id))
        for dep in deps:
            if dep not in self._tasks:
                raise UnknownTaskError(f"依赖的任务不存在：{dep}")
            if self._tasks[dep].state == CANCELLED:
                raise DependencyError(f"依赖的任务已被取消：{dep}")

        ready = all(self._tasks[d].state == DONE for d in deps)
        self._seq += 1
        task = Task(
            id=task_id,
            priority=priority,
            deps=deps,
            seq=self._seq,
            state=PENDING if ready else BLOCKED,
            effective=priority,
        )
        self._tasks[task_id] = task
        self._emit(
            "add",
            task_id,
            f"加入任务 {task_id}(基础优先级 {priority})"
            + (f"，依赖 {', '.join(deps)}" if deps else ""),
            priority=priority,
            deps=deps,
        )
        self._settle()
        return task

    def wait_on(self, waiter_id: str, target_id: str) -> None:
        """声明 ``waiter`` 正在等待 ``target``（target 完成后 waiter 才能继续）。

        允许等待正在排队或正在运行的任务；若加入该边会形成循环等待则拒绝，
        调度器状态保持不变。
        """
        waiter = self._require_active(waiter_id)
        target = self._require_active(target_id)
        if waiter.wait_target is not None:
            raise AlreadyWaitingError(
                f"{waiter_id} 已在等待 {waiter.wait_target}，需先 cancel_wait"
            )
        if waiter_id == target_id:
            raise CycleError((waiter_id, waiter_id))

        path = self._path_to(target_id, waiter_id)
        if path is not None:
            cycle = (waiter_id,) + tuple(path)
            self._emit(
                "cycle",
                waiter_id,
                f"拒绝 {waiter_id} → {target_id}：会形成循环等待 "
                + " → ".join(cycle),
                path=cycle,
            )
            raise CycleError(cycle)

        waiter.wait_target = target_id
        # 已经运行的任务会继续占用资源，只在“等”其它任务；排队中的任务
        # 则退回 blocked，直到 wait 目标完成。
        if waiter.state == PENDING:
            waiter.state = BLOCKED
        waiter.wait_rounds = 0
        self._emit(
            "wait",
            waiter_id,
            f"{waiter_id} 等待 {target_id} 完成",
            target=target_id,
        )
        self._settle()

    def cancel_wait(self, waiter_id: str) -> None:
        """撤回一条等待关系，任务本身保留。继承出去的优先级会被立即收回。"""
        waiter = self._require_active(waiter_id)
        if waiter.wait_target is None:
            raise StateError(f"{waiter_id} 没有等待任何任务")
        target = waiter.wait_target
        waiter.wait_target = None
        self._emit(
            "unwait",
            waiter_id,
            f"{waiter_id} 撤回对 {target} 的等待",
            target=target,
        )
        self._settle()

    def run(self, task_id: str) -> Task:
        task = self._task(task_id)
        if task.state != PENDING:
            raise StateError(
                f"只有就绪(pending)任务可以运行，{task_id} 当前为 {task.state}"
            )
        task.state = RUNNING
        task.wait_rounds = 0
        self._emit("run", task_id, f"{task_id} 开始运行")
        return task

    def complete(self, task_id: str) -> None:
        """任务完成：释放等待它的任务，并触发优先级收回。"""
        task = self._task(task_id)
        if task.state != RUNNING:
            raise StateError(
                f"只有运行中(running)任务可以完成，{task_id} 当前为 {task.state}"
            )
        if task.wait_target is not None:
            self._emit(
                "unwait",
                task_id,
                f"{task_id} 完成时放弃等待 {task.wait_target}",
                target=task.wait_target,
            )
            task.wait_target = None
        task.state = DONE
        task.wait_rounds = 0
        for waiter in self._tasks.values():
            if waiter.wait_target == task_id:
                waiter.wait_target = None
                self._emit(
                    "released",
                    waiter.id,
                    f"{waiter.id} 所需的 {task_id} 已完成，解除等待",
                    target=task_id,
                )
        self._emit("complete", task_id, f"{task_id} 完成")
        self._settle()

    def cancel(self, task_id: str, *, cascade: bool = True) -> list[str]:
        """撤回任务，返回实际被取消的任务 id（第一个是 ``task_id``）。

        两类关系区别对待：

        * 静态依赖是硬约束：依赖 ``task_id`` 的任务再也无法运行，默认随
          ``task_id`` 级联取消；``cascade=False`` 时改为抛
          :class:`DependencyError`，且不做任何修改。
        * 动态等待不是硬约束：等待 ``task_id`` 的任务只是被解锁（解除等待、
          继续排队），不会被拖着一并取消。这样一条普通任务中途退出时，
          等它的紧急任务不会跟着失败，继承给下游的优先级也会立即收回。
        """
        task = self._require_active(task_id)
        hard = self._hard_dependents(task_id)
        if hard and not cascade:
            raise DependencyError(
                f"{task_id} 仍被以下任务依赖，不能单独取消：{', '.join(hard)}"
            )

        victims = [task_id] + hard
        victim_set = set(victims)

        for other in self._tasks.values():
            if other.id in victim_set or not other.active:
                continue
            if other.wait_target in victim_set:
                target = other.wait_target
                other.wait_target = None
                self._emit(
                    "released",
                    other.id,
                    f"{other.id} 等待的 {target} 被撤回，解除等待",
                    target=target,
                )

        for victim_id in victims:
            victim = self._tasks[victim_id]
            if victim.wait_target is not None:
                self._emit(
                    "unwait",
                    victim_id,
                    f"{victim_id} 随取消放弃等待 {victim.wait_target}",
                    target=victim.wait_target,
                )
                victim.wait_target = None
            victim.state = CANCELLED
            victim.wait_rounds = 0
            reason = "主动撤回" if victim_id == task_id else f"随 {task_id} 级联取消"
            self._emit("cancel", victim_id, f"{victim_id} 取消（{reason}）")
        self._settle()
        return victims

    # ------------------------------------------------------------------ 调度
    def next_task(self) -> str | None:
        """返回下一个应运行的任务（不自动运行）。没有就绪任务时返回 None。

        启用老化时，未被选中的就绪任务累积等待轮次；被选中的任务清零。
        """
        ready = self._ready_tasks()
        if not ready:
            return None
        if self.aging_step:
            ready.sort(key=self._scheduling_key)
            chosen = ready[0]
            for task in ready[1:]:
                task.wait_rounds += 1
            chosen.wait_rounds = 0
        else:
            chosen = min(ready, key=self._scheduling_key)
        self._emit(
            "pick",
            chosen.id,
            f"调度选中 {chosen.id}(生效优先级 {chosen.effective})",
            effective=chosen.effective,
        )
        return chosen.id

    def _scheduling_key(self, task: Task) -> tuple[int, int]:
        return (-(task.effective + task.wait_rounds * self.aging_step), task.seq)

    def _ready_tasks(self) -> list[Task]:
        return [t for t in self._tasks.values() if t.state == PENDING]

    # ------------------------------------------------------------------ 内部
    def _task(self, task_id: str) -> Task:
        try:
            return self._tasks[task_id]
        except KeyError:
            raise UnknownTaskError(f"未知任务：{task_id}") from None

    def _require_active(self, task_id: str) -> Task:
        task = self._task(task_id)
        if not task.active:
            raise StateError(f"任务 {task_id} 已结束（{task.state}）")
        return task

    def _emit(self, kind: str, task: str | None, message: str, **data: Any) -> None:
        self._event_seq += 1
        self._events.append(
            Event(self._event_seq, kind, task, message, dict(data))
        )

    def _blockers(self, task: Task) -> bool:
        if task.wait_target is not None:
            target = self._tasks.get(task.wait_target)
            if target is not None and target.active:
                return True
        return any(self._tasks[d].state != DONE for d in task.deps)

    def _needs(self, task_id: str) -> set[str]:
        """任务当前真正阻塞它的对象（已完成的依赖不再算）。"""
        task = self._tasks[task_id]
        needs = {
            dep for dep in task.deps if self._tasks[dep].state != DONE
        }
        if task.wait_target is not None and self._tasks[task.wait_target].active:
            needs.add(task.wait_target)
        return needs

    def _needed_by(self) -> dict[str, set[str]]:
        """需要图的反向边：谁直接需要我（依赖者 + 等待者）。"""
        reverse: dict[str, set[str]] = defaultdict(set)
        for task in self._tasks.values():
            if not task.active:
                continue
            for dep in task.deps:
                if self._tasks[dep].active:
                    reverse[dep].add(task.id)
            if task.wait_target is not None and self._tasks[task.wait_target].active:
                reverse[task.wait_target].add(task.id)
        return reverse

    def _path_to(self, start: str, goal: str) -> list[str] | None:
        """在需要图中查找 start→…→goal 的路径（迭代 DFS，确定性顺序）。"""
        stack: list[tuple[str, list[str]]] = [(start, [start])]
        seen: set[str] = set()
        while stack:
            node, path = stack.pop()
            if node == goal:
                return path
            if node in seen:
                continue
            seen.add(node)
            for nxt in sorted(self._needs(node), reverse=True):
                if nxt not in seen:
                    stack.append((nxt, path + [nxt]))
        return None

    def _dependents_closure(self, task_id: str) -> list[str]:
        """只沿静态依赖反向传播的依赖者闭包（动态等待不算）。"""
        reverse: dict[str, set[str]] = defaultdict(set)
        for task in self._tasks.values():
            if not task.active:
                continue
            for dep in task.deps:
                if self._tasks[dep].active:
                    reverse[dep].add(task.id)
        order: list[str] = []
        seen = {task_id}
        queue: deque[str] = deque([task_id])
        while queue:
            node = queue.popleft()
            for dependent in sorted(reverse.get(node, ())):
                if dependent not in seen:
                    seen.add(dependent)
                    order.append(dependent)
                    queue.append(dependent)
        return order

    def _hard_dependents(self, task_id: str) -> list[str]:
        """依赖 ``task_id``（直接或间接）因而会被取消连带失效的任务。"""
        return self._dependents_closure(task_id)

    def _ancestors(
        self, task_id: str, needed_by: dict[str, set[str]]
    ) -> set[str]:
        """任务的所有上游（传递闭包，只保留活跃任务）。"""
        seen: set[str] = set()
        stack = list(needed_by.get(task_id, ()))
        while stack:
            node_id = stack.pop()
            if node_id in seen:
                continue
            seen.add(node_id)
            stack.extend(needed_by.get(node_id, ()))
        return {node for node in seen if self._tasks[node].active}

    def _priority_sources(
        self,
        task: Task,
        ancestors: dict[str, set[str]],
    ) -> tuple[int | None, frozenset[str]]:
        """返回继承的最高基础优先级及其传递来源。

        来源只列“继承链的根”：自身没有更高优先级上游的任务，并且只保留达到
        最高优先级的那些根。这样两条等待链在同一个任务上合并时，各条链的
        根都会出现在 ``继承自`` 里；撤回其中一条链后，只剩另一条链的根。
        """
        upstream = ancestors[task.id]
        if not upstream:
            return None, frozenset()

        def is_root(node_id: str) -> bool:
            node_priority = self._tasks[node_id].priority
            return all(
                self._tasks[other].priority <= node_priority
                for other in ancestors[node_id]
            )

        roots = {
            node_id
            for node_id in upstream
            if self._tasks[node_id].priority > task.priority and is_root(node_id)
        }
        if not roots:
            return None, frozenset()
        best = max(self._tasks[node_id].priority for node_id in roots)
        return best, frozenset(
            node_id
            for node_id in roots
            if self._tasks[node_id].priority == best
        )

    def _settle(self) -> None:
        """重新计算就绪状态与所有任务的生效优先级，并记录变化。"""
        needed_by = self._needed_by()
        ancestors = {
            task.id: self._ancestors(task.id, needed_by) for task in self._tasks.values()
        }

        for task in self._tasks.values():
            if task.state not in (PENDING, BLOCKED):
                continue
            desired = BLOCKED if self._blockers(task) else PENDING
            if desired != task.state:
                self._emit(
                    "state",
                    task.id,
                    f"{task.id} {task.state} → {desired}",
                    old=task.state,
                    new=desired,
                )
                task.state = desired

        for task in self._tasks.values():
            if task.state in TERMINAL_STATES:
                task.effective = task.priority
                task.inherited = None
                task.sources = frozenset()
                continue
            inherited, sources = self._priority_sources(task, ancestors)
            effective = task.priority if inherited is None else max(task.priority, inherited)
            if (
                effective != task.effective
                or sources != task.sources
                or inherited != task.inherited
            ):
                old = task.effective
                task.effective = effective
                task.inherited = inherited
                task.sources = sources
                origin = (
                    f"继承自 {', '.join(sorted(sources))}"
                    if sources
                    else "收回继承，恢复基础优先级"
                )
                self._emit(
                    "priority",
                    task.id,
                    f"{task.id} 生效优先级 {old} → {effective}（{origin}）",
                    old=old,
                    new=effective,
                    sources=sorted(sources),
                )
