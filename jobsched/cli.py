"""逐步展示调度状态的实验脚本。

用法::

    python3 -m jobsched.cli chain        # 两层传递的优先级继承
    python3 -m jobsched.cli cycle        # 循环等待被拒绝
    python3 -m jobsched.cli merge        # 两条等待链合并
    python3 -m jobsched.cli cancel       # 任务中途退出并撤回继承
    python3 -m jobsched.cli aging        # 普通任务依靠老化避免长期饥饿
    python3 -m jobsched.cli all          # 依次运行全部场景
"""

from __future__ import annotations

import sys
from typing import Callable

from .display import format_event, snapshot
from .engine import CycleError, Scheduler


class Stage:
    """按事件序号推进的展示器：每一步只打印自上次以来的新事件。"""

    def __init__(self, sched: Scheduler):
        self.sched = sched
        self.cursor = 0

    def show(self, title: str, note: str | None = None) -> None:
        print(f"\n== {title} ==")
        if note:
            print(f"   ({note})")
        for event in self.sched.events_since(self.cursor):
            print(format_event(event))
        self.cursor = self.sched.events[-1].seq if self.sched.events else 0
        print(snapshot(self.sched))


def scenario_chain() -> Scheduler:
    sched = Scheduler()
    stage = Stage(sched)
    sched.add("urgent", 10)
    sched.add("low", 1)
    sched.add("later", 0)
    sched.run("low")
    stage.show("low 先占住资源")

    sched.wait_on("low", "later")
    stage.show("low → later：later 继承 low 的优先级")

    sched.wait_on("urgent", "low")
    stage.show("urgent → low → later：优先级沿等待链传递到 later")

    print("\nnext_task ->", sched.next_task())

    sched.run("later")
    sched.complete("later")
    stage.show("later 完成后 low 解除等待，继承的优先级被收回")

    sched.complete("low")
    stage.show("low 完成，urgent 解除等待")
    return sched


def scenario_cycle() -> Scheduler:
    sched = Scheduler()
    stage = Stage(sched)
    sched.add("a", 1)
    sched.add("b", 1)
    sched.run("a")
    sched.run("b")
    sched.wait_on("a", "b")
    before = sched.waits()
    try:
        sched.wait_on("b", "a")
    except CycleError as exc:
        print(f"\n== b 等待 a 被拒绝 ==\n   {exc}")
    stage.show("拒绝后等待边保持不变", f"waits={sched.waits()}，拒绝前={before}")
    return sched


def scenario_merge() -> Scheduler:
    sched = Scheduler()
    stage = Stage(sched)
    sched.add("urgent_a", 10)
    sched.add("urgent_b", 7)
    sched.add("low", 1)
    sched.add("shared", 0)
    sched.run("low")
    sched.wait_on("low", "shared")
    sched.wait_on("urgent_a", "low")
    stage.show("第一条链：urgent_a → low → shared")

    sched.wait_on("urgent_b", "shared")
    stage.show(
        "两条链在 shared 合并，生效优先级取最大值",
        f"shared 继承自 {sorted(sched.inherited_from('shared'))}",
    )

    sched.cancel_wait("urgent_a")
    stage.show(
        "urgent_a 撤回等待，shared 仍由 urgent_b 支撑，优先级不回落",
        f"shared 继承自 {sorted(sched.inherited_from('shared'))}",
    )

    sched.cancel("urgent_b")
    stage.show(
        "urgent_b 退出，继承全部收回",
        f"shared 生效优先级 {sched.effective_priority('shared')}",
    )
    return sched


def scenario_cancel() -> Scheduler:
    sched = Scheduler()
    stage = Stage(sched)
    sched.add("urgent", 10)
    sched.add("low", 1)
    sched.add("later", 0)
    sched.add("bystander", 5)
    sched.add("audit", 0, deps=("later",))
    sched.run("low")
    sched.wait_on("low", "later")
    sched.wait_on("urgent", "low")
    stage.show("继承已沿 urgent → low → later 传到底")

    try:
        sched.wait_on("later", "low")
    except CycleError as exc:
        print(f"\n== later 等待 low 被拒绝 ==\n   {exc}")
    stage.show("链中反向加边被拒绝，等待关系不变")

    cancelled = sched.cancel("urgent")
    stage.show(
        f"被继承优先级的 urgent 中途退出：只撤回 {cancelled}",
        f"later 继承自 {sorted(sched.inherited_from('later'))}，"
        f"urgent 原先的等待者被解锁而不是连带取消",
    )

    cancelled = sched.cancel("later")
    stage.show(
        f"later 退出并级联取消依赖它的 {cancelled}",
        f"low 等待解除，继承收回：low={sched.effective_priority('low')}",
    )
    print("\nnext_task ->", sched.next_task())
    return sched


def scenario_aging() -> Scheduler:
    rounds = 20

    def pick_sequence(aging_step: int) -> list[str | None]:
        """每轮来一条新的紧急任务，选中者立刻完成，看普通任务能否被选中。"""
        sched = Scheduler(aging_step=aging_step)
        sched.add("normal", 1)
        picks = []
        for i in range(rounds):
            sched.add(f"urgent{i}", 10)
            chosen = sched.next_task()
            picks.append(chosen)
            if chosen is not None and chosen != "normal":
                sched.run(chosen)
                sched.complete(chosen)
        return picks

    starving = pick_sequence(0)
    fair = pick_sequence(1)

    sched = Scheduler(aging_step=1)
    sched.add("normal", 1)
    sched.add("urgent", 10)
    for event in sched.events[-2:]:
        print(format_event(event))
    print("\n== 老化关闭：紧急任务持续到来，普通任务永远不被选中 ==")
    print("  调度序列：", starving)
    print("\n== 老化开启(每轮 +1)：等待足够久后普通任务被选中 ==")
    print("  调度序列：", fair)
    print("  普通任务首次被选中的轮次：", fair.index("normal") + 1)
    return sched


SCENARIOS: dict[str, Callable[[], Scheduler]] = {
    "chain": scenario_chain,
    "cycle": scenario_cycle,
    "merge": scenario_merge,
    "cancel": scenario_cancel,
    "aging": scenario_aging,
}


def main(argv: list[str]) -> int:
    name = argv[1] if len(argv) > 1 else "all"
    if name == "all":
        for scenario in SCENARIOS.values():
            scenario()
        return 0
    if name not in SCENARIOS:
        print(__doc__)
        print("可用场景：", ", ".join(SCENARIOS), "或 all")
        return 2
    SCENARIOS[name]()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
