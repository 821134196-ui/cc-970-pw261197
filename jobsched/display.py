"""实验用的表格化输出。"""

from __future__ import annotations

import unicodedata

from .engine import Event, Scheduler, Task

_STATE_LABEL = {
    "pending": "就绪",
    "blocked": "阻塞",
    "running": "运行",
    "done": "完成",
    "cancelled": "撤回",
}


def _waiting(task: Task, by_id: dict[str, Task]) -> str:
    """阻塞列：显式 wait 目标，或在等未完成的依赖（无额外标记）。"""
    if task.wait_target is not None:
        return task.wait_target
    blockers = [d for d in task.deps if by_id[d].state != "done"]
    return ",".join(blockers)


def snapshot(sched: Scheduler) -> str:
    tasks = sched.tasks()
    by_id = {t.id: t for t in tasks}
    headers = ["任务", "状态", "基础", "生效", "继承自", "依赖", "阻塞于"]
    rows = [
        [
            t.id,
            _STATE_LABEL.get(t.state, t.state),
            str(t.priority),
            str(t.effective),
            ",".join(sorted(t.sources)) or "-",
            ",".join(t.deps) or "-",
            _waiting(t, by_id) or "-",
        ]
        for t in tasks
    ]
    widths = [
        max([_display_width(h)] + [_display_width(r[i]) for r in rows])
        for i, h in enumerate(headers)
    ]
    lines = [_row(headers, widths), _row(["-" * w for w in widths], widths)]
    lines += [_row(r, widths) for r in rows]
    return "\n".join(lines)


def format_event(event: Event) -> str:
    return f"  [{event.seq:>3}] {event.kind:<8} {event.message}"


def _display_width(text: str) -> int:
    return sum(
        2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text
    )


def _pad(text: str, width: int) -> str:
    return text + " " * (width - _display_width(text))


def _row(cells: list[str], widths: list[int]) -> str:
    return "  ".join(_pad(c, w) for c, w in zip(cells, widths))
