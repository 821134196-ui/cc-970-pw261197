# 本地作业调度实验：任务依赖、等待关系与优先级继承

一个纯标准库的小型调度器，用来演示：

* 任务之间的静态依赖（`deps`）与动态等待（`wait_on`）；
* 优先级沿“需要图”反向**传递继承**，解锁/撤回后立即**收回**；
* 循环等待检测、等待链合并、被继承优先级的任务中途退出；
* 老化（aging）保证普通任务不会被持续到来的紧急任务长期压住。

## 运行

```bash
python3 -m jobsched.cli all     # 依次运行全部场景
python3 -m jobsched.cli chain   # 传递继承
python3 -m jobsched.cli cycle   # 循环等待
python3 -m jobsched.cli merge   # 两条等待链合并
python3 -m jobsched.cli cancel  # 任务中途退出
python3 -m jobsched.cli aging   # 老化防止饥饿
python3 -m unittest discover -s tests -v
```

每个场景都按“操作 → 事件 → 状态表”逐步打印，可以先读代码中的
`Scheduler` 方法，再对照输出理解每一步的状态迁移。

## 模型

一条任务有基础优先级 `priority`；实际参与调度的是**生效优先级**
`effective`，读取时可以直接用 `sched.effective_priority(id)`。

两条关系都进入同一张“需要图”：

| 关系 | 含义 | 何时解除 |
| --- | --- | --- |
| `deps` | 任务开始前依赖必须完成 | 依赖完成 |
| `wait_on` | 已占资源/排队中的任务要等另一个任务完成 | 目标完成、撤回等待或目标被取消 |

优先级沿需要图**反向**传播：若 X 需要 Y，则 Y 至少继承 X 的优先级，
并且继续向上游传递。因此场景

```
urgent(10) ──等待──> low(1) ──等待──> later(0)
```

中 `low` 与 `later` 的生效优先级都会变成 10，直到 `urgent` 的等待解除。

### 关键行为

* **传递继承**：任意深度，沿等待链一路传到底。
* **及时收回**：`complete` / `cancel_wait` / `cancel` 之后，调度器会重新结算；
  生效优先级立即回落到“当前仍需要的最大基础优先级”。
* **链合并**：多条链汇聚到同一任务时取最大值；`inherited_from()` 只报告
  真正决定当前生效优先级的链根（同优先级时会有多个）。
  撤回其中一条链后，只剩另一条链的根，优先级随之回落而不是归零。
* **循环等待**：`wait_on` 在加入边前先做可达性检查，会形成环时抛
  `CycleError`，携带完整环路，且状态完全不变。
* **中途退出**：
  * 取消一个任务时，**等待**它的任务会被解锁（解除等待、继续排队），不会被
    连带取消；
  * **依赖**它的任务失去运行前提，默认随它一起级联取消（`cascade=False`
    则改为抛 `DependencyError`）。
  * 被继承出去的优先级在取消后立即收回。
* **老化**：`Scheduler(aging_step=k)` 开启后，每轮未被选中的就绪任务累加
  `k` 的调度加权。默认 `0` 关闭，此时只看生效优先级 + FIFO。关闭老化的
  对照实验中，普通任务会被持续到来的紧急任务无限期压住；开启后最多等待
  若干轮就会被选中。

## 主要 API

```python
from jobsched import Scheduler

sched = Scheduler(aging_step=0)
sched.add("urgent", priority=10)
sched.add("low", priority=1)
sched.add("later", priority=0)
sched.run("low")                 # low 占住资源
sched.wait_on("low", "later")    # low 在等 later
sched.wait_on("urgent", "low")   # urgent 在等 low；优先级传递到 later

sched.effective_priority("later")   # -> 10
sched.inherited_from("later")       # -> frozenset({'urgent'})
sched.next_task()                   # -> 'later'

sched.run("later"); sched.complete("later")
sched.effective_priority("later")   # -> 0，结束的任务立刻收回继承
sched.cancel_wait("urgent")         # 撤回等待，low 的生效优先级立即回落到 1
```

所有状态变化都会记录为 `Event`，可用 `sched.events` / `sched.events_since(seq)`
回放，场景脚本就是靠它们逐步打印的。

## 文件

* `jobsched/engine.py`  — 调度器核心（状态、需要图、继承结算、事件）。
* `jobsched/cli.py`     — 逐步演示场景。
* `jobsched/display.py` — 状态表与事件格式化。
* `tests/test_scheduler.py` — 35 个 unittest 用例，覆盖上述行为。
