# arcloom-async

将同步宿主接到 asyncio 应用，支持异步运行、事件流和有并发上限的任务批次。

**Python 3.9+** · [版本 0.1.6](pyproject.toml) · [源码](src/) · [ArcLoom 内核](https://github.com/ArcLoomHQ/arcloom) · [Apache-2.0](LICENSE)

## 安装

在 [ArcLoomHQ](https://github.com/ArcLoomHQ) 下检出以下依赖仓库，与本仓库放在同一级目录。安装命令包含下方示例和测试所需的本地组件。

[arcloom](https://github.com/ArcLoomHQ/arcloom)

激活虚拟环境，在本仓库根目录执行。

```shell
python -m pip install ../arcloom .
```

## 快速开始

在事件循环内并发运行两个确定性的 Python 策略。将以下代码保存到临时目录下的 `demo.py`，用当前环境执行 `python demo.py`。

```python
import asyncio
from arcloom import Profile
from arcloom.contracts import Reply, Task
from arcloom_async import run_many

class Echo:
    name = "echo"
    def step(self, session, stage):
        return Reply(session.task.request)

profile = Profile("demo", strategy=Echo())
results = asyncio.run(run_many(profile, [Task("a", "one"), Task("b", "two")], concurrency=2))
print([row.answer for row in results])
```

预期输出

```text
['one', 'two']
```

## 使用说明

`stream(..., frames=True, numbered=True)` 会额外提供 frame，包含 run_id、step、model 和 text。故障切换后用运行编号和步骤号区分片段，不能把两个尝试接成同一段指令。

对已有 JSONL 文件使用 `async for number, row in replay(path, after=cursor)`。只读取指定序号之后的完整记录，遇到重复、跳号或混入其他运行时拒绝，末尾半行留待下一次读取。文件游标独立于直播片段序号。

### 慢消费者

`stream(..., capacity=64, numbered=True)` 逐条返回序号、类型和值。队列满时生产者等待消费者，提前退出会唤醒等待者。序号是本次订阅内的位置，重新执行含写入的任务不能作为断线重放。`map_bounded(operation, inputs, concurrency=4, partial_results=True)` 按需拉取输入，可接原生协程。完成后的结果列表仍需与输入数量相称的内存。

用 `await run_async(profile, task, control=RunControl(timeout=5))` 把同步执行放在线程池。用 `await run_many(profile, tasks, concurrency=3)` 限制同时执行的独立任务数量，按输入顺序返回。每次运行有独立状态、ID 和预算。共享的模型、执行器及插件必须支持并发，含副作用的任务由业务保证可并行。

在上面的脚本末尾追加以下代码，观察普通策略的事件流。

```python
from arcloom_async import stream

async def observe():
    async with stream(profile, Task("one", "test"), timeout=10) as (_, records):
        async for kind, value in records:
            print(kind, value.kind if kind == "event" else value.status)

asyncio.run(observe())
```

`control.cancel()` 请求停止。退出上下文也会等待清理。同步调用在边界协作取消，阻塞的 I/O 还需配置其自身超时。事件队列在内存中，消费者需及时读取。delta 是可选的模型原始增量，可能包含未校验的动作，禁止将其当作执行指令。默认只传 Trace 事件和最终结果。

### 分租户排队

同一事件循环创建一个 `FairQueue(concurrency=4, per_tenant=2, backlog=32)`。在 `async with queue.slot(tenant, timeout=1, interactive=True):` 内调用 `await run_async(...)` 或原生协程。身份由调用方认证。租户轮转，每个租户的等待数另有上限。交互任务可在本租户内优先，连续三次后让一个批量任务先走。队列超时报 `QueueTimeout("queue_timeout")`，单次执行期限仍由 `RunControl` 管理。等待取消会移除票据，执行取消等实际退出才归还并发名额。此队列在内存中调度，持久任务由工作进程另行接管。

需要追踪排队时长时，使用 `async with queue.slot(tenant) as wait_ms:`。在该作用域内向内核 0.1.12 或更高版本传 `RunControl(queue_ms=wait_ms)`。按事件循环实际计时，已超时的等待不会启动任务。

## 测试与验证

在仓库根目录运行[测试用例](tests/)。

```shell
python -m unittest discover -s tests -v
```

上面的快速示例和回归测试不需要远程模型凭据。提交问题时请附上 Python 版本、最小输入和预期结果，并删去本地凭据与用户数据。

## 许可证

本项目采用 [Apache License 2.0](LICENSE)，SPDX 标识为 `Apache-2.0`。
