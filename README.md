# arcloom-async

用 `await run_async(profile, task, control=RunControl(timeout=5))` 把同步执行放在线程池。用 `await run_many(profile, tasks, concurrency=3)` 限制同时执行的独立任务数量，按输入顺序返回。每次运行有独立状态、ID 和预算。共享的模型、执行器及插件必须支持并发，含副作用的任务由业务保证可并行。

```python
async with stream(profile, task, timeout=10, deltas=True) as (control, records):
    async for kind, value in records:
        if kind == "event":
            print(value.kind)
        if kind == "result":
            print(value.status)
```

`control.cancel()` 请求停止。退出上下文也会等待清理。同步调用在边界协作取消，阻塞的 I/O 还需配置其自身超时。事件队列在内存中，消费者需及时读取。delta 是可选的模型原始增量，可能包含未校验的动作，禁止将其当作执行指令。默认只传 Trace 事件和最终结果。安装 `../arcloom` 与本包后运行 `python -m unittest discover -s tests -v`。
