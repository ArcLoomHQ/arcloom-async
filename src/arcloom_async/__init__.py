"""Async bridges for synchronous ArcLoom components."""

import asyncio
from contextlib import asynccontextmanager
from functools import partial

from arcloom import RunControl


async def run_async(profile, task, *, trace=None, control=None, **options):
    """Run in a worker thread. The optional trace callable runs in that thread."""
    signal = control or RunControl()
    call = partial(profile.build(trace).run, task, control=signal, **options)
    job = asyncio.get_running_loop().run_in_executor(None, call)
    try:
        return await asyncio.shield(job)
    except asyncio.CancelledError:
        signal.cancel()
        await asyncio.shield(job)
        raise


async def run_many(profile, tasks, *, concurrency=4, timeout=None):
    """Bound concurrent runs. Return results in the same order as the supplied tasks."""
    if type(concurrency) is not int or concurrency < 1:
        raise ValueError("Expected a positive concurrency limit")
    slots = asyncio.Semaphore(concurrency)

    async def execute(task):
        async with slots:
            return await run_async(profile, task, control=RunControl(timeout))

    jobs = [asyncio.create_task(execute(task)) for task in tasks]
    try:
        return await asyncio.gather(*jobs)
    finally:
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)


@asynccontextmanager
async def stream(profile, task, *, timeout=None, deltas=False, trace=None):
    """Yield a single-consumer stream of (kind, value) pairs and its cancellation control."""
    loop = asyncio.get_running_loop()
    queue = asyncio.Queue()

    def send(kind, value):
        loop.call_soon_threadsafe(queue.put_nowait, (kind, value))

    def observe(event):
        if trace is not None:
            trace(event)
        send("event", event)

    signal = RunControl(timeout, on_delta=(lambda text: send("delta", text)) if deltas else None)
    job = asyncio.create_task(run_async(profile, task, trace=observe, control=signal))
    job.add_done_callback(lambda completed: queue.put_nowait(("end", completed)))

    async def consume():
        while True:
            kind, value = await queue.get()
            if kind == "end":
                yield "result", value.result()
                return
            yield kind, value

    try:
        yield signal, consume()
    finally:
        if not job.done():
            signal.cancel()
        await asyncio.shield(job)
