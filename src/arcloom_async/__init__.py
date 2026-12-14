"""Async bridges for synchronous ArcLoom components."""

import asyncio
from collections import Counter, deque
import math
from contextlib import asynccontextmanager
from functools import partial
from concurrent.futures import TimeoutError as Pending
from threading import Event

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
    return await map_bounded(lambda task: run_async(profile, task, control=RunControl(timeout)), tasks, concurrency)


async def map_bounded(operation, items, concurrency=4, *, partial_results=False):
    """Pull work only as slots become available. Return exceptions only on explicit opt-in."""
    if type(concurrency) is not int or concurrency < 1:
        raise ValueError("Expected positive concurrency")
    source = enumerate(items)
    results = []

    async def consume():
        for position, item in source:
            results.append(None)
            try:
                results[position] = await operation(item)
            except Exception as error:
                if not partial_results:
                    raise
                results[position] = error
            await asyncio.sleep(0)

    jobs = [asyncio.create_task(consume()) for _ in range(concurrency)]
    try:
        await asyncio.gather(*jobs)
        return results
    finally:
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)


@asynccontextmanager
async def stream(profile, task, *, timeout=None, deltas=False, trace=None, capacity=64, numbered=False, frames=False):
    """Yield a single-consumer stream of (kind, value) pairs and its cancellation control."""
    loop = asyncio.get_running_loop()
    if type(capacity) is not int or capacity < 1:
        raise ValueError("Invalid stream bounds")
    queue = asyncio.Queue(maxsize=capacity)
    closing = Event()

    def send(kind, value):
        if closing.is_set():
            return
        future = asyncio.run_coroutine_threadsafe(queue.put((kind, value)), loop)
        while not closing.is_set():
            try:
                future.result(0.05)
                return
            except Pending:
                continue
        future.cancel()

    def observe(event):
        if trace is not None:
            trace(event)
        send("event", event)

    signal = RunControl(timeout, on_delta=(lambda text: send("delta", text)) if deltas else None,
                        on_frame=(lambda frame: send("frame", frame)) if frames else None)
    job = asyncio.create_task(run_async(profile, task, trace=observe, control=signal))
    async def end():
        await asyncio.wait([job])
        await queue.put(("end", job))

    sentinel = asyncio.create_task(end())

    async def consume():
        position = 0
        while True:
            kind, value = await queue.get()
            position += 1
            if kind == "end":
                record = ("result", value.result())
                yield (position, *record) if numbered else record
                return
            yield (position, kind, value) if numbered else (kind, value)

    try:
        yield signal, consume()
    finally:
        closing.set()
        sentinel.cancel()
        await asyncio.gather(sentinel, return_exceptions=True)
        if not job.done():
            signal.cancel()
        await asyncio.shield(job)


async def replay(path, *, after=0):
    """Read committed events from a single run after a cursor, without resubmitting the task."""
    import json
    from pathlib import Path

    if type(after) is not int or after < 0:
        raise ValueError("Invalid cursor")
    last, run_id = 0, None
    with Path(path).open(encoding="utf-8-sig") as stream:
        for line in stream:
            if not line.endswith("\n"):
                return
            row = json.loads(line)
            if (run_id is not None and row["run_id"] != run_id) or row["sequence"] != last + 1:
                raise ValueError("Missing, duplicate or unrelated event")
            run_id, last = row["run_id"], row["sequence"]
            if last > after:
                yield last, row
                await asyncio.sleep(0)


class QueueTimeout(TimeoutError):
    """Work expired before acquiring a worker."""


class FairQueue:
    """Bound each tenant's backlog and rotate nonempty tenants on a single event loop."""

    def __init__(self, *, concurrency=4, per_tenant=2, backlog=32):
        if any(type(n) is not int or n < 1 for n in (concurrency, per_tenant, backlog)):
            raise ValueError("Expected positive scheduling limits")
        self.limit, self.per_tenant, self.backlog = concurrency, per_tenant, backlog
        self._waiting = {}
        self._order = deque()
        self._running = Counter()
        self._burst = Counter()
        self._active = 0

    def _schedule(self):
        while self._order and self._active < self.limit:
            for _ in range(len(self._order)):
                tenant = self._order.popleft()
                if self._running[tenant] < self.per_tenant:
                    break
                self._order.append(tenant)
            else:
                return
            batch, urgent = self._waiting[tenant]
            if urgent and (not batch or self._burst[tenant] < 3):
                ticket = urgent.popleft()
                self._burst[tenant] += 1
            else:
                ticket = batch.popleft()
                self._burst[tenant] = 0
            if batch or urgent:
                self._order.append(tenant)
            else:
                del self._waiting[tenant]
                self._burst.pop(tenant, None)
            self._active += 1
            self._running[tenant] += 1
            ticket.set_result(None)

    @asynccontextmanager
    async def slot(self, tenant, *, timeout=None, interactive=False):
        if (not isinstance(tenant, str) or not tenant.strip() or type(interactive) is not bool or
                (timeout is not None and (type(timeout) not in (int, float) or
                                          not math.isfinite(timeout) or timeout <= 0))):
            raise ValueError("Invalid tenant or queue deadline")
        if tenant not in self._waiting:
            self._waiting[tenant] = (deque(), deque())
            self._order.append(tenant)
        lanes = self._waiting[tenant]
        if sum(map(len, lanes)) >= self.backlog:
            raise asyncio.QueueFull()
        loop = asyncio.get_running_loop()
        start = loop.time()
        ticket = loop.create_future()
        lane = lanes[int(interactive)]
        lane.append(ticket)
        self._schedule()
        try:
            try:
                # Never cancel the inner ticket. The finally block owns the slot
                # even if a concurrent cancellation races with a successful grant.
                if not ticket.done():
                    await asyncio.wait_for(asyncio.shield(ticket), timeout)
            except asyncio.TimeoutError as error:
                raise QueueTimeout("queue_timeout") from error
            yield 1000 * (loop.time() - start)
        finally:
            if ticket.done():
                self._active -= 1
                self._running[tenant] -= 1
                if not self._running[tenant]:
                    del self._running[tenant]
            else:
                lane.remove(ticket)
                if not any(lanes):
                    self._order.remove(tenant)
                    del self._waiting[tenant]
                    self._burst.pop(tenant, None)
            self._schedule()
