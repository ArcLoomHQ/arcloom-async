import asyncio
import unittest
from arcloom import Profile
from arcloom.contracts import Task, Decision, Reply
from arcloom_async import map_bounded, stream


class Fast:
    name = "fast"
    stream = True

    def decide_stream(self, context, send):
        for _ in range(40):
            send("x")
        return Decision(Reply("done"))


class Pressure(unittest.IsolatedAsyncioTestCase):
    async def test_full_queue_and_early_close(self):
        async def run():
            async with stream(Profile("demo", Fast()), Task("x", "go"), capacity=1, deltas=True) as (sig, records):
                await asyncio.sleep(0.05)
                self.assertFalse(sig.stopped.is_set())
                self.assertEqual((await records.__anext__())[0], "event")
            self.assertTrue(sig.stopped.is_set())
        await asyncio.wait_for(run(), 3)

    async def test_slow_consumer_keeps_final_event(self):
        async with stream(Profile("demo", Fast()), Task("x", "go"), capacity=1,
                          numbered=True, deltas=True) as (_, records):
            rows = [row async for row in records]
        self.assertEqual([r[0] for r in rows], list(range(1, len(rows)+1)))
        self.assertEqual(rows[-2][2].kind, "run_finished")
        self.assertEqual(sum(kind == "delta" for _, kind, _ in rows), 40)

    async def test_lazy_and_partial(self):
        pulls = []
        gate = asyncio.Event()
        def inputs():
            for item in range(10):
                pulls.append(item)
                yield item
        async def op(item):
            await gate.wait()
            return 10 // item
        work = asyncio.create_task(map_bounded(op, inputs(), 2, partial_results=True))
        await asyncio.sleep(0.03)
        self.assertEqual(pulls, [0, 1])
        gate.set()
        rows = await work
        self.assertIsInstance(rows[0], ZeroDivisionError)
        self.assertEqual(rows[1], 10)
