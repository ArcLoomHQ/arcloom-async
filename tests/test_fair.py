import asyncio
import unittest

from arcloom_async import FairQueue, QueueTimeout


class Fairness(unittest.IsolatedAsyncioTestCase):
    async def test_round_robin_priority_and_batch_progress(self):
        order = []
        queue = FairQueue(concurrency=1)

        async def work(tenant, name, urgent=False):
            async with queue.slot(tenant, interactive=urgent):
                order.append(name)

        async with queue.slot("busy"):
            jobs = [asyncio.create_task(work("a", "batch")), asyncio.create_task(work("b", "other"))]
            jobs.extend(asyncio.create_task(work("a", n, True)) for n in range(4))
            await asyncio.sleep(0)
        await asyncio.gather(*jobs)
        self.assertEqual(order, [0, "other", 1, 2, "batch", 3])

    async def test_quota_timeout_and_cancelled_waiter(self):
        queue = FairQueue(concurrency=2, per_tenant=1, backlog=1)

        async def wait():
            async with queue.slot("a"):
                self.fail()

        async with queue.slot("a"):
            async with queue.slot("b"):
                pass
            with self.assertRaisesRegex(QueueTimeout, "queue_timeout"):
                async with queue.slot("a", timeout=0.01):
                    self.fail()
            pending = asyncio.create_task(wait())
            await asyncio.sleep(0)
            with self.assertRaises(asyncio.QueueFull):
                await wait()
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
        async with queue.slot("a", timeout=0.5) as wait_ms:
            self.assertGreaterEqual(wait_ms, 0)
        self.assertFalse(queue._waiting)
        self.assertFalse(queue._running)
