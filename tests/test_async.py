import unittest
from threading import Event

from arcloom import Profile
from arcloom.contracts import Decision, Reply, Task
from arcloom_async import run_async, run_many, stream


class Echo:
    name = "echo"
    stream = True

    def decide_stream(self, context, send):
        send("draft")
        return Decision(Reply(context.task.request))


class AsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_order_and_separation(self):
        profile = Profile("p", Echo())
        results = await run_many(profile, [Task(str(i), str(i)) for i in range(4)], concurrency=2)
        self.assertEqual([r.answer for r in results], list("0123"))
        self.assertEqual(len({r.run_id for r in results}), 4)

    async def test_stream_includes_final_result(self):
        async with stream(Profile("p", Echo()), Task("a", "x"), deltas=True) as (_, records):
            pairs = [pair async for pair in records]
        self.assertEqual(pairs[0][1].kind, "run_started")
        self.assertEqual(pairs[-2][1].kind, "run_finished")
        self.assertIn(("delta", "draft"), pairs)
        self.assertEqual(pairs[-1][1].answer, "x")

    async def test_cancel_during_inference(self):
        gate = Event()

        class Slow(Echo):
            def decide_stream(self, context, send):
                send("ready")
                gate.wait(2)
                return Decision(Reply("done"))

        async with stream(Profile("slow", Slow()), Task("a", "x"), deltas=True) as (signal, records):
            async for kind, value in records:
                if kind == "delta":
                    signal.cancel()
                    gate.set()
                if kind == "result":
                    self.assertEqual(value.status, "cancelled")

    async def test_exceptions_surface_and_invalid_concurrency_fails(self):
        class Broken(Echo):
            def decide_stream(self, context, send):
                raise ValueError("fixture")

        with self.assertRaisesRegex(ValueError, "fixture"):
            await run_async(Profile("bad", Broken()), Task("a", "bad"))
        with self.assertRaises(ValueError):
            await run_many(Profile("bad", Broken()), [], concurrency=0)
