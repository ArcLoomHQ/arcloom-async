import unittest

from arcloom import Profile
from arcloom.contracts import Decision, Reply, Task, ModelFailure
from arcloom_async import stream


class Stream:
    stream = True
    def __init__(self,name):
        self.name=name

    def decide_stream(self, view, send):
        send("draft")
        if self.name=="first":
            raise ModelFailure("request_timeout")
        return Decision(Reply("ok"))


class Router:
    name = "route"
    def candidates(self,task):
        return (Stream("first"),Stream("second"))

    def retryable(self,exc):
        return True


class Frames(unittest.IsolatedAsyncioTestCase):
    async def test_separate_deltas_by_model_call(self):
        profile = Profile("route", Router())
        async with stream(profile, Task("x","q"),frames=True,numbered=True) as (_, rows):
            events = [value async for _, kind, value in rows if kind=="frame"]
        self.assertEqual([(f["model"],f["step"]) for f in events],[("first",1),("second",2)])
        self.assertEqual(len({f["run_id"] for f in events}),1)
