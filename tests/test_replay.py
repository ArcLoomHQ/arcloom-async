from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from arcloom_async import replay


class LogCursor(IsolatedAsyncioTestCase):
    async def test_exclusive_cursor_and_partial_write(self):
        with TemporaryDirectory() as folder:
            path = Path(folder)/"trace.jsonl"
            data = '{"run_id":"r","sequence":1}\n{"run_id":"r","sequence":2}\n'
            path.write_text(data+'{"run_id"', encoding="utf8")
            self.assertEqual([index async for index,_ in replay(path,after=1)], [2])
            path.write_text(data.replace(":2",":3"),encoding="utf8")
            with self.assertRaises(ValueError):
                _ = [row async for row in replay(path)]
