import asyncio, unittest
from isha_async_task_queue import AsyncTaskQueue
class T(unittest.IsolatedAsyncioTestCase):
    async def test_runs_tasks(self):
        q=AsyncTaskQueue(workers=2)
        async def one(): return 1
        q.submit("a",one); res=await q.run()
        self.assertEqual(res[0].value,1)
    async def test_priority_order_single_worker(self):
        order=[]; q=AsyncTaskQueue(workers=1)
        def make(n):
            async def f(): order.append(n); return n
            return f
        q.submit("low",make("low"),priority=9)
        q.submit("high",make("high"),priority=1)
        await q.run(); self.assertEqual(order,["high","low"])
    async def test_retry_then_success(self):
        calls={"n":0}; q=AsyncTaskQueue(workers=1)
        async def flaky():
            calls["n"]+=1
            if calls["n"]<3: raise ValueError("boom")
            return "ok"
        q.submit("flaky",flaky,max_retries=3); res=await q.run()
        self.assertTrue(res[0].ok); self.assertEqual(res[0].attempts,3)
    async def test_failure_recorded(self):
        q=AsyncTaskQueue(workers=1)
        async def bad(): raise RuntimeError("nope")
        q.submit("bad",bad,max_retries=1); res=await q.run()
        self.assertFalse(res[0].ok); self.assertIn("nope",res[0].error)
    async def test_succeeded_failed_views(self):
        q=AsyncTaskQueue(workers=2)
        async def ok(): return 1
        async def bad(): raise ValueError("x")
        q.submit("ok",ok); q.submit("bad",bad); await q.run()
        self.assertEqual(len(q.succeeded),1); self.assertEqual(len(q.failed),1)
if __name__=="__main__": unittest.main()
