import asyncio, itertools, time
from dataclasses import dataclass, field

@dataclass
class TaskResult:
    name: str
    ok: bool
    value: object = None
    error: str = ""
    attempts: int = 1

@dataclass(order=True)
class _Item:
    priority: int
    seq: int
    name: str = field(compare=False)
    coro_factory: object = field(compare=False)
    max_retries: int = field(compare=False, default=0)

class AsyncTaskQueue:
    """Priority queue: lower priority number runs first. Retries with backoff."""
    def __init__(self, workers=2, backoff=0.01):
        self.workers=workers; self.backoff=backoff
        self._q=asyncio.PriorityQueue(); self._seq=itertools.count()
        self.results=[]; self._tasks=[]
    def submit(self, name, coro_factory, priority=5, max_retries=0):
        self._q.put_nowait(_Item(priority,next(self._seq),name,coro_factory,max_retries))
    async def _worker(self):
        while True:
            item=await self._q.get()
            try:
                attempts=0; last=""
                while attempts<=item.max_retries:
                    attempts+=1
                    try:
                        value=await item.coro_factory()
                        self.results.append(TaskResult(item.name,True,value,attempts=attempts)); break
                    except Exception as e:
                        last=str(e)
                        if attempts<=item.max_retries: await asyncio.sleep(self.backoff*attempts)
                else:
                    self.results.append(TaskResult(item.name,False,error=last,attempts=attempts))
            finally:
                self._q.task_done()
    async def run(self):
        self._tasks=[asyncio.create_task(self._worker()) for _ in range(self.workers)]
        await self._q.join()
        for t in self._tasks: t.cancel()
        return self.results
    @property
    def succeeded(self): return [r for r in self.results if r.ok]
    @property
    def failed(self): return [r for r in self.results if not r.ok]
