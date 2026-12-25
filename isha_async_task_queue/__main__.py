import asyncio
from .queue import AsyncTaskQueue
async def main():
    q=AsyncTaskQueue(workers=2)
    async def job(n):
        await asyncio.sleep(0.01); return n*n
    for i in range(5):
        q.submit(f"job-{i}", (lambda i=i: job(i)), priority=i)
    for r in await q.run(): print(r)
if __name__=="__main__": asyncio.run(main())
