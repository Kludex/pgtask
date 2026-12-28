from __future__ import annotations

import asyncio
import json
import os
import resource
import sys
from time import perf_counter
from uuid import uuid4

from pgtask import Client, Task, TaskRegistry, Worker
from psycopg import AsyncConnection


async def run() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    items = int(os.getenv("PGTASK_BENCH_CHECKPOINT_ITEMS", "140000"))
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"step-on-bench-{uuid4()}")
    phases: dict[str, dict[str, float]] = {}

    @registry.task("benchmark.step-on", retry_delay=None)
    async def checkpoint(task: Task, payload: None) -> None:
        calls = 0

        async def numbers() -> list[int]:
            nonlocal calls
            calls += 1
            return list(range(items))

        async with await AsyncConnection.connect(database_url) as connection:
            for phase in ("write", "replay"):
                delays = []
                done = False

                async def heartbeat() -> None:
                    while not done:
                        started = perf_counter()
                        await asyncio.sleep(0.001)
                        delays.append((perf_counter() - started - 0.001) * 1000)

                ticker = asyncio.create_task(heartbeat())
                await asyncio.sleep(0)
                started = perf_counter()
                try:
                    async with connection.transaction():
                        value = await task.step_on(connection, "numbers", numbers)
                    elapsed = perf_counter() - started
                finally:
                    done = True
                    await ticker
                assert len(value) == items
                del value
                phases[phase] = {"elapsed_ms": elapsed * 1000, "max_loop_delay_ms": max(delays)}
        assert calls == 1

    handle = await client.enqueue(checkpoint.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=60)
        assert result is not None and result.state == "succeeded", result
    finally:
        worker.shutdown()
        await running
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mib = peak / (1024**2 if sys.platform == "darwin" else 1024)
    print(json.dumps({"items": items, "phases": phases, "process_peak_mib": peak_mib}))


if __name__ == "__main__":
    asyncio.run(run())
