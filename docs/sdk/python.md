# Python SDK

## Run a worker

A worker registers handlers and serves one queue:

```python
from __future__ import annotations

import asyncio
import os

from typing_extensions import TypedDict

from pgtask import Task, TaskRegistry, Worker


class RenderRequest(TypedDict):
    report_id: str


class RenderResult(TypedDict):
    report_id: str
    attempt: int


tasks = TaskRegistry(queue_name="reports")


@tasks.task("reports.render")
async def render(task: Task, request: RenderRequest) -> RenderResult:
    return {"report_id": request["report_id"], "attempt": task.attempt}


asyncio.run(
    Worker(
        os.environ["PGTASK_DATABASE_URL"],
        tasks,
        health_address=os.getenv("PGTASK_HEALTH_ADDRESS"),
        listener_url=os.getenv("PGTASK_LISTENER_DATABASE_URL"),
    ).run()
)
```

The Rust runtime owns claiming, PostgreSQL notifications, leases, retries, scheduling, shutdown, and OpenTelemetry spans. The registered Python coroutine only runs the task body.

The worker fills its available handler slots with one claim per queue, up to `concurrency` tasks in total.

`TaskRegistry` is explicit worker configuration. It owns one logical queue and does not discover modules or use global state. The decorator returns a `TaskDefinition`, so producers can import `render` without repeating its durable name, queue, handler version, payload type, or result type.

Set `handler_version` when a long-lived task changes its durable protocol. An exception is retryable by default. Pass
`retry_delay=None` for a terminal failure on the first exception, a number of seconds for a fixed delay, or an
`ExponentialBackoff` dict such as `retry_delay={"base_delay": 1.0, "factor": 2, "max_delay": 60.0}` for exponential
backoff with full jitter.

To fail a task terminally for one kind of error, such as an invalid payload or a deleted resource, raise `pgtask.NonRetryableError`, a subclass of it, an exception raised `from` one, or an exception group that holds one:

```python
from pgtask import NonRetryableError


class InvalidReport(NonRetryableError):
    pass


@tasks.task("reports.publish")
async def publish(task: Task, request: RenderRequest) -> RenderResult:
    if not request["report_id"]:
        raise InvalidReport("report_id is empty")
    return {"report_id": request["report_id"], "attempt": task.attempt}
```

The task fails with no further retries, and its error records `"retryable": false`. pgtask follows `__cause__`, not `__context__`, so an error raised while handling a `NonRetryableError` is retried unless it is raised `from` it. An `ExceptionGroup`, such as one from `asyncio.TaskGroup`, is terminal when any exception in it, at any depth, is terminal by these rules. On Python 3.10 this covers groups from the `exceptiongroup` backport, which `anyio` raises.

A failing `task.step` raises the operation's own exception object, with its attributes, `__cause__` and traceback, so `except InvalidReport:` around `await task.step(...)` catches it. Left uncaught, it fails the task exactly as it would outside a step. `TaskSuspended`, and exceptions that are not `Exception` subclasses such as `CancelledError`, raised inside the operation surface as `RuntimeError` instead, so they cannot suspend or cancel the handler.

## Enqueue and wait

The producer enqueues a task and waits on a notification rather than polling:

```python
from __future__ import annotations

import asyncio
import os

from pgtask import Client
from worker import render


async def main() -> None:
    client = await Client.connect(
        os.environ["PGTASK_DATABASE_URL"],
        listener_url=os.getenv("PGTASK_LISTENER_DATABASE_URL"),
    )
    task = await client.enqueue(
        render.request(
            {"report_id": "report-123"},
            idempotency_key="report-123:v1",
        )
    )
    result = await task.result(timeout=30)
    if result is None:
        raise TimeoutError("report did not finish")
    if result.state != "succeeded":
        raise RuntimeError(f"report failed: {result.error!r}")


asyncio.run(main())
```

`TaskHandle.result` subscribes to the task's deterministic result channel before it reads task state. Completion cannot be lost between the subscription and the read. One Rust listener connection multiplexes all result waits. A timeout returns `None` without changing the task. The handle also exposes `inspect`, `signal`, and `cancel`.

### Follow task progress

`TaskHandle.watch()` yields the task's state and checkpoints each time they change:

```python
from __future__ import annotations

import asyncio
import os

from pgtask import Client
from worker import render


async def main() -> None:
    client = await Client.connect(os.environ["PGTASK_DATABASE_URL"])
    task = await client.enqueue(render.request({"report_id": "report-123"}))
    async for update in task.watch():
        steps = [checkpoint.step_name for checkpoint in update.checkpoints]
        print(update.state, steps)


asyncio.run(main())
```

The first update is the task's current snapshot. Each later update differs from the one before it. The loop ends after
the update in which the task has finished, so you write no stop condition. It ends at once when the task does not exist.

A `TaskUpdate` carries the `state`, every `Checkpoint` recorded so far, oldest first, and the same `result`, `error`,
and `completed_at` that `inspect` returns. A `Checkpoint` has a `step_name`, an `occurrence`, a `value`, and a
`created_at`.

Updates arrive without polling. A worker sends a notification after it records a checkpoint, and PostgreSQL sends one
when the task finishes. `watch` subscribes before it reads the first snapshot, so a change cannot be lost in between.
It shares the client's listener connection with result waits.

Notifications are hints, so `watch` also rereads the task every 30 seconds and after the listener reconnects. That
reread is how you see the changes that send no notification:

- A task going from `pending` to `running`. You see it with the first checkpoint, or at the next reread.
- A checkpoint PostgreSQL records itself, when a child finishes or a wait times out.
- A checkpoint recorded by a worker older than this release.

Each update fetches only newly recorded checkpoints and reuses earlier `Checkpoint` objects in a new list, falling back
to a full read only if an earlier checkpoint commits out of timestamp order. Treat `checkpoint.value` as read-only so
later updates are not affected.

`watch` returns a plain async iterator, not an async generator. A timeout around `anext()` does not end it, so you can
send a keep-alive while nothing changes:

```python
updates = task.watch()
while True:
    try:
        update = await asyncio.wait_for(anext(updates), timeout=15)
    except asyncio.TimeoutError:
        print("still waiting")
    except StopAsyncIteration:
        break
    else:
        print(update.state)
```

!!! note "Apply migration `0016` before you watch"

    `watch` reads checkpoints with `pgtask.task_checkpoints`, which migration `0016` adds and grants to the producer
    role. On an older schema the first update raises `RuntimeError`, because the function does not exist yet.

The query and listener endpoints default to the same URL. Set `listener_url` when queries use a transaction-pooling proxy. The listener endpoint must support PostgreSQL sessions. `max_query_connections` defaults to 10, `max_listener_connections` defaults to 1 because the Rust engine multiplexes subscriptions, and `acquire_timeout` configures how long a query waits for a free pool connection before timing out (defaults to 30 seconds).

The client injects the active Python OpenTelemetry context into task headers. The Rust engine bridges all `pgtask.*`
spans (`pgtask.enqueue`, `pgtask.enqueue_many`, `pgtask.claim`, `pgtask.execute`, `pgtask.checkpoint`, `pgtask.spawn`,
`pgtask.schedule.materialize`) and metrics (`pgtask.tasks`, `pgtask.queue.latency`, `pgtask.execution.duration`, worker
gauges, and schedule metrics) into Python's active `TracerProvider` and `MeterProvider`, so any Python OpenTelemetry
setup - Logfire, OTLP, or custom processors - receives them automatically and nests Python handler spans under
`pgtask.execute`. Database cancellation cancels the Python coroutine and runs its `finally` blocks.

## Enqueue a batch

Use one database round trip when you already have several tasks:

```python
from __future__ import annotations

import asyncio
import os

from pgtask import Client
from worker import render


async def main() -> None:
    client = await Client.connect(os.environ["PGTASK_DATABASE_URL"])
    tasks = await client.enqueue_many(
        [
            render.request({"report_id": "report-123"}),
            render.request({"report_id": "report-456"}),
        ]
    )
    print([task.id for task in tasks])


asyncio.run(main())
```

`enqueue_many` preserves request order. PostgreSQL accepts the complete batch in one transaction, so another session
never sees a partial batch.

Use `client.task_results(tasks)` to inspect a batch of tasks in one round trip without waiting, or
`client.wait_results(tasks, timeout=30)` to wait for every task in the batch over a single listener subscription and
batched result reads.

## Run a durable workflow

Durable operations suspend the task into the database, so the handler resumes after a restart:

```python
from __future__ import annotations

import asyncio
import os

from typing_extensions import TypedDict

from pgtask import Client, JSONValue, Task, TaskRegistry, Worker


class RenderRequest(TypedDict):
    report_id: str


tasks = TaskRegistry(queue_name="reports")
waiting = asyncio.Event()


@tasks.task("reports.render")
async def render(task: Task, request: RenderRequest) -> str:
    return f"rendered:{request['report_id']}"


@tasks.task("reports.approve")
async def approve(task: Task, request: RenderRequest) -> JSONValue:
    async def load_report() -> RenderRequest:
        return request

    report = await task.step("load-report", load_report)
    await task.sleep_for("settle", 0.1)
    waiting.set()
    approval = await task.wait_for_signal("wait-for-approval", "approval")
    child_id = await task.spawn("render-report", render.request(report))
    rendered = await task.wait_for_result("wait-for-render", child_id, timeout=600)
    return {"approval": approval, "rendered": rendered}


async def main() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    worker = Worker(database_url, tasks, concurrency=10)
    running = asyncio.create_task(worker.run())
    try:
        workflow = await client.enqueue(approve.request({"report_id": "report-123"}))
        await waiting.wait()
        await workflow.signal("approval", {"approved": True})
        result = await workflow.result(timeout=30)
        if result is None or result.state != "succeeded":
            raise RuntimeError(f"workflow failed: {result!r}")
    finally:
        worker.shutdown()
        await running


asyncio.run(main())
```

Stop a worker with `worker.shutdown()` and then keep awaiting `run()`, as above. Handlers that are still running get
`shutdown_grace` seconds to finish (`Worker(..., shutdown_grace=30.0)` is the default). After that they are cancelled,
and their tasks go back to `pending` without using up an attempt. Cancelling the `run()` task does the same thing, then
re-raises `CancelledError` once the worker has stopped. A second cancellation stops waiting immediately, and those
tasks are recovered only when their leases expire.

`step` stores the operation result as JSON and reuses it after a retry or restart. A result over 1 MiB cannot be stored, so `step` raises `pgtask.NonRetryableError`. Left uncaught, it fails the task with no retry, and the operation does not run again. Return a reference to a large value, such as a storage key or a URL, rather than the value. `sleep_for`, `sleep_until`, `wait_for_signal`, and `wait_for_result` suspend the task and release its worker slot. `spawn` creates the child and records its identifier atomically. When PostgreSQL rejects the child's values, such as a payload over 1 MiB, `spawn` raises `pgtask.NonRetryableError`.

A suspending call unwinds the handler by raising `pgtask.TaskSuspended`. It is an ordinary `Exception`, so a handler that wraps durable calls in `except Exception` must re-raise it first, or the worker records a failure instead of a suspension:

```python
try:
    await task.sleep_for("settle", 0.1)
except pgtask.TaskSuspended:
    raise
except Exception:
    ...
```

Each resume is a new claim, so `task.attempt` counts suspensions as well as retries. `task.failed_attempts` counts only the runs that failed or lost their lease, which are the ones `max_attempts` limits: a failure in the current run is retried only while `task.failed_attempts + 1 < task.max_attempts`.

Keep names and occurrences stable. Code outside a completed `step` can run again. Use `handler_version` when a deployment changes the order or meaning of durable operations.

## Checkpoint a database write

Use `task.step_on` when retrying a database write would apply it twice. Here the counter increment and its
checkpoint commit together. A retry after commit returns the saved count without incrementing it again.

```python
import os

from psycopg import AsyncConnection

from pgtask import Task


async def count_download(task: Task, report_id: str) -> int:
    async with await AsyncConnection.connect(os.environ["PGTASK_DATABASE_URL"]) as connection:
        async def increment() -> int:
            cursor = await connection.execute(
                "UPDATE reports SET downloads = downloads + 1 WHERE id = %s RETURNING downloads",
                (report_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                raise LookupError(report_id)
            return row[0]

        async with connection.transaction():
            return await task.step_on(connection, "count-download", increment)
```

Apply migration `0022` first. Use an open Psycopg transaction on the worker's database with the worker grants
and permission to write the application data. Put all the writes to protect inside the callback on that connection.
Only the JSON result goes into the checkpoint. It uses the same JSON conversion, 1 MiB limit and `occurrence`
rules as `step`, regardless of the connection's custom JSON adapters.

`step_on` uses a savepoint to roll back the callback's writes if the operation fails, the lease is lost, or
another call wins the same checkpoint. The caller owns the outer transaction. Rolling that back also discards
a newly written checkpoint, so the operation can run again.

At PostgreSQL's default `READ COMMITTED` isolation level, a lost race returns the winner's value. At
`REPEATABLE READ` or `SERIALIZABLE`, the winner may be outside your transaction's snapshot. If Psycopg raises
`SerializationFailure`, retry the entire outer transaction so it can see the committed checkpoint.

Commit promptly. The checkpoint locks the running attempt until the transaction ends. Lease renewal can continue,
but cancellation and recovery may have to wait. Keep other durable calls and network requests outside the
transaction. PostgreSQL cannot roll back external effects such as an HTTP request.

## Reach the task from anywhere below the handler

Your handler receives the `Task` as an argument, which is all you need when you control every frame. When a
framework calls you back, you do not: nothing between `agent.run()` and the hook it invokes knows to forward
it. `get_current_task()` returns the task for the current call chain:

```python
from __future__ import annotations

from pgtask import get_current_task


async def charge_with_retry_history() -> dict[str, str]:
    task = get_current_task()
    if task is None:
        raise RuntimeError("call this from inside a pgtask handler")
    return await task.step("create-charge", create_charge)
```

It returns `None` outside a handler, so library code can fall back instead of failing.

The task is stored in a `ContextVar` that the worker sets around each invocation, so two handlers running
under `concurrency > 1` each see their own task, and a `step` operation sees the task that started it.

## Schedule recurring tasks

You declare recurring schedules on a `Worker` so they reconcile on startup, or manage them dynamically through `Client`:

```python
from __future__ import annotations

import asyncio
import os
from datetime import timedelta

from pgtask import Client, ScheduleConfig, Task, TaskRegistry, Worker

tasks = TaskRegistry(queue_name="reports")


@tasks.task("reports.rollup")
async def rollup(task: Task, payload: dict[str, str]) -> dict[str, str]:
    occurrence = task.scheduled_for.isoformat() if task.scheduled_for is not None else "manual"
    return {"region": payload["region"], "scheduled_for": occurrence}


nightly = ScheduleConfig(
    name="reports.nightly",
    task=rollup.request({"region": "eu"}),
    cron="0 0 2 * * *",
    misfire_policy="latest",
)


async def main() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()

    heartbeat = await client.put_schedule(
        ScheduleConfig(
            name="reports.heartbeat",
            task=rollup.request({"region": "global"}),
            interval=timedelta(minutes=5),
            misfire_policy="skip",
        )
    )
    await client.pause_schedule(heartbeat.id)
    await client.resume_schedule(heartbeat.id)
    await client.delete_schedule(heartbeat.id)

    await Worker(database_url, tasks, declared_schedules=[nightly]).run()


asyncio.run(main())
```

`ScheduleConfig` accepts either a six-field UTC `cron` expression (second, minute, hour, day of month, month, day of
week) or a positive whole-millisecond `interval` `timedelta`. `misfire_policy` defaults to `"latest"` and also accepts
`"skip"` or `"catch_up"` with a `catch_up_limit` between `1` and `65535`. See [Scheduling without a
leader](../concepts/schedules.md) for how occurrences and misfire policies behave.

`Client.put_schedule` upserts by schedule `name` and returns a `Schedule` with its persisted `id` and `next_run_at`.
`Client` also exposes `get_schedule`, `pause_schedule`, `resume_schedule`, and `delete_schedule`. `Worker` reconciles
`declared_schedules` before claiming work and rejects any schedule targeting another queue or an unregistered handler.

When a handler runs a scheduled occurrence, `task.scheduled_for` holds the UTC timestamp of that occurrence instead of
the time the worker claimed it. Manually enqueued tasks have `task.scheduled_for is None`.

## Enqueue in an application transaction

Pass your Psycopg connection and the task commits with your data:

```python
from __future__ import annotations

import asyncio
import os

from psycopg import AsyncConnection

from pgtask import Client
from worker import render


async def main() -> None:
    connection = await AsyncConnection.connect(os.environ["PGTASK_DATABASE_URL"])
    try:
        async with connection.transaction():
            await connection.execute("INSERT INTO reports (id) VALUES (%s)", ("report-123",))
            await Client.enqueue_on(
                connection,  # type: ignore[arg-type]
                render.request(
                    {"report_id": "report-123"},
                    idempotency_key="report-123:render",
                ),
            )
    finally:
        await connection.close()


asyncio.run(main())
```

`enqueue_on` uses the existing Psycopg connection. The task commit and the application write succeed or roll back together. It does not open another connection or commit the caller's transaction.

Use `Client.enqueue_many_on(connection, requests)` to enqueue a batch in the same application transaction. The
connection satisfies `BatchTransactionConnection`.

`Client.connect()` checks the storage protocol before returning. `enqueue_on` is the low-level transaction escape hatch.
Use it only after the application has established a compatible normal client during startup.

## Translate an ARQ enqueue

The shape stays familiar, with types and a transactional enqueue added:

```python
from __future__ import annotations

import asyncio
import os

from datetime import datetime, timedelta, timezone

from pgtask import Client
from worker import render


async def main() -> None:
    client = await Client.connect(os.environ["PGTASK_DATABASE_URL"])
    task = await client.enqueue(
        render.request(
            {"report_id": "report-123"},
            idempotency_key="report-123:v1",
            run_at=datetime.now(timezone.utc) + timedelta(seconds=5),
        )
    )
    await task.result(timeout=30)


asyncio.run(main())
```

Translate ARQ calls at the application boundary. Use payload objects, normal keyword arguments, and absolute `run_at`
times. `pgtask` deliberately has no ARQ-shaped client, magic `_defer_by` options, positional payload encoding, or Redis
compatibility layer. See [`pgtask` vs ARQ](../compare/arq.md) before you plan a cutover.
