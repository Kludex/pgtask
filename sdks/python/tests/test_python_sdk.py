from __future__ import annotations

import asyncio
import inspect
import json
import os
import traceback
import uuid
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from threading import Event
from typing import Any, cast

import anyio
import pgtask
import pytest
from opentelemetry.context import attach as attach_context, detach as detach_context
from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    TraceState,
    get_current_span,
    set_span_in_context,
)
from pgtask import (
    BatchTransactionConnection,
    Client,
    EnqueueRequest,
    ExponentialBackoff,
    JSONValue,
    ScheduleConfig,
    Task,
    TaskRegistry,
    TaskUpdate,
    TransactionConnection,
    Worker,
)
from psycopg import AsyncConnection, IsolationLevel
from psycopg.abc import Buffer
from psycopg.adapt import Loader
from psycopg.errors import SerializationFailure
from psycopg.types.json import set_json_dumps, set_json_loads


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def test_public_python_contract() -> None:
    assert pgtask.__all__ == [
        "BatchTransactionConnection",
        "Checkpoint",
        "Client",
        "EnqueueRequest",
        "ExponentialBackoff",
        "JSONValue",
        "MisfirePolicy",
        "NonRetryableError",
        "Schedule",
        "ScheduleConfig",
        "Task",
        "TaskDefinition",
        "TaskHandle",
        "TaskHandler",
        "TaskRegistry",
        "TaskResult",
        "TaskState",
        "TaskSuspended",
        "TaskUpdate",
        "TransactionConnection",
        "Worker",
        "get_current_task",
    ]
    assert issubclass(pgtask.TaskSuspended, Exception)
    assert pgtask.TaskSuspended is pgtask._native.TaskSuspended
    assert issubclass(pgtask.NonRetryableError, Exception)
    assert pgtask.NonRetryableError is pgtask._native.NonRetryableError
    assert tuple(inspect.signature(TaskRegistry.task).parameters) == (
        "self",
        "name",
        "handler_version",
        "retry_delay",
    )
    assert tuple(inspect.signature(Client.connect).parameters) == (
        "database_url",
        "listener_url",
        "max_query_connections",
        "max_listener_connections",
        "acquire_timeout",
    )
    assert tuple(inspect.signature(Worker).parameters) == (
        "database_url",
        "registry",
        "concurrency",
        "poll_interval",
        "lease_duration",
        "health_address",
        "listener_url",
        "max_query_connections",
        "max_listener_connections",
        "acquire_timeout",
        "retention_enabled",
        "retention_batch_size",
        "retention_interval",
        "shutdown_grace",
        "declared_schedules",
    )


@pytest.mark.anyio
async def test_python_worker_executes_a_registered_async_handler() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    attempts: list[tuple[int, int]] = []
    run_at = datetime(2026, 1, 1, microsecond=873590, tzinfo=timezone.utc)

    @registry.task("python.echo")
    async def echo(task: Task, payload: dict[str, int]) -> JSONValue:
        assert task.queue_name == queue_name
        assert task.task_name == "python.echo"
        assert task.handler_version == 1
        assert task.headers == {}
        assert task.state == "running"
        assert task.max_attempts == 5
        assert task.run_at == run_at
        assert task.scheduled_for is None
        return {"echo": cast(JSONValue, payload), "attempt": task.attempt}

    @registry.task("python.retry", retry_delay=0.001)
    async def retry(task: Task, payload: dict[str, JSONValue]) -> JSONValue:
        assert payload == {}
        attempts.append((task.attempt, task.failed_attempts))
        if task.attempt == 1:
            raise RuntimeError("retry once")
        return {"attempt": task.attempt}

    worker = Worker(database_url, registry, concurrency=2, poll_interval=30.0)
    task = await client.enqueue(echo.request({"value": 42}, run_at=run_at))
    retry_task = await client.enqueue(retry.request({}))
    pending = await task.inspect()
    assert pending is not None
    assert pending.completed_at is None
    running = asyncio.create_task(worker.run())
    result = await task.result(timeout=2.0)
    assert result is not None
    assert result.state == "succeeded"
    assert result.result == {"echo": {"value": 42}, "attempt": 1}
    assert result.error is None
    assert result.completed_at is not None
    retried = await retry_task.result(timeout=2.0)
    assert retried is not None
    assert retried.result == {"attempt": 2}
    assert attempts == [(1, 0), (2, 1)]
    worker.shutdown()
    await running


@pytest.mark.anyio
async def test_watch_yields_each_update_until_the_task_finishes() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-watch-{os.urandom(8).hex()}")
    continue_to_full = asyncio.Event()
    finish = asyncio.Event()

    @registry.task("python.progress")
    async def progress(task: Task, payload: int) -> int:
        async def half() -> int:
            return payload // 2

        async def full() -> int:
            return payload

        await task.step("half", half)
        await continue_to_full.wait()
        await task.step("full", full)
        await finish.wait()
        return payload

    handle = await client.enqueue(progress.request(50))
    worker = Worker(database_url, registry)
    updates = handle.watch()

    pending = await anext(updates)
    assert pending == TaskUpdate(state="pending", checkpoints=[], result=None, error=None, completed_at=None)

    running = asyncio.create_task(worker.run())
    try:
        # Every update must arrive on its notification, well before the 30 second refresh.
        halfway = await asyncio.wait_for(anext(updates), timeout=5)
        assert halfway.state == "running"
        assert [(step.step_name, step.occurrence, step.value) for step in halfway.checkpoints] == [("half", 0, 25)]
        assert halfway.checkpoints[0].created_at <= datetime.now(timezone.utc)

        continue_to_full.set()
        complete = await asyncio.wait_for(anext(updates), timeout=5)
        assert complete.state == "running"
        assert complete.checkpoints[0] == halfway.checkpoints[0]
        assert [(step.step_name, step.occurrence, step.value) for step in complete.checkpoints[1:]] == [("full", 0, 50)]

        finish.set()
        finished = await asyncio.wait_for(anext(updates), timeout=5)
        assert finished.state == "succeeded"
        assert finished.checkpoints == complete.checkpoints
        assert finished.result == 50
        assert finished.error is None
        assert finished.completed_at is not None

        with pytest.raises(StopAsyncIteration):
            await anext(updates)
    finally:
        continue_to_full.set()
        finish.set()
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_watch_survives_a_timeout_and_skips_wakeups_that_change_nothing() -> None:
    client = await Client.connect(os.environ["PGTASK_DATABASE_URL"])
    request: EnqueueRequest[JSONValue] = EnqueueRequest(
        "python.unclaimed", {}, queue_name=f"python-watch-{os.urandom(8).hex()}"
    )
    handle = await client.enqueue(request)
    updates = handle.watch()
    assert (await anext(updates)).state == "pending"

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(anext(updates), timeout=0.2)

    # A signal wakes the watcher, but nobody runs the task, so its state and checkpoints stay the same.
    waiting = asyncio.ensure_future(anext(updates))
    await handle.signal("ignored", {})
    await asyncio.sleep(0.5)
    assert not waiting.done()

    assert await handle.cancel()
    cancelled = await asyncio.wait_for(waiting, timeout=5)
    assert cancelled.state == "cancelled"
    assert cancelled.checkpoints == []
    assert cancelled.completed_at is not None
    with pytest.raises(StopAsyncIteration):
        await anext(updates)


@pytest.mark.anyio
async def test_watch_recovers_when_an_earlier_checkpoint_commits_late() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-watch-reset-{os.urandom(8).hex()}")
    commit_earlier = asyncio.Event()
    run_after = asyncio.Event()
    finish = asyncio.Event()

    @registry.task("python.watch.reset")
    async def run(task: Task, payload: None) -> str:
        async def earlier() -> str:
            return "first"

        async def later() -> str:
            return "second"

        async def after() -> str:
            return "third"

        async with await AsyncConnection.connect(database_url, autocommit=True) as connection:
            async with connection.transaction():
                await task.step_on(connection, "earlier", earlier)
                await asyncio.sleep(0.01)
                await task.step("later", later)
                await commit_earlier.wait()
            await run_after.wait()
            await task.step("after", after)
        await finish.wait()
        return "done"

    handle = await client.enqueue(run.request(None))
    worker = Worker(database_url, registry)
    updates = handle.watch()
    assert (await anext(updates)).state == "pending"

    running = asyncio.create_task(worker.run())
    try:
        only_later = await asyncio.wait_for(anext(updates), timeout=5)
        assert [(c.step_name, c.value) for c in only_later.checkpoints] == [("later", "second")]
        only_later.checkpoints.clear()

        commit_earlier.set()
        recovered = await asyncio.wait_for(anext(updates), timeout=5)
        assert [(c.step_name, c.value) for c in recovered.checkpoints] == [
            ("earlier", "first"),
            ("later", "second"),
        ]

        run_after.set()
        with_after = await asyncio.wait_for(anext(updates), timeout=5)
        assert [(c.step_name, c.value) for c in with_after.checkpoints] == [
            ("earlier", "first"),
            ("later", "second"),
            ("after", "third"),
        ]

        finish.set()
        finished = await asyncio.wait_for(anext(updates), timeout=5)
        assert finished.state == "succeeded"
        assert finished.result == "done"
        assert finished.checkpoints == with_after.checkpoints
    finally:
        commit_earlier.set()
        run_after.set()
        finish.set()
        worker.shutdown()
        await running


async def wait_for_claim_batches(
    connection: AsyncConnection[Any], task_ids: list[str], expected_claimed: int
) -> list[int]:
    async def poll() -> list[int]:
        while True:
            cursor = await connection.execute(
                """
                SELECT count(*)::integer
                FROM pgtask.attempt_view
                WHERE task_id = ANY(%s::uuid[])
                GROUP BY started_at
                ORDER BY started_at
                """,
                (task_ids,),
            )
            batches = [row[0] for row in await cursor.fetchall()]
            if sum(batches) == expected_claimed:
                return batches
            await asyncio.sleep(0.005)

    return await asyncio.wait_for(poll(), timeout=2)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("concurrency", "task_count", "expected_batches", "pending"),
    [(12, 12, [12], 0), (3, 9, [3], 6)],
)
async def test_python_worker_matches_claim_batches_to_concurrency(
    concurrency: int, task_count: int, expected_batches: list[int], pending: int
) -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-claim-batch-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    release = asyncio.Event()

    @registry.task("python.claim-batch")
    async def block(_task: Task, payload: None) -> None:
        assert payload is None
        await release.wait()

    tasks = [await client.enqueue(block.request(None)) for _ in range(task_count)]
    worker = Worker(database_url, registry, concurrency=concurrency, poll_interval=30.0)
    running = asyncio.create_task(worker.run())
    connection = await AsyncConnection.connect(database_url)
    try:
        assert (
            await wait_for_claim_batches(connection, [task.id for task in tasks], task_count - pending)
            == expected_batches
        )
        cursor = await connection.execute(
            "SELECT count(*)::integer FROM pgtask.task_view WHERE id = ANY(%s::uuid[]) AND state = 'pending'",
            ([task.id for task in tasks],),
        )
        assert (await cursor.fetchone()) == (pending,)
    finally:
        await connection.close()
        worker.shutdown()
        release.set()
        await running


@pytest.mark.anyio
async def test_client_timeout_absence_signal_and_transactional_rollback() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    queue_name = f"python-client-{os.urandom(8).hex()}"
    request: EnqueueRequest[JSONValue] = EnqueueRequest("python.pending", {}, queue_name=queue_name)
    task = await client.enqueue(request)
    batch_requests: list[EnqueueRequest[JSONValue]] = [
        EnqueueRequest("python.pending", {"batch": 1}, queue_name=queue_name, idempotency_key=f"{queue_name}:1"),
        EnqueueRequest("python.pending", {"batch": 2}, queue_name=queue_name, idempotency_key=f"{queue_name}:2"),
    ]
    expected_batch = [await client.enqueue(batch_request) for batch_request in batch_requests]
    batched = await client.enqueue_many(batch_requests)
    assert [handle.id for handle in batched] == [handle.id for handle in expected_batch]
    assert await task.result(timeout=0.001) is None
    absent = client.task("00000000-0000-0000-0000-000000000000")
    assert await absent.inspect() is None
    assert [update async for update in absent.watch()] == []
    assert await task.signal("approval", {"approved": True}) == {"approved": True}

    connection = await AsyncConnection.connect(database_url)
    try:
        await connection.execute("BEGIN")
        rolled_back_id, created = await Client.enqueue_on(cast(TransactionConnection, connection), request)
        assert created
        rolled_back_batch = await Client.enqueue_many_on(
            cast(BatchTransactionConnection, connection),
            [
                EnqueueRequest("python.pending", {"batch": 3}, queue_name=queue_name),
                EnqueueRequest("python.pending", {"batch": 4}, queue_name=queue_name),
            ],
        )
        assert len(rolled_back_batch) == 2
        assert all(created for _, created in rolled_back_batch)
        await connection.rollback()
    finally:
        await connection.close()
    assert await client.task_result(rolled_back_id) is None
    for task_id, _ in rolled_back_batch:
        assert await client.task_result(task_id) is None


class EmptyCursor:
    async def fetchone(self) -> tuple[str, bool] | None:
        return None


class EmptyConnection:
    async def execute(self, query: str, params: tuple[Any, ...]) -> EmptyCursor:
        assert "pgtask.enqueue" in query
        assert params
        return EmptyCursor()


class BatchCursor:
    def __init__(self, rows: list[tuple[int, str, bool]]) -> None:
        self.rows = rows

    async def fetchall(self) -> list[tuple[int, str, bool]]:
        return self.rows


class BatchConnection:
    def __init__(self, rows: list[tuple[int, str, bool]]) -> None:
        self.rows = rows

    async def execute(self, query: str, params: tuple[Any, ...]) -> BatchCursor:
        assert "pgtask.enqueue_many" in query
        assert params
        return BatchCursor(self.rows)


@pytest.mark.anyio
async def test_worker_configuration_rejects_invalid_values() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    with pytest.raises(RuntimeError):
        await Client.connect("not-a-database-url")
    with pytest.raises(RuntimeError):
        await Client.connect(database_url, listener_url="not-a-database-url")
    with pytest.raises(ValueError, match="max_query_connections must be positive"):
        await Client.connect(database_url, max_query_connections=0)
    with pytest.raises(ValueError, match="max_listener_connections must be positive"):
        await Client.connect(database_url, max_listener_connections=0)
    empty = TaskRegistry()
    with pytest.raises(ValueError, match="concurrency must be positive"):
        Worker(database_url, empty, concurrency=0)
    with pytest.raises(ValueError, match="max_listener_connections must be positive"):
        Worker(database_url, empty, max_listener_connections=0)
    with pytest.raises(ValueError, match="queue name must not be empty"):
        Worker(database_url, TaskRegistry(""))
    with pytest.raises(ValueError, match="at least one registry is required"):
        Worker(database_url, [])
    with pytest.raises(ValueError, match="registries must target distinct queues"):
        Worker(database_url, [TaskRegistry("reports"), TaskRegistry("reports")])
    with pytest.raises(ValueError):
        Worker(database_url, empty, poll_interval=float("nan"))
    with pytest.raises(ValueError):
        Worker(database_url, empty, lease_duration=-1)
    with pytest.raises(ValueError):
        Worker(database_url, empty, health_address="not-an-address")
    with pytest.raises(ValueError, match="retention_batch_size must be positive"):
        Worker(database_url, empty, retention_batch_size=0)
    with pytest.raises(ValueError, match="retention_interval must be positive"):
        Worker(database_url, empty, retention_interval=0)
    with pytest.raises(ValueError):
        Worker(database_url, empty, retention_interval=float("nan"))
    with pytest.raises(ValueError):
        Worker(database_url, empty, shutdown_grace=-1)

    async def handler(task: Task, payload: None) -> None:
        assert task
        assert payload is None

    await handler(cast(Task, object()), None)
    invalid_version = TaskRegistry()
    invalid_version.task("invalid.version", handler_version=0)(handler)
    with pytest.raises(ValueError, match="handler_version must be positive"):
        Worker(database_url, invalid_version)

    invalid_name = TaskRegistry()
    invalid_name.task("invalid name")(handler)
    with pytest.raises(ValueError, match="unsupported character"):
        Worker(database_url, invalid_name)

    invalid_retry = TaskRegistry()
    invalid_retry.task("invalid.retry", retry_delay=-1)(handler)
    with pytest.raises(ValueError):
        Worker(database_url, invalid_retry)


@pytest.mark.anyio
async def test_worker_rejects_an_empty_registry_and_invalid_handler_results() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    with pytest.raises(ValueError, match="at least one handler"):
        await Worker(database_url, TaskRegistry()).run()

    client = await Client.connect(database_url)
    registry = TaskRegistry(f"python-invalid-handler-{os.urandom(8).hex()}")

    @registry.task("python.invalid-step", retry_delay=None)
    async def invalid_step(task: Task, payload: None) -> JSONValue:
        assert payload is None
        return await task.step("invalid-operation", cast(Any, 42))

    @registry.task("python.invalid-result", retry_delay=None)
    async def invalid_result(task: Task, payload: None) -> JSONValue:
        assert task
        assert payload is None
        return cast(JSONValue, object())

    @registry.task("python.failed-step", retry_delay=None)
    async def failed_step(task: Task, payload: None) -> JSONValue:
        assert payload is None

        async def fail() -> JSONValue:
            raise RuntimeError("step failed")

        return await task.step("failed-operation", fail)

    step_task = await client.enqueue(invalid_step.request(None, max_attempts=1))
    result_task = await client.enqueue(invalid_result.request(None, max_attempts=1))
    failed_step_task = await client.enqueue(failed_step.request(None, max_attempts=1))
    worker = Worker(database_url, registry, concurrency=3)
    running = asyncio.create_task(worker.run())
    step_failure = await step_task.result(timeout=2)
    assert step_failure is not None
    assert "step operation must be callable" in cast(dict[str, str], step_failure.error)["message"]
    result_failure = await result_task.result(timeout=2)
    assert result_failure is not None
    assert "invalid JSON" in cast(dict[str, str], result_failure.error)["message"]
    failed_step_result = await failed_step_task.result(timeout=2)
    assert failed_step_result is not None
    assert "step failed" in cast(dict[str, str], failed_step_result.error)["message"]
    worker.shutdown()
    await running


@pytest.mark.anyio
async def test_transactional_enqueue_rejects_an_empty_database_response() -> None:
    with pytest.raises(RuntimeError, match="returned no result"):
        await Client.enqueue_on(EmptyConnection(), EnqueueRequest("python.empty", {}))
    with pytest.raises(RuntimeError, match="invalid result set"):
        await Client.enqueue_many_on(BatchConnection([]), [EnqueueRequest("python.empty", {})])
    with pytest.raises(RuntimeError, match="invalid result set"):
        await Client.enqueue_many_on(
            BatchConnection([(1, "00000000-0000-0000-0000-000000000001", True)]),
            [EnqueueRequest("python.empty", {})],
        )


@pytest.mark.anyio
async def test_definitions_cover_defer_deduplication_versions_and_failures() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    queue_name = f"python-definitions-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)

    @registry.task("math.add", handler_version=2)
    async def add(task: Task, payload: dict[str, int]) -> int:
        assert task.handler_version == 2
        assert task.headers["source"] == "test"
        return payload["left"] + payload["right"]

    @registry.task("math.fail", retry_delay=None)
    async def fail(task: Task, payload: None) -> JSONValue:
        assert payload is None
        raise RuntimeError("expected failure")

    with pytest.raises(ValueError, match="already registered"):
        registry.task("math.add", handler_version=2)(add.handler)

    idempotency_key = f"sum-{os.urandom(8).hex()}"
    request = add.request(
        {"left": 20, "right": 22},
        run_at=datetime.now(timezone.utc) + timedelta(milliseconds=1),
        priority=4,
        max_attempts=3,
        idempotency_key=idempotency_key,
        headers={"source": "test"},
    )
    task = await client.enqueue(request)
    duplicate = await client.enqueue(request)
    assert duplicate.id == task.id
    failed = await client.enqueue(fail.request(None))
    worker = Worker(database_url, registry, concurrency=2, poll_interval=30.0)
    running = asyncio.create_task(worker.run())
    result = await task.result(timeout=2)
    assert result is not None
    assert result.state == "succeeded"
    assert result.result == 42
    failure = await failed.result(timeout=2)
    assert failure is not None
    assert failure.state == "failed"
    assert "expected failure" in cast(dict[str, str], failure.error)["message"]
    worker.shutdown()
    await running


class InvalidPayload(pgtask.NonRetryableError):
    pass


@pytest.mark.anyio
async def test_non_retryable_errors_fail_the_task_without_retrying() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    registry = TaskRegistry(f"python-non-retryable-{os.urandom(8).hex()}")
    attempts: dict[str, list[int]] = {}
    surfaced: list[type[BaseException]] = []

    def record(task: Task) -> None:
        attempts.setdefault(task.task_name, []).append(task.attempt)

    @registry.task("non-retryable.direct", retry_delay=0.001)
    async def direct(task: Task, payload: None) -> JSONValue:
        record(task)
        raise pgtask.NonRetryableError("payload is invalid")

    @registry.task("non-retryable.subclass", retry_delay=0.001)
    async def subclass(task: Task, payload: None) -> JSONValue:
        record(task)
        raise InvalidPayload("missing field")

    @registry.task("non-retryable.step", retry_delay=0.001)
    async def in_step(task: Task, payload: None) -> JSONValue:
        record(task)

        async def lookup() -> JSONValue:
            raise InvalidPayload("resource was deleted")

        try:
            return await task.step("lookup", lookup)
        except Exception as error:
            surfaced.append(type(error))
            raise

    @registry.task("non-retryable.cause", retry_delay=0.001)
    async def caused(task: Task, payload: None) -> JSONValue:
        record(task)
        try:
            raise pgtask.NonRetryableError("permission denied")
        except pgtask.NonRetryableError as error:
            raise RuntimeError("could not load the report") from error

    @registry.task("non-retryable.ordinary", retry_delay=0.001)
    async def ordinary(task: Task, payload: None) -> JSONValue:
        record(task)

        async def flaky() -> JSONValue:
            raise RuntimeError("try again")

        return await task.step("flaky", flaky)

    @registry.task("non-retryable.cycle", retry_delay=0.001)
    async def cycle(task: Task, payload: None) -> JSONValue:
        record(task)
        error = RuntimeError("caused by itself")
        raise error from error

    async def run_together(*members: Callable[[], Coroutine[Any, Any, JSONValue]]) -> JSONValue:
        async with anyio.create_task_group() as group:
            for member in members:
                group.start_soon(member)
        raise AssertionError("every member fails, so the group raises")  # pragma: no cover

    async def fail_with(error: Exception) -> JSONValue:
        raise error

    async def caused_failure() -> JSONValue:
        try:
            raise pgtask.NonRetryableError("permission denied")
        except pgtask.NonRetryableError as error:
            raise RuntimeError("could not load the report") from error

    @registry.task("non-retryable.group", retry_delay=0.001)
    async def group(task: Task, payload: None) -> JSONValue:
        record(task)
        return await run_together(
            partial(fail_with, RuntimeError("unrelated")),
            partial(fail_with, InvalidPayload("resource was deleted")),
        )

    @registry.task("non-retryable.nested-group", retry_delay=0.001)
    async def nested_group(task: Task, payload: None) -> JSONValue:
        record(task)
        return await run_together(partial(run_together, caused_failure, partial(fail_with, ValueError("unrelated"))))

    @registry.task("non-retryable.ordinary-group", retry_delay=0.001)
    async def ordinary_group(task: Task, payload: None) -> JSONValue:
        record(task)
        return await run_together(
            partial(fail_with, RuntimeError("try again")), partial(fail_with, ValueError("and again"))
        )

    handles = {
        "non-retryable.direct": await client.enqueue(direct.request(None)),
        "non-retryable.subclass": await client.enqueue(subclass.request(None)),
        "non-retryable.step": await client.enqueue(in_step.request(None)),
        "non-retryable.cause": await client.enqueue(caused.request(None)),
        "non-retryable.ordinary": await client.enqueue(ordinary.request(None, max_attempts=2)),
        "non-retryable.cycle": await client.enqueue(cycle.request(None, max_attempts=2)),
        "non-retryable.group": await client.enqueue(group.request(None, max_attempts=2)),
        "non-retryable.nested-group": await client.enqueue(nested_group.request(None, max_attempts=2)),
        "non-retryable.ordinary-group": await client.enqueue(ordinary_group.request(None, max_attempts=2)),
    }
    worker = Worker(database_url, registry, concurrency=9)
    running = asyncio.create_task(worker.run())
    errors: dict[str, dict[str, JSONValue]] = {}
    for name, handle in handles.items():
        result = await handle.result(timeout=5)
        assert result is not None
        assert result.state == "failed"
        errors[name] = cast(dict[str, JSONValue], result.error)
    worker.shutdown()
    await running

    assert attempts == {
        "non-retryable.direct": [1],
        "non-retryable.subclass": [1],
        "non-retryable.step": [1],
        "non-retryable.cause": [1],
        "non-retryable.ordinary": [1, 2],
        "non-retryable.cycle": [1, 2],
        "non-retryable.group": [1],
        "non-retryable.nested-group": [1],
        "non-retryable.ordinary-group": [1, 2],
    }
    assert surfaced == [InvalidPayload]
    assert errors["non-retryable.direct"] == {
        "type": "handler_error",
        "message": "NonRetryableError: payload is invalid",
        "retryable": False,
    }
    assert errors["non-retryable.subclass"]["message"] == "InvalidPayload: missing field"
    assert errors["non-retryable.step"]["message"] == "InvalidPayload: resource was deleted"
    assert errors["non-retryable.cause"]["message"] == "RuntimeError: could not load the report"
    for name in [
        "non-retryable.subclass",
        "non-retryable.step",
        "non-retryable.cause",
        "non-retryable.group",
        "non-retryable.nested-group",
    ]:
        assert errors[name]["retryable"] is False
    assert errors["non-retryable.ordinary"] == {
        "type": "handler_error",
        "message": "RuntimeError: try again",
        "retryable": True,
    }
    assert errors["non-retryable.cycle"]["retryable"] is True
    assert errors["non-retryable.ordinary-group"]["retryable"] is True


@pytest.mark.anyio
async def test_step_on_commits_and_replays_only_the_callers_committed_writes() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-on-{os.urandom(8).hex()}")
    calls: list[int] = []
    finish = asyncio.Event()

    @registry.task("step.transaction", handler_version=2, retry_delay=0.001)
    async def save(task: Task, payload: None) -> int:
        async def increment() -> int:
            calls.append(task.attempt)
            await connection.execute("UPDATE counter SET n = n + 1")
            return task.attempt

        async with connection.transaction(force_rollback=task.attempt == 1):
            value = await task.step_on(connection, "increment", increment, occurrence=7)
        if task.attempt < 3:
            raise RuntimeError("retry after rollback, then after commit")
        await finish.wait()
        assert await task.step("increment", increment, occurrence=7) == value
        return value

    async with await AsyncConnection.connect(database_url, autocommit=True) as connection:
        await connection.execute("CREATE TEMP TABLE counter AS SELECT 0 AS n")
        handle = await client.enqueue(save.request(None, max_attempts=3))
        updates = handle.watch()
        assert (await anext(updates)).checkpoints == []
        worker = Worker(database_url, registry)
        running = asyncio.create_task(worker.run())
        try:
            # A checkpoint wakeup follows the commit, before the handler finishes.
            update = await asyncio.wait_for(anext(updates), timeout=5)
            assert [(c.step_name, c.occurrence, c.value) for c in update.checkpoints] == [("increment", 7, 2)]
            finish.set()
            result = await handle.result(timeout=5)
            assert result is not None and result.result == 2
            assert calls == [1, 2]
            assert await (await connection.execute("SELECT n FROM counter")).fetchone() == (1,)
        finally:
            finish.set()
            worker.shutdown()
            await running


@pytest.mark.anyio
async def test_step_on_uses_the_same_json_as_step_even_with_custom_adapters() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-json-{os.urandom(8).hex()}")
    numbers = [1e20, 1.5]

    @registry.task("step.json", retry_delay=None)
    async def save(task: Task, payload: None) -> list[float]:
        async def write() -> list[float]:
            return numbers

        async with await AsyncConnection.connect(database_url) as connection:
            set_json_loads(partial(json.loads, parse_float=Decimal), connection)
            set_json_dumps(lambda _: "null", connection)
            async with connection.transaction():
                value = await task.step_on(connection, "numbers", write)
            async with connection.transaction():
                replay = await task.step_on(connection, "numbers", write)
            assert value == replay == await task.step("numbers", write)
            assert all(isinstance(n, float) for n in [*value, *replay])
            return value

    handle = await client.enqueue(save.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=5)
        assert result is not None and result.result == numbers
        assert [c.value for c in (await anext(handle.watch())).checkpoints] == [numbers]
    finally:
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_step_on_services_the_loop_even_when_the_default_executor_is_busy() -> None:
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-codec-{uuid.uuid4()}")

    @Sequence.register
    class SequenceResult:
        def __len__(self) -> int:
            return 1

        def __getitem__(self, index: int) -> str:
            assert pgtask.get_current_task() is not None
            processed = Event()
            loop.call_soon_threadsafe(processed.set)
            assert processed.wait(timeout=5), "encoding blocked the event loop"
            return ("value",)[index]

    @registry.task("step.codec", retry_delay=None)
    async def save(task: Task, payload: None) -> bool:
        async def write() -> SequenceResult:
            return SequenceResult()

        async with await AsyncConnection.connect(database_url) as connection, connection.transaction():
            release = Event()
            occupied = loop.run_in_executor(None, release.wait)
            try:
                first = await asyncio.wait_for(task.step_on(connection, "sequence", write), timeout=3)
                replay = await asyncio.wait_for(task.step_on(connection, "sequence", write), timeout=3)
                return first[0] == replay[0] == "value"
            finally:
                release.set()
                await occupied

    handle = await client.enqueue(save.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=10)
        assert result is not None and result.result is True
    finally:
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_step_on_cancellation_while_decoding_rolls_back_only_the_step() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-decode-{uuid.uuid4()}")

    class CancelOnCheckpointResult(Loader):
        def load(self, data: Buffer) -> str:
            value = bytes(data).decode()
            assert value == '"checkpoint"'
            current = asyncio.current_task()
            assert current is not None
            asyncio.get_running_loop().call_soon(current.cancel)
            return value

    @registry.task("step.cancel-decode", retry_delay=None)
    async def save(task: Task, payload: None) -> int:
        async with await AsyncConnection.connect(database_url, autocommit=True) as connection:
            connection.adapters.register_loader("text", CancelOnCheckpointResult)

            async def write() -> str:
                await connection.execute("INSERT INTO writes VALUES (2)")
                return "checkpoint"

            async with connection.transaction():
                await connection.execute("CREATE TEMP TABLE writes AS SELECT 1 AS n")
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.create_task(task.step_on(connection, "write", write))
            row = await (await connection.execute("SELECT sum(n) FROM writes")).fetchone()
            assert row is not None
            return int(row[0])

    handle = await client.enqueue(save.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=5)
        assert result is not None and result.result == 1
        assert (await anext(handle.watch())).checkpoints == []
    finally:
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_step_on_rolls_back_to_the_savepoint_on_failure_or_a_lost_race() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-race-{os.urandom(8).hex()}")

    class EmptyResult(LookupError):
        def __bool__(self) -> bool:
            return False

    failure = EmptyResult("operation failed")
    assert not failure

    @registry.task("step.race", retry_delay=None)
    async def race(task: Task, payload: None) -> JSONValue:
        async with await AsyncConnection.connect(database_url, autocommit=True) as connection:

            async def fail() -> JSONValue:
                await connection.execute("INSERT INTO writes VALUES ('failed')")
                raise failure

            async def invalid() -> int:
                await connection.execute("INSERT INTO writes VALUES ('invalid')")
                return 2**64

            async def suspend() -> None:
                raise pgtask.TaskSuspended("not a durable call")

            async def oversized() -> str:
                await connection.execute("INSERT INTO writes VALUES ('oversized')")
                return "x" * 1_048_576

            async def lose_race() -> JSONValue:
                await connection.execute("INSERT INTO writes VALUES ('lost')")
                # A second connection commits between the first connection's read and write.
                async with await AsyncConnection.connect(database_url) as other:

                    async def win() -> None:
                        return None

                    async with other.transaction():
                        await task.step_on(other, "race", win)
                return None

            with pytest.raises(ValueError, match="open transaction"):
                await task.step_on(connection, "outside", fail)
            async with connection.transaction():
                await connection.execute("CREATE TEMP TABLE writes (label text)")
                await connection.execute("INSERT INTO writes VALUES ('kept')")
                with pytest.raises(ValueError, match="step name"):
                    await task.step_on(connection, "bad name", fail)
                with pytest.raises(ValueError, match="occurrence"):
                    await task.step_on(connection, "bad", fail, occurrence=-1)
                with pytest.raises(LookupError, match="operation failed") as raised:
                    await task.step_on(connection, "fail", fail)
                assert raised.value is failure
                with pytest.raises(pgtask.NonRetryableError, match="step returned invalid JSON"):
                    await task.step_on(connection, "invalid", invalid)
                with pytest.raises(RuntimeError, match="TaskSuspended"):
                    await task.step_on(connection, "suspend", suspend)
                with pytest.raises(pgtask.NonRetryableError, match="1048576 byte limit"):
                    await task.step_on(connection, "oversized", oversized)
                assert await task.step_on(connection, "race", lose_race) is None
                assert await task.step_on(connection, "race", fail) is None
            rows = await (await connection.execute("SELECT label FROM writes")).fetchall()
            return [row[0] for row in rows]

    handle = await client.enqueue(race.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=5)
        assert result is not None and result.result == ["kept"]
        update = await anext(handle.watch())
        assert [(c.step_name, c.value) for c in update.checkpoints] == [("race", None)]
    finally:
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_step_on_treats_postgres_program_and_stack_limits_as_non_retryable() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    suffix = os.urandom(8).hex()
    registry = TaskRegistry(f"python-step-limit-{suffix}")
    program_step = f"limit-{suffix}-program"
    stack_step = f"limit-{suffix}-stack"
    fn_name = f"pgtask.reject_limit_{suffix}"
    trigger_name = f"reject_limit_{suffix}"

    @registry.task("step.limit", retry_delay=0.001)
    async def check_limits(task: Task, payload: None) -> list[str]:
        async with await AsyncConnection.connect(database_url, autocommit=True) as connection:

            async def write_program() -> str:
                await connection.execute("INSERT INTO writes VALUES ('program')")
                return "x"

            async def write_stack() -> str:
                await connection.execute("INSERT INTO writes VALUES ('stack')")
                return "x"

            async with connection.transaction():
                await connection.execute("CREATE TEMP TABLE writes (label text)")
                await connection.execute("INSERT INTO writes VALUES ('kept')")
                with pytest.raises(pgtask.NonRetryableError, match="268435455 bytes"):
                    await task.step_on(connection, program_step, write_program)
                with pytest.raises(pgtask.NonRetryableError, match="stack depth limit exceeded"):
                    await task.step_on(connection, stack_step, write_stack)
            rows = await (await connection.execute("SELECT label FROM writes")).fetchall()
            return [row[0] for row in rows]

    async with await AsyncConnection.connect(database_url, autocommit=True) as admin:
        await admin.execute(
            f"""
            CREATE FUNCTION {fn_name}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.step_name = '{program_step}' THEN
                    RAISE EXCEPTION 'total size of jsonb object elements exceeds the maximum of 268435455 bytes'
                        USING ERRCODE = '54000';
                ELSIF NEW.step_name = '{stack_step}' THEN
                    RAISE EXCEPTION 'stack depth limit exceeded'
                        USING ERRCODE = '54001';
                END IF;
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER {trigger_name}
                BEFORE INSERT ON pgtask.checkpoints
                FOR EACH ROW EXECUTE FUNCTION {fn_name}();
            """
        )
        worker = Worker(database_url, registry)
        running = asyncio.create_task(worker.run())
        try:
            handle = await client.enqueue(check_limits.request(None))
            result = await handle.result(timeout=5)
            assert result is not None and result.result == ["kept"]
        finally:
            worker.shutdown()
            await running
            await admin.execute(f"DROP TRIGGER IF EXISTS {trigger_name} ON pgtask.checkpoints")
            await admin.execute(f"DROP FUNCTION IF EXISTS {fn_name}()")


@pytest.mark.anyio
@pytest.mark.parametrize("isolation", [IsolationLevel.REPEATABLE_READ, IsolationLevel.SERIALIZABLE])
async def test_step_on_replays_after_retrying_a_serialization_failure(isolation: IsolationLevel) -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-isolation-{os.urandom(8).hex()}")

    @registry.task("step.isolation", retry_delay=None)
    async def race(task: Task, payload: None) -> str:
        async with await AsyncConnection.connect(database_url, autocommit=True) as connection:
            await connection.set_isolation_level(isolation)
            await connection.execute("CREATE TEMP TABLE writes (n integer)")

            async def win() -> str:
                return "winner"

            async def lose() -> str:
                await connection.execute("INSERT INTO writes VALUES (1)")
                async with await AsyncConnection.connect(database_url) as other, other.transaction():
                    await task.step_on(other, "race", win)
                return "loser"

            with pytest.raises(SerializationFailure):
                async with connection.transaction():
                    await task.step_on(connection, "race", lose)
            async with connection.transaction():
                assert await (await connection.execute("SELECT * FROM writes")).fetchall() == []
                return await task.step_on(connection, "race", lose)

    handle = await client.enqueue(race.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=5)
        assert result is not None and result.result == "winner"
    finally:
        worker.shutdown()
        await running


@pytest.mark.anyio
async def test_step_on_lost_lease_discards_the_application_write() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    registry = TaskRegistry(f"python-step-lease-{os.urandom(8).hex()}")
    checked = asyncio.Event()

    @registry.task("step.lease", retry_delay=None)
    async def cancel(task: Task, payload: None) -> None:
        async with await AsyncConnection.connect(database_url) as connection:

            async def write() -> None:
                await connection.execute("INSERT INTO writes VALUES (1)")
                assert await client.cancel(task.id)

            async with connection.transaction():
                await connection.execute("CREATE TEMP TABLE writes (n integer)")
                with pytest.raises(RuntimeError, match="lease is no longer active"):
                    await task.step_on(connection, "write", write)
                assert await (await connection.execute("SELECT * FROM writes")).fetchall() == []
            checked.set()

    handle = await client.enqueue(cancel.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(checked.wait(), timeout=5)
        update = await anext(handle.watch())
        assert update.state == "cancelled" and update.checkpoints == []
    finally:
        worker.shutdown()
        await running


class LookupFailed(Exception):
    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


@pytest.mark.anyio
async def test_step_raises_the_operations_own_exception() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    registry = TaskRegistry(f"python-step-exception-{os.urandom(8).hex()}")
    root = KeyError("report-123")

    async def lookup() -> JSONValue:
        raise LookupFailed("report is gone", status=404) from root

    @registry.task("step.original", retry_delay=None)
    async def original(task: Task, payload: None) -> JSONValue:
        with pytest.raises(LookupFailed) as caught:
            await task.step("lookup", lookup)
        return {
            "status": caught.value.status,
            "same_cause": caught.value.__cause__ is root,
            "frames": [frame.name for frame in traceback.extract_tb(caught.value.__traceback__)],
        }

    async def suspend() -> JSONValue:
        raise pgtask.TaskSuspended("not a durable call")

    @registry.task("step.suspended", retry_delay=None)
    async def suspended(task: Task, payload: None) -> JSONValue:
        with pytest.raises(RuntimeError) as caught:
            await task.step("suspend", suspend)
        return str(caught.value)

    first = await client.enqueue(original.request(None))
    second = await client.enqueue(suspended.request(None))
    worker = Worker(database_url, registry, concurrency=2)
    running = asyncio.create_task(worker.run())
    outcomes = [await first.result(timeout=5), await second.result(timeout=5)]
    worker.shutdown()
    await running

    assert outcomes[0] is not None
    assert outcomes[0].state == "succeeded"
    result = cast(dict[str, JSONValue], outcomes[0].result)
    assert result["status"] == 404
    assert result["same_cause"] is True
    assert "lookup" in cast(list[str], result["frames"])
    assert outcomes[1] is not None
    assert outcomes[1].result == "TaskSuspended: not a durable call"


@pytest.mark.anyio
async def test_step_value_over_the_checkpoint_limit_fails_the_task_without_running_the_step_again() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    registry = TaskRegistry(f"python-step-size-{os.urandom(8).hex()}")
    step_runs = 0
    raised: list[str] = []

    @registry.task("step.sized", retry_delay=0.001)
    async def sized(task: Task, characters: int) -> str:
        async def fetch() -> str:
            nonlocal step_runs
            step_runs += 1
            return "x" * characters

        try:
            await task.step("fetch", fetch)
        except pgtask.NonRetryableError as error:
            raised.append(str(error))
            raise
        return "done"

    # The two quotes of the JSON string count towards the 1 MiB limit.
    fits = await client.enqueue(sized.request(1_048_574))
    too_large = await client.enqueue(sized.request(1_048_575))
    worker = Worker(database_url, registry, concurrency=2)
    running = asyncio.create_task(worker.run())
    outcomes = [await fits.result(timeout=10), await too_large.result(timeout=10)]
    worker.shutdown()
    await running

    message = "the value of step `fetch` occurrence 0 is 1048577 bytes, over the 1048576 byte checkpoint limit"
    assert outcomes[0] is not None
    assert (outcomes[0].state, outcomes[0].result) == ("succeeded", "done")
    assert outcomes[1] is not None
    assert outcomes[1].state == "failed"
    assert outcomes[1].error == {
        "type": "handler_error",
        "message": f"NonRetryableError: {message}",
        "retryable": False,
    }
    assert raised == [message]
    assert step_runs == 2


@pytest.mark.anyio
async def test_spawn_of_a_child_postgres_rejects_fails_the_parent_without_running_it_again() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    registry = TaskRegistry(f"python-spawn-size-{os.urandom(8).hex()}")
    parent_runs = 0
    raised: list[str] = []

    @registry.task("spawn.parent", retry_delay=0.001)
    async def parent(task: Task, payload: None) -> str:
        nonlocal parent_runs
        parent_runs += 1
        # One byte over the 1 MiB payload limit, counting the two quotes of the JSON string.
        child: EnqueueRequest[JSONValue] = EnqueueRequest(
            "spawn.child", "x" * 1_048_575, queue_name=registry.queue_name
        )
        try:
            return await task.spawn("spawn", child)
        except pgtask.NonRetryableError as error:
            raised.append(str(error))
            raise

    handle = await client.enqueue(parent.request(None))
    worker = Worker(database_url, registry)
    running = asyncio.create_task(worker.run())
    outcome = await handle.result(timeout=10)
    worker.shutdown()
    await running

    assert outcome is not None
    assert outcome.state == "failed"
    error = cast(dict[str, JSONValue], outcome.error)
    assert (error["type"], error["retryable"]) == ("handler_error", False)
    assert error["message"] == f"NonRetryableError: {raised[0]}"
    assert "tasks_payload_size_check" in raised[0]
    assert parent_runs == 1


@pytest.mark.anyio
async def test_python_handler_receives_trace_context_and_cancellation() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    queue_name = f"python-cancel-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    started = asyncio.Event()
    cancelled = asyncio.Event()
    trace_id = 0x4BF92F3577B34DA6A3CE929D0E0E4736

    @registry.task("python.cancel")
    async def block(task: Task, payload: dict[str, JSONValue]) -> JSONValue:
        assert task.id
        assert payload == {}
        assert get_current_span().get_span_context().trace_id == trace_id
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return None  # pragma: no cover - cancellation is the behavior under test

    worker = Worker(
        database_url,
        registry,
        concurrency=1,
        poll_interval=30.0,
        lease_duration=0.15,
    )
    running = asyncio.create_task(worker.run())
    span = NonRecordingSpan(
        SpanContext(
            trace_id=trace_id,
            span_id=0x00F067AA0BA902B7,
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            trace_state=TraceState(),
        )
    )
    token = attach_context(set_span_in_context(span))
    try:
        task = await client.enqueue(block.request({}))
    finally:
        detach_context(token)
    await asyncio.wait_for(started.wait(), timeout=1)
    assert await task.cancel()
    await asyncio.wait_for(cancelled.wait(), timeout=1)
    result = await task.result(timeout=1)
    assert result is not None
    assert result.state == "cancelled"
    worker.shutdown()
    await running


@pytest.mark.anyio
async def test_python_handler_uses_durable_workflow_operations() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    queue_name = f"python-durable-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    waiting = asyncio.Event()
    step_calls = 0
    runs: list[tuple[int, int]] = []

    @registry.task("python.durable-child")
    async def child(task: Task, payload: dict[str, int]) -> int:
        assert task.attempt == 1
        assert task.parent_task_id is not None
        return payload["value"] * 2

    @registry.task("python.durable-parent")
    async def parent(task: Task, payload: dict[str, int]) -> JSONValue:
        assert task.parent_task_id is None
        runs.append((task.attempt, task.failed_attempts))

        async def checkpointed_value() -> int:
            nonlocal step_calls
            step_calls += 1
            return payload["value"]

        value = await task.step("read-value", checkpointed_value)
        await task.sleep_for("brief-delay", 0.01)
        await task.sleep_until("absolute-delay", datetime.now(timezone.utc) + timedelta(milliseconds=10))
        waiting.set()
        approval = await task.wait_for_signal("approval-wait", "approval", timeout=1.0)
        child_id = await task.spawn("spawn-child", child.request({"value": value}))
        child_result = cast(
            dict[str, JSONValue],
            await task.wait_for_result("wait-for-child", child_id, timeout=1.0),
        )
        return {"approval": approval, "child": child_result}

    worker = Worker(database_url, registry, concurrency=1, poll_interval=30.0)
    running = asyncio.create_task(worker.run())
    task = await client.enqueue(parent.request({"value": 21}))
    await asyncio.wait_for(waiting.wait(), timeout=2)
    assert await task.signal("approval", {"approved": True}) == {"approved": True}
    result = await task.result(timeout=3)
    assert result is not None
    assert result.state == "succeeded"
    assert result.result == {
        "approval": {"approved": True},
        "child": {"error": None, "result": 42, "state": "succeeded"},
    }
    assert step_calls == 1
    # Every resume is a new claim with a higher attempt, and none of them is a failure.
    assert [attempt for attempt, _ in runs] == list(range(1, len(runs) + 1))
    assert len(runs) > 1
    assert {failed for _, failed in runs} == {0}
    worker.shutdown()
    await running


@pytest.mark.anyio
async def test_ambient_task_is_reachable_from_any_frame_below_the_handler() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    started = asyncio.Event()
    observed: dict[str, tuple[str, str]] = {}

    async def deep_frame() -> str:
        ambient = pgtask.get_current_task()
        assert ambient is not None
        return ambient.id

    @registry.task("python.ambient")
    async def ambient(task: Task, payload: dict[str, JSONValue]) -> JSONValue:
        if payload["wait"]:
            started.set()
            await asyncio.sleep(0.2)
        observed[task.id] = (await deep_frame(), await task.step("inside-step", deep_frame))
        return {"id": task.id}

    assert pgtask.get_current_task() is None
    worker = Worker(database_url, registry, concurrency=2, poll_interval=30.0)
    slow = await client.enqueue(ambient.request({"wait": True}))
    running = asyncio.create_task(worker.run())
    await asyncio.wait_for(started.wait(), timeout=5)
    fast = await client.enqueue(ambient.request({"wait": False}))
    for handle in (fast, slow):
        result = await handle.result(timeout=10)
        assert result is not None
        assert result.state == "succeeded"
    assert observed == {fast.id: (fast.id, fast.id), slow.id: (slow.id, slow.id)}
    assert pgtask.get_current_task() is None
    worker.shutdown()
    await running


@pytest.mark.anyio
@pytest.mark.parametrize("retention_enabled", [True, False])
async def test_python_worker_retention_options_are_honoured(retention_enabled: bool) -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-retention-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    ran: list[str] = []

    @registry.task("python.retained")
    async def retained(task: Task, payload: None) -> None:
        assert payload is None
        ran.append(task.id)

    async with await AsyncConnection.connect(database_url, autocommit=True) as connection:

        async def count(state: str | None = None) -> int:
            cursor = await connection.execute(
                "SELECT count(*)::integer FROM pgtask.task_view WHERE queue_name = %s AND state = COALESCE(%s, state)",
                (queue_name, state),
            )
            row = await cursor.fetchone()
            assert row is not None
            return cast(int, row[0])

        async def until(state: str | None, expected: int) -> None:
            while await count(state) != expected:
                await asyncio.sleep(0.01)

        # Terminal tasks in this queue expire as soon as they finish. Their results are never read,
        # because retention may delete a task before anyone looks at it.
        await connection.execute("SELECT pgtask.put_queue(%s, 0, 0, NULL, 300)", (queue_name,))
        for _ in range(3):
            await client.enqueue(retained.request(None))
        assert await count() == 3
        worker = Worker(
            database_url,
            registry,
            retention_enabled=retention_enabled,
            retention_batch_size=1,
            retention_interval=0.05,
        )
        running = asyncio.create_task(worker.run())
        try:
            if retention_enabled:
                # Batches of one, drained in a tick, remove all three finished tasks.
                await asyncio.wait_for(until(None, 0), timeout=5)
                assert len(ran) == 3
            else:
                await asyncio.wait_for(until("succeeded", 3), timeout=5)
                # Several retention intervals pass and nothing is deleted.
                await asyncio.sleep(0.3)
                assert await count("succeeded") == 3
        finally:
            worker.shutdown()
            await running


@pytest.mark.anyio
@pytest.mark.parametrize("stop", ["shutdown", "cancel"])
async def test_python_worker_releases_unfinished_tasks_after_shutdown_grace(stop: str) -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-release-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    started = asyncio.Event()

    @registry.task("python.slow")
    async def slow(task: Task, payload: None) -> None:
        assert payload is None
        started.set()
        await asyncio.sleep(60)

    handle = await client.enqueue(slow.request(None, max_attempts=1))
    worker = Worker(database_url, registry, lease_duration=60.0, shutdown_grace=0.2)
    running = asyncio.create_task(worker.run())
    await asyncio.wait_for(started.wait(), timeout=5)
    stopping = asyncio.get_running_loop().time()
    if stop == "shutdown":
        worker.shutdown()
        await asyncio.wait_for(running, timeout=5)
    else:
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(running, timeout=5)
    # The grace period, not the 30 second default, bounded the stop.
    assert asyncio.get_running_loop().time() - stopping < 5

    released = await handle.inspect()
    assert released is not None
    assert released.state == "pending"
    connection = await AsyncConnection.connect(database_url)
    cursor = await connection.execute(
        "SELECT failed_attempts, (SELECT state FROM pgtask.attempt_view WHERE task_id = tasks.id) "
        "FROM pgtask.tasks WHERE id = %s",
        (handle.id,),
    )
    assert await cursor.fetchone() == (0, "released")
    await connection.close()


@pytest.mark.anyio
async def test_python_concurrency_limits_across_workers_and_transactional_enqueue() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()
    queue_name = f"python-conc-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)

    in_flight = 0
    peak_in_flight = 0
    seen: list[tuple[str | None, int | None]] = []

    @registry.task("python.limited")
    async def limited(task: Task, payload: dict[str, int]) -> int:
        nonlocal in_flight, peak_in_flight
        seen.append((task.concurrency_key, task.concurrency_limit))
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        try:
            await asyncio.sleep(0.05)
            return payload["index"]
        finally:
            in_flight -= 1

    await client.set_concurrency_limit(queue_name, "openrouter/kimi-k2.6", 2)
    with pytest.raises(ValueError):
        await client.set_concurrency_limit(queue_name, "openrouter/kimi-k2.6", 0)

    handles: list[Any] = list(
        await client.enqueue_many(
            [
                limited.request({"index": index}, concurrency_key="openrouter/kimi-k2.6", concurrency_limit=2)
                for index in range(5)
            ]
        )
    )

    async with await AsyncConnection.connect(database_url) as connection:
        with pytest.raises(ValueError, match="max_attempts must be between 1 and 65535"):
            await Client.enqueue_on(
                cast(TransactionConnection, connection),
                limited.request({"index": 98}, max_attempts=65536),
            )
        with pytest.raises(ValueError, match="max_attempts must be between 1 and 65535"):
            await Client.enqueue_many_on(
                cast(BatchTransactionConnection, connection),
                [limited.request({"index": 98}, max_attempts=65536)],
            )
        with pytest.raises(ValueError, match="concurrency_limit requires concurrency_key"):
            await Client.enqueue_on(
                cast(TransactionConnection, connection),
                limited.request({"index": 99}, concurrency_limit=1),
            )
        with pytest.raises(ValueError, match="concurrency_limit requires concurrency_key"):
            await Client.enqueue_many_on(
                cast(BatchTransactionConnection, connection),
                [limited.request({"index": 99}, concurrency_limit=1)],
            )
        async with connection.transaction():
            tx_task_id, tx_created = await Client.enqueue_on(
                cast(TransactionConnection, connection),
                limited.request({"index": 5}, concurrency_key="openrouter/kimi-k2.6", concurrency_limit=2),
            )
            assert tx_created is True
            handles.append(client.task(tx_task_id))
            batch_rows = await Client.enqueue_many_on(
                cast(BatchTransactionConnection, connection),
                [limited.request({"index": 6}, concurrency_key="openrouter/kimi-k2.6", concurrency_limit=2)],
            )
            assert len(batch_rows) == 1 and batch_rows[0][1] is True
            handles.append(client.task(batch_rows[0][0]))

    worker_a = Worker(database_url, registry, concurrency=4, poll_interval=30.0)
    worker_b = Worker(database_url, registry, concurrency=4, poll_interval=30.0)
    run_a = asyncio.create_task(worker_a.run())
    run_b = asyncio.create_task(worker_b.run())
    try:
        results = await asyncio.gather(*(handle.result(timeout=10.0) for handle in handles))
    finally:
        worker_a.shutdown()
        worker_b.shutdown()
        await asyncio.gather(run_a, run_b)

    assert all(result is not None and result.state == "succeeded" for result in results)
    assert peak_in_flight <= 2
    assert len(seen) == 7
    assert all(item == ("openrouter/kimi-k2.6", 2) for item in seen)
    assert await client.delete_concurrency_limit(queue_name, "openrouter/kimi-k2.6") is True
    assert await client.delete_concurrency_limit(queue_name, "openrouter/kimi-k2.6") is False


@pytest.mark.anyio
async def test_python_worker_supports_exponential_backoff() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()

    queue_name = f"python-backoff-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)

    attempts: list[int] = []

    @registry.task(
        "python.exponential",
        retry_delay={"base_delay": 0.005, "factor": 2, "max_delay": 0.02},
    )
    async def exp_task(task: Task, payload: None) -> int:
        assert payload is None
        attempts.append(task.attempt)
        if task.attempt < 3:
            raise RuntimeError("rate limited")
        return task.attempt

    @registry.task("python.exponential-defaults", retry_delay={})
    async def default_exp_task(task: Task, payload: None) -> int:
        assert payload is None
        return task.attempt

    for bad_delay in (
        ExponentialBackoff(base_delay=-1.0),
        ExponentialBackoff(factor=0),
        ExponentialBackoff(base_delay=5.0, max_delay=1.0),
        cast(ExponentialBackoff, {"unknown": 1}),
    ):
        invalid = TaskRegistry()
        invalid.task("invalid.backoff", retry_delay=bad_delay)(default_exp_task.handler)
        with pytest.raises(ValueError):
            Worker(database_url, invalid)

    handle = await client.enqueue(exp_task.request(None))
    default_handle = await client.enqueue(default_exp_task.request(None))

    worker = Worker(database_url, registry, concurrency=2, poll_interval=30.0)
    running = asyncio.create_task(worker.run())
    try:
        result = await handle.result(timeout=5.0)
        default_result = await default_handle.result(timeout=5.0)
    finally:
        worker.shutdown()
        await running

    assert result is not None and result.state == "succeeded" and result.result == 3
    assert default_result is not None and default_result.state == "succeeded" and default_result.result == 1
    assert attempts == [1, 2, 3]

    async with await AsyncConnection.connect(database_url) as connection:
        cursor = await connection.execute(
            """
            SELECT task_name, retry_kind, retry_base_delay_milliseconds, retry_factor, retry_max_delay_milliseconds
            FROM pgtask.handler_policies
            WHERE queue_name = %s
            ORDER BY task_name
            """,
            (queue_name,),
        )
        rows = await cursor.fetchall()
    assert rows == [
        ("python.exponential", "exponential", 5, 2, 20),
        ("python.exponential-defaults", "exponential", 1000, 2, 60000),
    ]


@pytest.mark.anyio
async def test_batch_results_and_acquire_timeout() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    with pytest.raises(ValueError, match="acquire_timeout must be positive"):
        await Client.connect(database_url, acquire_timeout=0.0)
    with pytest.raises(ValueError):
        await Client.connect(database_url, acquire_timeout=-1.0)

    client = await Client.connect(database_url, max_query_connections=2, acquire_timeout=5.0)
    await client.migrate()
    queue_name = f"python-batch-results-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)

    @registry.task("python.square")
    async def square(task: Task, payload: int) -> int:
        assert task.queue_name == queue_name
        return payload * payload

    with pytest.raises(ValueError, match="acquire_timeout must be positive"):
        Worker(database_url, registry, acquire_timeout=0.0)

    handles = await client.enqueue_many([square.request(index) for index in range(6)])
    missing_id = "00000000-0000-0000-0000-000000000000"

    initial = await client.task_results([handles[0], handles[1].id, missing_id])
    assert initial[0] is not None and initial[0].state == "pending"
    assert initial[1] is not None and initial[1].state == "pending"
    assert initial[2] is None

    timed_out = await client.wait_results([handles[0], missing_id], timeout=0.05)
    assert timed_out == [None, None]

    worker = Worker(database_url, registry, concurrency=3, acquire_timeout=5.0)
    running = asyncio.create_task(worker.run())
    try:
        results = await client.wait_results([*handles, missing_id], timeout=5.0)
    finally:
        worker.shutdown()
        await running

    assert len(results) == 7
    for index, result in enumerate(results[:6]):
        assert result is not None
        assert result.state == "succeeded"
        assert result.result == index * index
    assert results[6] is None

    fetched = await client.task_results(handles)
    assert fetched == results[:6]


@pytest.mark.anyio
async def test_client_schedule_crud_and_validation() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()

    queue_name = f"python-schedule-{os.urandom(8).hex()}"
    request: EnqueueRequest[JSONValue] = EnqueueRequest(
        "python.scheduled",
        {"source": "interval"},
        queue_name=queue_name,
        priority=7,
        max_attempts=3,
        headers={"team": "billing"},
    )

    with pytest.raises(ValueError, match="exactly one of cron or interval"):
        ScheduleConfig("missing-trigger", request)
    with pytest.raises(ValueError, match="exactly one of cron or interval"):
        ScheduleConfig("both-triggers", request, cron="0 */5 * * * *", interval=timedelta(seconds=10))
    with pytest.raises(ValueError, match="greater than zero"):
        ScheduleConfig("zero-interval", request, interval=timedelta(0))
    with pytest.raises(ValueError, match="greater than zero"):
        ScheduleConfig("negative-interval", request, interval=timedelta(seconds=-1))
    with pytest.raises(ValueError, match="whole-millisecond precision"):
        ScheduleConfig("subms-interval", request, interval=timedelta(microseconds=500))
    with pytest.raises(ValueError, match="unknown misfire_policy"):
        ScheduleConfig("bad-policy", request, interval=timedelta(seconds=10), misfire_policy=cast(Any, "drop"))
    with pytest.raises(ValueError, match="catch_up_limit must be between 1 and 65535"):
        ScheduleConfig("missing-limit", request, interval=timedelta(seconds=10), misfire_policy="catch_up")
    with pytest.raises(ValueError, match="catch_up_limit must be between 1 and 65535"):
        ScheduleConfig(
            "zero-limit", request, interval=timedelta(seconds=10), misfire_policy="catch_up", catch_up_limit=0
        )
    with pytest.raises(ValueError, match="catch_up_limit must be between 1 and 65535"):
        ScheduleConfig(
            "huge-limit", request, interval=timedelta(seconds=10), misfire_policy="catch_up", catch_up_limit=65536
        )
    with pytest.raises(ValueError, match="only valid when misfire_policy is 'catch_up'"):
        ScheduleConfig(
            "extra-limit", request, interval=timedelta(seconds=10), misfire_policy="latest", catch_up_limit=2
        )

    with pytest.raises(ValueError):
        await client.put_schedule(ScheduleConfig("bad name", request, interval=timedelta(seconds=10)))
    with pytest.raises(ValueError):
        await client.put_schedule(ScheduleConfig("bad-id", request, interval=timedelta(seconds=10), id="not-a-uuid"))
    with pytest.raises(ValueError):
        await client.put_schedule(ScheduleConfig("five-field-cron", request, cron="0 * * * *"))
    with pytest.raises(ValueError):
        await client.put_schedule(ScheduleConfig("feb-30-cron", request, cron="0 0 0 30 2 *"))
    with pytest.raises(ValueError):
        await client.put_schedule(
            ScheduleConfig("naive-start", request, interval=timedelta(seconds=10), start_at=datetime(2026, 1, 1))
        )
    with pytest.raises(ValueError):
        await client.put_schedule(
            ScheduleConfig(
                "zero-attempts",
                EnqueueRequest("python.scheduled", {}, queue_name=queue_name, max_attempts=0),
                interval=timedelta(seconds=10),
            )
        )
    with pytest.raises(ValueError):
        await client.get_schedule("not-a-uuid")
    with pytest.raises(ValueError):
        await client.pause_schedule("not-a-uuid")
    with pytest.raises(ValueError):
        await client.resume_schedule("not-a-uuid")
    with pytest.raises(ValueError):
        await client.delete_schedule("not-a-uuid")

    missing_id = str(uuid.uuid4())
    assert await client.get_schedule(missing_id) is None
    assert await client.pause_schedule(missing_id) is None
    assert await client.resume_schedule(missing_id) is None
    assert await client.delete_schedule(missing_id) is False

    start_at = (datetime.now(timezone.utc) + timedelta(hours=1)).replace(microsecond=123000)
    interval_config = ScheduleConfig(
        name=f"interval-{os.urandom(6).hex()}",
        task=request,
        interval=timedelta(seconds=10),
        misfire_policy="catch_up",
        catch_up_limit=2,
        start_at=start_at,
    )
    cron_config = ScheduleConfig(
        name=f"cron-{os.urandom(6).hex()}",
        task=EnqueueRequest("python.scheduled", {"source": "cron"}, queue_name=queue_name),
        cron="0 */5 * * * *",
    )
    created_ids: list[str] = []
    try:
        span = NonRecordingSpan(
            SpanContext(
                trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
                span_id=0x00F067AA0BA902B7,
                is_remote=False,
                trace_flags=TraceFlags(TraceFlags.SAMPLED),
                trace_state=TraceState(),
            )
        )
        token = attach_context(set_span_in_context(span))
        try:
            created = await client.put_schedule(interval_config)
        finally:
            detach_context(token)
        created_ids.append(created.id)
        assert created.name == interval_config.name
        assert created.cron is None
        assert created.interval == timedelta(seconds=10)
        assert created.misfire_policy == "catch_up"
        assert created.catch_up_limit == 2
        assert created.next_run_at == start_at
        assert created.paused_at is None
        assert created.task == EnqueueRequest(
            "python.scheduled",
            {"source": "interval"},
            queue_name=queue_name,
            handler_version=1,
            priority=7,
            max_attempts=3,
            headers={"team": "billing"},
        )

        reconciled = await client.put_schedule(interval_config)
        assert reconciled.id == created.id
        assert reconciled.updated_at == created.updated_at

        fetched = await client.get_schedule(created.id)
        assert fetched == created

        updated = await client.put_schedule(
            ScheduleConfig(
                name=interval_config.name,
                task=EnqueueRequest("python.scheduled", {"source": "updated"}, queue_name=queue_name),
                interval=timedelta(seconds=20),
                misfire_policy="skip",
                start_at=start_at,
            )
        )
        assert updated.id == created.id
        assert updated.interval == timedelta(seconds=20)
        assert updated.misfire_policy == "skip"
        assert updated.catch_up_limit is None
        assert updated.task.payload == {"source": "updated"}

        paused = await client.pause_schedule(created.id)
        assert paused is not None
        assert paused.paused_at is not None

        resumed = await client.resume_schedule(created.id)
        assert resumed is not None
        assert resumed.paused_at is None

        cron_schedule = await client.put_schedule(cron_config)
        created_ids.append(cron_schedule.id)
        assert cron_schedule.cron == "0 */5 * * * *"
        assert cron_schedule.interval is None
        assert cron_schedule.misfire_policy == "latest"
        assert cron_schedule.catch_up_limit is None
        assert cron_schedule.next_run_at > datetime.now(timezone.utc)

        assert await client.delete_schedule(created.id) is True
        assert await client.delete_schedule(created.id) is False
        assert await client.get_schedule(created.id) is None
    finally:
        for schedule_id in created_ids:
            await client.delete_schedule(schedule_id)


@pytest.mark.anyio
async def test_worker_runs_declared_and_dynamic_schedules_with_scheduled_for() -> None:
    database_url = os.environ["PGTASK_DATABASE_URL"]
    client = await Client.connect(database_url)
    await client.migrate()

    queue_name = f"python-sched-worker-{os.urandom(8).hex()}"
    registry = TaskRegistry(queue_name)
    observed: dict[str, datetime | None] = {}
    both_ran = asyncio.Event()

    @registry.task("python.scheduled-job")
    async def scheduled_job(task: Task, payload: dict[str, str]) -> str:
        observed[payload["kind"]] = task.scheduled_for
        if len(observed) == 2:
            both_ran.set()
        return payload["kind"]

    with pytest.raises(ValueError, match="targets another queue or an unregistered handler"):
        Worker(
            database_url,
            registry,
            declared_schedules=[
                ScheduleConfig(
                    name="wrong-queue",
                    task=EnqueueRequest("python.scheduled-job", {}, queue_name="other-queue"),
                    interval=timedelta(hours=1),
                )
            ],
        )
    with pytest.raises(ValueError, match="targets another queue or an unregistered handler"):
        Worker(
            database_url,
            registry,
            declared_schedules=[
                ScheduleConfig(
                    name="wrong-task",
                    task=EnqueueRequest("python.unknown", {}, queue_name=queue_name),
                    interval=timedelta(hours=1),
                )
            ],
        )
    with pytest.raises(ValueError):
        Worker(
            database_url,
            registry,
            declared_schedules=[
                ScheduleConfig(
                    name="invalid-cron",
                    task=scheduled_job.request({"kind": "bad"}),
                    cron="0 * * * *",
                )
            ],
        )

    declared_id = str(uuid.uuid4())
    declared_start = (datetime.now(timezone.utc) + timedelta(milliseconds=100)).replace(microsecond=0)
    declared = ScheduleConfig(
        id=declared_id,
        name=f"declared-{os.urandom(6).hex()}",
        task=scheduled_job.request({"kind": "declared"}),
        interval=timedelta(hours=1),
        start_at=declared_start,
    )
    worker = Worker(database_url, registry, declared_schedules=[declared])
    running = asyncio.create_task(worker.run())
    dynamic_id: str | None = None
    try:
        dynamic_start = (datetime.now(timezone.utc) + timedelta(milliseconds=150)).replace(microsecond=873590)
        dynamic = await client.put_schedule(
            ScheduleConfig(
                name=f"dynamic-{os.urandom(6).hex()}",
                task=scheduled_job.request({"kind": "dynamic"}),
                interval=timedelta(hours=1),
                start_at=dynamic_start,
            )
        )
        dynamic_id = dynamic.id
        await asyncio.wait_for(both_ran.wait(), timeout=10.0)
        assert observed == {"declared": declared_start, "dynamic": dynamic_start}
        assert await client.get_schedule(declared_id) is not None
    finally:
        worker.shutdown()
        await running
        await client.delete_schedule(declared_id)
        if dynamic_id is not None:
            await client.delete_schedule(dynamic_id)
