from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

from opentelemetry.context import attach, detach
from opentelemetry.propagate import extract, inject
from typing_extensions import Literal, Protocol, TypeAlias, TypedDict  # noqa: UP035

from pgtask import _native

if TYPE_CHECKING:
    from psycopg import AsyncConnection

JSONValue: TypeAlias = None | bool | int | float | str | list["JSONValue"] | dict[str, "JSONValue"]
TaskState: TypeAlias = Literal["pending", "running", "waiting", "succeeded", "failed", "cancelled"]
MisfirePolicy: TypeAlias = Literal["skip", "latest", "catch_up"]
PayloadT = TypeVar("PayloadT")
ResultT = TypeVar("ResultT")
StepT = TypeVar("StepT")
TaskHandler: TypeAlias = Callable[["Task", PayloadT], Awaitable[ResultT]]

# The default executor may be waiting on locks held by the checkpoint transaction.
_CHECKPOINT_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="pgtask-checkpoint")


class ExponentialBackoff(TypedDict, total=False):
    base_delay: float
    factor: int
    max_delay: float


class TransactionCursor(Protocol):
    async def fetchone(self) -> tuple[str, bool] | None: ...


class TransactionConnection(Protocol):
    async def execute(self, query: str, params: tuple[Any, ...]) -> TransactionCursor: ...


class BatchTransactionCursor(Protocol):
    async def fetchall(self) -> list[tuple[int, str, bool]]: ...


class BatchTransactionConnection(Protocol):
    async def execute(self, query: str, params: tuple[Any, ...]) -> BatchTransactionCursor: ...


@dataclass(frozen=True)
class EnqueueRequest(Generic[ResultT]):
    task_name: str
    payload: JSONValue
    queue_name: str = "default"
    handler_version: int = 1
    run_at: datetime | None = None
    priority: int = 0
    max_attempts: int = 5
    idempotency_key: str | None = None
    headers: dict[str, JSONValue] = field(default_factory=dict)
    concurrency_key: str | None = None
    concurrency_limit: int | None = None


def _submit_checkpoint_codec(codec: Callable[[PayloadT], ResultT], value: PayloadT) -> asyncio.Future[ResultT]:
    context = copy_context()
    return asyncio.get_running_loop().run_in_executor(_CHECKPOINT_EXECUTOR, context.run, codec, value)


def _parse_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _interval_milliseconds(interval: timedelta) -> int:
    total_microseconds = (interval.days * 86_400 + interval.seconds) * 1_000_000 + interval.microseconds
    if total_microseconds <= 0:
        raise ValueError("interval must be greater than zero")
    if total_microseconds % 1_000 != 0:
        raise ValueError("interval must use whole-millisecond precision")
    return total_microseconds // 1_000


def _headers_with_context(headers: dict[str, JSONValue]) -> dict[str, JSONValue]:
    headers = dict(headers)
    inject(cast(dict[str, str], headers))
    return headers


def _request_value(request: EnqueueRequest[Any], *, inject_context: bool = True) -> dict[str, Any]:
    headers = _headers_with_context(request.headers) if inject_context else dict(request.headers)
    return {
        "task_name": request.task_name,
        "payload": request.payload,
        "queue_name": request.queue_name,
        "handler_version": request.handler_version,
        "run_at": request.run_at.isoformat() if request.run_at is not None else None,
        "priority": request.priority,
        "max_attempts": request.max_attempts,
        "idempotency_key": request.idempotency_key,
        "headers": headers,
        "concurrency_key": request.concurrency_key,
        "concurrency_limit": request.concurrency_limit,
    }


@dataclass(frozen=True)
class ScheduleConfig:
    name: str
    task: EnqueueRequest[Any]
    cron: str | None = None
    interval: timedelta | None = None
    misfire_policy: MisfirePolicy = "latest"
    catch_up_limit: int | None = None
    start_at: datetime | None = None
    id: str | None = None

    def __post_init__(self) -> None:
        if (self.cron is None) == (self.interval is None):
            raise ValueError("specify exactly one of cron or interval")
        if self.interval is not None:
            _interval_milliseconds(self.interval)
        if self.misfire_policy not in ("skip", "latest", "catch_up"):
            raise ValueError(f"unknown misfire_policy {self.misfire_policy!r}")
        if self.misfire_policy == "catch_up":
            if self.catch_up_limit is None or not 1 <= self.catch_up_limit <= 65535:
                raise ValueError("catch_up_limit must be between 1 and 65535 when misfire_policy is 'catch_up'")
        elif self.catch_up_limit is not None:
            raise ValueError("catch_up_limit is only valid when misfire_policy is 'catch_up'")


def _schedule_config_value(config: ScheduleConfig) -> dict[str, Any]:
    return {
        "id": config.id,
        "name": config.name,
        "cron": config.cron,
        "interval_milliseconds": _interval_milliseconds(config.interval) if config.interval is not None else None,
        "misfire_policy": config.misfire_policy,
        "catch_up_limit": config.catch_up_limit,
        "task": _request_value(config.task, inject_context=False),
        "start_at": config.start_at.isoformat() if config.start_at is not None else None,
    }


@dataclass(frozen=True)
class Schedule:
    id: str
    name: str
    task: EnqueueRequest[JSONValue]
    cron: str | None
    interval: timedelta | None
    misfire_policy: MisfirePolicy
    catch_up_limit: int | None
    next_run_at: datetime
    paused_at: datetime | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_native(cls, value: dict[str, Any]) -> Schedule:
        task_value = value["task"]
        paused_at = value["paused_at"]
        interval_milliseconds = value["interval_milliseconds"]
        return cls(
            id=str(value["id"]),
            name=str(value["name"]),
            task=EnqueueRequest(
                task_name=str(task_value["task_name"]),
                payload=cast(JSONValue, task_value["payload"]),
                queue_name=str(task_value["queue_name"]),
                handler_version=int(task_value["handler_version"]),
                priority=int(task_value["priority"]),
                max_attempts=int(task_value["max_attempts"]),
                headers=cast(dict[str, JSONValue], task_value["headers"]),
            ),
            cron=str(value["cron"]) if value["cron"] is not None else None,
            interval=(
                timedelta(milliseconds=int(interval_milliseconds)) if interval_milliseconds is not None else None
            ),
            misfire_policy=cast(MisfirePolicy, value["misfire_policy"]),
            catch_up_limit=int(value["catch_up_limit"]) if value["catch_up_limit"] is not None else None,
            next_run_at=_parse_datetime(value["next_run_at"]),
            paused_at=_parse_datetime(paused_at) if paused_at is not None else None,
            created_at=_parse_datetime(value["created_at"]),
            updated_at=_parse_datetime(value["updated_at"]),
        )


@dataclass(frozen=True)
class TaskDefinition(Generic[PayloadT, ResultT]):
    name: str
    queue_name: str
    handler: TaskHandler[PayloadT, ResultT] = field(repr=False)
    handler_version: int = 1
    retry_delay: float | ExponentialBackoff | None = 1.0

    def request(
        self,
        payload: PayloadT,
        *,
        run_at: datetime | None = None,
        priority: int = 0,
        max_attempts: int = 5,
        idempotency_key: str | None = None,
        headers: dict[str, JSONValue] | None = None,
        concurrency_key: str | None = None,
        concurrency_limit: int | None = None,
    ) -> EnqueueRequest[ResultT]:
        return EnqueueRequest(
            task_name=self.name,
            payload=cast(JSONValue, payload),
            queue_name=self.queue_name,
            handler_version=self.handler_version,
            run_at=run_at,
            priority=priority,
            max_attempts=max_attempts,
            idempotency_key=idempotency_key,
            headers={} if headers is None else headers,
            concurrency_key=concurrency_key,
            concurrency_limit=concurrency_limit,
        )


class TaskRegistry:
    def __init__(self, queue_name: str = "default") -> None:
        self.queue_name = queue_name
        self._definitions: dict[tuple[str, int], TaskDefinition[Any, Any]] = {}

    def task(
        self,
        name: str,
        *,
        handler_version: int = 1,
        retry_delay: float | ExponentialBackoff | None = 1.0,
    ) -> Callable[[TaskHandler[PayloadT, ResultT]], TaskDefinition[PayloadT, ResultT]]:
        def decorator(handler: TaskHandler[PayloadT, ResultT]) -> TaskDefinition[PayloadT, ResultT]:
            definition = TaskDefinition(name, self.queue_name, handler, handler_version, retry_delay)
            key = (definition.name, definition.handler_version)
            if key in self._definitions:
                raise ValueError(f"task {definition.name!r} version {definition.handler_version} is already registered")
            self._definitions[key] = definition
            return definition

        return decorator

    @property
    def definitions(self) -> tuple[TaskDefinition[Any, Any], ...]:
        return tuple(self._definitions.values())


@dataclass(frozen=True)
class TaskResult(Generic[ResultT]):
    state: TaskState
    result: ResultT | None
    error: JSONValue
    completed_at: datetime | None

    @classmethod
    def from_native(cls, value: dict[str, Any]) -> TaskResult[ResultT]:
        completed_at = value["completed_at"]
        return cls(
            state=cast(TaskState, value["state"]),
            result=cast(ResultT | None, value["result"]),
            error=value["error"],
            completed_at=_parse_datetime(completed_at) if completed_at is not None else None,
        )


@dataclass(frozen=True)
class Checkpoint:
    step_name: str
    occurrence: int
    value: JSONValue
    created_at: datetime


@dataclass(frozen=True)
class TaskUpdate(Generic[ResultT]):
    state: TaskState
    checkpoints: list[Checkpoint]
    """Every checkpoint the task has recorded so far, oldest first."""
    result: ResultT | None
    error: JSONValue
    completed_at: datetime | None

    @classmethod
    def from_native(cls, value: dict[str, Any], checkpoints: list[Checkpoint]) -> TaskUpdate[ResultT]:
        completed_at = value["completed_at"]
        return cls(
            state=cast(TaskState, value["state"]),
            checkpoints=checkpoints,
            result=cast(ResultT | None, value["result"]),
            error=value["error"],
            completed_at=_parse_datetime(completed_at) if completed_at is not None else None,
        )


@dataclass(frozen=True)
class Task:
    id: str
    parent_task_id: str | None
    queue_name: str
    task_name: str
    handler_version: int
    payload: JSONValue
    headers: dict[str, JSONValue]
    state: TaskState
    attempt: int
    """How many times the task has been claimed, this run included. A resume after a durable sleep, a signal or
    result wait, or a release on shutdown is a new claim, so this is not a count of failures."""
    failed_attempts: int
    """How many earlier runs failed or lost their lease. Only these count against ``max_attempts``: a failure in
    this run is retried only while ``failed_attempts + 1 < max_attempts``."""
    max_attempts: int
    run_at: datetime
    created_at: datetime
    _context: _native.TaskContext = field(repr=False, compare=False)
    concurrency_key: str | None = None
    concurrency_limit: int | None = None
    scheduled_for: datetime | None = None

    @classmethod
    def from_native(cls, value: dict[str, Any], context: _native.TaskContext) -> Task:
        return cls(
            id=str(value["id"]),
            parent_task_id=str(value["parent_task_id"]) if value["parent_task_id"] is not None else None,
            queue_name=str(value["queue_name"]),
            task_name=str(value["task_name"]),
            handler_version=int(value["handler_version"]),
            payload=cast(JSONValue, value["payload"]),
            headers=cast(dict[str, JSONValue], value["headers"]),
            state=cast(TaskState, value["state"]),
            attempt=int(value["attempt"]),
            failed_attempts=int(value["failed_attempts"]),
            max_attempts=int(value["max_attempts"]),
            run_at=_parse_datetime(value["run_at"]),
            created_at=_parse_datetime(value["created_at"]),
            concurrency_key=str(value["concurrency_key"]) if value.get("concurrency_key") is not None else None,
            concurrency_limit=int(value["concurrency_limit"]) if value.get("concurrency_limit") is not None else None,
            scheduled_for=_parse_datetime(value["scheduled_for"]) if value.get("scheduled_for") is not None else None,
            _context=context,
        )

    async def step(self, name: str, operation: Callable[[], Awaitable[StepT]], occurrence: int = 0) -> StepT:
        return cast(StepT, await self._context.step(name, occurrence, operation))

    async def step_on(
        self,
        connection: AsyncConnection[Any],
        name: str,
        operation: Callable[[], Awaitable[StepT]],
        occurrence: int = 0,
    ) -> StepT:
        """Checkpoint a short database operation in the caller's open Psycopg transaction.

        Return a result that can be read from another thread without concurrent mutation.
        Write through the same connection inside operation. Commit promptly after this call,
        before returning from the handler or making another durable call.
        """
        from psycopg import DataError, IntegrityError, Rollback
        from psycopg.errors import ProgramLimitExceeded, StatementTooComplex
        from psycopg.pq import TransactionStatus
        from psycopg.rows import tuple_row

        if connection.info.transaction_status != TransactionStatus.INTRANS:
            raise ValueError("step_on requires an open transaction")
        lease = self._context.step_lease(name, occurrence)
        operation_error: BaseException | None = None
        async with connection.transaction() as step, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(
                "SELECT value::text FROM pgtask.get_checkpoint(%s, %s, %s, %s)",
                (self.id, self.handler_version, name, occurrence),
            )
            saved = await cursor.fetchone()
            if saved is not None:
                return cast(StepT, await _submit_checkpoint_codec(_native.decode_step_value, saved[0]))

            try:
                result = await operation()
            except (Rollback, _native.TaskSuspended) as error:
                # Neither context manager should interpret an operation's exception as control flow.
                raise RuntimeError(f"{type(error).__name__}: {error}") from error
            except BaseException as error:
                # Psycopg tests the exception's truth value. Force rollback even for a falsey error.
                operation_error = error
                raise Rollback(step) from error
            encoded = await _submit_checkpoint_codec(_native.encode_step_value, result)
            del result
            try:
                await cursor.execute(
                    "SELECT created, value::text FROM pgtask.try_commit_checkpoint(%s, %s, %s, %s, %s, %s::jsonb)",
                    (self.id, self.attempt, lease, name, occurrence, encoded),
                )
            except (DataError, IntegrityError, ProgramLimitExceeded, StatementTooComplex) as error:
                raise _native.NonRetryableError(str(error)) from error
            del encoded
            row = await cursor.fetchone()
            if row is None:
                raise RuntimeError("task lease is no longer active")
            created, stored = row
            value = await _submit_checkpoint_codec(_native.decode_step_value, stored)
            if not created:
                # Another writer won after the read. Discard our writes even if both results are equal.
                raise Rollback(step)
        if operation_error is not None:
            raise operation_error
        return cast(StepT, value)

    async def sleep_for(self, name: str, seconds: float, occurrence: int = 0) -> None:
        await self._context.sleep_for(name, occurrence, seconds)

    async def sleep_until(self, name: str, wake_at: datetime, occurrence: int = 0) -> None:
        await self._context.sleep_until(name, occurrence, wake_at.isoformat())

    async def wait_for_signal(
        self,
        step_name: str,
        signal_name: str,
        *,
        occurrence: int = 0,
        signal_occurrence: int = 0,
        timeout: float | None = None,
    ) -> JSONValue:
        return cast(
            JSONValue,
            await self._context.wait_for_signal(
                step_name,
                occurrence,
                signal_name,
                signal_occurrence,
                timeout,
            ),
        )

    async def spawn(self, step_name: str, request: EnqueueRequest[Any], occurrence: int = 0) -> str:
        return await self._context.spawn(step_name, occurrence, _request_value(request))

    async def wait_for_result(
        self,
        step_name: str,
        task_id: str,
        *,
        occurrence: int = 0,
        timeout: float | None = None,
    ) -> JSONValue:
        return cast(JSONValue, await self._context.wait_for_result(step_name, occurrence, task_id, timeout))


_current_task: ContextVar[Task | None] = ContextVar("pgtask_current_task", default=None)


def get_current_task() -> Task | None:
    """The task running in this call chain, or `None` outside a handler.

    Reach for this when a frame between your handler and the code that needs the task cannot pass it
    down, which is the usual shape when a framework calls you back.
    """
    return _current_task.get()


@dataclass(frozen=True)
class TaskHandle(Generic[ResultT]):
    id: str
    _client: Client = field(repr=False, compare=False)

    async def inspect(self) -> TaskResult[ResultT] | None:
        return await self._client.task_result(self.id)

    async def result(self, timeout: float | None = None) -> TaskResult[ResultT] | None:
        return await self._client.wait_result(self.id, timeout)

    def watch(self) -> AsyncIterator[TaskUpdate[ResultT]]:
        """Iterate over the task's state and checkpoints, starting with the current ones.

        Each later update differs from the one before it. The iteration ends after the update in which the
        task has finished, or at once when the task does not exist.
        """
        return self._client.watch_task(self.id)

    async def signal(self, name: str, value: JSONValue, occurrence: int = 0) -> JSONValue:
        return await self._client.emit_signal(self.id, name, value, occurrence)

    async def cancel(self) -> bool:
        return await self._client.cancel(self.id)


class Client:
    def __init__(self, native: _native.Client) -> None:
        self._native = native

    @classmethod
    async def connect(
        cls,
        database_url: str,
        *,
        listener_url: str | None = None,
        max_query_connections: int = 10,
        max_listener_connections: int = 1,
        acquire_timeout: float | None = None,
    ) -> Client:
        return cls(
            await _native.Client.connect(
                database_url,
                listener_url=listener_url,
                max_query_connections=max_query_connections,
                max_listener_connections=max_listener_connections,
                acquire_timeout=acquire_timeout,
            )
        )

    async def migrate(self) -> None:
        await self._native.migrate()

    async def enqueue(self, request: EnqueueRequest[ResultT]) -> TaskHandle[ResultT]:
        task_id, _ = await self._enqueue(request)
        return TaskHandle(task_id, self)

    async def enqueue_many(self, requests: Sequence[EnqueueRequest[ResultT]]) -> list[TaskHandle[ResultT]]:
        results = await self._native.enqueue_many([_request_value(request) for request in requests])
        return [TaskHandle(task_id, self) for task_id, _ in results]

    def task(self, task_id: str) -> TaskHandle[JSONValue]:
        return TaskHandle(task_id, self)

    async def _enqueue(self, request: EnqueueRequest[Any]) -> tuple[str, bool]:
        return await self._native.enqueue(_request_value(request))

    async def task_result(self, task_id: str) -> TaskResult[Any] | None:
        result = await self._native.task_result(task_id)
        return TaskResult.from_native(result) if result is not None else None

    async def task_results(self, tasks: Sequence[str | TaskHandle[Any]]) -> list[TaskResult[Any] | None]:
        task_ids = [task.id if isinstance(task, TaskHandle) else task for task in tasks]
        results = await self._native.task_results(task_ids)
        return [TaskResult.from_native(result) if result is not None else None for result in results]

    async def wait_result(self, task_id: str, timeout: float | None = None) -> TaskResult[Any] | None:
        result = await self._native.wait_result(task_id, timeout)
        return TaskResult.from_native(result) if result is not None else None

    async def wait_results(
        self,
        tasks: Sequence[str | TaskHandle[Any]],
        timeout: float | None = None,
    ) -> list[TaskResult[Any] | None]:
        task_ids = [task.id if isinstance(task, TaskHandle) else task for task in tasks]
        results = await self._native.wait_results(task_ids, timeout)
        return [TaskResult.from_native(result) if result is not None else None for result in results]

    def watch_task(self, task_id: str) -> AsyncIterator[TaskUpdate[Any]]:
        return _TaskUpdates(self._native, task_id)

    async def emit_signal(self, task_id: str, name: str, value: JSONValue, occurrence: int = 0) -> JSONValue:
        return cast(JSONValue, await self._native.emit_signal(task_id, name, occurrence, value))

    async def cancel(self, task_id: str) -> bool:
        return await self._native.cancel(task_id)

    async def set_concurrency_limit(self, queue_name: str, concurrency_key: str, max_concurrent: int) -> None:
        await self._native.set_concurrency_limit(queue_name, concurrency_key, max_concurrent)

    async def delete_concurrency_limit(self, queue_name: str, concurrency_key: str) -> bool:
        return await self._native.delete_concurrency_limit(queue_name, concurrency_key)

    async def put_schedule(self, config: ScheduleConfig) -> Schedule:
        return Schedule.from_native(await self._native.put_schedule(_schedule_config_value(config)))

    async def get_schedule(self, schedule_id: str) -> Schedule | None:
        schedule = await self._native.get_schedule(schedule_id)
        return Schedule.from_native(schedule) if schedule is not None else None

    async def pause_schedule(self, schedule_id: str) -> Schedule | None:
        schedule = await self._native.set_schedule_paused(schedule_id, True)
        return Schedule.from_native(schedule) if schedule is not None else None

    async def resume_schedule(self, schedule_id: str) -> Schedule | None:
        schedule = await self._native.set_schedule_paused(schedule_id, False)
        return Schedule.from_native(schedule) if schedule is not None else None

    async def delete_schedule(self, schedule_id: str) -> bool:
        return await self._native.delete_schedule(schedule_id)

    @staticmethod
    async def enqueue_on(connection: TransactionConnection, request: EnqueueRequest[Any]) -> tuple[str, bool]:
        from psycopg.types.json import Jsonb

        if not 1 <= request.max_attempts <= 65535:
            raise ValueError("max_attempts must be between 1 and 65535")
        if request.concurrency_limit is not None and request.concurrency_key is None:
            raise ValueError("concurrency_limit requires concurrency_key")
        if request.concurrency_key is not None:
            cursor = await connection.execute(
                """
                SELECT task_id::text, created
                FROM pgtask.enqueue(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    request.task_name,
                    Jsonb(request.payload),
                    request.queue_name,
                    request.handler_version,
                    request.run_at,
                    request.priority,
                    request.max_attempts,
                    request.idempotency_key,
                    Jsonb(_headers_with_context(request.headers)),
                    request.concurrency_key,
                    request.concurrency_limit,
                ),
            )
        else:
            cursor = await connection.execute(
                """
                SELECT task_id::text, created
                FROM pgtask.enqueue(%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    request.task_name,
                    Jsonb(request.payload),
                    request.queue_name,
                    request.handler_version,
                    request.run_at,
                    request.priority,
                    request.max_attempts,
                    request.idempotency_key,
                    Jsonb(_headers_with_context(request.headers)),
                ),
            )
        row = await cursor.fetchone()
        if row is None:
            raise RuntimeError("pgtask.enqueue returned no result")
        return row

    @staticmethod
    async def enqueue_many_on(
        connection: BatchTransactionConnection,
        requests: Sequence[EnqueueRequest[Any]],
    ) -> list[tuple[str, bool]]:
        from psycopg.types.json import Jsonb

        has_keyed = any(request.concurrency_key is not None for request in requests)
        for request in requests:
            if not 1 <= request.max_attempts <= 65535:
                raise ValueError("max_attempts must be between 1 and 65535")
            if request.concurrency_limit is not None and request.concurrency_key is None:
                raise ValueError("concurrency_limit requires concurrency_key")
        function = "pgtask.enqueue_many_keyed" if has_keyed else "pgtask.enqueue_many"
        cursor = await connection.execute(
            f"""
            SELECT request_index, task_id::text, created
            FROM {function}(%s)
            ORDER BY request_index
            """,
            (Jsonb([_request_value(request) for request in requests]),),
        )
        rows = await cursor.fetchall()
        if len(rows) != len(requests) or any(
            request_index != index for index, (request_index, _, _) in enumerate(rows)
        ):
            raise RuntimeError("pgtask.enqueue_many returned an invalid result set")
        return [(task_id, created) for _, task_id, created in rows]


class Worker:
    def __init__(
        self,
        database_url: str,
        registry: TaskRegistry | Sequence[TaskRegistry],
        *,
        concurrency: int = 10,
        poll_interval: float = 30.0,
        lease_duration: float = 30.0,
        health_address: str | None = None,
        listener_url: str | None = None,
        max_query_connections: int = 10,
        max_listener_connections: int = 1,
        acquire_timeout: float | None = None,
        retention_enabled: bool = True,
        retention_batch_size: int = 100,
        retention_interval: float = 60.0,
        shutdown_grace: float = 30.0,
        declared_schedules: Sequence[ScheduleConfig] = (),
    ) -> None:
        """Run handlers from one or more registries.

        Every worker also deletes expired terminal tasks, idempotency keys and worker rows. Each
        ``retention_interval`` seconds it deletes them in batches of ``retention_batch_size`` until
        a batch comes back short. Set ``retention_enabled=False`` when a separate process runs
        retention.
        """
        registries = [registry] if isinstance(registry, TaskRegistry) else list(registry)
        if not registries:
            raise ValueError("at least one registry is required")
        queue_names = [entry.queue_name for entry in registries]
        if len(set(queue_names)) != len(queue_names):
            raise ValueError("registries must target distinct queues")
        definitions = [definition for entry in registries for definition in entry.definitions]
        registered_keys = {(entry.queue_name, entry.name, entry.handler_version) for entry in definitions}
        for schedule in declared_schedules:
            key = (schedule.task.queue_name, schedule.task.task_name, schedule.task.handler_version)
            if key not in registered_keys:
                raise ValueError(
                    f"declared schedule {schedule.name!r} targets another queue or an unregistered handler"
                )
        self._native = _native.Worker(
            database_url,
            queue_names,
            {
                "concurrency": concurrency,
                "poll_interval": poll_interval,
                "lease_duration": lease_duration,
                "health_address": health_address,
                "listener_url": listener_url,
                "max_query_connections": max_query_connections,
                "max_listener_connections": max_listener_connections,
                "acquire_timeout": acquire_timeout,
                "retention_enabled": retention_enabled,
                "retention_batch_size": retention_batch_size,
                "retention_interval": retention_interval,
                "shutdown_grace": shutdown_grace,
                "declared_schedules": [_schedule_config_value(schedule) for schedule in declared_schedules],
            },
        )
        for definition in definitions:

            async def adapter(
                value: dict[str, Any],
                context: _native.TaskContext,
                registered: TaskDefinition[Any, Any] = definition,
            ) -> JSONValue:
                task = Task.from_native(value, context)
                token = attach(extract(cast(dict[str, str], task.headers)))
                current = _current_task.set(task)
                try:
                    return cast(JSONValue, await registered.handler(task, task.payload))
                finally:
                    _current_task.reset(current)
                    detach(token)

            self._native.register(
                definition.name,
                adapter,
                definition.handler_version,
                definition.retry_delay,
            )

    async def run(self) -> None:
        """Claim and run tasks until :meth:`shutdown` is called.

        To stop gracefully, call ``shutdown()`` and keep awaiting ``run()``. Running handlers get
        ``shutdown_grace`` seconds to finish. Those still running are then cancelled, and their
        tasks go back to ``pending`` without using up an attempt.

        Cancelling ``run()`` itself takes the same path: the worker shuts down, and the
        cancellation is re-raised once it has stopped. Cancelling a second time stops waiting at
        once, and the leases of unfinished tasks then expire instead.
        """
        native = asyncio.ensure_future(self._native.run())
        try:
            await asyncio.shield(native)
        except asyncio.CancelledError:
            self._native.shutdown()
            with contextlib.suppress(Exception):
                await native
            raise

    def shutdown(self) -> None:
        self._native.shutdown()


class _TaskUpdates(Generic[ResultT]):
    """A class rather than an async generator, so a timeout around `anext()` does not end the iteration."""

    def __init__(self, native: _native.Client, task_id: str) -> None:
        self._native = native
        self._task_id = task_id
        self._changes: _native.TaskChanges | None = None
        self._checkpoints: list[Checkpoint] = []
        self._last: tuple[TaskState, tuple[Checkpoint, ...], ResultT | None, JSONValue, datetime | None] | None = None
        self._stale = True
        self._finished = False

    def __aiter__(self) -> _TaskUpdates[ResultT]:
        return self

    async def __anext__(self) -> TaskUpdate[ResultT]:
        if self._changes is None:
            # Subscribe before the first read, so no change is lost in between.
            self._changes = await self._native.task_changes(self._task_id)
        while not self._finished:
            if not self._stale:
                # Set before waiting: a cancelled wait may have consumed a wakeup.
                self._stale = True
                await self._changes.wait()
            through = self._checkpoints[-1].created_at.isoformat() if self._checkpoints else None
            value = await self._native.task_snapshot(self._task_id, through, len(self._checkpoints))
            self._stale = False
            if value is None:
                self._finished = True
                break
            fetched = [
                Checkpoint(
                    step_name=str(checkpoint["step_name"]),
                    occurrence=int(checkpoint["occurrence"]),
                    value=cast(JSONValue, checkpoint["value"]),
                    created_at=_parse_datetime(checkpoint["created_at"]),
                )
                for checkpoint in value["checkpoints"]
            ]
            if value["reset"]:
                self._checkpoints = fetched
            else:
                self._checkpoints.extend(fetched)
            update: TaskUpdate[ResultT] = TaskUpdate.from_native(value, list(self._checkpoints))
            self._finished = update.completed_at is not None
            snapshot = (update.state, tuple(self._checkpoints), update.result, update.error, update.completed_at)
            if snapshot != self._last:
                self._last = snapshot
                return update
        raise StopAsyncIteration
