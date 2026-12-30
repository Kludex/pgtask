# SQL protocol

The SQL surface is the cross-language contract. Every SDK - Rust, Python, TypeScript, Go - calls these functions. So can
you, directly.

Clients never touch tables. Mutations go through `SECURITY DEFINER` functions; observers read `SECURITY BARRIER` views.

## Enqueue

An enqueue can share a transaction with the application write that requires the task. For writes inside a running
task, see [transactional checkpoints](#transactional-checkpoints).

```sql
SELECT *
FROM pgtask.enqueue(
    p_task_name => 'send_email',
    p_payload => '{"user_id":"018f..."}'::jsonb,
    p_queue_name => 'notifications',
    p_handler_version => 1,
    p_run_at => transaction_timestamp(),
    p_priority => 0,
    p_max_attempts => 5,
    p_idempotency_key => 'welcome:018f...',
    p_headers => '{"traceparent":"00-..."}'::jsonb,
    p_concurrency_key => 'provider:resend',
    p_concurrency_limit => 10
);
```

Returns the stable task identifier and whether this call created it. Run it inside the same transaction as your
application writes - that is the point of the whole system.

`headers` is where trace context travels, which is how a worker span joins the producer's trace.

Idempotency keys are scoped to a queue. A reservation stays active for the task's whole nonterminal life and for the
queue's `idempotency_retention_seconds` after it finishes. It keeps returning the original identifier even after task
history is deleted.

Batch enqueue inserts every task in one transaction and returns one result per item, in request order. A malformed item
aborts the whole batch.

!!! warning "A full queue rejects with PT001"

    When a queue sets `max_outstanding_tasks`, admission above the limit fails with SQLSTATE `PT001`. An active idempotency
    reservation resolves before admission, so a duplicate enqueue still returns its original identifier while the queue is
    full.

## Claim

Claiming is the worker's half of the protocol. It hands back tasks already stamped with a lease, so no separate acknowledgement step exists:

```sql
SELECT *
FROM pgtask.claim(
    p_queue_name => 'notifications',
    p_worker_id => '018f...'::uuid,
    p_task_names => ARRAY['send_email'],
    p_handler_versions => ARRAY[1],
    p_limit => 8,
    p_lease_milliseconds => 30000
);
```

Selects with `FOR NO KEY UPDATE ... SKIP LOCKED`, filters to the capabilities you pass, creates an attempt, snapshots
the retry policy, and returns tasks stamped with a fresh lease token.

Pass only what you can actually run. Tasks you do not declare stay `pending` rather than failing.

Tasks with a `concurrency_key` are capped across every worker on the queue. The effective limit is the smaller of the
task's `concurrency_limit` and any queue limit configured via `pgtask.put_concurrency_limit(queue_name, concurrency_key,
max_concurrent)`. Only `running` (leased) tasks count toward the limit; suspended, waiting, and terminal tasks release
their slot and notify the queue's ready shard. Saturated keys are skipped so other tasks continue to be claimed.

## Batch lease renewal

Migration `0021` adds `pgtask.renew_leases_nonblocking`. It takes the same arrays of task IDs, attempts and lease tokens
and the same duration in milliseconds as `pgtask.renew_leases`. Supply one lease per task ID. The same ownership checks apply to both functions.

| Result for a task ID | Meaning |
| --- | --- |
| `renewed = true` | PostgreSQL extended the lease. |
| `renewed = false` | The lease still matched the statement snapshot, but the task row was locked. Retry without advancing the local deadline. |
| No row | The lease is lost. Stop the handler. |

Workers check for the function on first use. On an older database they keep using the blocking
`renew_leases` protocol until restart. Apply the migration before rolling out workers. Direct callers of
`renew_leases` keep its existing behavior and return type.

## Lease-owned transitions

`renew_leases`, `complete_task`, `complete_tasks`, `fail_task`, `fail_tasks`, `suspend_task`, `commit_checkpoint`, `try_commit_checkpoint`,
`spawn_task`, `wait_for_signal`, and
`wait_for_result` all require the task ID, the attempt number, **and** the lease token.

They apply only while that exact lease still owns the task. Expiry makes a task eligible for recovery.
Once recovery revokes the lease, the old worker cannot overwrite the worker that took over.

From migration `0023`, both checkpoint functions lock the running attempt until commit or rollback.
Lease renewal can continue. `recover_expired` skips a locked attempt and can use the batch slot for
another task. If recovery would cancel unfinished children, it also skips the parent while a child
is saving a checkpoint. A parent with retries left can still retry.

Commit the replacement worker's claim before reading checkpoints. With a fresh snapshot, its first read
sees any checkpoint the previous attempt committed. After a rollback it can save its own value. An older
snapshot can still report a miss. During an upgrade, writes made under the old function definitions
retain their previous behavior.

If recovery commits first, both checkpoint functions return no row at `READ COMMITTED`. At `REPEATABLE READ`
or `SERIALIZABLE`, an older snapshot can instead produce SQLSTATE `40001`. Retry the whole transaction
with a fresh snapshot and stop if the lease is lost.

Keep checkpoint transactions short and commit before starting another durable operation. Direct cancellation,
child-result timeouts and a second write to the same step and occurrence can wait for the first writer.
If PostgreSQL reports a deadlock (`40P01`), roll back and retry the whole database transaction.

## Transactional checkpoints

Migration `0022` adds `pgtask.try_commit_checkpoint` for worker connections. It takes the same arguments as
`commit_checkpoint` and applies the same 1 MiB step value limit. Use it when the operation writes to PostgreSQL
in the same transaction as the checkpoint.

Read `get_checkpoint` first and replay a hit. On a miss, create a savepoint, perform the application write and
call `try_commit_checkpoint`. The result tells the caller what to do even when two writers produced equal values.

| Result | Action |
| --- | --- |
| `created = true` | Commit the application write and checkpoint together. |
| `created = false` | Roll back to the savepoint and return the winning `value`. |
| No row | Roll back the operation. The attempt no longer owns the lease. |

The conflict result assumes `READ COMMITTED` isolation. At `REPEATABLE READ` or `SERIALIZABLE`, a concurrent
winner can cause SQLSTATE `40001`. Retry the whole transaction with a fresh snapshot.

A successful insert queues a notification on the checkpoint shard in that transaction.

## Checkpoint notifications

When the Rust store records a checkpoint for a task, it batches the task ID and notifies the task's
`pgtask_checkpoint_*` shard with the task UUID as the payload. This covers steps, durable sleeps, spawns, and signal
or result waits that resolve while the task runs, and signals emitted to a task. The wakeups are sent in a separate
transaction and may be coalesced or missed.

Some checkpoints send no wakeup: those PostgreSQL records itself when a child finishes or a wait times out, and those
written by direct calls to `commit_checkpoint`. Readers see them at the task's next wakeup or periodic refresh.

The shard is `'pgtask_checkpoint_' || lpad(((hashtextextended(task_id::text, 0) & 63)::integer)::text, 2, '0')`, the
same suffix as `pgtask.result_channel(task_id)`. An observer role can compute it without calling that producer
function.

On a direct or session-pooled connection, commit `LISTEN` on the shard before taking an initial snapshot with
`pgtask.task_checkpoints`, or from `pgtask.checkpoint_view` as an observer. On a notification for a task you are following, reread the snapshot. Refresh it
periodically and after reconnecting, since PostgreSQL does not replay missed notifications. Notifications contain no
checkpoint values. For task completion, use the separate result channel described below.

## Signals

Signal identity is `(task_id, signal_name, occurrence)`. The first committed payload wins, and re-emitting the same
identity returns the existing signal.

Emitting before or after the waiter registers gives the same result - there is no lost-wakeup window to design around.

## Results

`pgtask.task_result` returns state, result, error, and completion time for a task ID. `pgtask.task_checkpoints` returns
the checkpoints of a task ID, oldest first. A producer can call both, so it can follow a task without the observer role.

To wait rather than poll: resolve the task's deterministic `pgtask_result_*` shard, subscribe, **then** read the
function. Subscribing first is what closes the race where the task finishes between your read and your subscribe. Every
terminal transition notifies with the task identifier as the payload.

Workers batch ordinary completions and failures with `complete_tasks` and `fail_tasks`. Each function accepts a JSON
array and returns one ordered outcome per request. The attempt and lease-token fences remain unchanged.

## Value limits

Enforced by check constraints, so an oversized value is rejected at write time rather than discovered later.

| Value | Maximum encoded JSON size |
| --- | --- |
| Payload | 1 MiB |
| Headers | 64 KiB |
| Result | 1 MiB |
| Error | 256 KiB |
| Signal | 1 MiB |
| Step value | 1 MiB |
| Checkpoint | 1 MiB + 1 KiB |

Payloads are for identifiers and parameters. Put the bytes in object storage and pass a reference.

A checkpoint holds a step value, or a child result or signal that PostgreSQL wraps in a small object. The extra 1 KiB is
room for that wrapper, so a result or signal at its own limit still reaches the task that waits for it.
`pgtask.commit_checkpoint` holds a step value to 1 MiB.

Sizes are measured as `octet_length(value::text)`, the way PostgreSQL prints `jsonb`. `jsonb` also rejects `\u0000`.
The Rust and Python workers check handler outcomes before writing them:

- `\u0000` in a result or error string, or in an object key, is written as the six characters `\u0000`.
- A result over the limit fails the task without a retry, with `{"type": "result_too_large", "bytes": n, "limit": 1048576}`.
- An error over the limit has its longest strings shortened and gains `"truncated": true` and `"original_bytes": n`.
- A step value over its limit fails the task without a retry, with `"type": "checkpoint_too_large"` and the
  `step_name`, `occurrence`, `bytes`, and `limit`. The step has already run, and a retry would only run it again to hit
  the same limit.
- If PostgreSQL still rejects a result, the task fails with `result_rejected` and the database message. A rejected
  error is replaced by `error_rejected` with that message, and the task keeps its retry policy.
  A batch that `complete_tasks` or `fail_tasks` rejects is written again one task at a time, so only that task is affected.
- If PostgreSQL still rejects a step value, such as one holding `\u0000`, the task fails without a retry with
  `checkpoint_rejected` and the database message.
- If PostgreSQL rejects the values of a child that a task spawns, such as a payload or headers over their limit, the
  spawning task fails without a retry with `child_spawn_rejected` and the database message. A full queue is not a
  rejection: that failure stays retryable.

A step or spawn failure reaches a Python handler as an exception. `checkpoint_too_large`, `checkpoint_rejected`, and
`child_spawn_rejected` are raised as `pgtask.NonRetryableError`. Left uncaught, it fails the task, which records a
`handler_error` with that message and `"retryable": false`.

## Roles

| Role | Capabilities |
| --- | --- |
| Owner | Install and migrate the schema; grant runtime roles |
| Producer | Enqueue, emit signals, read returned identifiers |
| Worker | Claim and mutate leased tasks, reconcile schedules, recover waits and leases, run bounded retention, heartbeat |
| Observer | Read operational views; no mutation |
| Administrator | Cancel, retry, configure queues and schedules, run retention |

Assign them with `pgtask.configure_grants`, passing role names that match your own conventions.

## Compatibility

Before doing anything else, a client asks the database which protocols it speaks:

```sql
SELECT minimum, maximum FROM pgtask.storage_protocol_range();
```

Your client's inclusive range must overlap the database's. Do not test
`pgtask.storage_protocol_version()` for equality - it reports the current protocol, it does not define compatibility.

See [Schema compatibility](schema-compatibility.md) for how the range moves during a rollout.
