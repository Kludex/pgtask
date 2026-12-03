# Queues

A queue is a name. Tasks carry it, workers serve exactly one of it, and everything shares one `tasks` table underneath.

You use queues to stop workloads interfering with each other.

```python
reports = TaskRegistry(queue_name="reports")   # slow, CPU-heavy
emails = TaskRegistry(queue_name="emails")     # fast, latency-sensitive
```

Run those as separate deployments and a backlog of reports cannot delay an email. In a single queue it would, because
concurrency slots are shared.

## What a queue controls

| Setting | Effect |
| --- | --- |
| `terminal_retention_seconds` | How long finished tasks stay before deletion |
| `idempotency_retention_seconds` | How long an idempotency key stays reserved after its task finishes |
| `max_outstanding_tasks` | Hard admission limit, or unlimited |
| `starvation_timeout_seconds` | When old work starts bypassing priority |
| `paused_at` | Whether claims are allowed |

You configure a queue with the CLI rather than from a producer, because these are operational settings rather than
application state:

```console
pgtask queue put reports \
  --terminal-retention-seconds 604800 \
  --max-outstanding-tasks 10000
```

A queue is also created implicitly the first time a task names it, with defaults for every setting. You only need this
command when you want something other than the defaults.

## Pausing

A paused queue accepts enqueues and stops claims. Work accumulates and nothing runs.

That makes pause the right tool for an incident - you stop the damage without losing the work or asking producers to
change. Resume and the backlog drains.

## Per-key concurrency limits

A worker's `concurrency` setting caps only that worker. When several workers serve one queue, give tasks a
`concurrency_key` to cap how many tasks with that key run at once across the whole queue.

You can set the limit per task at enqueue or spawn time, or on the queue via the CLI or `Client.set_concurrency_limit`:

```console
pgtask queue concurrency set default openrouter/kimi-k2.6 --limit 4
```

```python
await client.enqueue(
    run_case.request(
        {"model": "openrouter/kimi-k2.6"},
        concurrency_key="openrouter/kimi-k2.6",
        concurrency_limit=4,
    )
)
```

When both a queue limit and a per-task limit are set for the same key, the smaller value applies. Only currently leased
(`running`) tasks count against the limit - suspended tasks waiting on a sleep, signal, or child result do not hold a
slot. Saturated keys are skipped at claim time so other work keeps moving, and workers wake automatically as soon as a
running task releases its slot.

## Choosing how many

Start with one queue per distinct operational profile, not one per task type.

Ask whether the work needs different concurrency, different resources, or different scaling behaviour. If the answer is
no, another queue only adds deployments to run.
