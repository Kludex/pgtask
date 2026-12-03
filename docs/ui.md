# Web interface

## Run the observer service

The service reads observer views only, so give it a role with no mutation rights:

```console
PGTASK_DATABASE_URL=postgresql://pgtask_observer:secret@localhost/pgtask \
    PGTASK_WEB_ADDRESS=127.0.0.1:8080 \
    pgtask-web
```

Open `http://127.0.0.1:8080`. The service shows queues, per-key concurrency limits, tasks, attempts, checkpoints, signals, schedules, occurrences, workers, and handler capabilities. Task search accepts a task name, concurrency key, or exact task ID.

Use the observer database role created through `pgtask.configure_grants`. The service queries only security-barrier observer views (`queue_overview`, `concurrency_limit_overview`, `task_view`, `task_overview`, `attempt_view`, `checkpoint_view`, `signal_view`, `schedule_view`, `schedule_occurrence_view`, `worker_view`, `worker_capability_view`, and `administrator_audit_view`). It does not need access to the underlying tables or mutation functions. `/healthz` verifies that the required observer views exist and are readable by the configured role.

The UI is read-only by default. Set `PGTASK_WEB_ADMINISTRATOR=true` to add POST actions for task cancellation, task retry, and schedule pause or resume. Configure `PGTASK_WEB_ADMINISTRATOR_ACTOR_HEADER` with the identity header injected by your authenticating proxy. The proxy must remove client-provided copies of that header. Every successful mutation and actor is stored in `pgtask.administrator_audit`.
