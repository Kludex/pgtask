//! A handler outcome PostgreSQL cannot store fails only its own task, with an error that says why.

use std::{
    collections::HashMap,
    num::NonZeroU16,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pgtask_core::{
    EnqueueRequest, HandlerVersion, QueueConfig, QueueName, RetryPolicy, StepName, Task, TaskId, TaskName, TaskState,
};
use pgtask_postgres::Store;
use pgtask_worker::{HandlerError, HandlerRegistry, Worker, WorkerConfig};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgConnectOptions};
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn database_url() -> Option<String> {
    std::env::var("PGTASK_DATABASE_URL").ok()
}

type Outcome = fn() -> Result<Value, HandlerError>;

/// Handlers whose first runs finish together, so their transitions share one batch.
struct Scenario {
    queue_name: QueueName,
    registry: HandlerRegistry,
    runs: HashMap<&'static str, Arc<AtomicUsize>>,
}

impl Scenario {
    fn new(outcomes: &[(&'static str, Outcome)]) -> Self {
        let queue_name = QueueName::new(format!("outcomes-{}", Uuid::new_v4().simple())).unwrap();
        let barrier = Arc::new(Barrier::new(outcomes.len()));
        let mut registry = HandlerRegistry::new();
        let mut runs = HashMap::new();
        for &(name, outcome) in outcomes {
            let counter = Arc::new(AtomicUsize::new(0));
            runs.insert(name, Arc::clone(&counter));
            let barrier = Arc::clone(&barrier);
            registry.register(
                TaskName::new(name).unwrap(),
                HandlerVersion::default(),
                RetryPolicy::Fixed {
                    delay: Duration::from_millis(10),
                },
                move |_| {
                    let barrier = Arc::clone(&barrier);
                    let first_run = counter.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first_run {
                            barrier.wait().await;
                        }
                        outcome()
                    }
                },
            );
        }
        Self {
            queue_name,
            registry,
            runs,
        }
    }

    /// Enqueues one task per handler, runs a worker until every task is terminal, and returns them.
    async fn run(self, store: &Store) -> HashMap<&'static str, (Task, usize)> {
        let mut task_ids = HashMap::new();
        for &name in self.runs.keys() {
            let mut request = EnqueueRequest::new(TaskName::new(name).unwrap(), json!({}));
            request.queue_name = self.queue_name.clone();
            request.max_attempts = 2;
            task_ids.insert(name, store.enqueue(&request).await.unwrap().task_id);
        }
        let mut config = WorkerConfig::new(self.queue_name.clone());
        let concurrency = NonZeroU16::new(u16::try_from(self.runs.len()).unwrap()).unwrap();
        config.concurrency = concurrency;
        config.claim_batch_size = concurrency;
        config.lease_duration = Duration::from_secs(2);
        config.poll_interval = Duration::from_millis(20);
        config.retention_enabled = false;
        let worker = Worker::new(store.clone(), self.registry, config).unwrap();
        let shutdown = CancellationToken::new();
        let worker_shutdown = shutdown.clone();
        let worker_task = tokio::spawn(async move { worker.run(worker_shutdown).await });
        let ids: Vec<TaskId> = task_ids.values().copied().collect();
        tokio::time::timeout(TEST_TIMEOUT, async {
            while !all_terminal(store, &ids).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("every task reaches a terminal state");
        shutdown.cancel();
        worker_task.await.unwrap().unwrap();
        let mut finished = HashMap::new();
        for (name, task_id) in task_ids {
            let task = store.get_task(task_id).await.unwrap().unwrap();
            finished.insert(name, (task, self.runs[name].load(Ordering::SeqCst)));
        }
        finished
    }
}

async fn all_terminal(store: &Store, task_ids: &[TaskId]) -> bool {
    for task_id in task_ids {
        let state = store.get_task(*task_id).await.unwrap().unwrap().state;
        if !matches!(state, TaskState::Succeeded | TaskState::Failed) {
            return false;
        }
    }
    true
}

/// A database of its own, so the extra constraint below cannot reach other tests.
async fn isolated_store(database_url: &str) -> (Store, PgPool, String) {
    let database_name = format!("pgtask_outcomes_{}", Uuid::new_v4().simple());
    let options = PgConnectOptions::from_str(database_url).unwrap();
    let maintenance = PgPool::connect_with(options.clone().database("postgres"))
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database_name}")))
        .execute(&maintenance)
        .await
        .unwrap();
    let store = Store::from_pool(PgPool::connect_with(options.database(&database_name)).await.unwrap());
    store.migrate().await.unwrap();
    (store, maintenance, database_name)
}

async fn drop_isolated_store(store: Store, maintenance: &PgPool, database_name: &str) {
    store.pool().close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {database_name} WITH (FORCE)"
    )))
    .execute(maintenance)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_outcomes_fail_only_their_own_task() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let finished = Scenario::new(&[
        ("big-result", || Ok(json!("x".repeat(1_100_000)))),
        ("small-result", || Ok(json!("ok"))),
        ("big-error", || Err(HandlerError::retryable("e".repeat(300_000)))),
        ("small-error", || Err(HandlerError::terminal("small failed normally"))),
    ])
    .run(&store)
    .await;

    let (small_result, runs) = &finished["small-result"];
    assert_eq!((small_result.state, *runs), (TaskState::Succeeded, 1));
    assert_eq!(small_result.failed_attempts, 0);
    assert_eq!(small_result.result, Some(json!("ok")));

    let (small_error, runs) = &finished["small-error"];
    assert_eq!((small_error.state, *runs), (TaskState::Failed, 1));
    assert_eq!(small_error.failed_attempts, 1);
    assert_eq!(
        small_error.error,
        Some(json!({"type": "handler_error", "message": "small failed normally", "retryable": false}))
    );

    let (big_result, runs) = &finished["big-result"];
    assert_eq!((big_result.state, *runs), (TaskState::Failed, 1));
    assert_eq!(
        big_result.error,
        Some(json!({"type": "result_too_large", "bytes": 1_100_002, "limit": 1_048_576}))
    );
    assert_eq!(big_result.result, None);

    let (big_error, runs) = &finished["big-error"];
    assert_eq!((big_error.state, *runs), (TaskState::Failed, 2));
    assert_eq!(big_error.failed_attempts, 2);
    let error = big_error.error.as_ref().unwrap();
    assert_eq!(error["type"], "handler_error");
    assert_eq!(error["truncated"], true);
    assert_eq!(error["retryable"], true);
    assert!(error["message"].as_str().unwrap().starts_with("eeee"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_batch_falls_back_to_writing_each_transition_alone() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;
    // A rule the worker cannot know about stands in for any value PostgreSQL rejects at write time.
    sqlx::query(
        r#"
        ALTER TABLE pgtask.tasks ADD CONSTRAINT tasks_poison_check CHECK (
            result IS DISTINCT FROM '"poison"'::jsonb
            AND (error IS NULL OR error->>'message' IS DISTINCT FROM 'poison')
        )
        "#,
    )
    .execute(store.pool())
    .await
    .unwrap();

    let finished = Scenario::new(&[
        ("poison-result", || Ok(json!("poison"))),
        ("small-result", || Ok(json!("ok"))),
        ("poison-error", || Err(HandlerError::retryable("poison"))),
        ("small-error", || Err(HandlerError::terminal("small failed normally"))),
    ])
    .run(&store)
    .await;

    let (small_result, runs) = &finished["small-result"];
    assert_eq!((small_result.state, *runs), (TaskState::Succeeded, 1));
    assert_eq!(small_result.failed_attempts, 0);

    let (small_error, runs) = &finished["small-error"];
    assert_eq!((small_error.state, *runs), (TaskState::Failed, 1));
    assert_eq!(small_error.failed_attempts, 1);
    assert_eq!(
        small_error.error,
        Some(json!({"type": "handler_error", "message": "small failed normally", "retryable": false}))
    );

    let (poison_result, runs) = &finished["poison-result"];
    assert_eq!((poison_result.state, *runs), (TaskState::Failed, 1));
    let error = poison_result.error.as_ref().unwrap();
    assert_eq!(error["type"], "result_rejected");
    assert!(error["message"].as_str().unwrap().contains("tasks_poison_check"));

    // The rejected error is replaced, so the task still follows its retry policy.
    let (poison_error, runs) = &finished["poison-error"];
    assert_eq!((poison_error.state, *runs), (TaskState::Failed, 2));
    assert_eq!(poison_error.failed_attempts, 2);
    assert_eq!(poison_error.error.as_ref().unwrap()["type"], "error_rejected");

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lone_unstorable_outcome_records_why_instead_of_expiring() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    for (name, outcome) in [
        (
            "big-error",
            (|| Err(HandlerError::terminal("e".repeat(300_000)))) as Outcome,
        ),
        ("nul-result", || Ok(json!({"text": "a\u{0}b"}))),
        ("nul-error", || Err(HandlerError::terminal("a\u{0}b"))),
    ] {
        let finished = Scenario::new(&[(name, outcome)]).run(&store).await;
        let (task, runs) = &finished[name];
        assert_eq!(*runs, 1, "{name} ran once");
        assert_eq!(
            task.failed_attempts,
            u16::from(task.state == TaskState::Failed),
            "{name}"
        );
        match name {
            "big-error" => {
                let error = task.error.as_ref().unwrap();
                assert_eq!(
                    (task.state, &error["type"]),
                    (TaskState::Failed, &json!("handler_error"))
                );
                assert_eq!(error["truncated"], true);
                assert_eq!(error["original_bytes"], 300_060);
            }
            "nul-result" => {
                assert_eq!(task.state, TaskState::Succeeded);
                assert_eq!(task.result, Some(json!({"text": "a\\u0000b"})));
            }
            _ => {
                assert_eq!(task.state, TaskState::Failed);
                assert_eq!(
                    task.error,
                    Some(json!({"type": "handler_error", "message": "a\\u0000b", "retryable": false}))
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_postgres_cannot_store_fails_the_task_without_repeating_the_step() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    for (name, value) in [
        ("fitting-checkpoint", json!("x".repeat(1_048_574))),
        // PostgreSQL prints `-0.0` as `0.0`, so this value is exactly at the limit.
        ("negative-zero-checkpoint", json!([-0.0, "x".repeat(1_048_567)])),
        ("big-checkpoint", json!("x".repeat(1_100_000))),
        ("nul-checkpoint", json!("a\u{0}b")),
    ] {
        let step_runs = Arc::new(AtomicUsize::new(0));
        let mut registry = HandlerRegistry::new();
        registry.register_durable(
            TaskName::new(name).unwrap(),
            HandlerVersion::default(),
            RetryPolicy::Fixed {
                delay: Duration::from_millis(10),
            },
            {
                let step_runs = Arc::clone(&step_runs);
                move |_, context| {
                    let step_runs = Arc::clone(&step_runs);
                    let value = value.clone();
                    async move {
                        context
                            .step(&StepName::new("fetch").unwrap(), 0, || async move {
                                step_runs.fetch_add(1, Ordering::SeqCst);
                                Ok(value)
                            })
                            .await?;
                        Ok(json!("done"))
                    }
                }
            },
        );
        let scenario = Scenario {
            queue_name: QueueName::new(format!("outcomes-{}", Uuid::new_v4().simple())).unwrap(),
            registry,
            runs: HashMap::from([(name, step_runs)]),
        };
        let finished = scenario.run(&store).await;
        let (task, step_runs) = &finished[name];
        assert_eq!(*step_runs, 1, "{name} ran its step once");
        match name {
            "fitting-checkpoint" | "negative-zero-checkpoint" => {
                assert_eq!((task.state, task.failed_attempts), (TaskState::Succeeded, 0));
                assert_eq!(task.result, Some(json!("done")));
            }
            "big-checkpoint" => {
                assert_eq!((task.state, task.failed_attempts), (TaskState::Failed, 1));
                assert_eq!(
                    task.error,
                    Some(json!({
                        "type": "checkpoint_too_large",
                        "message": "the value of step `fetch` occurrence 0 is 1100002 bytes, over the 1048576 byte checkpoint limit",
                        "step_name": "fetch",
                        "occurrence": 0,
                        "bytes": 1_100_002,
                        "limit": 1_048_576,
                        "retryable": false,
                    }))
                );
            }
            _ => {
                assert_eq!((task.state, task.failed_attempts), (TaskState::Failed, 1));
                let error = task.error.as_ref().unwrap();
                assert_eq!(
                    (&error["type"], &error["retryable"]),
                    (&json!("checkpoint_rejected"), &json!(false))
                );
                assert!(error["message"].as_str().unwrap().contains("Unicode"), "{error}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_that_times_out_behind_recovery_can_retry() {
    let Some(database_url) = database_url() else {
        return;
    };
    let admin = Store::connect(&database_url).await.unwrap();
    admin.migrate().await.unwrap();
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap()
        .options([("lock_timeout", "100ms")]);
    let worker_store = Store::from_pool(PgPool::connect_with(options).await.unwrap());

    let name = "checkpoint-timeout";
    let step_runs = Arc::new(AtomicUsize::new(0));
    let runs = HashMap::from([(name, Arc::clone(&step_runs))]);
    let mut registry = HandlerRegistry::new();
    registry.register_durable(
        TaskName::new(name).unwrap(),
        HandlerVersion::default(),
        RetryPolicy::Fixed {
            delay: Duration::from_millis(10),
        },
        move |task, context| {
            let admin = admin.clone();
            let step_runs = Arc::clone(&step_runs);
            async move {
                let step = StepName::new("fetch").unwrap();
                let fetch = context.step(&step, 0, || async move {
                    step_runs.fetch_add(1, Ordering::SeqCst);
                    Ok(json!(task.attempt))
                });
                if task.attempt > 1 {
                    return fetch.await;
                }

                // Leave recovery uncommitted. The worker still sees its lease,
                // but cannot lock the attempt to save the first value.
                let mut recovery = admin.pool().begin().await.unwrap();
                sqlx::query("SELECT * FROM pgtask.renew_leases(ARRAY[$1::uuid], ARRAY[1], ARRAY[$2::uuid], 1)")
                    .bind(task.id.as_uuid())
                    .bind(task.lease_token.unwrap().as_uuid())
                    .fetch_one(&mut *recovery)
                    .await
                    .unwrap();
                sqlx::query("SELECT pg_sleep_until(lease_expires_at) FROM pgtask.get_task($1)")
                    .bind(task.id.as_uuid())
                    .execute(&mut *recovery)
                    .await
                    .unwrap();
                let recovered: i64 = sqlx::query_scalar("SELECT pgtask.recover_expired($1, 1)")
                    .bind(task.queue_name.as_str())
                    .fetch_one(&mut *recovery)
                    .await
                    .unwrap();
                assert_eq!(recovered, 1);
                let result = fetch.await;
                recovery.rollback().await.unwrap();
                result
            }
        },
    );
    let scenario = Scenario {
        queue_name: QueueName::new(format!("outcomes-{}", Uuid::new_v4().simple())).unwrap(),
        registry,
        runs,
    };
    let finished = scenario.run(&worker_store).await;
    let (task, runs) = &finished[name];
    assert_eq!((*runs, task.state), (2, TaskState::Succeeded));
    assert_eq!(task.result, Some(json!(2)));
    let error: Value = sqlx::query_scalar("SELECT error FROM pgtask.attempt_view WHERE task_id = $1 AND attempt = 1")
        .bind(task.id.as_uuid())
        .fetch_one(worker_store.pool())
        .await
        .unwrap();
    assert_eq!(error["type"], "checkpoint_write_error");
    assert_eq!(error["retryable"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_postgres_rejects_fails_its_parent_without_running_it_again() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let full_queue = full_queue(&store).await;
    let scenario_queue = QueueName::new(format!("outcomes-{}", Uuid::new_v4().simple())).unwrap();
    let child = |queue_name: &QueueName, payload: Value| {
        let mut request = EnqueueRequest::new(TaskName::new("child").unwrap(), payload);
        request.queue_name = queue_name.clone();
        request
    };
    let mut big_headers = child(&scenario_queue, json!({}));
    big_headers
        .headers
        .insert("trace".to_owned(), json!("x".repeat(70_000)));

    let mut registry = HandlerRegistry::new();
    let mut runs = HashMap::new();
    for (name, request) in [
        (
            "big-payload-child",
            child(&scenario_queue, json!("x".repeat(1_100_000))),
        ),
        ("big-headers-child", big_headers),
        ("nul-payload-child", child(&scenario_queue, json!("a\u{0}b"))),
        ("full-queue-child", child(&full_queue, json!({}))),
        // The spawn finds a checkpoint that names no child of this task. PostgreSQL raises the same
        // SQLSTATE as for a broken `CHECK` constraint, but the request's values are not at fault.
        ("foreign-checkpoint-child", child(&scenario_queue, json!({}))),
    ] {
        let counter = Arc::new(AtomicUsize::new(0));
        runs.insert(name, Arc::clone(&counter));
        registry.register_durable(
            TaskName::new(name).unwrap(),
            HandlerVersion::default(),
            RetryPolicy::Fixed {
                delay: Duration::from_millis(10),
            },
            move |_, context| {
                counter.fetch_add(1, Ordering::SeqCst);
                let request = request.clone();
                async move {
                    let step_name = StepName::new("spawn").unwrap();
                    if name == "foreign-checkpoint-child" {
                        context
                            .step(&step_name, 0, || async { Ok(json!({"task_id": Uuid::new_v4()})) })
                            .await?;
                    }
                    let child_id = context.spawn(&step_name, 0, &request).await?;
                    Ok(json!(child_id.to_string()))
                }
            },
        );
    }
    let scenario = Scenario {
        queue_name: scenario_queue.clone(),
        registry,
        runs,
    };
    let finished = scenario.run(&store).await;

    for (name, reason) in [
        ("big-payload-child", "tasks_payload_size_check"),
        ("big-headers-child", "tasks_headers_size_check"),
        ("nul-payload-child", "Unicode"),
    ] {
        let task = assert_spawn_failure(&finished[name], "child_spawn_rejected", 1, reason);
        assert_eq!(store.task_checkpoints(task.id).await.unwrap(), [], "{name}");
    }
    assert_eq!(
        store
            .task_count_by_state(&scenario_queue, TaskState::Pending)
            .await
            .unwrap(),
        0,
        "no rejected child was stored"
    );

    for (name, reason) in [
        ("full-queue-child", "has reached its capacity"),
        ("foreign-checkpoint-child", "does not reference a child of this task"),
    ] {
        assert_spawn_failure(&finished[name], "child_spawn_error", 2, reason);
    }
}

async fn install_jsonb_limit_triggers(store: &Store) {
    // Stand in for PostgreSQL's 256 MiB jsonb limit (54000) and stack depth limit (54001) without allocating 256 MiB.
    sqlx::raw_sql(
        r"
        CREATE FUNCTION pgtask.reject_jsonb_limit() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE
            candidate jsonb;
        BEGIN
            IF TG_TABLE_NAME = 'checkpoints' THEN
                candidate := NEW.value;
            ELSE
                candidate := COALESCE(NEW.result, NEW.payload);
            END IF;
            IF candidate = to_jsonb('program-limit'::text) THEN
                RAISE EXCEPTION 'total size of jsonb object elements exceeds the maximum of 268435455 bytes'
                    USING ERRCODE = '54000';
            ELSIF candidate = to_jsonb('stack-limit'::text) THEN
                RAISE EXCEPTION 'stack depth limit exceeded'
                    USING ERRCODE = '54001';
            END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER reject_checkpoint_limit
            BEFORE INSERT ON pgtask.checkpoints
            FOR EACH ROW EXECUTE FUNCTION pgtask.reject_jsonb_limit();
        CREATE TRIGGER reject_task_limit
            BEFORE INSERT OR UPDATE ON pgtask.tasks
            FOR EACH ROW EXECUTE FUNCTION pgtask.reject_jsonb_limit();
        ",
    )
    .execute(store.pool())
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn program_limit_and_stack_depth_rejections_fail_without_retry() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;
    install_jsonb_limit_triggers(&store).await;

    let queue_name = QueueName::new(format!("outcomes-limit-{}", Uuid::new_v4().simple())).unwrap();
    let retry = RetryPolicy::Fixed {
        delay: Duration::from_millis(10),
    };
    let mut registry = HandlerRegistry::new();
    let mut runs = HashMap::new();

    for (name, sentinel) in [
        ("checkpoint-54000", "program-limit"),
        ("checkpoint-54001", "stack-limit"),
    ] {
        let counter = Arc::new(AtomicUsize::new(0));
        runs.insert(name, Arc::clone(&counter));
        registry.register_durable(
            TaskName::new(name).unwrap(),
            HandlerVersion::default(),
            retry,
            move |_, ctx| {
                let counter = Arc::clone(&counter);
                async move {
                    ctx.step(&StepName::new("fetch").unwrap(), 0, || async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok(json!(sentinel))
                    })
                    .await?;
                    Ok(json!("done"))
                }
            },
        );
    }

    for (name, sentinel) in [("spawn-54000", "program-limit"), ("spawn-54001", "stack-limit")] {
        let counter = Arc::new(AtomicUsize::new(0));
        runs.insert(name, Arc::clone(&counter));
        let child_queue = queue_name.clone();
        registry.register_durable(
            TaskName::new(name).unwrap(),
            HandlerVersion::default(),
            retry,
            move |_, ctx| {
                counter.fetch_add(1, Ordering::SeqCst);
                let mut child = EnqueueRequest::new(TaskName::new("child").unwrap(), json!(sentinel));
                child.queue_name = child_queue.clone();
                async move {
                    let child_id = ctx.spawn(&StepName::new("spawn").unwrap(), 0, &child).await?;
                    Ok(json!(child_id.to_string()))
                }
            },
        );
    }

    let result_counter = Arc::new(AtomicUsize::new(0));
    runs.insert("result-54000", Arc::clone(&result_counter));
    registry.register_durable(
        TaskName::new("result-54000").unwrap(),
        HandlerVersion::default(),
        retry,
        move |_, _| {
            result_counter.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("program-limit")) }
        },
    );

    let finished = Scenario {
        queue_name,
        registry,
        runs,
    }
    .run(&store)
    .await;

    for (name, kind, reason) in [
        ("checkpoint-54000", "checkpoint_rejected", "268435455 bytes"),
        ("checkpoint-54001", "checkpoint_rejected", "stack depth limit exceeded"),
        ("spawn-54000", "child_spawn_rejected", "268435455 bytes"),
        ("spawn-54001", "child_spawn_rejected", "stack depth limit exceeded"),
    ] {
        assert_spawn_failure(&finished[name], kind, 1, reason);
    }

    let (result_task, result_runs) = &finished["result-54000"];
    assert_eq!(
        (result_task.state, result_task.failed_attempts, *result_runs),
        (TaskState::Failed, 1, 1)
    );
    let result_error = result_task.error.as_ref().unwrap();
    assert_eq!(result_error["type"], "result_rejected");
    assert!(result_error["message"].as_str().unwrap().contains("268435455 bytes"));

    drop_isolated_store(store, &maintenance, &database_name).await;
}

/// A queue that is already full refuses a child for now, which is not a rejected value.
async fn full_queue(store: &Store) -> QueueName {
    let queue_name = QueueName::new(format!("outcomes-full-{}", Uuid::new_v4().simple())).unwrap();
    let mut config = QueueConfig::new(queue_name.clone());
    config.max_outstanding_tasks = Some(std::num::NonZeroU64::MIN);
    store.put_queue(&config).await.unwrap();
    let mut occupant = EnqueueRequest::new(TaskName::new("occupant").unwrap(), json!({}));
    occupant.queue_name = queue_name.clone();
    store.enqueue(&occupant).await.unwrap();
    queue_name
}

/// A rejected spawn fails its task after one run; any other spawn failure uses both attempts.
fn assert_spawn_failure<'a>(finished: &'a (Task, usize), kind: &str, runs: usize, reason: &str) -> &'a Task {
    let (task, handler_runs) = finished;
    let error = task.error.as_ref().unwrap();
    assert_eq!(
        (task.state, usize::from(task.failed_attempts), *handler_runs),
        (TaskState::Failed, runs, runs),
        "{error}"
    );
    assert_eq!(
        (&error["type"], &error["retryable"]),
        (&json!(kind), &json!(kind == "child_spawn_error")),
        "{error}"
    );
    assert!(error["message"].as_str().unwrap().contains(reason), "{error}");
    task
}
