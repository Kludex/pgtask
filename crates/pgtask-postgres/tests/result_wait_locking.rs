use std::{num::NonZeroU64, time::Duration};

use pgtask_core::{
    EnqueueRequest, HandlerVersion, LeaseRenewal, QueueConfig, QueueName, StepName, Task, TaskId, TaskName, TaskState,
    WorkerId,
};
use pgtask_postgres::{CheckpointCursor, SpawnRequest, Store};
use serde_json::{Value, json};
use sqlx::PgConnection;
use uuid::Uuid;

async fn connect() -> Option<Store> {
    let database_url = std::env::var("PGTASK_DATABASE_URL").ok()?;
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    Some(store)
}

async fn family(store: &Store, count: usize) -> Vec<Task> {
    family_with_budget(store, count, 5).await
}

async fn family_with_budget(store: &Store, count: usize, max_attempts: u16) -> Vec<Task> {
    let queue = QueueName::new(format!("wait-locks-{}", Uuid::new_v4())).unwrap();
    let name = TaskName::new("wait-locks").unwrap();
    let mut request = EnqueueRequest::new(name.clone(), json!({}));
    request.queue_name = queue.clone();
    request.max_attempts = max_attempts;
    let mut tasks: Vec<Task> = Vec::new();
    for _ in 0..count {
        if let Some(parent) = tasks.last() {
            spawn_child(store, parent, 0, &request).await;
        } else {
            store.enqueue(&request).await.unwrap();
        }
        tasks.push(claim(store, &queue, &name).await);
    }
    tasks
}

async fn spawn_child(store: &Store, parent: &Task, occurrence: u32, request: &EnqueueRequest) {
    store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("spawn").unwrap(),
            occurrence,
            task: request,
        })
        .await
        .unwrap()
        .unwrap();
}

async fn unrelated_task(store: &Store, task: &Task) -> Task {
    let mut request = EnqueueRequest::new(task.task_name.clone(), json!({}));
    request.queue_name = task.queue_name.clone();
    store.enqueue(&request).await.unwrap();
    claim(store, &task.queue_name, &task.task_name).await
}

async fn claim(store: &Store, queue: &QueueName, name: &TaskName) -> Task {
    store
        .claim(
            queue,
            WorkerId::new(),
            &[(name.clone(), HandlerVersion::default())],
            1,
            Duration::from_mins(1),
        )
        .await
        .unwrap()
        .pop()
        .unwrap()
}

async fn backend_pid(connection: &mut PgConnection) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn await_blocked(store: &Store, waiter: i32, holder: i32) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar("SELECT $1 = ANY(pg_blocking_pids($2))")
                .bind(holder)
                .bind(waiter)
                .fetch_one(store.pool())
                .await
                .unwrap();
            if blocked {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the operation must block on the controlled transaction");
}

async fn start_cancellation(store: &Store, id: TaskId, holder: i32) -> tokio::task::JoinHandle<()> {
    let mut cancellation = store.pool().acquire().await.unwrap();
    let waiter = backend_pid(&mut cancellation).await;
    let cancelling = tokio::spawn(async move {
        sqlx::query("SELECT * FROM pgtask.cancel_task($1)")
            .bind(id.as_uuid())
            .fetch_one(&mut *cancellation)
            .await
            .unwrap();
    });
    await_blocked(store, waiter, holder).await;
    cancelling
}

async fn wait_for_child(connection: &mut PgConnection, parent: &Task, child: &Task) -> (String, Option<Value>) {
    sqlx::query_as("SELECT * FROM pgtask.wait_for_result($1, $2, $3, 'wait', 0, $4, NULL)")
        .bind(parent.id.as_uuid())
        .bind(i32::from(parent.attempt))
        .bind(parent.lease_token.unwrap().as_uuid())
        .bind(child.id.as_uuid())
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn complete_child(connection: &mut PgConnection, child: &Task) {
    let completed: bool = sqlx::query_scalar("SELECT pgtask.complete_task($1, $2, $3, $4)")
        .bind(child.id.as_uuid())
        .bind(i32::from(child.attempt))
        .bind(child.lease_token.unwrap().as_uuid())
        .bind(json!({"answer": 42}))
        .fetch_one(connection)
        .await
        .unwrap();
    assert!(completed);
}

async fn try_save_null(connection: &mut PgConnection, task: &Task) -> Option<(bool, Value)> {
    sqlx::query_as("SELECT created, value FROM pgtask.try_commit_checkpoint($1, $2, $3, 'save', 0, 'null')")
        .bind(task.id.as_uuid())
        .bind(i32::from(task.attempt))
        .bind(task.lease_token.unwrap().as_uuid())
        .fetch_optional(connection)
        .await
        .unwrap()
}

#[derive(Clone, Copy)]
enum Writer {
    Ordinary,
    Transactional,
}

const WRITERS: [Writer; 2] = [Writer::Ordinary, Writer::Transactional];

impl Writer {
    async fn save(self, connection: &mut PgConnection, task: &Task, value: i32) -> Option<Value> {
        self.try_save(connection, task, "save", 0, value).await.unwrap()
    }

    async fn try_save(
        self,
        connection: &mut PgConnection,
        task: &Task,
        step: &str,
        occurrence: i32,
        value: i32,
    ) -> Result<Option<Value>, sqlx::Error> {
        let query = match self {
            Self::Ordinary => "SELECT value FROM pgtask.commit_checkpoint($1, $2, $3, $4, $5, to_jsonb($6::integer))",
            Self::Transactional => {
                "SELECT value FROM pgtask.try_commit_checkpoint($1, $2, $3, $4, $5, to_jsonb($6::integer))"
            }
        };
        sqlx::query_scalar(query)
            .bind(task.id.as_uuid())
            .bind(i32::from(task.attempt))
            .bind(task.lease_token.unwrap().as_uuid())
            .bind(step)
            .bind(occurrence)
            .bind(value)
            .fetch_optional(connection)
            .await
    }
}

async fn saved(store: &Store, task: &Task) -> Option<Value> {
    store
        .get_checkpoint(task.id, task.handler_version, &StepName::new("save").unwrap(), 0)
        .await
        .unwrap()
        .map(|row| row.value)
}

async fn renew(connection: &mut PgConnection, task: &Task, milliseconds: i64) {
    let renewed: bool = sqlx::query_scalar(
        "SELECT renewed FROM pgtask.renew_leases_nonblocking(ARRAY[$1::uuid], ARRAY[$2::integer], ARRAY[$3::uuid], $4)",
    )
    .bind(task.id.as_uuid())
    .bind(i32::from(task.attempt))
    .bind(task.lease_token.unwrap().as_uuid())
    .bind(milliseconds)
    .fetch_one(connection)
    .await
    .unwrap();
    assert!(renewed);
}

async fn expire(connection: &mut PgConnection, task: &Task) {
    renew(connection, task, 1).await;
    sqlx::query("SELECT pg_sleep_until(lease_expires_at) FROM pgtask.get_task($1)")
        .bind(task.id.as_uuid())
        .execute(connection)
        .await
        .unwrap();
}

async fn recover_one(connection: &mut PgConnection, task: &Task) -> i64 {
    sqlx::query_scalar("SELECT pgtask.recover_expired($1, 1)")
        .bind(task.queue_name.as_str())
        .fetch_one(connection)
        .await
        .unwrap()
}

#[tokio::test]
async fn recovery_skips_an_open_checkpoint_but_recovers_unrelated_tasks() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for commit in [true, false] {
            let task = family(&store, 1).await.pop().unwrap();
            let other = unrelated_task(&store, &task).await;

            let mut writer = store.pool().begin().await.unwrap();
            assert_eq!(api.save(&mut writer, &task, 42).await, Some(json!(42)));
            // Renew after the write, then let both leases expire in a known order.
            let mut connection = store.pool().acquire().await.unwrap();
            expire(&mut connection, &task).await;
            expire(&mut connection, &other).await;

            let recovered = tokio::time::timeout(Duration::from_secs(5), store.recover_expired(&task.queue_name, 1))
                .await
                .expect("an open checkpoint must not stall recovery of another task")
                .unwrap();
            assert_eq!(recovered, 1);
            assert_eq!(claim(&store, &task.queue_name, &task.task_name).await.id, other.id);
            assert_eq!(store.recover_expired(&task.queue_name, 2).await.unwrap(), 0);

            if commit {
                writer.commit().await.unwrap();
            } else {
                writer.rollback().await.unwrap();
            }
            assert_eq!(store.recover_expired(&task.queue_name, 2).await.unwrap(), 1);
            let replacement = claim(&store, &task.queue_name, &task.task_name).await;
            assert_eq!(replacement.id, task.id);
            assert_eq!(replacement.attempt, task.attempt + 1);
            assert_eq!(saved(&store, &replacement).await, commit.then(|| json!(42)));
            assert_eq!(api.save(&mut connection, &task, 99).await, None);
            assert_eq!(
                api.save(&mut connection, &replacement, 77).await,
                Some(json!(if commit { 42 } else { 77 }))
            );
        }
    }
}

#[tokio::test]
async fn skipped_recovery_leaves_the_writer_and_its_children_renewable() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        let tasks = family_with_budget(&store, 2, 1).await;
        let parent = &tasks[0];
        let mut writer = store.pool().begin().await.unwrap();
        assert_eq!(api.save(&mut writer, parent, 42).await, Some(json!(42)));
        let mut heartbeat = store.pool().acquire().await.unwrap();
        expire(&mut heartbeat, parent).await;
        let mut recovery = store.pool().begin().await.unwrap();
        assert_eq!(recover_one(&mut recovery, parent).await, 0);
        // Check before the recovery transaction releases any locks.
        for task in &tasks {
            renew(&mut heartbeat, task, 60_000).await;
        }
        recovery.commit().await.unwrap();
        writer.commit().await.unwrap();
    }
}

#[tokio::test]
async fn an_open_signal_does_not_defer_lease_recovery() {
    let Some(store) = connect().await else { return };
    let task = family(&store, 1).await.pop().unwrap();
    let mut signal = store.pool().begin().await.unwrap();
    sqlx::query("SELECT * FROM pgtask.emit_signal($1, 'ready', 0, 'true')")
        .bind(task.id.as_uuid())
        .execute(&mut *signal)
        .await
        .unwrap();
    let mut recovery = store.pool().acquire().await.unwrap();
    expire(&mut recovery, &task).await;
    let recovered = tokio::time::timeout(Duration::from_secs(5), recover_one(&mut recovery, &task))
        .await
        .expect("a signal insert must not block recovery");
    assert_eq!(recovered, 1);
    signal.commit().await.unwrap();
}

#[tokio::test]
async fn cancellation_waiting_for_a_checkpoint_does_not_block_other_tasks_in_a_bounded_queue() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for same_queue in [true, false] {
            let tasks = family(&store, 3).await;
            let parent = &tasks[0];
            let mut config = QueueConfig::new(if same_queue {
                parent.queue_name.clone()
            } else {
                QueueName::new(format!("sibling-{}", Uuid::new_v4())).unwrap()
            });
            config.max_outstanding_tasks = NonZeroU64::new(if same_queue { 5 } else { 2 });
            store.put_queue(&config).await.unwrap();

            let mut request = EnqueueRequest::new(parent.task_name.clone(), json!({}));
            request.queue_name = config.name.clone();
            request.max_attempts = 1;
            store.enqueue(&request).await.unwrap();
            let other = claim(&store, &config.name, &request.task_name).await;
            // Even if the parent has no limit, cancelling its children can lock
            // this sibling's queue before reaching the busy grandchild.
            spawn_child(&store, parent, 1, &request).await;
            let mut writer = store.pool().begin().await.unwrap();
            assert_eq!(api.save(&mut writer, &tasks[2], 42).await, Some(json!(42)));
            expire(&mut store.pool().acquire().await.unwrap(), &other).await;
            let cancelling = start_cancellation(&store, parent.id, backend_pid(&mut writer).await).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                assert_eq!(store.recover_expired(&config.name, 1).await.unwrap(), 1);
                assert_eq!(
                    store.get_task(other.id).await.unwrap().unwrap().state,
                    TaskState::Failed
                );
                store.enqueue(&request).await.unwrap();
            })
            .await
            .expect("queue capacity must stay available while cancellation waits");
            writer.commit().await.unwrap();
            cancelling.await.unwrap();
            assert_eq!(
                store.get_task(parent.id).await.unwrap().unwrap().state,
                TaskState::Cancelled
            );
        }
    }
}

#[tokio::test]
async fn a_child_checkpoint_does_not_delay_a_parent_retry() {
    let Some(store) = connect().await else { return };
    let tasks = family(&store, 2).await;
    let parent = &tasks[0];
    let mut writer = store.pool().begin().await.unwrap();
    assert_eq!(Writer::Ordinary.save(&mut writer, &tasks[1], 42).await, Some(json!(42)));
    expire(&mut store.pool().acquire().await.unwrap(), parent).await;
    let recovered = tokio::time::timeout(Duration::from_secs(5), store.recover_expired(&parent.queue_name, 1))
        .await
        .expect("a retry leaves children running")
        .unwrap();
    assert_eq!(recovered, 1);
    assert_eq!(claim(&store, &parent.queue_name, &parent.task_name).await.id, parent.id);
    writer.commit().await.unwrap();
    assert_eq!(saved(&store, &tasks[1]).await, Some(json!(42)));
}

#[tokio::test]
async fn final_lease_recovery_skips_a_busy_subtree_without_consuming_the_batch() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for depth in [2, 3] {
            let tasks = family_with_budget(&store, depth, 1).await;
            let parent = &tasks[0];
            let leaf = tasks.last().unwrap();
            let other = unrelated_task(&store, parent).await;
            let mut writer = store.pool().begin().await.unwrap();
            assert_eq!(api.save(&mut writer, leaf, 42).await, Some(json!(42)));
            let mut connection = store.pool().acquire().await.unwrap();
            expire(&mut connection, parent).await;
            expire(&mut connection, &other).await;

            // The first expired lease needs to cancel the entire subtree. The
            // next, unrelated lease must get the single slot in this pass.
            let recovered = tokio::time::timeout(Duration::from_secs(5), store.recover_expired(&parent.queue_name, 1))
                .await
                .expect("a busy descendant must not block the batch")
                .unwrap();
            assert_eq!(recovered, 1);
            assert_eq!(claim(&store, &other.queue_name, &other.task_name).await.id, other.id);
            for task in &tasks {
                assert_eq!(
                    store.get_task(task.id).await.unwrap().unwrap().state,
                    TaskState::Running
                );
            }
            writer.commit().await.unwrap();
            assert_eq!(store.recover_expired(&parent.queue_name, 1).await.unwrap(), 1);
            assert_eq!(
                store.get_task(parent.id).await.unwrap().unwrap().state,
                TaskState::Failed
            );
            for task in &tasks[1..] {
                assert_eq!(
                    store.get_task(task.id).await.unwrap().unwrap().state,
                    TaskState::Cancelled
                );
            }
            assert_eq!(saved(&store, leaf).await, Some(json!(42)));
        }
    }
}

#[tokio::test]
async fn checkpoints_recheck_ownership_after_recovery_commits_or_rolls_back() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for commit in [true, false] {
            let task = family(&store, 1).await.pop().unwrap();
            let mut writer = store.pool().acquire().await.unwrap();
            expire(&mut writer, &task).await;
            let mut recovery = store.pool().begin().await.unwrap();
            assert_eq!(recover_one(&mut recovery, &task).await, 1);
            let holder = backend_pid(&mut recovery).await;
            let waiter = backend_pid(&mut writer).await;
            let original = task.clone();
            let writing = tokio::spawn(async move { api.save(&mut writer, &original, 42).await });
            await_blocked(&store, waiter, holder).await;
            if commit {
                recovery.commit().await.unwrap();
            } else {
                recovery.rollback().await.unwrap();
            }
            let expected = (!commit).then(|| json!(42));
            assert_eq!(writing.await.unwrap(), expected);
            assert_eq!(saved(&store, &task).await, expected);
        }
    }
}

#[tokio::test]
async fn checkpoints_cannot_use_a_pre_recovery_snapshot_to_write_after_lease_loss() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for level in [
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ] {
            let task = family(&store, 1).await.pop().unwrap();
            expire(&mut store.pool().acquire().await.unwrap(), &task).await;
            let mut writer = store.pool().begin().await.unwrap();
            sqlx::query(level).execute(&mut *writer).await.unwrap();
            let state: String = sqlx::query_scalar("SELECT state FROM pgtask.get_task($1)")
                .bind(task.id.as_uuid())
                .fetch_one(&mut *writer)
                .await
                .unwrap();
            assert_eq!(state, "running");
            assert_eq!(store.recover_expired(&task.queue_name, 1).await.unwrap(), 1);
            let error = api.try_save(&mut writer, &task, "save", 0, 42).await.unwrap_err();
            assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("40001"));
            writer.rollback().await.unwrap();
            assert_eq!(saved(&store, &task).await, None);
        }
    }
}

#[tokio::test]
async fn checkpoints_for_other_steps_and_occurrences_can_commit_independently() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for other_api in WRITERS {
            let task = family(&store, 1).await.pop().unwrap();
            let mut writer = store.pool().begin().await.unwrap();
            assert_eq!(api.save(&mut writer, &task, 42).await, Some(json!(42)));
            let mut other = store.pool().acquire().await.unwrap();
            for (step, occurrence) in [("save", 1), ("other", 0)] {
                let value = tokio::time::timeout(
                    Duration::from_secs(5),
                    other_api.try_save(&mut other, &task, step, occurrence, 77),
                )
                .await
                .expect("only a competing write to the same step and occurrence should wait")
                .unwrap();
                assert_eq!(value, Some(json!(77)));
            }
            writer.rollback().await.unwrap();
            assert_eq!(saved(&store, &task).await, None);
            assert_eq!(store.task_checkpoints(task.id).await.unwrap().len(), 2);
        }
    }
}

#[tokio::test]
async fn waiting_transactional_writer_reports_whether_its_insert_won() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        for commit in [true, false] {
            let task = family(&store, 1).await.pop().unwrap();
            let mut writer = store.pool().begin().await.unwrap();
            assert_eq!(api.save(&mut writer, &task, 42).await, Some(json!(42)));

            let mut other = store.pool().acquire().await.unwrap();
            let holder = backend_pid(&mut writer).await;
            let waiter = backend_pid(&mut other).await;
            let original = task.clone();
            let writing = tokio::spawn(async move { try_save_null(&mut other, &original).await });
            await_blocked(&store, waiter, holder).await;
            if commit {
                writer.commit().await.unwrap();
            } else {
                writer.rollback().await.unwrap();
            }
            let expected = if commit { json!(42) } else { Value::Null };
            assert_eq!(writing.await.unwrap(), Some((!commit, expected.clone())));
            assert_eq!(saved(&store, &task).await, Some(expected));
        }
    }
}

#[tokio::test]
async fn checkpoints_wait_for_result_registration_without_holding_the_attempt() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        let tasks = family(&store, 2).await;
        // Stop registration after it locks the parent but before it suspends the attempt.
        let mut renewal = store.pool().begin().await.unwrap();
        let holder = backend_pid(&mut renewal).await;
        renew(&mut renewal, &tasks[1], 60_000).await;
        let mut registration = store.pool().acquire().await.unwrap();
        let waiter = backend_pid(&mut registration).await;
        let parent = tasks[0].clone();
        let waiting = tokio::spawn(async move { wait_for_child(&mut registration, &tasks[0], &tasks[1]).await });
        await_blocked(&store, waiter, holder).await;

        let mut writer = store.pool().acquire().await.unwrap();
        let pid = backend_pid(&mut writer).await;
        let saving = tokio::spawn(async move { api.save(&mut writer, &parent, 42).await });
        await_blocked(&store, pid, waiter).await;
        renewal.commit().await.unwrap();
        assert_eq!(waiting.await.unwrap(), ("waiting".into(), None));
        assert_eq!(saving.await.unwrap(), None);
    }
}

#[tokio::test]
async fn transactional_checkpoint_allows_batch_renewal_but_fences_cancellation() {
    let Some(store) = connect().await else { return };
    let tasks = family(&store, 2).await;
    let mut writer = store.pool().begin().await.unwrap();
    let holder = backend_pid(&mut writer).await;
    assert_eq!(try_save_null(&mut writer, &tasks[0]).await, Some((true, Value::Null)));

    let leases: Vec<_> = tasks
        .iter()
        .map(|task| LeaseRenewal {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
        })
        .collect();
    let renewed = tokio::time::timeout(
        Duration::from_secs(5),
        store.renew_leases(&leases, Duration::from_mins(1)),
    )
    .await
    .expect("the open step must not block lease renewal")
    .unwrap();
    assert!(tasks.iter().all(|task| renewed.contains(&task.id)));

    let id = tasks[0].id;
    let cancelling = start_cancellation(&store, id, holder).await;
    writer.commit().await.unwrap();
    cancelling.await.unwrap();
    assert_eq!(store.get_task(id).await.unwrap().unwrap().state, TaskState::Cancelled);
    assert_eq!(store.task_checkpoints(id).await.unwrap().len(), 2); // spawn and save
}

#[tokio::test]
async fn checkpoints_recheck_an_attempt_that_ended_while_blocked() {
    let Some(store) = connect().await else { return };
    for api in WRITERS {
        let task = family(&store, 1).await.pop().unwrap();
        let mut completion = store.pool().begin().await.unwrap();
        let holder = backend_pid(&mut completion).await;
        complete_child(&mut completion, &task).await;

        let mut writer = store.pool().acquire().await.unwrap();
        let waiter = backend_pid(&mut writer).await;
        let id = task.id;
        let writing = tokio::spawn(async move { api.save(&mut writer, &task, 42).await });
        await_blocked(&store, waiter, holder).await;
        completion.commit().await.unwrap();
        assert_eq!(writing.await.unwrap(), None);
        assert!(store.task_checkpoints(id).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn child_completion_waits_for_registration_to_commit() {
    let Some(store) = connect().await else { return };
    let tasks = family(&store, 2).await;
    let mut registration = store.pool().begin().await.unwrap();
    let holder = backend_pid(&mut registration).await;
    assert_eq!(
        wait_for_child(&mut registration, &tasks[0], &tasks[1]).await,
        ("waiting".into(), None)
    );

    let mut completion = store.pool().acquire().await.unwrap();
    let waiter = backend_pid(&mut completion).await;
    let child = tasks[1].clone();
    let completing = tokio::spawn(async move { complete_child(&mut completion, &child).await });
    await_blocked(&store, waiter, holder).await;
    registration.commit().await.unwrap();
    completing.await.unwrap();

    assert_eq!(
        store.get_task(tasks[0].id).await.unwrap().unwrap().state,
        TaskState::Pending
    );
    let checkpoint = store
        .get_checkpoint(
            tasks[0].id,
            HandlerVersion::default(),
            &StepName::new("wait").unwrap(),
            0,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        checkpoint.value,
        json!({"state": "succeeded", "result": {"answer": 42}, "error": null})
    );
}

#[tokio::test]
async fn registration_reads_a_child_completion_that_commits_while_blocked() {
    let Some(store) = connect().await else { return };
    let tasks = family(&store, 2).await;
    let mut completion = store.pool().begin().await.unwrap();
    let holder = backend_pid(&mut completion).await;
    complete_child(&mut completion, &tasks[1]).await;

    let mut registration = store.pool().acquire().await.unwrap();
    let waiter = backend_pid(&mut registration).await;
    let waiting = tokio::spawn(async move { wait_for_child(&mut registration, &tasks[0], &tasks[1]).await });
    await_blocked(&store, waiter, holder).await;
    completion.commit().await.unwrap();
    assert_eq!(
        waiting.await.unwrap(),
        (
            "ready".into(),
            Some(json!({"state": "succeeded", "result": {"answer": 42}, "error": null}))
        )
    );
}

#[tokio::test]
async fn renewal_locks_ancestors_before_descendants() {
    let Some(store) = connect().await else { return };
    for include_middle in [true, false] {
        let tasks = family(&store, 3).await;
        let mut registration = store.pool().begin().await.unwrap();
        let holder = backend_pid(&mut registration).await;
        sqlx::query("SELECT id FROM pgtask.tasks WHERE id = $1 FOR UPDATE")
            .bind(tasks[0].id.as_uuid())
            .fetch_one(&mut *registration)
            .await
            .unwrap();

        let mut renewal = store.pool().acquire().await.unwrap();
        let waiter = backend_pid(&mut renewal).await;
        let leases: Vec<_> = tasks
            .iter()
            .enumerate()
            .rev()
            .filter(|(index, _)| include_middle || *index != 1)
            .map(|(_, task)| task.clone())
            .collect();
        let renewing = tokio::spawn(async move {
            sqlx::query_scalar::<_, Uuid>("SELECT * FROM pgtask.renew_leases($1, $2, $3, 60000)")
                .bind(leases.iter().map(|task| task.id.as_uuid()).collect::<Vec<_>>())
                .bind(leases.iter().map(|task| i32::from(task.attempt)).collect::<Vec<_>>())
                .bind(
                    leases
                        .iter()
                        .map(|task| task.lease_token.unwrap().as_uuid())
                        .collect::<Vec<_>>(),
                )
                .fetch_all(&mut *renewal)
                .await
                .unwrap()
        });
        await_blocked(&store, waiter, holder).await;
        sqlx::query("SELECT id FROM pgtask.tasks WHERE id = ANY($1) FOR NO KEY UPDATE NOWAIT")
            .bind(vec![tasks[1].id.as_uuid(), tasks[2].id.as_uuid()])
            .fetch_all(&mut *registration)
            .await
            .expect("renewal must not hold descendant locks while waiting for an ancestor");
        assert_eq!(
            wait_for_child(&mut registration, &tasks[0], &tasks[1]).await,
            ("waiting".into(), None)
        );
        registration.commit().await.unwrap();
        let renewed = renewing.await.unwrap();
        assert_eq!(renewed.len(), if include_middle { 2 } else { 1 });
        assert!(renewed.contains(&tasks[2].id.as_uuid()));
        assert!(!renewed.contains(&tasks[0].id.as_uuid()));
    }
}

#[tokio::test]
async fn nonblocking_renewal_distinguishes_a_busy_lease_from_a_lost_one() {
    let Some(store) = connect().await else { return };
    let tasks = family(&store, 2).await;
    let leases: Vec<_> = tasks
        .iter()
        .map(|task| pgtask_core::LeaseRenewal {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
        })
        .collect();
    let duration = Duration::from_mins(2);
    let mut completion = store.pool().begin().await.unwrap();
    complete_child(&mut completion, &tasks[1]).await;
    let batch = tokio::time::timeout(
        Duration::from_secs(5),
        store.renew_leases_nonblocking(&leases, duration),
    )
    .await
    .expect("renewal must finish before the child transaction ends")
    .unwrap();
    assert_eq!(batch.renewed, [tasks[0].id].into());
    assert_eq!(batch.busy, [tasks[1].id].into());
    let child = store.get_task(tasks[1].id).await.unwrap().unwrap();
    assert_eq!(child.lease_expires_at, tasks[1].lease_expires_at);

    // A stale token is a loss even if the current lease is locked.
    let mut stale = leases[1];
    stale.lease_token = leases[0].lease_token;
    let batch = store.renew_leases_nonblocking(&[stale], duration).await.unwrap();
    assert!(batch.busy.is_empty() && batch.renewed.is_empty());

    completion.rollback().await.unwrap();
    let batch = store.renew_leases_nonblocking(&leases, duration).await.unwrap();
    assert_eq!(batch.renewed, [tasks[0].id, tasks[1].id].into());
    assert!(batch.busy.is_empty());

    assert!(store.cancel(tasks[1].id).await.unwrap());
    let batch = store.renew_leases_nonblocking(&leases, duration).await.unwrap();
    assert_eq!(batch.renewed, [tasks[0].id].into());
    assert!(batch.busy.is_empty());
}

#[tokio::test]
async fn task_snapshot_resets_when_an_earlier_transactional_checkpoint_commits_late() {
    let Some(store) = connect().await else { return };
    let task = family(&store, 1).await.pop().unwrap();

    let mut earlier = store.pool().begin().await.unwrap();
    assert_eq!(try_save_null(&mut earlier, &task).await, Some((true, Value::Null)));

    tokio::time::sleep(Duration::from_millis(5)).await;
    let later = store
        .commit_checkpoint(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("later").unwrap(),
            0,
            &json!("later"),
        )
        .await
        .unwrap()
        .unwrap();

    let first_snapshot = store.task_snapshot(task.id, None).await.unwrap().unwrap();
    assert!(first_snapshot.reset);
    assert_eq!(first_snapshot.checkpoints, vec![later.clone()]);

    earlier.commit().await.unwrap();

    let cursor = CheckpointCursor {
        through: later.created_at,
        seen: 1,
    };
    let recovered = store.task_snapshot(task.id, Some(cursor)).await.unwrap().unwrap();
    assert!(recovered.reset);
    assert_eq!(recovered.checkpoints, store.task_checkpoints(task.id).await.unwrap());
    assert_eq!(recovered.checkpoints.len(), 2);

    tokio::time::sleep(Duration::from_millis(5)).await;
    let third = store
        .commit_checkpoint(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("third").unwrap(),
            0,
            &json!("third"),
        )
        .await
        .unwrap()
        .unwrap();

    let next_cursor = CheckpointCursor {
        through: recovered.checkpoints.last().unwrap().created_at,
        seen: 2,
    };
    let delta = store.task_snapshot(task.id, Some(next_cursor)).await.unwrap().unwrap();
    assert!(!delta.reset);
    assert_eq!(delta.checkpoints, vec![third]);
}
