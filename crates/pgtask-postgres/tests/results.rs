use std::{num::NonZeroU32, str::FromStr, time::Duration};

use pgtask_core::{
    EnqueueRequest, HandlerVersion, QueueConfig, QueueName, SignalName, StepName, Task, TaskId, TaskName, TaskState,
    WorkerId,
};
use pgtask_postgres::{
    PostgresError, ResultWait, ResultWaitRequest, SignalWait, SignalWaitRequest, SpawnRequest, Store, StoreConfig,
    TaskChanges, TaskResultWait,
};
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::time::timeout;
use uuid::Uuid;

fn database_url() -> Option<String> {
    std::env::var("PGTASK_DATABASE_URL").ok()
}

async fn claim_one(store: &Store, queue_name: &QueueName, task_name: &TaskName) -> Task {
    store
        .claim(
            queue_name,
            WorkerId::new(),
            &[(task_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap()
}

async fn spawn_child(store: &Store, parent: &Task, step_name: &str, request: &EnqueueRequest) -> TaskId {
    store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new(step_name).unwrap(),
            occurrence: 0,
            task: request,
        })
        .await
        .unwrap()
        .unwrap()
        .task_id
}

#[tokio::test]
async fn task_changes_wake_on_checkpoints_and_after_reconnect() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, role) = store_with_listener_role(&database_url).await;
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("task-changes-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("task-changes-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let mut changes = store.task_changes(task_id).await.unwrap();
    let task = claim_one(&store, &queue_name, &task_name).await;
    let lease_token = task.lease_token.unwrap();
    let signal_name = SignalName::new("go").unwrap();

    drain(&mut changes).await;
    store
        .commit_checkpoint(
            task_id,
            task.attempt,
            lease_token,
            &StepName::new("step").unwrap(),
            0,
            &json!(1),
        )
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), changes.wait()).await.unwrap();

    drain(&mut changes).await;
    spawn_child(&store, &task, "spawn", &request).await;
    timeout(Duration::from_secs(5), changes.wait()).await.unwrap();

    drain(&mut changes).await;
    store.emit_signal(task_id, &signal_name, 0, &json!(true)).await.unwrap();
    timeout(Duration::from_secs(5), changes.wait()).await.unwrap();

    drain(&mut changes).await;
    let wait = store
        .wait_for_signal(SignalWaitRequest {
            task_id,
            attempt: task.attempt,
            lease_token,
            step_name: &StepName::new("wait").unwrap(),
            occurrence: 0,
            signal_name: &signal_name,
            signal_occurrence: 0,
            timeout: None,
        })
        .await
        .unwrap();
    assert!(matches!(wait, Some(SignalWait::Ready(_))));
    timeout(Duration::from_secs(5), changes.wait()).await.unwrap();

    drain(&mut changes).await;
    refuse_listener_reconnects_once(&store, &role, &mut changes).await;

    // The same subscription keeps receiving wakeups after the reconnect.
    drain(&mut changes).await;
    store
        .sleep_for(
            task_id,
            task.attempt,
            lease_token,
            &StepName::new("sleep").unwrap(),
            0,
            Duration::from_mins(1),
        )
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), changes.wait()).await.unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
        .execute(store.pool())
        .await
        .unwrap();
}

/// A store whose listener logs in as its own role, so a test can refuse its reconnects.
async fn store_with_listener_role(database_url: &str) -> (Store, String) {
    let role = format!("pgtask_task_changes_{}", Uuid::new_v4().simple());
    let query_pool = PgPoolOptions::new().connect(database_url).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'task-changes'"
    )))
    .execute(&query_pool)
    .await
    .unwrap();
    let listener_pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(500))
        .connect_with(
            PgConnectOptions::from_str(database_url)
                .unwrap()
                .username(&role)
                .password("task-changes"),
        )
        .await
        .unwrap();
    (Store::from_pools(query_pool, listener_pool), role)
}

/// Drop the listener connection and refuse reconnects until the subscription has failed once.
async fn refuse_listener_reconnects_once(store: &Store, role: &str, changes: &mut TaskChanges) {
    let connection_limit = |limit: i32| sqlx::AssertSqlSafe(format!("ALTER ROLE {role} CONNECTION LIMIT {limit}"));
    sqlx::query(connection_limit(0)).execute(store.pool()).await.unwrap();
    let terminated: bool =
        sqlx::query_scalar("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1")
            .bind(role)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert!(terminated);
    let restore = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        sqlx::query(connection_limit(-1)).execute(store.pool()).await.unwrap();
    };
    timeout(Duration::from_secs(10), async { tokio::join!(changes.wait(), restore) })
        .await
        .unwrap();
}

/// Consume wakeups from earlier writes so the next assertion sees only its own.
async fn drain(changes: &mut TaskChanges) {
    while timeout(Duration::from_millis(200), changes.wait()).await.is_ok() {}
}

#[tokio::test]
async fn result_waiters_share_one_listener_connection() {
    let Some(database_url) = database_url() else {
        return;
    };
    let query_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    let listener_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await
        .unwrap();
    let store = Store::from_pools(query_pool, listener_pool);
    store.migrate().await.unwrap();

    let first = store
        .enqueue(&EnqueueRequest::new(
            TaskName::new("result-multiplex-first").unwrap(),
            json!({}),
        ))
        .await
        .unwrap()
        .task_id;
    let second = store
        .enqueue(&EnqueueRequest::new(
            TaskName::new("result-multiplex-second").unwrap(),
            json!({}),
        ))
        .await
        .unwrap()
        .task_id;
    let mut first_listener = store.result_listener(first).await.unwrap();
    let mut second_listener = timeout(Duration::from_secs(1), store.result_listener(second))
        .await
        .expect("a shared listener does not need a second database connection")
        .unwrap();

    sqlx::query("UPDATE pgtask.tasks SET state = 'cancelled', completed_at = statement_timestamp() WHERE id = ANY($1)")
        .bind([first.as_uuid(), second.as_uuid()])
        .execute(store.pool())
        .await
        .unwrap();
    let first_notification = timeout(Duration::from_secs(1), first_listener.recv())
        .await
        .unwrap()
        .unwrap();
    let second_notification = timeout(Duration::from_secs(1), second_listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_notification.payload(), first.to_string());
    assert_eq!(second_notification.payload(), second.to_string());
    assert!(first_notification.channel().starts_with("pgtask_result_"));
    assert!(second_notification.channel().starts_with("pgtask_result_"));
}

#[tokio::test]
async fn result_wait_replays_a_result_completed_before_registration() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let child_queue = QueueName::new(format!("result-child-{suffix}")).unwrap();
    let parent_queue = QueueName::new(format!("result-parent-{suffix}")).unwrap();
    let child_name = TaskName::new(format!("result-child-handler-{suffix}")).unwrap();
    let parent_name = TaskName::new(format!("result-parent-handler-{suffix}")).unwrap();
    let step_name = StepName::new("wait-for-child").unwrap();

    let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
    child_request.queue_name = child_queue.clone();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = parent_queue.clone();
    let parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let parent = store
        .claim(
            &parent_queue,
            WorkerId::new(),
            &[(parent_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    let completed_child_id = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent_id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("spawn-child").unwrap(),
            occurrence: 0,
            task: &child_request,
        })
        .await
        .unwrap()
        .unwrap()
        .task_id;
    let completed_child = store
        .claim(
            &child_queue,
            WorkerId::new(),
            &[(child_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(completed_child.parent_task_id, Some(parent_id));
    store
        .complete(
            completed_child.id,
            completed_child.attempt,
            completed_child.lease_token.unwrap(),
            Some(&json!({"child": "complete"})),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: parent_id,
                attempt: parent.attempt,
                lease_token: parent.lease_token.unwrap(),
                step_name: &step_name,
                occurrence: 0,
                result_task_id: completed_child_id,
                timeout: None,
            })
            .await
            .unwrap(),
        Some(ResultWait::Ready(json!({
            "state": "succeeded",
            "result": {"child": "complete"},
            "error": null
        })))
    );
}

#[tokio::test]
async fn a_child_result_at_the_size_limit_reaches_its_parent_in_either_order() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    // The two quotes of the JSON string count towards the 1 MiB result limit.
    let result = json!("x".repeat(1_048_574));
    let delivered = json!({"state": "succeeded", "result": result, "error": null});
    let step_name = StepName::new("wait-for-child").unwrap();

    for child_finishes_first in [true, false] {
        let suffix = Uuid::new_v4();
        let queue_name = QueueName::new(format!("result-limit-{suffix}")).unwrap();
        let parent_name = TaskName::new(format!("result-limit-parent-{suffix}")).unwrap();
        let child_name = TaskName::new(format!("result-limit-child-{suffix}")).unwrap();
        let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
        parent_request.queue_name = queue_name.clone();
        let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
        child_request.queue_name = queue_name.clone();
        store.enqueue(&parent_request).await.unwrap();
        let parent = claim_one(&store, &queue_name, &parent_name).await;
        let child_id = spawn_child(&store, &parent, "spawn-child", &child_request).await;
        let child = claim_one(&store, &queue_name, &child_name).await;
        let wait = || {
            store.wait_for_result(ResultWaitRequest {
                task_id: parent.id,
                attempt: parent.attempt,
                lease_token: parent.lease_token.unwrap(),
                step_name: &step_name,
                occurrence: 0,
                result_task_id: child_id,
                timeout: None,
            })
        };
        let complete = || store.complete(child.id, child.attempt, child.lease_token.unwrap(), Some(&result));

        if child_finishes_first {
            complete().await.unwrap();
            assert_eq!(wait().await.unwrap(), Some(ResultWait::Ready(delivered.clone())));
        } else {
            assert_eq!(wait().await.unwrap(), Some(ResultWait::Waiting));
            complete().await.unwrap();
            let checkpoint = store
                .get_checkpoint(parent.id, parent.handler_version, &step_name, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(checkpoint.value, delivered);
        }
        assert_eq!(
            store.get_task(child_id).await.unwrap().unwrap().state,
            TaskState::Succeeded
        );
    }
}

#[tokio::test]
async fn result_completion_resumes_a_registered_wait() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let child_queue = QueueName::new(format!("result-child-{suffix}")).unwrap();
    let parent_queue = QueueName::new(format!("result-parent-{suffix}")).unwrap();
    let child_name = TaskName::new(format!("result-child-handler-{suffix}")).unwrap();
    let parent_name = TaskName::new(format!("result-parent-handler-{suffix}")).unwrap();
    let step_name = StepName::new("wait-for-child").unwrap();
    let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
    child_request.queue_name = child_queue.clone();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = parent_queue.clone();

    let waiting_parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let waiting_parent = claim_one(&store, &parent_queue, &parent_name).await;
    assert_eq!(waiting_parent.id, waiting_parent_id);
    let waiting_child_id = spawn_child(&store, &waiting_parent, "spawn-child", &child_request).await;
    assert_eq!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: waiting_parent_id,
                attempt: waiting_parent.attempt,
                lease_token: waiting_parent.lease_token.unwrap(),
                step_name: &step_name,
                occurrence: 0,
                result_task_id: waiting_child_id,
                timeout: None,
            })
            .await
            .unwrap(),
        Some(ResultWait::Waiting)
    );
    let waiting_child = claim_one(&store, &child_queue, &child_name).await;
    assert_eq!(waiting_child.id, waiting_child_id);
    store
        .complete(
            waiting_child.id,
            waiting_child.attempt,
            waiting_child.lease_token.unwrap(),
            Some(&json!({"child": "woke-parent"})),
        )
        .await
        .unwrap();
    assert_eq!(
        store.get_task(waiting_parent_id).await.unwrap().unwrap().state,
        TaskState::Pending
    );
    let resumed_parent = claim_one(&store, &parent_queue, &parent_name).await;
    assert_eq!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: waiting_parent_id,
                attempt: resumed_parent.attempt,
                lease_token: resumed_parent.lease_token.unwrap(),
                step_name: &step_name,
                occurrence: 0,
                result_task_id: waiting_child_id,
                timeout: None,
            })
            .await
            .unwrap(),
        Some(ResultWait::Ready(json!({
            "state": "succeeded",
            "result": {"child": "woke-parent"},
            "error": null
        })))
    );
}

#[tokio::test]
async fn external_result_wait_uses_notifications() {
    let Some(database_url) = database_url() else {
        return;
    };
    let application_name = format!("result-listener-{}", Uuid::new_v4().simple());
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap()
        .application_name(&application_name);
    let store = Store::from_pool(PgPoolOptions::new().connect_with(options).await.unwrap());
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("external-result-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("external-result-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let waiting_store = store.clone();
    // The assertion is that a notification delivers the result, not that it arrives quickly. The
    // budget has to cover listener startup, two notifications, a claim, and a completion, so a one
    // second wait failed under load while the delivery it tests was working.
    let waiter = tokio::spawn(async move {
        waiting_store
            .wait_for_task_result(task_id, Some(Duration::from_secs(30)))
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let listening: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'LISTEN%')",
            )
            .bind(&application_name)
            .fetch_one(store.pool())
            .await
            .unwrap();
            if listening {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    sqlx::query("SELECT pg_notify('pgtask_result', $1)")
        .bind(TaskId::new().to_string())
        .execute(store.pool())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    sqlx::query("SELECT pg_notify('pgtask_result', $1)")
        .bind(task_id.to_string())
        .execute(store.pool())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let task = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .complete(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            Some(&json!({"done": true})),
        )
        .await
        .unwrap();
    let TaskResultWait::Ready(result) = waiter.await.unwrap() else {
        panic!("task result was not delivered");
    };
    assert_eq!(result.state, TaskState::Succeeded);
    assert_eq!(result.result, Some(json!({"done": true})));
}

#[tokio::test]
async fn external_result_wait_returns_an_already_completed_task() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("completed-result-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("completed-result-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let task = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .complete(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            Some(&json!({"ready": true})),
        )
        .await
        .unwrap();

    assert!(matches!(
        store.wait_for_task_result(task_id, None).await.unwrap(),
        TaskResultWait::Ready(result) if result.result == Some(json!({"ready": true}))
    ));
}

#[tokio::test]
async fn external_result_wait_can_wait_without_a_deadline() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("unbounded-result-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("unbounded-result-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();

    let unbounded_id = store.enqueue(&request).await.unwrap().task_id;
    let waiting_store = store.clone();
    let unbounded_waiter =
        tokio::spawn(async move { waiting_store.wait_for_task_result(unbounded_id, None).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let unbounded = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .complete(unbounded.id, unbounded.attempt, unbounded.lease_token.unwrap(), None)
        .await
        .unwrap();
    assert!(matches!(
        unbounded_waiter.await.unwrap(),
        TaskResultWait::Ready(result) if result.state == TaskState::Succeeded
    ));
}

#[tokio::test]
async fn external_result_wait_reports_timeout_and_absence() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let task_name = TaskName::new(format!("absent-result-handler-{suffix}")).unwrap();
    let request = EnqueueRequest::new(task_name, json!({}));

    let disappeared_id = store.enqueue(&request).await.unwrap().task_id;
    let waiting_store = store.clone();
    let disappeared_waiter = tokio::spawn(async move {
        waiting_store
            .wait_for_task_result(disappeared_id, Some(Duration::from_secs(1)))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    sqlx::query("DELETE FROM pgtask.tasks WHERE id = $1")
        .bind(disappeared_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("SELECT pg_notify(pgtask.result_channel($1), $1::text)")
        .bind(disappeared_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        disappeared_waiter.await.unwrap(),
        Err(PostgresError::InvalidTask(message)) if message.contains("disappeared")
    ));

    let pending_id = store.enqueue(&request).await.unwrap().task_id;
    assert_eq!(
        store
            .wait_for_task_result(pending_id, Some(Duration::from_millis(1)))
            .await
            .unwrap(),
        TaskResultWait::TimedOut
    );
    assert_eq!(
        store
            .wait_for_task_result(TaskId::new(), Some(Duration::from_millis(1)))
            .await
            .unwrap(),
        TaskResultWait::NotFound
    );
}

#[tokio::test]
async fn result_wait_rejects_tasks_outside_the_owned_workflow() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("result-ownership-{suffix}")).unwrap();
    let parent_name = TaskName::new(format!("result-parent-{suffix}")).unwrap();
    let unrelated_name = TaskName::new(format!("result-unrelated-{suffix}")).unwrap();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = queue_name.clone();
    let mut unrelated_request = EnqueueRequest::new(unrelated_name, json!({}));
    unrelated_request.queue_name = queue_name.clone();
    let parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let unrelated_id = store.enqueue(&unrelated_request).await.unwrap().task_id;
    let parent = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(parent_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();

    let error = store
        .wait_for_result(ResultWaitRequest {
            task_id: parent_id,
            attempt: parent.attempt,
            lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("unrelated").unwrap(),
            occurrence: 0,
            result_task_id: unrelated_id,
            timeout: None,
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not a direct child"));
    assert!(matches!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: parent_id,
                attempt: parent.attempt,
                lease_token: parent.lease_token.unwrap(),
                step_name: &StepName::new("zero-timeout").unwrap(),
                occurrence: 0,
                result_task_id: unrelated_id,
                timeout: Some(Duration::ZERO),
            })
            .await,
        Err(PostgresError::InvalidResultWaitTimeout)
    ));
}

#[tokio::test]
async fn result_wait_timeout_wakes_the_parent_and_cancels_the_child_tree() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("result-timeout-{suffix}")).unwrap();
    let parent_name = TaskName::new(format!("timeout-parent-{suffix}")).unwrap();
    let child_name = TaskName::new(format!("timeout-child-{suffix}")).unwrap();
    let grandchild_name = TaskName::new(format!("timeout-grandchild-{suffix}")).unwrap();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = queue_name.clone();
    let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
    child_request.queue_name = queue_name.clone();
    let mut grandchild_request = EnqueueRequest::new(grandchild_name.clone(), json!({}));
    grandchild_request.queue_name = queue_name.clone();

    let parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let parent = claim_one(&store, &queue_name, &parent_name).await;
    let child_id = spawn_child(&store, &parent, "spawn-child", &child_request).await;
    let child = claim_one(&store, &queue_name, &child_name).await;
    let grandchild_id = spawn_child(&store, &child, "spawn-grandchild", &grandchild_request).await;
    let grandchild = claim_one(&store, &queue_name, &grandchild_name).await;

    assert_eq!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: parent_id,
                attempt: parent.attempt,
                lease_token: parent.lease_token.unwrap(),
                step_name: &StepName::new("wait-child").unwrap(),
                occurrence: 0,
                result_task_id: child_id,
                timeout: Some(Duration::from_millis(1)),
            })
            .await
            .unwrap(),
        Some(ResultWait::Waiting)
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(store.recover_result_wait_timeouts(10).await.unwrap(), 1);
    assert_eq!(
        store.get_task(parent_id).await.unwrap().unwrap().state,
        TaskState::Pending
    );
    assert_eq!(
        store.get_task(child_id).await.unwrap().unwrap().state,
        TaskState::Cancelled
    );
    assert_eq!(
        store.get_task(grandchild_id).await.unwrap().unwrap().state,
        TaskState::Cancelled
    );
    let cancelled_attempts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pgtask.attempt_view WHERE task_id = ANY($1) AND state = 'cancelled'")
            .bind([child_id.as_uuid(), grandchild.id.as_uuid()])
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(cancelled_attempts, 2);

    let resumed_parent = claim_one(&store, &queue_name, &parent_name).await;
    assert_eq!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: parent_id,
                attempt: resumed_parent.attempt,
                lease_token: resumed_parent.lease_token.unwrap(),
                step_name: &StepName::new("wait-child").unwrap(),
                occurrence: 0,
                result_task_id: child_id,
                timeout: Some(Duration::from_secs(1)),
            })
            .await
            .unwrap(),
        Some(ResultWait::Ready(
            json!({"state": "timeout", "result": null, "error": null})
        ))
    );
}

#[tokio::test]
async fn retention_keeps_a_completed_child_until_its_parent_finishes() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let mut parent_request = EnqueueRequest::new(TaskName::new("parent").unwrap(), json!({}));
    parent_request.queue_name = QueueName::new(format!("parent-{suffix}")).unwrap();
    let mut child_request = EnqueueRequest::new(TaskName::new("child").unwrap(), json!({}));
    child_request.queue_name = QueueName::new(format!("child-{suffix}")).unwrap();
    let mut queue = QueueConfig::new(child_request.queue_name.clone());
    queue.terminal_retention = Duration::ZERO;
    queue.idempotency_retention = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();

    let claim_parent = || claim_one(&store, &parent_request.queue_name, &parent_request.task_name);
    store.enqueue(&parent_request).await.unwrap();
    let parent = claim_parent().await;
    let launch = StepName::new("launch").unwrap();
    let spawn = |task: &Task| SpawnRequest {
        parent_task_id: task.id,
        parent_attempt: task.attempt,
        parent_lease_token: task.lease_token.unwrap(),
        step_name: &launch,
        occurrence: 0,
        task: &child_request,
    };
    let child_id = store.spawn_task(spawn(&parent)).await.unwrap().unwrap().task_id;
    let child = claim_one(&store, &queue.name, &child_request.task_name).await;
    assert_eq!(child.id, child_id);
    assert!(
        store
            .complete(child.id, child.attempt, child.lease_token.unwrap(), Some(&json!(42)))
            .await
            .unwrap()
    );

    // The parent still needs the child even if the spawn's idempotency key has expired.
    assert_eq!(store.delete_expired_idempotency_keys(&queue.name, 1).await.unwrap(), 1);
    assert_eq!(store.delete_expired_terminal(&queue.name, 1).await.unwrap(), 0);
    let collect = StepName::new("collect").unwrap();
    let wait = |task: &Task| ResultWaitRequest {
        task_id: task.id,
        attempt: task.attempt,
        lease_token: task.lease_token.unwrap(),
        step_name: &collect,
        occurrence: 0,
        result_task_id: child_id,
        timeout: None,
    };
    let expected = Some(ResultWait::Ready(
        json!({"state": "succeeded", "result": 42, "error": null}),
    ));
    assert_eq!(store.wait_for_result(wait(&parent)).await.unwrap(), expected);

    let signal = SignalName::new("go").unwrap();
    assert_eq!(
        store
            .wait_for_signal(SignalWaitRequest {
                task_id: parent.id,
                attempt: parent.attempt,
                lease_token: parent.lease_token.unwrap(),
                step_name: &StepName::new("pause").unwrap(),
                occurrence: 0,
                signal_name: &signal,
                signal_occurrence: 0,
                timeout: None,
            })
            .await
            .unwrap(),
        Some(SignalWait::Waiting)
    );

    // A protected child must not consume the only slot in the batch.
    let unrelated = store.enqueue(&child_request).await.unwrap().task_id;
    assert!(store.cancel(unrelated).await.unwrap());
    assert_eq!(store.delete_expired_terminal(&queue.name, 1).await.unwrap(), 1);
    assert!(store.get_task(unrelated).await.unwrap().is_none());
    assert_eq!(store.delete_expired_terminal(&queue.name, 1).await.unwrap(), 0);
    assert_eq!(
        store.get_task(child_id).await.unwrap().unwrap().parent_task_id,
        Some(parent.id)
    );

    store.emit_signal(parent.id, &signal, 0, &json!(true)).await.unwrap();
    assert_eq!(store.delete_expired_terminal(&queue.name, 1).await.unwrap(), 0);
    let resumed = claim_parent().await;
    let replay = store.spawn_task(spawn(&resumed)).await.unwrap().unwrap();
    assert_eq!(replay.task_id, child_id);
    assert!(!replay.created);
    assert_eq!(store.wait_for_result(wait(&resumed)).await.unwrap(), expected);

    assert!(
        store
            .complete(resumed.id, resumed.attempt, resumed.lease_token.unwrap(), None)
            .await
            .unwrap()
    );
    assert_eq!(store.delete_expired_terminal(&queue.name, 1).await.unwrap(), 1);
    assert!(store.get_task(child_id).await.unwrap().is_none());
    assert!(store.get_task(parent.id).await.unwrap().is_some());
}

#[tokio::test]
async fn retention_does_not_lock_the_parent_of_a_non_leaf() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let mut long = EnqueueRequest::new(TaskName::new("long").unwrap(), json!({}));
    long.queue_name = QueueName::new(format!("long-{suffix}")).unwrap();
    let mut short = EnqueueRequest::new(TaskName::new("short").unwrap(), json!({}));
    short.queue_name = QueueName::new(format!("short-{suffix}")).unwrap();
    let mut queue = QueueConfig::new(short.queue_name.clone());
    queue.terminal_retention = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();

    store.enqueue(&long).await.unwrap();
    let root = claim_one(&store, &long.queue_name, &long.task_name).await;
    spawn_child(&store, &root, "child", &short).await;
    let child = claim_one(&store, &short.queue_name, &short.task_name).await;
    spawn_child(&store, &child, "grandchild", &long).await;
    assert!(store.cancel(root.id).await.unwrap());

    // The retained grandchild rules out deleting the child. Keep the sweep open
    // to check that it has not taken a lock that delays a retry on another queue.
    let mut sweep = store.pool().begin().await.unwrap();
    let deleted: i64 = sqlx::query_scalar("SELECT pgtask.delete_expired_terminal($1, 1)")
        .bind(short.queue_name.as_str())
        .fetch_one(&mut *sweep)
        .await
        .unwrap();
    assert_eq!(deleted, 0);
    let retry = sqlx::query_scalar::<_, bool>("SELECT pgtask.admin_retry_task($1, 'ops')")
        .bind(root.id.as_uuid())
        .fetch_one(store.pool());
    assert!(
        timeout(Duration::from_secs(5), retry)
            .await
            .expect("cleanup blocked the retry")
            .unwrap()
    );
    sweep.commit().await.unwrap();
}

#[tokio::test]
async fn terminal_parent_cancels_descendants_and_retention_deletes_leaves_first() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("result-retention-{suffix}")).unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.terminal_retention = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();
    let parent_name = TaskName::new(format!("retention-parent-{suffix}")).unwrap();
    let child_name = TaskName::new(format!("retention-child-{suffix}")).unwrap();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = queue_name.clone();
    let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
    child_request.queue_name = queue_name.clone();
    let parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let parent = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(parent_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    let child_id = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent_id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("spawn-child").unwrap(),
            occurrence: 0,
            task: &child_request,
        })
        .await
        .unwrap()
        .unwrap()
        .task_id;
    let child = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(child_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();

    assert!(
        store
            .complete(parent.id, parent.attempt, parent.lease_token.unwrap(), None)
            .await
            .unwrap()
    );
    assert_eq!(
        store.get_task(child_id).await.unwrap().unwrap().state,
        TaskState::Cancelled
    );
    let child_attempt_state: String =
        sqlx::query_scalar("SELECT state FROM pgtask.attempt_view WHERE task_id = $1 AND attempt = $2")
            .bind(child_id.as_uuid())
            .bind(i32::from(child.attempt))
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(child_attempt_state, "cancelled");

    assert_eq!(store.delete_expired_terminal(&queue_name, 10).await.unwrap(), 1);
    assert!(store.get_task(child_id).await.unwrap().is_none());
    assert!(store.get_task(parent_id).await.unwrap().is_some());
    assert_eq!(store.delete_expired_terminal(&queue_name, 10).await.unwrap(), 1);
    assert!(store.get_task(parent_id).await.unwrap().is_none());
}

#[tokio::test]
async fn cancelled_result_wait_waits_again_after_an_administrator_retry() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let child_queue = QueueName::new(format!("result-retry-child-{suffix}")).unwrap();
    let parent_queue = QueueName::new(format!("result-retry-parent-{suffix}")).unwrap();
    let child_name = TaskName::new(format!("result-retry-child-handler-{suffix}")).unwrap();
    let parent_name = TaskName::new(format!("result-retry-parent-handler-{suffix}")).unwrap();
    let step_name = StepName::new("wait-for-child").unwrap();
    let mut child_request = EnqueueRequest::new(child_name.clone(), json!({}));
    child_request.queue_name = child_queue.clone();
    let mut parent_request = EnqueueRequest::new(parent_name.clone(), json!({}));
    parent_request.queue_name = parent_queue.clone();
    let retry = |task_id: TaskId| {
        sqlx::query_scalar::<_, bool>("SELECT pgtask.admin_retry_task($1, 'ops')")
            .bind(task_id.as_uuid())
            .fetch_one(store.pool())
    };

    let parent_id = store.enqueue(&parent_request).await.unwrap().task_id;
    let parent = claim_one(&store, &parent_queue, &parent_name).await;
    let child_id = spawn_child(&store, &parent, "spawn-child", &child_request).await;
    let wait = |task: &Task| ResultWaitRequest {
        task_id: parent_id,
        attempt: task.attempt,
        lease_token: task.lease_token.unwrap(),
        step_name: &step_name,
        occurrence: 0,
        result_task_id: child_id,
        timeout: None,
    };
    assert_eq!(
        store.wait_for_result(wait(&parent)).await.unwrap(),
        Some(ResultWait::Waiting)
    );

    // Cancelling the parent cancels the child too; both come back, the child first.
    assert!(store.cancel(parent_id).await.unwrap());
    assert!(retry(child_id).await.unwrap());
    assert!(retry(parent_id).await.unwrap());
    let retried = claim_one(&store, &parent_queue, &parent_name).await;
    assert_eq!(
        store.wait_for_result(wait(&retried)).await.unwrap(),
        Some(ResultWait::Waiting)
    );

    let child = claim_one(&store, &child_queue, &child_name).await;
    store
        .complete(
            child.id,
            child.attempt,
            child.lease_token.unwrap(),
            Some(&json!("done")),
        )
        .await
        .unwrap();
    let resumed = claim_one(&store, &parent_queue, &parent_name).await;
    assert_eq!(
        store.wait_for_result(wait(&resumed)).await.unwrap(),
        Some(ResultWait::Ready(
            json!({"state": "succeeded", "result": "done", "error": null})
        ))
    );
}

#[tokio::test]
async fn store_config_validates_and_applies_acquire_timeout() {
    let Some(database_url) = database_url() else {
        return;
    };
    let invalid = StoreConfig::new(&database_url).with_acquire_timeout(Duration::ZERO);
    assert!(matches!(
        Store::connect_with_config(&invalid).await,
        Err(PostgresError::InvalidAcquireTimeout)
    ));

    let valid = StoreConfig::new(&database_url)
        .with_query_connections(NonZeroU32::new(2).unwrap())
        .with_acquire_timeout(Duration::from_secs(5));
    let store = Store::connect_with_config(&valid).await.unwrap();
    store.health().await.unwrap();
}

#[tokio::test]
async fn batch_task_results_preserve_order_duplicates_and_missing_entries() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    assert!(store.task_results(&[]).await.unwrap().is_empty());

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("batch-results-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("batch-results-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();

    let first_id = store.enqueue(&request).await.unwrap().task_id;
    let second_id = store.enqueue(&request).await.unwrap().task_id;
    let missing_id = TaskId::new();

    let claimed = claim_one(&store, &queue_name, &task_name).await;
    store
        .complete(
            claimed.id,
            claimed.attempt,
            claimed.lease_token.unwrap(),
            Some(&json!({"done": 1})),
        )
        .await
        .unwrap();

    let results = store
        .task_results(&[second_id, missing_id, first_id, first_id])
        .await
        .unwrap();
    assert_eq!(results.len(), 4);
    assert_eq!(results[0].as_ref().unwrap().state, TaskState::Pending);
    assert!(results[1].is_none());
    assert_eq!(results[2].as_ref().unwrap().state, TaskState::Succeeded);
    assert_eq!(results[2].as_ref().unwrap().result, Some(json!({"done": 1})));
    assert_eq!(results[3], results[2]);
}

#[tokio::test]
async fn batch_wait_for_task_results_handles_completions_duplicates_missing_and_timeouts() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect_with_config(
        &StoreConfig::new(&database_url).with_query_connections(NonZeroU32::new(2).unwrap()),
    )
    .await
    .unwrap();
    store.migrate().await.unwrap();

    assert!(store.wait_for_task_results(&[], None).await.unwrap().is_empty());

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("batch-wait-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("batch-wait-handler-{suffix}")).unwrap();
    let requests: Vec<_> = (0..12)
        .map(|index| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({ "index": index }));
            request.queue_name = queue_name.clone();
            request.priority = i16::try_from(12 - index).unwrap();
            request
        })
        .collect();
    let enqueued = store.enqueue_many(&requests).await.unwrap();
    let ids: Vec<TaskId> = enqueued.into_iter().map(|entry| entry.task_id).collect();
    let missing_id = TaskId::new();

    // Finish the first task before waiting to cover the immediate-terminal path.
    let first = claim_one(&store, &queue_name, &task_name).await;
    assert_eq!(first.id, ids[0]);
    store
        .complete(first.id, first.attempt, first.lease_token.unwrap(), Some(&json!(0)))
        .await
        .unwrap();

    // Already-finished + missing returns immediately without blocking.
    let immediate = store
        .wait_for_task_results(&[ids[0], missing_id], Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(matches!(
        &immediate[0],
        TaskResultWait::Ready(result) if result.result == Some(json!(0))
    ));
    assert_eq!(immediate[1], TaskResultWait::NotFound);

    // Wait unboundedly for tasks 1..10 (with a duplicate) while completing them concurrently.
    let mut batch_ids = ids[1..10].to_vec();
    batch_ids.push(ids[1]);
    let waiting_store = store.clone();
    let expected_ids = batch_ids.clone();
    let handle = tokio::spawn(async move { waiting_store.wait_for_task_results(&expected_ids, None).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name.clone(), HandlerVersion::default())],
            9,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(claimed.len(), 9);
    for task in claimed {
        store
            .complete(
                task.id,
                task.attempt,
                task.lease_token.unwrap(),
                Some(&task.payload["index"]),
            )
            .await
            .unwrap();
    }

    let outcomes = timeout(Duration::from_secs(5), handle).await.unwrap().unwrap();
    assert_eq!(outcomes.len(), 10);
    for (offset, outcome) in outcomes[..9].iter().enumerate() {
        assert!(matches!(
            outcome,
            TaskResultWait::Ready(result) if result.state == TaskState::Succeeded && result.result == Some(json!(offset + 1))
        ));
    }
    assert_eq!(outcomes[9], outcomes[0]);

    // Mix of completed, missing, and still-pending tasks with a short deadline.
    let partial = store
        .wait_for_task_results(&[ids[0], ids[10], missing_id], Some(Duration::from_millis(50)))
        .await
        .unwrap();
    assert!(matches!(partial[0], TaskResultWait::Ready(_)));
    assert_eq!(partial[1], TaskResultWait::TimedOut);
    assert_eq!(partial[2], TaskResultWait::NotFound);
}

#[tokio::test]
async fn batch_wait_for_task_results_reports_disappeared_tasks() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let task_name = TaskName::new(format!("batch-disappeared-handler-{suffix}")).unwrap();
    let disappeared_id = store
        .enqueue(&EnqueueRequest::new(task_name, json!({})))
        .await
        .unwrap()
        .task_id;

    let waiting_store = store.clone();
    let disappeared_waiter = tokio::spawn(async move {
        waiting_store
            .wait_for_task_results(&[disappeared_id], Some(Duration::from_secs(2)))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    sqlx::query("DELETE FROM pgtask.tasks WHERE id = $1")
        .bind(disappeared_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("SELECT pg_notify(pgtask.result_channel($1), $1::text)")
        .bind(disappeared_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        disappeared_waiter.await.unwrap(),
        Err(PostgresError::InvalidTask(message)) if message.contains("disappeared")
    ));
}

#[tokio::test]
async fn targeted_notification_listener_surfaces_buffer_overrun_as_reconnect() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let task_name = TaskName::new(format!("lag-result-handler-{suffix}")).unwrap();
    let task_id = store
        .enqueue(&EnqueueRequest::new(task_name, json!({})))
        .await
        .unwrap()
        .task_id;
    let mut listener = store.result_listener(task_id).await.unwrap();

    // Send more notifications than the single-filter subscriber buffer (16) without reading.
    for _ in 0..32 {
        sqlx::query("SELECT pg_notify(pgtask.result_channel($1), $1::text)")
            .bind(task_id.as_uuid())
            .execute(store.pool())
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(matches!(
        timeout(Duration::from_secs(2), listener.recv()).await.unwrap(),
        Err(PostgresError::NotificationReconnected)
    ));
}

#[tokio::test]
async fn batch_wait_for_task_results_recovers_after_listener_reconnect() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, role) = store_with_listener_role(&database_url).await;
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("batch-reconnect-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("batch-reconnect-handler-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;

    let waiting_store = store.clone();
    let handle = tokio::spawn(async move {
        waiting_store
            .wait_for_task_results(&[task_id], Some(Duration::from_secs(5)))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Terminate the listener backend so PgListener reconnects and emits NotificationReconnected.
    let terminated: bool =
        sqlx::query_scalar("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1")
            .bind(&role)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert!(terminated);

    let claimed = claim_one(&store, &queue_name, &task_name).await;
    store
        .complete(
            claimed.id,
            claimed.attempt,
            claimed.lease_token.unwrap(),
            Some(&json!("reconnected")),
        )
        .await
        .unwrap();

    let outcomes = timeout(Duration::from_secs(5), handle).await.unwrap().unwrap().unwrap();
    assert!(matches!(
        &outcomes[0],
        TaskResultWait::Ready(result) if result.result == Some(json!("reconnected"))
    ));

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
        .execute(store.pool())
        .await
        .unwrap();
}

#[tokio::test]
async fn listener_reports_hub_shutdown_when_last_store_is_dropped() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let task_id = TaskId::new();
    let mut listener = store.result_listener(task_id).await.unwrap();
    drop(store);

    assert!(matches!(
        timeout(Duration::from_secs(2), listener.recv()).await.unwrap(),
        Err(PostgresError::Notification(_))
    ));
}

#[tokio::test]
async fn full_subscriber_buffer_still_reports_hub_disconnect() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, role) = store_with_listener_role(&database_url).await;
    store.migrate().await.unwrap();

    let task_id = TaskId::new();
    let mut full_listener = store.result_listener(task_id).await.unwrap();
    let mut probe_listener = store.result_listener(TaskId::new()).await.unwrap();

    // Fill the single-filter buffer (16) and trigger lag without reading.
    for _ in 0..32 {
        sqlx::query("SELECT pg_notify(pgtask.result_channel($1), $1::text)")
            .bind(task_id.as_uuid())
            .execute(store.pool())
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Prevent reconnect and terminate the listener backend so the hub emits a real disconnect.
    sqlx::query(sqlx::AssertSqlSafe(format!("ALTER ROLE {role} NOLOGIN")))
        .execute(store.pool())
        .await
        .unwrap();
    let terminated: bool =
        sqlx::query_scalar("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1")
            .bind(&role)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert!(terminated);

    // Wait until the hub has definitely dispatched the disconnect while full_listener is still full and lagged.
    assert!(matches!(
        timeout(Duration::from_secs(5), probe_listener.recv()).await.unwrap(),
        Err(PostgresError::Notification(_))
    ));
    assert!(matches!(
        timeout(Duration::from_secs(2), full_listener.recv()).await.unwrap(),
        Err(PostgresError::Notification(_))
    ));

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
        .execute(store.pool())
        .await
        .unwrap();
}

#[tokio::test]
async fn ready_listener_for_keeps_multiple_queues_on_the_same_shard() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let mut seen: std::collections::HashMap<String, QueueName> = std::collections::HashMap::new();
    let mut pair = None;
    for index in 0..200 {
        let queue = QueueName::new(format!("shard-pair-{suffix}-{index}")).unwrap();
        let channel: String = sqlx::query_scalar("SELECT pgtask.ready_channel($1)")
            .bind(queue.as_str())
            .fetch_one(store.pool())
            .await
            .unwrap();
        if let Some(first) = seen.insert(channel.clone(), queue.clone()) {
            pair = Some((channel, first, queue));
            break;
        }
    }
    let (channel, queue_a, queue_b) = pair.expect("64 shards must collide within 200 queues");
    let mut listener = store
        .ready_listener_for(&[queue_a.clone(), queue_b.clone()])
        .await
        .unwrap();

    for queue in [&queue_a, &queue_b] {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(&channel)
            .bind(queue.as_str())
            .execute(store.pool())
            .await
            .unwrap();
    }

    let first = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
    let second = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
    let payloads = std::collections::HashSet::from([first.payload().to_owned(), second.payload().to_owned()]);
    assert_eq!(
        payloads,
        std::collections::HashSet::from([queue_a.to_string(), queue_b.to_string()])
    );
}
