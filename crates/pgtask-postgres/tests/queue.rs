use std::time::Duration;
use std::{
    collections::HashSet,
    num::{NonZeroU32, NonZeroU64},
    sync::Arc,
};

use pgtask_core::{
    ConcurrencyKey, EnqueueRequest, EnqueueResult, HandlerVersion, LeaseRenewal, QueueConfig, QueueName, RetryPolicy,
    STORAGE_PROTOCOL_RANGE, STORAGE_PROTOCOL_VERSION, StepName, TaskId, TaskName, TaskState, WorkerId,
};
use pgtask_postgres::{CheckpointCursor, PostgresError, SpawnRequest, Store, StoreConfig, TaskCompletion, TaskFailure};
use serde_json::json;
use sqlx::{
    Acquire, PgConnection,
    postgres::{PgListener, PgPoolOptions},
};
use time::{Duration as TimeDelta, OffsetDateTime};
use tokio::sync::Barrier;
use uuid::Uuid;

fn database_url() -> Option<String> {
    std::env::var("PGTASK_DATABASE_URL").ok()
}

async fn enqueue_concurrently(store: &Store, request: &EnqueueRequest) -> Vec<EnqueueResult> {
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let store = store.clone();
        let request = request.clone();
        tasks.spawn(async move { store.enqueue(&request).await.unwrap() });
    }
    let mut results = Vec::new();
    while let Some(result) = tasks.join_next().await {
        results.push(result.unwrap());
    }
    results
}

async fn configure_test_roles(store: &Store) {
    sqlx::query(
        r"
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgtask_test_producer') THEN
                CREATE ROLE pgtask_test_producer;
                CREATE ROLE pgtask_test_worker;
                CREATE ROLE pgtask_test_observer;
                CREATE ROLE pgtask_test_administrator;
            END IF;
        END
        $$
        ",
    )
    .execute(store.pool())
    .await
    .unwrap();
    let owner: String = sqlx::query_scalar("SELECT current_user")
        .fetch_one(store.pool())
        .await
        .unwrap();
    store
        .configure_grants(
            &owner,
            "pgtask_test_producer",
            "pgtask_test_worker",
            "pgtask_test_observer",
            "pgtask_test_administrator",
        )
        .await
        .unwrap();
}

async fn assert_worker_protocol_grants(connection: &mut PgConnection, queue_name: &str) {
    let storage_protocol: i32 = sqlx::query_scalar("SELECT pgtask.storage_protocol_version()")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(storage_protocol, i32::try_from(STORAGE_PROTOCOL_VERSION).unwrap());
    let storage_protocol_range: (i32, i32) =
        sqlx::query_as("SELECT minimum, maximum FROM pgtask.storage_protocol_range()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(storage_protocol_range, (1, 2));
    let ready_channel: String = sqlx::query_scalar("SELECT pgtask.ready_channel($1)")
        .bind(queue_name)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert!(ready_channel.starts_with("pgtask_ready_"));
    let capable_tasks: i64 =
        sqlx::query_scalar("SELECT capable_tasks FROM pgtask.queue_demand($1, ARRAY['role-task'], ARRAY[1])")
            .bind(queue_name)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(capable_tasks, 1);
    let maintenance_grants: (bool, bool, bool, bool, bool, bool, bool, bool, bool) = sqlx::query_as(
        r"
        SELECT
            has_function_privilege(current_user, 'pgtask.put_schedule(uuid, text, text, bigint, text, text, integer, text, text, integer, jsonb, jsonb, smallint, integer, timestamptz)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.delete_expired_terminal(text, integer)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.wait_for_result(uuid, integer, uuid, text, integer, uuid, bigint)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.recover_result_wait_timeouts(integer)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.register_worker(uuid, text, text, text[], integer[], text[], bigint[], integer[], bigint[], bigint)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.delete_expired_idempotency_keys(text, integer)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.complete_tasks(jsonb)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.fail_tasks(jsonb)', 'EXECUTE'),
            has_function_privilege(current_user, 'pgtask.sample_queue_demand(text, bigint)', 'EXECUTE')
        ",
    )
    .fetch_one(&mut *connection)
    .await
    .unwrap();
    assert_eq!(
        maintenance_grants,
        (true, true, true, true, true, true, true, true, true)
    );
}

async fn assert_producer_reads_checkpoints_by_task_only(producer: &mut PgConnection, task_id: Uuid) {
    let checkpoints: i64 = sqlx::query_scalar("SELECT count(*) FROM pgtask.task_checkpoints($1)")
        .bind(task_id)
        .fetch_one(&mut *producer)
        .await
        .unwrap();
    assert_eq!(checkpoints, 0);
    let error = sqlx::query("SELECT count(*) FROM pgtask.checkpoint_view")
        .execute(&mut *producer)
        .await
        .unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("42501"));
}

async fn can_execute(connection: &mut PgConnection, function: &str) -> bool {
    sqlx::query_scalar("SELECT has_function_privilege(current_user, $1, 'EXECUTE')")
        .bind(function)
        .fetch_one(connection)
        .await
        .unwrap()
}

#[tokio::test]
async fn reports_the_supported_storage_protocol() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    Store::from_pool(store.pool().clone()).health().await.unwrap();

    assert_eq!(
        store.storage_protocol_version().await.unwrap(),
        STORAGE_PROTOCOL_VERSION
    );
    let database_protocol = store.storage_protocol_range().await.unwrap();
    assert_eq!((database_protocol.minimum, database_protocol.maximum), (1, 2));
    assert_eq!(
        store.ensure_storage_protocol(STORAGE_PROTOCOL_RANGE).await.unwrap(),
        Some(database_protocol)
    );
}

#[tokio::test]
async fn query_and_listener_connections_have_independent_endpoints_and_budgets() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect_with_config(
        &StoreConfig::new(&database_url)
            .with_query_connections(NonZeroU32::MIN)
            .with_listener_connections(NonZeroU32::MIN),
    )
    .await
    .unwrap();
    assert_eq!(store.pool().options().get_max_connections(), 1);
    store.health().await.unwrap();

    assert!(
        Store::connect_with_config(&StoreConfig::new(&database_url).with_listener_url("://"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn queue_subscriptions_share_one_listener_and_filter_payloads() {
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
    let suffix = Uuid::new_v4();
    let first_queue = QueueName::new(format!("ready-first-{suffix}")).unwrap();
    let second_queue = QueueName::new(format!("ready-second-{suffix}")).unwrap();
    let mut first_listener = store.ready_listener(&first_queue).await.unwrap();
    let mut second_listener = tokio::time::timeout(Duration::from_secs(1), store.ready_listener(&second_queue))
        .await
        .expect("a shared listener does not need a second database connection")
        .unwrap();

    let mut first_request = EnqueueRequest::new(TaskName::new("ready-first").unwrap(), json!({}));
    first_request.queue_name = first_queue.clone();
    let mut second_request = EnqueueRequest::new(TaskName::new("ready-second").unwrap(), json!({}));
    second_request.queue_name = second_queue.clone();
    store.enqueue(&second_request).await.unwrap();
    store.enqueue(&first_request).await.unwrap();

    let first_notification = tokio::time::timeout(Duration::from_secs(1), first_listener.recv())
        .await
        .unwrap()
        .unwrap();
    let second_notification = tokio::time::timeout(Duration::from_secs(1), second_listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_notification.payload(), first_queue.as_str());
    assert_eq!(second_notification.payload(), second_queue.as_str());
}

#[tokio::test]
async fn invalid_runtime_limits_fail_before_mutating_storage() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("invalid-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("invalid-task").unwrap();
    let worker_id = WorkerId::new();

    assert!(matches!(
        store
            .register_worker(worker_id, &queue_name, "test", &[], Duration::from_secs(1))
            .await,
        Err(PostgresError::MissingCapabilities)
    ));
    assert!(matches!(
        store
            .register_worker(
                worker_id,
                &queue_name,
                "test",
                &[(task_name, HandlerVersion::default(), RetryPolicy::Never)],
                Duration::ZERO,
            )
            .await,
        Err(PostgresError::InvalidLeaseDuration)
    ));
    assert!(matches!(
        store.heartbeat_worker(worker_id, Duration::ZERO, false).await,
        Err(PostgresError::InvalidLeaseDuration)
    ));
    assert!(matches!(
        store.sample_queue_demand(&queue_name, Duration::ZERO).await,
        Err(PostgresError::InvalidSampleInterval)
    ));
    assert!(matches!(
        store.sample_queue_demand(&queue_name, Duration::from_micros(500)).await,
        Err(PostgresError::InvalidSampleInterval)
    ));
    assert!(matches!(
        store.next_task_delay(&queue_name, &[]).await,
        Err(PostgresError::MissingCapabilities)
    ));
    assert!(matches!(
        store.queue_demand(&queue_name, &[]).await,
        Err(PostgresError::MissingCapabilities)
    ));
    assert!(matches!(
        store.delete_expired_terminal(&queue_name, 0).await,
        Err(PostgresError::InvalidRetentionLimit)
    ));
    assert!(matches!(
        store.materialize_due_schedules(0).await,
        Err(PostgresError::InvalidScheduleLimit)
    ));
    assert!(matches!(
        store.recover_wait_timeouts(0).await,
        Err(PostgresError::InvalidWaitLimit)
    ));
    assert!(matches!(
        store.recover_result_wait_timeouts(0).await,
        Err(PostgresError::InvalidWaitLimit)
    ));
    assert!(matches!(
        store.recover_expired(&queue_name, 0).await,
        Err(PostgresError::InvalidClaimLimit)
    ));
}

#[tokio::test]
async fn queue_demand_separates_capable_and_unroutable_ready_tasks() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("demand-{suffix}")).unwrap();
    let supported = TaskName::new(format!("supported-{suffix}")).unwrap();
    let unsupported = TaskName::new(format!("unsupported-{suffix}")).unwrap();
    let capabilities = [(supported.clone(), HandlerVersion::default())];
    let registrations = capabilities
        .clone()
        .map(|(task_name, handler_version)| (task_name, handler_version, RetryPolicy::Never));
    let mut requests = Vec::new();
    for task_name in [supported.clone(), unsupported] {
        let mut request = EnqueueRequest::new(task_name, json!({}));
        request.queue_name = queue_name.clone();
        requests.push(request);
    }
    let mut delayed = EnqueueRequest::new(supported, json!({}));
    delayed.queue_name = queue_name.clone();
    delayed.run_at = Some(OffsetDateTime::now_utc() + TimeDelta::hours(1));
    requests.push(delayed);
    store.enqueue_many(&requests).await.unwrap();
    let worker_id = WorkerId::new();
    store
        .register_worker(worker_id, &queue_name, "test", &registrations, Duration::from_secs(30))
        .await
        .unwrap();

    assert_eq!(
        store.queue_demand(&queue_name, &capabilities).await.unwrap(),
        pgtask_postgres::QueueDemand {
            ready_tasks: 2,
            capable_tasks: 1,
            unroutable_tasks: 1,
        }
    );
    let overview: (i64, i64, i64) = sqlx::query_as(
        "SELECT ready_count, routable_count, unroutable_count FROM pgtask.queue_overview WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(overview, (2, 1, 1));

    assert!(
        store
            .heartbeat_worker(worker_id, Duration::from_secs(30), true)
            .await
            .unwrap()
    );
    let demand = store.queue_demand(&queue_name, &capabilities).await.unwrap();
    assert_eq!(demand.capable_tasks, 1);
    assert_eq!(demand.unroutable_tasks, 2);
    store.set_queue_paused(&queue_name, true).await.unwrap();
    assert_eq!(
        store
            .queue_demand(&queue_name, &capabilities)
            .await
            .unwrap()
            .ready_tasks,
        0
    );
}

#[tokio::test]
async fn invalid_task_and_lease_values_fail_before_mutating_storage() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("invalid-task-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("invalid-task").unwrap();
    let worker_id = WorkerId::new();

    let mut invalid_enqueue = EnqueueRequest::new(task_name.clone(), json!({}));
    invalid_enqueue.max_attempts = 0;
    assert!(matches!(
        store.enqueue(&invalid_enqueue).await,
        Err(PostgresError::InvalidMaxAttempts)
    ));

    let capability = [(task_name.clone(), HandlerVersion::default())];
    assert!(matches!(
        store
            .claim(&queue_name, worker_id, &capability, 0, Duration::from_secs(1))
            .await,
        Err(PostgresError::InvalidClaimLimit)
    ));
    assert!(matches!(
        store
            .claim(&queue_name, worker_id, &capability, 1, Duration::ZERO)
            .await,
        Err(PostgresError::InvalidLeaseDuration)
    ));
    assert!(matches!(
        store
            .claim(&queue_name, worker_id, &[], 1, Duration::from_secs(1))
            .await,
        Err(PostgresError::MissingCapabilities)
    ));
    let unsupported_version = HandlerVersion::new(NonZeroU32::new(u32::try_from(i32::MAX).unwrap() + 1).unwrap());
    assert!(matches!(
        store
            .claim(
                &queue_name,
                worker_id,
                &[(task_name, unsupported_version)],
                1,
                Duration::from_secs(1),
            )
            .await,
        Err(PostgresError::InvalidHandlerVersion)
    ));

    assert!(matches!(
        store.renew_leases(&[], Duration::ZERO).await,
        Err(PostgresError::InvalidLeaseDuration)
    ));
    assert!(matches!(
        store.renew_leases_nonblocking(&[], Duration::ZERO).await,
        Err(PostgresError::InvalidLeaseDuration)
    ));
    let duration = Duration::from_secs(1);
    assert!(store.renew_leases(&[], duration).await.unwrap().is_empty());
    let empty = store.renew_leases_nonblocking(&[], duration).await.unwrap();
    assert!(empty.renewed.is_empty() && empty.busy.is_empty());
    assert!(matches!(
        store
            .sleep_for(
                pgtask_core::TaskId::new(),
                1,
                pgtask_core::LeaseToken::new(),
                &StepName::new("overflow").unwrap(),
                0,
                Duration::MAX,
            )
            .await,
        Err(PostgresError::InvalidSleepDuration)
    ));

    let mut queue = QueueConfig::new(queue_name);
    queue.terminal_retention = Duration::from_secs(u64::MAX);
    assert!(matches!(
        store.put_queue(&queue).await,
        Err(PostgresError::InvalidTask(_))
    ));
    queue.terminal_retention = Duration::ZERO;
    queue.idempotency_retention = Duration::from_secs(u64::MAX);
    assert!(matches!(
        store.put_queue(&queue).await,
        Err(PostgresError::InvalidTask(_))
    ));
    queue.idempotency_retention = Duration::ZERO;
    queue.max_outstanding_tasks = NonZeroU64::new(u64::MAX);
    assert!(matches!(
        store.put_queue(&queue).await,
        Err(PostgresError::InvalidTask(_))
    ));
    queue.max_outstanding_tasks = None;
    queue.starvation_timeout = Duration::from_secs(u64::MAX);
    assert!(matches!(
        store.put_queue(&queue).await,
        Err(PostgresError::InvalidTask(_))
    ));
}

#[tokio::test]
async fn transactional_enqueue_rolls_back_with_its_caller() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("transaction-{suffix}")).unwrap();
    let task_name = TaskName::new("transactional-task").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();

    let mut connection = store.pool().acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    Store::enqueue_on(&mut transaction, &request).await.unwrap();
    transaction.rollback().await.unwrap();
    drop(connection);

    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert!(claimed.is_empty());

    let second = request;
    let mut connection = store.pool().acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let enqueued = Store::enqueue_many_on(&mut transaction, &[second]).await.unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(enqueued.len(), 1);

    let malformed = EnqueueRequest::new(TaskName::new("malformed-batch-result").unwrap(), json!({}));
    let mut transaction = connection.begin().await.unwrap();
    sqlx::query(
        r"
        CREATE OR REPLACE FUNCTION pgtask.enqueue_many(p_tasks jsonb)
        RETURNS TABLE(request_index bigint, task_id uuid, created boolean)
        LANGUAGE sql
        AS $$
            SELECT 99::bigint, '00000000-0000-0000-0000-000000000001'::uuid, true
        $$
        ",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    assert!(matches!(
        Store::enqueue_many_on(&mut transaction, &[malformed]).await,
        Err(PostgresError::InvalidTask(_))
    ));
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn task_transitions_only_notify_their_deterministic_shards() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("notification-shard-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("notification-shard-task-{suffix}")).unwrap();
    let ready_channel: String = sqlx::query_scalar("SELECT pgtask.ready_channel($1)")
        .bind(queue_name.as_str())
        .fetch_one(store.pool())
        .await
        .unwrap();
    let mut listener = PgListener::connect(&database_url).await.unwrap();
    listener.listen("pgtask_ready").await.unwrap();
    listener.listen(&ready_channel).await.unwrap();
    let marker_channel = format!("notification_marker_{}", suffix.simple());
    listener.listen(&marker_channel).await.unwrap();

    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    assert_notification_channel(
        &store,
        &mut listener,
        &marker_channel,
        queue_name.as_str(),
        &ready_channel,
    )
    .await;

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
    let result_channel: String = sqlx::query_scalar("SELECT pgtask.result_channel($1)")
        .bind(task_id.as_uuid())
        .fetch_one(store.pool())
        .await
        .unwrap();
    listener.listen("pgtask_result").await.unwrap();
    listener.listen(&result_channel).await.unwrap();
    assert!(
        store
            .complete(task.id, task.attempt, task.lease_token.unwrap(), Some(&json!(null)))
            .await
            .unwrap()
    );
    assert_notification_channel(
        &store,
        &mut listener,
        &marker_channel,
        &task_id.to_string(),
        &result_channel,
    )
    .await;
}

#[tokio::test]
async fn fenced_transitions_and_expired_lease_recovery() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("transitions-{suffix}")).unwrap();
    let task_name = TaskName::new("transition-task").unwrap();
    let capability = [(task_name.clone(), HandlerVersion::default())];
    let mut request = EnqueueRequest::new(task_name, json!({}));
    request.queue_name = queue_name.clone();
    request.max_attempts = 2;
    let task_id = store.enqueue(&request).await.unwrap().task_id;

    let first = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let first_token = first.lease_token.unwrap();
    assert!(
        store
            .renew_lease(task_id, first.attempt, first_token, Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .renew_lease(
                task_id,
                first.attempt,
                pgtask_core::LeaseToken::new(),
                Duration::from_secs(30),
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .fail(
                task_id,
                first.attempt,
                first_token,
                &json!({"type": "temporary"}),
                Some(Duration::ZERO)
            )
            .await
            .unwrap(),
        Some(TaskState::Pending)
    );

    let second = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_millis(1))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(second.attempt, 2);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(store.recover_expired(&queue_name, 10).await.unwrap(), 1);
    assert!(
        !store
            .complete(
                task_id,
                second.attempt,
                second.lease_token.unwrap(),
                Some(&json!({"late": true}))
            )
            .await
            .unwrap()
    );

    let mut completed_request = EnqueueRequest::new(capability[0].0.clone(), json!({}));
    completed_request.queue_name = queue_name.clone();
    let completed_id = store.enqueue(&completed_request).await.unwrap().task_id;
    let completed_task = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(completed_task.id, completed_id);
    let completed_token = completed_task.lease_token.unwrap();
    assert!(
        store
            .complete(
                completed_id,
                completed_task.attempt,
                completed_token,
                Some(&json!({"ok": true}))
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .complete(completed_id, completed_task.attempt, completed_token, None)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn batch_transitions_preserve_order_fencing_and_retry_states() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("batch-transitions-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("batch-transitions-task-{suffix}")).unwrap();
    let capabilities = [(task_name.clone(), HandlerVersion::default())];
    let requests: Vec<_> = (0..6)
        .map(|index| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({"index": index}));
            request.queue_name = queue_name.clone();
            request
        })
        .collect();
    store.enqueue_many(&requests).await.unwrap();
    let tasks = store
        .claim(&queue_name, WorkerId::new(), &capabilities, 6, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(tasks.len(), 6);

    let completions = [
        TaskCompletion {
            task_id: tasks[0].id,
            attempt: tasks[0].attempt,
            lease_token: tasks[0].lease_token.unwrap(),
            result: Some(json!({"done": true})),
        },
        TaskCompletion {
            task_id: tasks[1].id,
            attempt: tasks[1].attempt,
            lease_token: tasks[1].lease_token.unwrap(),
            result: None,
        },
        TaskCompletion {
            task_id: tasks[2].id,
            attempt: tasks[2].attempt,
            lease_token: pgtask_core::LeaseToken::new(),
            result: Some(json!(null)),
        },
    ];
    assert_eq!(store.complete_many(&completions).await.unwrap(), [true, true, false]);
    assert_eq!(
        store.get_task(tasks[0].id).await.unwrap().unwrap().result,
        Some(json!({"done": true}))
    );
    assert_eq!(store.get_task(tasks[1].id).await.unwrap().unwrap().result, None);
    assert_eq!(
        store.get_task(tasks[2].id).await.unwrap().unwrap().state,
        TaskState::Running
    );

    let failures = [
        TaskFailure {
            task_id: tasks[3].id,
            attempt: tasks[3].attempt,
            lease_token: tasks[3].lease_token.unwrap(),
            error: json!({"message": "retry"}),
            retry_after: Some(Duration::ZERO),
        },
        TaskFailure {
            task_id: tasks[4].id,
            attempt: tasks[4].attempt,
            lease_token: tasks[4].lease_token.unwrap(),
            error: json!({"message": "stop"}),
            retry_after: None,
        },
        TaskFailure {
            task_id: tasks[5].id,
            attempt: tasks[5].attempt,
            lease_token: pgtask_core::LeaseToken::new(),
            error: json!({"message": "stale"}),
            retry_after: None,
        },
    ];
    assert_eq!(
        store.fail_many(&failures).await.unwrap(),
        [Some(TaskState::Pending), Some(TaskState::Failed), None]
    );
    assert!(store.complete_many(&[]).await.unwrap().is_empty());
    assert!(store.fail_many(&[]).await.unwrap().is_empty());
    assert!(matches!(
        store
            .complete_many(&[completions[0].clone(), completions[0].clone()])
            .await,
        Err(PostgresError::InvalidTask(_))
    ));
    assert!(matches!(
        store.fail_many(&[failures[0].clone(), failures[0].clone()]).await,
        Err(PostgresError::InvalidTask(_))
    ));
}

#[tokio::test]
async fn batch_failures_preserve_retry_budget_after_durable_resume() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("batch-resume-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("batch-resume").unwrap();
    let capabilities = [(task_name.clone(), HandlerVersion::default())];
    let mut request = EnqueueRequest::new(task_name, json!({}));
    request.queue_name = queue_name.clone();
    request.max_attempts = 2;
    store.enqueue(&request).await.unwrap();

    let first = store
        .claim(&queue_name, WorkerId::new(), &capabilities, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .sleep_for(
            first.id,
            first.attempt,
            first.lease_token.unwrap(),
            &StepName::new("resume").unwrap(),
            0,
            Duration::ZERO,
        )
        .await
        .unwrap()
        .unwrap();

    for (expected_attempt, expected_state) in [(2, TaskState::Pending), (3, TaskState::Failed)] {
        let task = store
            .claim(&queue_name, WorkerId::new(), &capabilities, 1, Duration::from_secs(30))
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(task.attempt, expected_attempt);
        assert_eq!(task.failed_attempts, expected_attempt - 2);
        let failure = TaskFailure {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
            error: json!({"type": "boom"}),
            retry_after: Some(Duration::ZERO),
        };
        assert_eq!(store.fail_many(&[failure]).await.unwrap(), [Some(expected_state)]);
    }
    let final_task = store.get_task(first.id).await.unwrap().unwrap();
    assert_eq!(final_task.failed_attempts, 2);
}

#[tokio::test]
async fn enqueue_deduplicate_and_claim_supported_due_tasks() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("test-{suffix}")).unwrap();
    let task_name = TaskName::new("known-task").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({"message": "hello"}));
    request.queue_name = queue_name.clone();
    request.idempotency_key = Some(format!("deduplicate-{suffix}"));

    let first = store.enqueue(&request).await.unwrap();
    let duplicate = store.enqueue(&request).await.unwrap();
    assert!(first.created);
    assert!(!duplicate.created);
    assert_eq!(duplicate.task_id, first.task_id);
    assert_eq!(
        store
            .task_count_by_state(&queue_name, TaskState::Pending)
            .await
            .unwrap(),
        1
    );

    let unknown_name = TaskName::new("unknown-task").unwrap();
    let mut unknown = EnqueueRequest::new(unknown_name, json!({}));
    unknown.queue_name = queue_name.clone();
    store.enqueue(&unknown).await.unwrap();

    let mut delayed = EnqueueRequest::new(task_name.clone(), json!({"message": "later"}));
    delayed.queue_name = queue_name.clone();
    delayed.run_at = Some(OffsetDateTime::now_utc() + TimeDelta::hours(1));
    store.enqueue(&delayed).await.unwrap();

    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            10,
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, first.task_id);
    assert_eq!(claimed[0].state, TaskState::Running);
    assert_eq!(claimed[0].attempt, 1);
    assert!(claimed[0].lease_token.is_some());
    assert!(claimed[0].lease_expires_at.is_some());
}

#[tokio::test]
async fn idempotency_retention_is_independent_from_task_history() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("idempotency-retention-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("idempotency-retention-{suffix}")).unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.terminal_retention = Duration::ZERO;
    queue.idempotency_retention = Duration::from_hours(1);
    store.put_queue(&queue).await.unwrap();

    let mut retained_request = EnqueueRequest::new(task_name.clone(), json!({}));
    retained_request.queue_name = queue_name.clone();
    retained_request.idempotency_key = Some("retained".to_owned());
    let retained_id = store.enqueue(&retained_request).await.unwrap().task_id;
    let retained = store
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
    assert!(
        store
            .complete(retained.id, retained.attempt, retained.lease_token.unwrap(), None)
            .await
            .unwrap()
    );
    assert_eq!(store.delete_expired_terminal(&queue_name, 1).await.unwrap(), 1);
    assert!(store.get_task(retained_id).await.unwrap().is_none());
    let duplicate = store.enqueue(&retained_request).await.unwrap();
    assert!(!duplicate.created);
    assert_eq!(duplicate.task_id, retained_id);

    queue.idempotency_retention = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();
    let mut reusable_request = retained_request.clone();
    reusable_request.idempotency_key = Some("reusable".to_owned());
    let reusable_id = store.enqueue(&reusable_request).await.unwrap().task_id;
    let reusable = store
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
    assert_eq!(
        store
            .fail(
                reusable.id,
                reusable.attempt,
                reusable.lease_token.unwrap(),
                &json!({"type": "terminal"}),
                None,
            )
            .await
            .unwrap(),
        Some(TaskState::Failed)
    );
    let actor = format!("idempotency-{suffix}");
    assert!(store.admin_retry_task(reusable_id, &actor).await.unwrap());
    assert!(!store.admin_retry_task(reusable_id, &actor).await.unwrap());
    let retried_duplicate = store.enqueue(&reusable_request).await.unwrap();
    assert!(!retried_duplicate.created);
    assert_eq!(retried_duplicate.task_id, reusable_id);
    assert!(store.cancel(reusable_id).await.unwrap());
    assert_eq!(store.delete_expired_terminal(&queue_name, 1).await.unwrap(), 1);
    let audited_task_id: Uuid =
        sqlx::query_scalar("SELECT task_id FROM pgtask.administrator_audit_view WHERE actor = $1")
            .bind(actor)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(audited_task_id, reusable_id.as_uuid());
    assert_eq!(store.delete_expired_idempotency_keys(&queue_name, 1).await.unwrap(), 1);
    let reused = store.enqueue(&reusable_request).await.unwrap();
    assert!(reused.created);
    assert_ne!(reused.task_id, reusable_id);
    assert!(matches!(
        store.delete_expired_idempotency_keys(&queue_name, 0).await,
        Err(PostgresError::InvalidRetentionLimit)
    ));
}

#[tokio::test]
async fn concurrent_producers_create_one_task_per_idempotency_window() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("concurrent-idempotency-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("concurrent-idempotency-{suffix}")).unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.idempotency_retention = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    request.idempotency_key = Some("one-window".to_owned());

    let first_window = enqueue_concurrently(&store, &request).await;
    assert_eq!(first_window.iter().filter(|result| result.created).count(), 1);
    let first_id = first_window[0].task_id;
    assert!(first_window.iter().all(|result| result.task_id == first_id));
    let first = store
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
    assert!(
        store
            .complete(first.id, first.attempt, first.lease_token.unwrap(), None)
            .await
            .unwrap()
    );

    let second_window = enqueue_concurrently(&store, &request).await;
    assert_eq!(second_window.iter().filter(|result| result.created).count(), 1);
    let second_id = second_window[0].task_id;
    assert_ne!(second_id, first_id);
    assert!(second_window.iter().all(|result| result.task_id == second_id));
}

#[tokio::test]
async fn claim_orders_due_tasks_by_priority_then_run_time() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("priority-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("priority-task").unwrap();
    let now = OffsetDateTime::now_utc() - TimeDelta::minutes(1);
    let requests: Vec<_> = [("low", -1, 0), ("new-high", 10, 20), ("old-high", 10, 10)]
        .into_iter()
        .map(|(name, priority, seconds)| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({"name": name}));
            request.queue_name = queue_name.clone();
            request.priority = priority;
            request.run_at = Some(now + TimeDelta::seconds(seconds));
            request
        })
        .collect();
    store.enqueue_many(&requests).await.unwrap();

    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            3,
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    assert_eq!(
        claimed
            .iter()
            .map(|task| task.payload["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["old-high", "new-high", "low"]
    );
}

#[tokio::test]
async fn starvation_timeout_rescues_the_oldest_due_task() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("starvation-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("starvation-task").unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.starvation_timeout = Duration::ZERO;
    store.put_queue(&queue).await.unwrap();
    let now = OffsetDateTime::now_utc() - TimeDelta::minutes(1);
    let requests: Vec<_> = [("old-low", -10, 0), ("new-high", 10, 30)]
        .into_iter()
        .map(|(name, priority, seconds)| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({"name": name}));
            request.queue_name = queue_name.clone();
            request.priority = priority;
            request.run_at = Some(now + TimeDelta::seconds(seconds));
            request
        })
        .collect();
    store.enqueue_many(&requests).await.unwrap();

    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    assert_eq!(claimed[0].payload["name"], "old-low");
}

#[tokio::test]
async fn queue_capacity_is_atomic_under_concurrent_producers() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("capacity-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("capacity-task").unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.max_outstanding_tasks = NonZeroU64::new(4);
    store.put_queue(&queue).await.unwrap();

    let oversized_batch: Vec<_> = (0..5)
        .map(|sequence| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({"batch": sequence}));
            request.queue_name = queue_name.clone();
            request
        })
        .collect();
    let error = store.enqueue_many(&oversized_batch).await.unwrap_err();
    let PostgresError::Database(sqlx::Error::Database(error)) = error else {
        panic!("unexpected batch enqueue error: {error}");
    };
    assert_eq!(error.code().as_deref(), Some("PT001"));
    assert_eq!(
        store
            .task_count_by_state(&queue_name, TaskState::Pending)
            .await
            .unwrap(),
        0
    );

    let mut producers = tokio::task::JoinSet::new();
    for sequence in 0..16 {
        let store = store.clone();
        let queue_name = queue_name.clone();
        let task_name = task_name.clone();
        producers.spawn(async move {
            let mut request = EnqueueRequest::new(task_name, json!({"sequence": sequence}));
            request.queue_name = queue_name;
            store.enqueue(&request).await
        });
    }
    let mut created = Vec::new();
    let mut rejected = 0;
    while let Some(result) = producers.join_next().await {
        match result.unwrap() {
            Ok(result) => created.push(result.task_id),
            Err(PostgresError::Database(sqlx::Error::Database(error))) => {
                assert_eq!(error.code().as_deref(), Some("PT001"));
                rejected += 1;
            }
            Err(error) => panic!("unexpected enqueue error: {error}"),
        }
    }
    assert_eq!(created.len(), 4);
    assert_eq!(rejected, 12);
    let overview: (i64, Option<i64>, i64) = sqlx::query_as(
        "SELECT outstanding_count, max_outstanding_tasks, starvation_timeout_seconds \
         FROM pgtask.queue_overview WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(overview, (4, Some(4), 300));

    let duplicate_key = format!("capacity-{}", Uuid::new_v4());
    assert!(store.cancel(created[0]).await.unwrap());
    let mut keyed = EnqueueRequest::new(task_name.clone(), json!({}));
    keyed.queue_name = queue_name.clone();
    keyed.idempotency_key = Some(duplicate_key);
    let first = store.enqueue(&keyed).await.unwrap();
    assert!(!store.enqueue(&keyed).await.unwrap().created);
    let running = store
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
    assert!(store.cancel(running.id).await.unwrap());
    assert_ne!(first.task_id, running.id);
    store
        .enqueue(&EnqueueRequest {
            queue_name,
            ..EnqueueRequest::new(task_name, json!({"replacement": true}))
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn queue_capacity_counts_administrative_retries() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("retry-capacity-{suffix}")).unwrap();
    let task_name = TaskName::new("retry-capacity-task").unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.max_outstanding_tasks = NonZeroU64::MIN.into();
    store.put_queue(&queue).await.unwrap();
    let mut request = EnqueueRequest::new(task_name, json!({}));
    request.queue_name = queue_name;
    let retry_id = store.enqueue(&request).await.unwrap().task_id;
    assert!(store.cancel(retry_id).await.unwrap());
    let blocker_id = store.enqueue(&request).await.unwrap().task_id;

    let error = sqlx::query_scalar::<_, bool>("SELECT pgtask.admin_retry_task($1, $2)")
        .bind(retry_id.as_uuid())
        .bind(format!("capacity-full-{suffix}"))
        .fetch_one(store.pool())
        .await
        .unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("PT001"));
    assert!(store.cancel(blocker_id).await.unwrap());
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pgtask.admin_retry_task($1, $2)")
            .bind(retry_id.as_uuid())
            .bind(format!("capacity-retry-{suffix}"))
            .fetch_one(store.pool())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn bounded_queue_reconfiguration_preserves_concurrent_admission() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("reconfigure-capacity-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("reconfigure-capacity-task").unwrap();
    let mut queue = QueueConfig::new(queue_name.clone());
    queue.max_outstanding_tasks = NonZeroU64::new(2);
    store.put_queue(&queue).await.unwrap();

    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pgtask.queues WHERE name = $1 FOR UPDATE")
        .bind(queue_name.as_str())
        .execute(&mut *blocker)
        .await
        .unwrap();

    let mut reconfigure_connection = store.pool().acquire().await.unwrap();
    let reconfigure_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *reconfigure_connection)
        .await
        .unwrap();
    let reconfigure_name = queue_name.clone();
    let reconfigure = tokio::spawn(async move {
        sqlx::query("SELECT * FROM pgtask.put_queue($1, $2, $3, $4, $5)")
            .bind(reconfigure_name.as_str())
            .bind(60_i64)
            .bind(3_600_i64)
            .bind(2_i64)
            .bind(45_i64)
            .execute(&mut *reconfigure_connection)
            .await
            .unwrap();
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            // A backend that is running rather than waiting reports no wait event at all.
            let waiting: bool = sqlx::query_scalar(
                "SELECT coalesce(wait_event_type = 'Lock', false) FROM pg_stat_activity WHERE pid = $1",
            )
            .bind(reconfigure_pid)
            .fetch_one(store.pool())
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mut request = EnqueueRequest::new(task_name, json!({}));
    request.queue_name = queue_name;
    Store::enqueue_on(&mut blocker, &request).await.unwrap();
    blocker.commit().await.unwrap();
    reconfigure.await.unwrap();

    store.enqueue(&request).await.unwrap();
    let error = store.enqueue(&request).await.unwrap_err();
    let PostgresError::Database(sqlx::Error::Database(error)) = error else {
        panic!("unexpected enqueue error: {error}");
    };
    assert_eq!(error.code().as_deref(), Some("PT001"));
}

#[tokio::test]
async fn queue_configuration_pauses_and_resumes_claiming() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("configured-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("configured-task").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    store.enqueue(&request).await.unwrap();

    let implicit = store.get_queue(&queue_name).await.unwrap().unwrap();
    assert_eq!(implicit.terminal_retention, Duration::from_hours(7 * 24));
    assert_eq!(implicit.idempotency_retention, Duration::from_hours(30 * 24));
    assert_eq!(implicit.max_outstanding_tasks, None);
    assert_eq!(implicit.starvation_timeout, Duration::from_mins(5));
    let mut config = QueueConfig::new(queue_name.clone());
    config.terminal_retention = Duration::from_mins(1);
    config.idempotency_retention = Duration::from_hours(1);
    config.max_outstanding_tasks = NonZeroU64::new(100);
    config.starvation_timeout = Duration::from_secs(45);
    let configured = store.put_queue(&config).await.unwrap();
    assert_eq!(configured.terminal_retention, Duration::from_mins(1));
    assert_eq!(configured.idempotency_retention, Duration::from_hours(1));
    assert_eq!(configured.max_outstanding_tasks.unwrap().get(), 100);
    assert_eq!(configured.starvation_timeout, Duration::from_secs(45));
    assert!(
        store
            .set_queue_paused(&queue_name, true)
            .await
            .unwrap()
            .unwrap()
            .paused_at
            .is_some()
    );

    let capability = [(task_name, HandlerVersion::default())];
    assert!(
        store
            .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .set_queue_paused(&queue_name, false)
            .await
            .unwrap()
            .unwrap()
            .paused_at
            .is_none()
    );
    assert_eq!(
        store
            .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn terminal_retention_deletes_bounded_batches() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("retention-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("retained-task").unwrap();
    let mut config = QueueConfig::new(queue_name.clone());
    config.terminal_retention = Duration::ZERO;
    store.put_queue(&config).await.unwrap();
    let mut requests = Vec::new();
    for _ in 0..2 {
        let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
        request.queue_name = queue_name.clone();
        requests.push(request);
    }
    let enqueued = store.enqueue_many(&requests).await.unwrap();
    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            2,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    for task in claimed {
        assert!(
            store
                .complete(task.id, task.attempt, task.lease_token.unwrap(), None)
                .await
                .unwrap()
        );
    }

    assert_eq!(store.delete_expired_terminal(&queue_name, 1).await.unwrap(), 1);
    let mut retained = 0;
    for task in &enqueued {
        retained += usize::from(store.get_task(task.task_id).await.unwrap().is_some());
    }
    assert_eq!(retained, 1);
    assert_eq!(store.delete_expired_terminal(&queue_name, 10).await.unwrap(), 1);
    assert!(store.get_task(enqueued[0].task_id).await.unwrap().is_none());
    assert!(store.get_task(enqueued[1].task_id).await.unwrap().is_none());
}

#[tokio::test]
async fn renews_multiple_fenced_leases_in_one_operation() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("batch-renewal-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("batch-renewal-task").unwrap();
    let requests: Vec<_> = (0..2)
        .map(|_| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
            request.queue_name = queue_name.clone();
            request
        })
        .collect();
    store.enqueue_many(&requests).await.unwrap();
    let tasks = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            2,
            Duration::from_millis(30),
        )
        .await
        .unwrap();
    let previous_expiry = tasks[0].lease_expires_at.unwrap();
    let leases: Vec<_> = tasks
        .iter()
        .map(|task| LeaseRenewal {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
        })
        .collect();

    let renewed = store.renew_leases(&leases, Duration::from_secs(1)).await.unwrap();

    assert_eq!(renewed.len(), 2);
    assert!(
        store
            .get_task(tasks[0].id)
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at
            .unwrap()
            > previous_expiry
    );
}

#[tokio::test]
async fn cancellation_is_terminal_and_fences_running_handlers() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("cancel-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("cancel-task").unwrap();
    let mut requests: Vec<_> = (0..2)
        .map(|_| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
            request.queue_name = queue_name.clone();
            request
        })
        .collect();
    requests[0].idempotency_key = Some(format!("pending-{}", Uuid::new_v4()));
    requests[1].idempotency_key = Some(format!("running-{}", Uuid::new_v4()));
    let enqueued = store.enqueue_many(&requests).await.unwrap();
    assert!(store.cancel(enqueued[0].task_id).await.unwrap());
    assert!(!store.cancel(enqueued[0].task_id).await.unwrap());

    let running = store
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
    assert_eq!(running.id, enqueued[1].task_id);
    assert!(store.cancel(running.id).await.unwrap());
    assert!(
        !store
            .complete(running.id, running.attempt, running.lease_token.unwrap(), None)
            .await
            .unwrap()
    );
    assert_eq!(
        store.get_task(running.id).await.unwrap().unwrap().state,
        TaskState::Cancelled
    );
}

#[tokio::test]
async fn worker_registration_reports_versioned_capabilities_and_expiry() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("registration-{}", Uuid::new_v4())).unwrap();
    store.put_queue(&QueueConfig::new(queue_name.clone())).await.unwrap();
    let worker_id = WorkerId::new();
    assert!(store.get_worker(worker_id).await.unwrap().is_none());
    let capabilities = [
        (TaskName::new("alpha").unwrap(), HandlerVersion::default()),
        (
            TaskName::new("beta").unwrap(),
            HandlerVersion::new(std::num::NonZeroU32::new(2).unwrap()),
        ),
    ];
    let registrations = capabilities
        .clone()
        .map(|(task_name, handler_version)| (task_name, handler_version, RetryPolicy::Never));
    store
        .register_worker(
            worker_id,
            &queue_name,
            "test-version",
            &registrations,
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    let registered = store.get_worker(worker_id).await.unwrap().unwrap();
    assert_eq!(registered.queue_name, queue_name);
    assert_eq!(registered.version, "test-version");
    assert_eq!(registered.capabilities, capabilities);
    assert!(!registered.draining);
    assert!(registered.expires_at > registered.heartbeat_at);

    assert!(
        store
            .heartbeat_worker(worker_id, Duration::from_millis(1), true)
            .await
            .unwrap()
    );
    let stopped = store.get_worker(worker_id).await.unwrap().unwrap();
    assert!(stopped.draining);
    assert!(stopped.heartbeat_at >= registered.heartbeat_at);
}

#[tokio::test]
async fn retry_policies_are_immutable_per_handler_version_and_snapshotted_on_tasks() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("retry-policy-{suffix}")).unwrap();
    let fixed_name = TaskName::new(format!("fixed-{suffix}")).unwrap();
    let exponential_name = TaskName::new(format!("exponential-{suffix}")).unwrap();
    let fixed = RetryPolicy::Fixed {
        delay: Duration::from_secs(3),
    };
    store
        .register_worker(
            WorkerId::new(),
            &queue_name,
            "fixed",
            &[(fixed_name.clone(), HandlerVersion::default(), fixed)],
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    let mut fixed_request = EnqueueRequest::new(fixed_name.clone(), json!({}));
    fixed_request.queue_name = queue_name.clone();
    let fixed_id = store.enqueue(&fixed_request).await.unwrap().task_id;
    assert_eq!(
        store.get_task(fixed_id).await.unwrap().unwrap().retry_policy,
        Some(fixed)
    );

    let mut exponential_request = EnqueueRequest::new(exponential_name.clone(), json!({}));
    exponential_request.queue_name = queue_name.clone();
    let exponential_id = store.enqueue(&exponential_request).await.unwrap().task_id;
    assert_eq!(
        store.get_task(exponential_id).await.unwrap().unwrap().retry_policy,
        None
    );
    let exponential = RetryPolicy::Exponential {
        base_delay: Duration::from_secs(2),
        factor: 3,
        max_delay: Duration::from_secs(20),
    };
    store
        .register_worker(
            WorkerId::new(),
            &queue_name,
            "exponential",
            &[(exponential_name.clone(), HandlerVersion::default(), exponential)],
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(exponential_name, HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claimed.id, exponential_id);
    assert_eq!(claimed.retry_policy, Some(exponential));

    let conflict = store
        .register_worker(
            WorkerId::new(),
            &queue_name,
            "conflict",
            &[(fixed_name, HandlerVersion::default(), RetryPolicy::Never)],
            Duration::from_secs(30),
        )
        .await
        .unwrap_err();
    assert!(conflict.to_string().contains("retry policy is immutable"));
}

#[tokio::test]
async fn rejects_oversized_task_values_without_partial_transitions() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("limits-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("limited-task").unwrap();
    let mut oversized = EnqueueRequest::new(task_name.clone(), json!("x".repeat(1_048_576)));
    oversized.queue_name = queue_name.clone();
    assert!(store.enqueue(&oversized).await.is_err());

    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let running = store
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
    assert!(
        store
            .complete(
                task_id,
                running.attempt,
                running.lease_token.unwrap(),
                Some(&json!("x".repeat(1_048_576))),
            )
            .await
            .is_err()
    );
    assert_eq!(
        store.get_task(task_id).await.unwrap().unwrap().state,
        TaskState::Running
    );
}

#[tokio::test]
async fn concurrent_claimers_receive_each_task_once() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("contention-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("contended-task").unwrap();
    for sequence in 0..40 {
        let mut request = EnqueueRequest::new(task_name.clone(), json!({"sequence": sequence}));
        request.queue_name = queue_name.clone();
        store.enqueue(&request).await.unwrap();
    }

    let barrier = Arc::new(Barrier::new(8));
    let mut claimers = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let store = store.clone();
        let queue_name = queue_name.clone();
        let task_name = task_name.clone();
        let barrier = Arc::clone(&barrier);
        claimers.spawn(async move {
            barrier.wait().await;
            store
                .claim(
                    &queue_name,
                    WorkerId::new(),
                    &[(task_name, HandlerVersion::default())],
                    10,
                    Duration::from_secs(30),
                )
                .await
                .unwrap()
        });
    }

    let mut claimed_ids = HashSet::new();
    while let Some(tasks) = claimers.join_next().await {
        for task in tasks.unwrap() {
            assert!(claimed_ids.insert(task.id));
        }
    }
    assert_eq!(claimed_ids.len(), 40);
}

#[tokio::test]
async fn batch_enqueue_is_ordered_and_atomic() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("batch-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("batch-task").unwrap();
    let requests: Vec<_> = (0..5)
        .map(|sequence| {
            let mut request = EnqueueRequest::new(task_name.clone(), json!({"sequence": sequence}));
            request.queue_name = queue_name.clone();
            request.idempotency_key = Some(format!("{queue_name}-{sequence}"));
            request
        })
        .collect();

    let inserted = store.enqueue_many(&requests).await.unwrap();
    assert_eq!(inserted.len(), requests.len());
    assert!(inserted.iter().all(|result| result.created));
    let duplicate = store.enqueue_many(&requests).await.unwrap();
    assert_eq!(
        duplicate.iter().map(|result| result.task_id).collect::<Vec<_>>(),
        inserted.iter().map(|result| result.task_id).collect::<Vec<_>>()
    );
    assert!(duplicate.iter().all(|result| !result.created));

    let mut invalid = requests.clone();
    invalid[2].max_attempts = 0;
    assert!(store.enqueue_many(&invalid).await.is_err());
}

#[tokio::test]
async fn committed_transitions_survive_client_restarts() {
    let Some(database_url) = database_url() else {
        return;
    };
    let mut store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("crash-paths-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("crash-path-task").unwrap();
    let capability = [(task_name.clone(), HandlerVersion::default())];
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    request.max_attempts = 4;
    let task_id = store.enqueue(&request).await.unwrap().task_id;

    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(
        store.get_task(task_id).await.unwrap().unwrap().state,
        TaskState::Pending
    );

    let claimed = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_millis(50))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let lease_token = claimed.lease_token.unwrap();
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(store.get_task(task_id).await.unwrap().unwrap().attempt, 1);

    let previous_expiry = claimed.lease_expires_at.unwrap();
    assert!(
        store
            .renew_lease(task_id, claimed.attempt, lease_token, Duration::from_secs(30))
            .await
            .unwrap()
    );
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert!(
        store
            .get_task(task_id)
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at
            .unwrap()
            > previous_expiry
    );

    assert_eq!(
        store
            .fail(
                task_id,
                claimed.attempt,
                lease_token,
                &json!({"type": "transient"}),
                Some(Duration::ZERO),
            )
            .await
            .unwrap(),
        Some(TaskState::Pending)
    );
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(
        store.get_task(task_id).await.unwrap().unwrap().state,
        TaskState::Pending
    );

    let terminal = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store
            .fail(
                task_id,
                terminal.attempt,
                terminal.lease_token.unwrap(),
                &json!({"type": "terminal"}),
                None,
            )
            .await
            .unwrap(),
        Some(TaskState::Failed)
    );
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(store.get_task(task_id).await.unwrap().unwrap().state, TaskState::Failed);
}

#[tokio::test]
async fn committed_completion_and_recovery_survive_client_restarts() {
    let Some(database_url) = database_url() else {
        return;
    };
    let mut store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("crash-terminal-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("crash-terminal-task").unwrap();
    let capability = [(task_name.clone(), HandlerVersion::default())];
    let mut request = EnqueueRequest::new(task_name, json!({}));
    request.queue_name = queue_name.clone();
    request.max_attempts = 4;

    request.idempotency_key = Some(format!("complete-{}", Uuid::new_v4()));
    let completed_id = store.enqueue(&request).await.unwrap().task_id;
    let completed = store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(
        store
            .complete(
                completed_id,
                completed.attempt,
                completed.lease_token.unwrap(),
                Some(&json!({"durable": true})),
            )
            .await
            .unwrap()
    );
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    let completed = store.get_task(completed_id).await.unwrap().unwrap();
    assert_eq!(completed.state, TaskState::Succeeded);
    assert_eq!(completed.result, Some(json!({"durable": true})));

    request.idempotency_key = Some(format!("recover-{}", Uuid::new_v4()));
    let recovered_id = store.enqueue(&request).await.unwrap().task_id;
    store
        .claim(&queue_name, WorkerId::new(), &capability, 1, Duration::from_millis(1))
        .await
        .unwrap();
    drop(store);
    tokio::time::sleep(Duration::from_millis(5)).await;
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(store.recover_expired(&queue_name, 1).await.unwrap(), 1);
    drop(store);
    store = Store::connect(&database_url).await.unwrap();
    assert_eq!(
        store.get_task(recovered_id).await.unwrap().unwrap().state,
        TaskState::Pending
    );
}

#[tokio::test]
async fn a_run_at_beyond_the_year_9999_reads_back() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("far-future-{}", Uuid::new_v4())).unwrap();
    let mut request = EnqueueRequest::new(TaskName::new("far-future").unwrap(), json!({}));
    request.queue_name = queue_name.clone();
    // A producer that passes milliseconds where seconds belong lands tens of thousands of years out.
    let run_at = time::macros::datetime!(+58000-01-01 0:00 UTC);
    request.run_at = Some(run_at);
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    assert_eq!(store.get_task(task_id).await.unwrap().unwrap().run_at, run_at);

    // Only SQL can write `infinity`, and reading it back must not fail either.
    let task_id: Uuid =
        sqlx::query_scalar("SELECT task_id FROM pgtask.enqueue('far-future', '{}'::jsonb, $1, 1, 'infinity')")
            .bind(queue_name.as_str())
            .fetch_one(store.pool())
            .await
            .unwrap();
    let task = store.get_task(TaskId::from_uuid(task_id)).await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Pending);
    assert!(task.run_at > run_at);
}

#[tokio::test]
async fn checkpoints_replay_the_first_fenced_value_and_enforce_size_limits() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("checkpoint-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("checkpoint-task").unwrap();
    let step_name = StepName::new("fetch-user").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let running = store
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
    let lease_token = running.lease_token.unwrap();

    let first = store
        .commit_checkpoint(
            task_id,
            running.attempt,
            lease_token,
            &step_name,
            0,
            &json!({"user": 1}),
        )
        .await
        .unwrap()
        .unwrap();
    let replayed = store
        .commit_checkpoint(
            task_id,
            running.attempt,
            lease_token,
            &step_name,
            0,
            &json!({"user": 2}),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replayed.value, first.value);
    assert_eq!(
        store
            .get_checkpoint(task_id, running.handler_version, &step_name, 0)
            .await
            .unwrap()
            .unwrap()
            .value,
        json!({"user": 1})
    );
    assert!(
        store
            .commit_checkpoint(
                task_id,
                running.attempt,
                pgtask_core::LeaseToken::new(),
                &step_name,
                1,
                &json!({}),
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .commit_checkpoint(
                task_id,
                running.attempt,
                lease_token,
                &step_name,
                2,
                &json!("x".repeat(1_048_576)),
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn task_checkpoints_lists_one_tasks_checkpoints_oldest_first() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("checkpoint-list-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("checkpoint-list-task").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
    let other_task_id = store.enqueue(&request).await.unwrap().task_id;
    let claimed = store
        .claim(
            &queue_name,
            WorkerId::new(),
            &[(task_name, HandlerVersion::default())],
            2,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(store.task_checkpoints(task_id).await.unwrap(), []);

    let mut committed = Vec::new();
    for (owner, step_name) in [
        (task_id, "second-by-name"),
        (other_task_id, "other"),
        (task_id, "first-by-name"),
    ] {
        let task = claimed.iter().find(|task| task.id == owner).unwrap();
        let checkpoint = store
            .commit_checkpoint(
                owner,
                task.attempt,
                task.lease_token.unwrap(),
                &StepName::new(step_name).unwrap(),
                0,
                &json!(step_name),
            )
            .await
            .unwrap()
            .unwrap();
        if owner == task_id {
            committed.push(checkpoint);
        }
    }

    assert_eq!(store.task_checkpoints(task_id).await.unwrap(), committed);
}

#[tokio::test]
async fn task_snapshot_fetches_only_new_checkpoints_after_cursor() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    assert_eq!(store.task_snapshot(TaskId::new(), None).await.unwrap(), None);

    let queue_name = QueueName::new(format!("snapshot-delta-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("snapshot-delta-task").unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    let task_id = store.enqueue(&request).await.unwrap().task_id;

    let initial = store.task_snapshot(task_id, None).await.unwrap().unwrap();
    assert_eq!(initial.result.state, TaskState::Pending);
    assert!(initial.reset);
    assert!(initial.checkpoints.is_empty());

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

    let first = store
        .commit_checkpoint(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("nullable").unwrap(),
            0,
            &json!(null),
        )
        .await
        .unwrap()
        .unwrap();

    let after_first = store.task_snapshot(task_id, None).await.unwrap().unwrap();
    assert_eq!(after_first.result.state, TaskState::Running);
    assert!(after_first.reset);
    assert_eq!(after_first.checkpoints, vec![first.clone()]);

    let cursor = CheckpointCursor {
        through: first.created_at,
        seen: 1,
    };
    let unchanged = store.task_snapshot(task_id, Some(cursor)).await.unwrap().unwrap();
    assert_eq!(unchanged.result.state, TaskState::Running);
    assert!(!unchanged.reset);
    assert!(unchanged.checkpoints.is_empty());

    let second = store
        .commit_checkpoint(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("second").unwrap(),
            0,
            &json!({"n": 2}),
        )
        .await
        .unwrap()
        .unwrap();

    let after_second = store.task_snapshot(task_id, Some(cursor)).await.unwrap().unwrap();
    assert_eq!(after_second.result.state, TaskState::Running);
    if second.created_at > first.created_at {
        assert!(!after_second.reset);
        assert_eq!(after_second.checkpoints, vec![second.clone()]);
    } else {
        assert!(after_second.reset);
        assert_eq!(after_second.checkpoints, store.task_checkpoints(task_id).await.unwrap());
    }

    assert!(
        store
            .complete(task.id, task.attempt, task.lease_token.unwrap(), Some(&json!("done")))
            .await
            .unwrap()
    );
    let final_cursor = CheckpointCursor {
        through: second.created_at,
        seen: 2,
    };
    let finished = store.task_snapshot(task_id, Some(final_cursor)).await.unwrap().unwrap();
    assert_eq!(finished.result.state, TaskState::Succeeded);
    assert_eq!(finished.result.result, Some(json!("done")));
    assert!(!finished.reset);
    assert!(finished.checkpoints.is_empty());
}

#[tokio::test]
async fn runtime_roles_only_receive_their_protocol_capabilities() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    configure_test_roles(&store).await;

    let queue_name = format!("roles-{}", Uuid::new_v4());
    let mut producer = store.pool().acquire().await.unwrap();
    sqlx::query("SET ROLE pgtask_test_producer")
        .execute(&mut *producer)
        .await
        .unwrap();
    let producer_protocol: (i32, i32) = sqlx::query_as("SELECT minimum, maximum FROM pgtask.storage_protocol_range()")
        .fetch_one(&mut *producer)
        .await
        .unwrap();
    assert_eq!(producer_protocol, (1, 2));
    assert!(!can_execute(&mut producer, "pgtask.put_queue(text, bigint, bigint, bigint, bigint)").await);
    let task_id: Uuid =
        sqlx::query_scalar("SELECT task_id FROM pgtask.enqueue('role-task', '{}'::jsonb, $1) WHERE created")
            .bind(&queue_name)
            .fetch_one(&mut *producer)
            .await
            .unwrap();
    let result_channel: String = sqlx::query_scalar("SELECT pgtask.result_channel($1)")
        .bind(task_id)
        .fetch_one(&mut *producer)
        .await
        .unwrap();
    assert!(result_channel.starts_with("pgtask_result_"));
    assert_producer_reads_checkpoints_by_task_only(&mut producer, task_id).await;
    let error = sqlx::query("SELECT count(*) FROM pgtask.tasks")
        .execute(&mut *producer)
        .await
        .unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("42501"));
    sqlx::query("RESET ROLE").execute(&mut *producer).await.unwrap();
    drop(producer);

    let mut worker = store.pool().acquire().await.unwrap();
    sqlx::query("SET ROLE pgtask_test_worker")
        .execute(&mut *worker)
        .await
        .unwrap();
    assert_worker_protocol_grants(&mut worker, &queue_name).await;
    assert!(!can_execute(&mut worker, "pgtask.task_checkpoints(uuid)").await);
    let claimed_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM pgtask.claim($1, gen_random_uuid(), ARRAY['role-task'], ARRAY[1], 1, 30000)",
    )
    .bind(&queue_name)
    .fetch_one(&mut *worker)
    .await
    .unwrap();
    assert_eq!(claimed_id, task_id);
    let error = sqlx::query("SELECT * FROM pgtask.cancel_task($1)")
        .bind(task_id)
        .execute(&mut *worker)
        .await
        .unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("42501"));
    sqlx::query("RESET ROLE").execute(&mut *worker).await.unwrap();
    drop(worker);

    let mut observer = store.pool().acquire().await.unwrap();
    sqlx::query("SET ROLE pgtask_test_observer")
        .execute(&mut *observer)
        .await
        .unwrap();
    let visible_tasks: i64 = sqlx::query_scalar("SELECT count(*) FROM pgtask.task_view WHERE id = $1")
        .bind(task_id)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_eq!(visible_tasks, 1);
    let error = sqlx::query("SELECT count(*) FROM pgtask.tasks")
        .execute(&mut *observer)
        .await
        .unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("42501"));
    sqlx::query("RESET ROLE").execute(&mut *observer).await.unwrap();
    drop(observer);

    let mut administrator = store.pool().acquire().await.unwrap();
    sqlx::query("SET ROLE pgtask_test_administrator")
        .execute(&mut *administrator)
        .await
        .unwrap();
    assert!(
        can_execute(
            &mut administrator,
            "pgtask.put_queue(text, bigint, bigint, bigint, bigint)"
        )
        .await
    );
    let cancelled: Option<String> = sqlx::query_scalar("SELECT task_name FROM pgtask.cancel_task($1)")
        .bind(task_id)
        .fetch_optional(&mut *administrator)
        .await
        .unwrap();
    assert_eq!(cancelled.as_deref(), Some("role-task"));
    sqlx::query("RESET ROLE").execute(&mut *administrator).await.unwrap();
    drop(administrator);
}

#[tokio::test]
async fn live_worker_count_follows_registration_and_expiry() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("live-workers-{}", Uuid::new_v4())).unwrap();
    store.put_queue(&QueueConfig::new(queue_name.clone())).await.unwrap();
    assert_eq!(store.live_worker_count(&queue_name).await.unwrap(), 0);

    let registrations = [(
        TaskName::new("live-worker-task").unwrap(),
        HandlerVersion::default(),
        RetryPolicy::Never,
    )];
    let first = WorkerId::new();
    let second = WorkerId::new();
    for worker_id in [first, second] {
        store
            .register_worker(worker_id, &queue_name, "test", &registrations, Duration::from_secs(30))
            .await
            .unwrap();
    }
    assert_eq!(store.live_worker_count(&queue_name).await.unwrap(), 2);

    // A worker that stops heartbeating stops counting once its lease on the registration expires.
    store
        .heartbeat_worker(first, Duration::from_millis(1), false)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(store.live_worker_count(&queue_name).await.unwrap(), 1);
}

#[tokio::test]
async fn concurrent_workers_elect_one_queue_demand_sampler_per_interval() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("heartbeat-sampler-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("heartbeat-sampler-task-{suffix}")).unwrap();
    let missing_name = TaskName::new(format!("heartbeat-missing-task-{suffix}")).unwrap();
    let registrations = [(task_name.clone(), HandlerVersion::default(), RetryPolicy::Never)];
    let mut routable = EnqueueRequest::new(task_name, json!({}));
    routable.queue_name = queue_name.clone();
    store.enqueue(&routable).await.unwrap();
    let mut unroutable = EnqueueRequest::new(missing_name, json!({}));
    unroutable.queue_name = queue_name.clone();
    store.enqueue(&unroutable).await.unwrap();
    let worker_ids = [WorkerId::new(), WorkerId::new(), WorkerId::new(), WorkerId::new()];
    for worker_id in worker_ids {
        store
            .register_worker(worker_id, &queue_name, "test", &registrations, Duration::from_mins(1))
            .await
            .unwrap();
    }
    let interval = Duration::from_secs(30);
    let seeded = store.sample_queue_demand(&queue_name, interval).await.unwrap();
    assert!(seeded.sampled);
    assert_eq!((seeded.routable_tasks, seeded.unroutable_tasks), (1, 1));
    sqlx::query(
        "UPDATE pgtask.queues SET demand_sampled_at = statement_timestamp() - interval '1 hour' WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .execute(store.pool())
    .await
    .unwrap();

    let barrier = Arc::new(Barrier::new(worker_ids.len() + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in worker_ids {
        let store = store.clone();
        let barrier = Arc::clone(&barrier);
        let queue_name = queue_name.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            store.sample_queue_demand(&queue_name, interval).await.unwrap()
        });
    }
    barrier.wait().await;
    let mut samples = Vec::new();
    while let Some(sample) = tasks.join_next().await {
        samples.push(sample.unwrap());
    }
    assert!(samples.iter().all(|sample| sample.live_workers == 4));
    assert!(
        samples
            .iter()
            .all(|sample| (sample.routable_tasks, sample.unroutable_tasks) == (1, 1))
    );
    assert_eq!(samples.iter().filter(|sample| sample.sampled).count(), 1);
}

#[tokio::test]
async fn queue_demand_sampling_honors_its_window_without_waiting_for_the_election_lock() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("sampling-window-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new(format!("sampling-window-task-{}", Uuid::new_v4())).unwrap();
    let worker_id = WorkerId::new();
    store
        .register_worker(
            worker_id,
            &queue_name,
            "test",
            &[(task_name, HandlerVersion::default(), RetryPolicy::Never)],
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    let interval = Duration::from_secs(30);
    assert!(store.sample_queue_demand(&queue_name, interval).await.unwrap().sampled);

    sqlx::query(
        "UPDATE pgtask.queues SET demand_sampled_at = statement_timestamp() - interval '29 seconds' WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .execute(store.pool())
    .await
    .unwrap();
    let early = store.sample_queue_demand(&queue_name, interval).await.unwrap();
    assert!(early.sampled);

    sqlx::query(
        "UPDATE pgtask.queues SET demand_sampled_at = statement_timestamp() - interval '15 seconds' WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .execute(store.pool())
    .await
    .unwrap();
    let inside_window = store.sample_queue_demand(&queue_name, interval).await.unwrap();
    assert!(!inside_window.sampled);

    sqlx::query(
        "UPDATE pgtask.queues SET demand_sampled_at = statement_timestamp() - interval '1 hour' WHERE name = $1",
    )
    .bind(queue_name.as_str())
    .execute(store.pool())
    .await
    .unwrap();
    let mut lock = store.pool().begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('pgtask.demand.' || $1, 0))")
        .bind(queue_name.as_str())
        .execute(&mut *lock)
        .await
        .unwrap();
    let locked = tokio::time::timeout(Duration::from_secs(5), store.sample_queue_demand(&queue_name, interval))
        .await
        .unwrap()
        .unwrap();
    assert!(!locked.sampled);
    lock.commit().await.unwrap();

    let missing_queue = QueueName::new(format!("missing-sampling-{}", Uuid::new_v4())).unwrap();
    let missing = store.sample_queue_demand(&missing_queue, interval).await.unwrap();
    assert!(!missing.sampled);
    assert_eq!(
        (missing.live_workers, missing.routable_tasks, missing.unroutable_tasks),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn a_listener_requires_at_least_one_queue() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    // Subscribing to nothing would open a listener that can never deliver a ready notification,
    // so it is rejected rather than silently idling.
    assert!(matches!(
        store.ready_listener_for(&[]).await,
        Err(PostgresError::MissingQueues)
    ));
}

async fn assert_notification_channel(
    store: &Store,
    listener: &mut PgListener,
    marker_channel: &str,
    payload: &str,
    expected_channel: &str,
) {
    sqlx::query("SELECT pg_notify($1, 'unrelated')")
        .bind(expected_channel)
        .execute(store.pool())
        .await
        .unwrap();
    // PostgreSQL delivers notifications in transaction commit order.
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(marker_channel)
        .execute(store.pool())
        .await
        .unwrap();
    let channels = tokio::time::timeout(Duration::from_secs(10), async {
        let mut channels = Vec::new();
        loop {
            let notification = listener.recv().await.unwrap();
            if notification.channel() == marker_channel {
                break channels;
            }
            if notification.payload() == payload {
                channels.push(notification.channel().to_owned());
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(channels, [expected_channel]);
}

#[tokio::test]
async fn expired_worker_rows_are_deleted_after_their_grace_period() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue_name = QueueName::new(format!("expired-workers-{}", Uuid::new_v4())).unwrap();
    let capabilities = [(
        TaskName::new("expired-workers").unwrap(),
        HandlerVersion::default(),
        RetryPolicy::Never,
    )];
    let expired = WorkerId::new();
    store
        .register_worker(expired, &queue_name, "test", &capabilities, Duration::from_millis(1))
        .await
        .unwrap();
    let live = WorkerId::new();
    store
        .register_worker(live, &queue_name, "test", &capabilities, Duration::from_hours(1))
        .await
        .unwrap();
    // Other tests read their own rows right after expiring them; stay well clear of that.
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert!(matches!(
        store.delete_expired_workers(Duration::ZERO, 0).await,
        Err(PostgresError::InvalidRetentionLimit)
    ));
    // Still inside its grace period.
    while store
        .delete_expired_workers(Duration::from_hours(1), 100)
        .await
        .unwrap()
        == 100
    {}
    assert!(store.get_worker(expired).await.unwrap().is_some());
    while store
        .delete_expired_workers(Duration::from_millis(200), 100)
        .await
        .unwrap()
        == 100
    {}
    assert!(store.get_worker(expired).await.unwrap().is_none());
    assert!(store.get_worker(live).await.unwrap().is_some());
    let capabilities: i64 = sqlx::query_scalar("SELECT count(*) FROM pgtask.worker_capabilities WHERE worker_id = $1")
        .bind(expired.as_uuid())
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(capabilities, 0);
}

#[tokio::test]
async fn concurrency_limits_validate_and_manage_queue_entries() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue = QueueName::new(format!("conc-crud-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("conc.crud").unwrap();
    let key = ConcurrencyKey::new("openrouter/kimi-k2.6").unwrap();

    let mut bad = EnqueueRequest::new(task_name, json!({}));
    bad.queue_name = queue.clone();
    bad.concurrency_limit = Some(NonZeroU32::new(1).unwrap());
    assert!(matches!(
        store.enqueue(&bad).await,
        Err(PostgresError::ConcurrencyLimitWithoutKey)
    ));
    bad.concurrency_key = Some(key.clone());
    bad.concurrency_limit = Some(NonZeroU32::MAX);
    assert!(matches!(
        store.enqueue(&bad).await,
        Err(PostgresError::InvalidConcurrencyLimit)
    ));
    assert!(matches!(
        store.put_concurrency_limit(&queue, &key, NonZeroU32::MAX).await,
        Err(PostgresError::InvalidConcurrencyLimit)
    ));

    let configured = store
        .put_concurrency_limit(&queue, &key, NonZeroU32::new(2).unwrap())
        .await
        .unwrap();
    assert_eq!(configured.queue_name, queue);
    assert_eq!(configured.concurrency_key, key);
    assert_eq!(configured.max_concurrent.get(), 2);
    assert_eq!(
        store.get_concurrency_limit(&queue, &key).await.unwrap(),
        Some(configured.clone())
    );
    assert_eq!(store.list_concurrency_limits(&queue).await.unwrap(), vec![configured]);

    assert!(store.delete_concurrency_limit(&queue, &key).await.unwrap());
    assert!(!store.delete_concurrency_limit(&queue, &key).await.unwrap());
    assert_eq!(store.get_concurrency_limit(&queue, &key).await.unwrap(), None);
}

#[tokio::test]
async fn concurrency_limits_enforce_caps_and_skip_saturated_keys() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue = QueueName::new(format!("conc-queue-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("conc.work").unwrap();
    let capabilities = [(task_name.clone(), HandlerVersion::default())];
    let key_a = ConcurrencyKey::new("openrouter/kimi-k2.6").unwrap();
    let key_b = ConcurrencyKey::new("openai/gpt-5").unwrap();

    store
        .put_concurrency_limit(&queue, &key_a, NonZeroU32::new(2).unwrap())
        .await
        .unwrap();

    let mut keyed_a = EnqueueRequest::new(task_name.clone(), json!({"key": "a"}));
    keyed_a.queue_name = queue.clone();
    keyed_a.priority = 10;
    keyed_a.concurrency_key = Some(key_a.clone());
    store.enqueue(&keyed_a).await.unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    Store::enqueue_on(&mut tx, &keyed_a).await.unwrap();
    tx.commit().await.unwrap();
    store.enqueue_many(&[keyed_a.clone(), keyed_a.clone()]).await.unwrap();

    let mut keyed_b = EnqueueRequest::new(task_name.clone(), json!({"key": "b"}));
    keyed_b.queue_name = queue.clone();
    keyed_b.priority = 5;
    keyed_b.concurrency_key = Some(key_b.clone());
    keyed_b.concurrency_limit = Some(NonZeroU32::new(1).unwrap());
    store.enqueue_many(&[keyed_b.clone(), keyed_b.clone()]).await.unwrap();

    let mut unkeyed = EnqueueRequest::new(task_name.clone(), json!({"key": null}));
    unkeyed.queue_name = queue.clone();
    unkeyed.priority = 1;
    store.enqueue(&unkeyed).await.unwrap();

    let claimed = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 4);
    assert_eq!(
        claimed
            .iter()
            .filter(|task| task.concurrency_key.as_ref() == Some(&key_a))
            .count(),
        2
    );
    assert_eq!(
        claimed
            .iter()
            .filter(|task| task.concurrency_key.as_ref() == Some(&key_b))
            .count(),
        1
    );
    assert_eq!(claimed.iter().filter(|task| task.concurrency_key.is_none()).count(), 1);

    let key_b_task = claimed
        .iter()
        .find(|task| task.concurrency_key.as_ref() == Some(&key_b))
        .unwrap();
    assert_eq!(key_b_task.concurrency_limit, Some(NonZeroU32::new(1).unwrap()));
    let fetched = store.get_task(key_b_task.id).await.unwrap().unwrap();
    assert_eq!(fetched.concurrency_key, Some(key_b.clone()));
    assert_eq!(fetched.concurrency_limit, Some(NonZeroU32::new(1).unwrap()));

    assert!(
        store
            .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.next_task_delay(&queue, &capabilities).await.unwrap(), None);

    let first_a = claimed
        .iter()
        .find(|task| task.concurrency_key.as_ref() == Some(&key_a))
        .unwrap();
    assert!(
        store
            .complete(first_a.id, first_a.attempt, first_a.lease_token.unwrap(), None)
            .await
            .unwrap()
    );
    let next = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].concurrency_key, Some(key_a.clone()));

    assert!(store.delete_concurrency_limit(&queue, &key_a).await.unwrap());
    let unblocked = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(unblocked.len(), 1);
    assert_eq!(unblocked[0].concurrency_key, Some(key_a));
}

#[tokio::test]
async fn concurrency_slots_release_on_suspend_and_lease_recovery() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue = QueueName::new(format!("conc-release-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("conc.release").unwrap();
    let capabilities = [(task_name.clone(), HandlerVersion::default())];
    let key = ConcurrencyKey::new("openai/gpt-5").unwrap();

    let mut req = EnqueueRequest::new(task_name, json!({}));
    req.queue_name = queue.clone();
    req.concurrency_key = Some(key.clone());
    req.concurrency_limit = Some(NonZeroU32::new(1).unwrap());
    store.enqueue_many(&[req.clone(), req]).await.unwrap();

    let first = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert!(
        store
            .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );

    let sleep_step = StepName::new("sleep").unwrap();
    assert!(
        store
            .sleep_for(
                first[0].id,
                first[0].attempt,
                first[0].lease_token.unwrap(),
                &sleep_step,
                0,
                Duration::from_hours(1),
            )
            .await
            .unwrap()
            .is_some()
    );
    let second = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].concurrency_key, Some(key.clone()));

    sqlx::query("UPDATE pgtask.tasks SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = $1")
        .bind(second[0].id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(store.recover_expired(&queue, 10).await.unwrap(), 1);
    let reclaimed = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, second[0].id);
    assert_eq!(reclaimed[0].concurrency_key, Some(key));
}

#[tokio::test]
async fn concurrency_limits_are_strict_under_concurrent_workers_and_spawns() {
    let Some(database_url) = database_url() else {
        return;
    };
    let config = StoreConfig::new(&database_url).with_query_connections(NonZeroU32::new(24).unwrap());
    let store = Arc::new(Store::connect_with_config(&config).await.unwrap());
    store.migrate().await.unwrap();

    let queue = QueueName::new(format!("conc-race-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("conc.race").unwrap();
    let child_name = TaskName::new("conc.child").unwrap();
    let key = ConcurrencyKey::new("rate-limited/model").unwrap();

    // Queue limit = 3, per-task limit = 2 -> effective limit is the smaller one (2).
    store
        .put_concurrency_limit(&queue, &key, NonZeroU32::new(3).unwrap())
        .await
        .unwrap();

    let mut req = EnqueueRequest::new(task_name.clone(), json!({}));
    req.queue_name = queue.clone();
    req.concurrency_key = Some(key.clone());
    req.concurrency_limit = Some(NonZeroU32::new(2).unwrap());
    let batch: Vec<_> = (0..12).map(|_| req.clone()).collect();
    store.enqueue_many(&batch).await.unwrap();

    // 12 concurrent workers race to claim simultaneously; at most 2 tasks may be claimed in total.
    let barrier = Arc::new(Barrier::new(12));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..12 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let queue = queue.clone();
        let capabilities = vec![(task_name.clone(), HandlerVersion::default())];
        tasks.spawn(async move {
            barrier.wait().await;
            store
                .claim(&queue, WorkerId::new(), &capabilities, 5, Duration::from_secs(30))
                .await
                .unwrap()
        });
    }
    let mut claimed = Vec::new();
    while let Some(result) = tasks.join_next().await {
        claimed.extend(result.unwrap());
    }
    assert_eq!(claimed.len(), 2);

    // Spawning a keyed child from a running parent carries concurrency_key and concurrency_limit,
    // and enforces the limit on the spawned child too.
    let parent = &claimed[0];
    let mut child_req = EnqueueRequest::new(child_name.clone(), json!({}));
    child_req.queue_name = queue.clone();
    child_req.concurrency_key = Some(ConcurrencyKey::new("child/key").unwrap());
    child_req.concurrency_limit = Some(NonZeroU32::new(1).unwrap());
    let step_a = StepName::new("spawn-a").unwrap();
    let step_b = StepName::new("spawn-b").unwrap();
    let first_child = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &step_a,
            occurrence: 0,
            task: &child_req,
        })
        .await
        .unwrap()
        .unwrap();
    let second_child = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &step_b,
            occurrence: 0,
            task: &child_req,
        })
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first_child.task_id, second_child.task_id);

    let claimed_children = store
        .claim(
            &queue,
            WorkerId::new(),
            &[(child_name, HandlerVersion::default())],
            10,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(claimed_children.len(), 1);
    assert_eq!(claimed_children[0].concurrency_key, child_req.concurrency_key);
    assert_eq!(claimed_children[0].concurrency_limit, child_req.concurrency_limit);
}

#[tokio::test]
async fn mixed_keyed_tasks_and_isolation_levels_respect_concurrency_caps() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let queue = QueueName::new(format!("conc-mixed-{}", Uuid::new_v4())).unwrap();
    let task_name = TaskName::new("conc.mixed").unwrap();
    let capabilities = [(task_name.clone(), HandlerVersion::default())];
    let key = ConcurrencyKey::new("shared-key").unwrap();

    // High-priority key-only task (no task-local limit) followed by a same-key task capped at 1.
    // Claiming the first increments the key's running count to 1, so the second must not be
    // claimed in the same batch.
    let mut unlimited = EnqueueRequest::new(task_name.clone(), json!({"kind": "key-only"}));
    unlimited.queue_name = queue.clone();
    unlimited.priority = 10;
    unlimited.concurrency_key = Some(key.clone());

    let mut capped = EnqueueRequest::new(task_name.clone(), json!({"kind": "capped"}));
    capped.queue_name = queue.clone();
    capped.priority = 5;
    capped.concurrency_key = Some(key.clone());
    capped.concurrency_limit = Some(NonZeroU32::new(1).unwrap());

    let mut tx = store.pool().begin().await.unwrap();
    Store::enqueue_many_on(&mut tx, &[unlimited, capped]).await.unwrap();
    tx.commit().await.unwrap();

    // REPEATABLE READ must be rejected when keyed tasks are due so stale snapshots cannot bypass caps.
    let mut rr = store.pool().begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr)
        .await
        .unwrap();
    let rr_error = sqlx::query("SELECT * FROM pgtask.claim($1, gen_random_uuid(), ARRAY[$2], ARRAY[1], 10, 30000)")
        .bind(queue.as_str())
        .bind(task_name.as_str())
        .execute(&mut *rr)
        .await
        .unwrap_err();
    assert_eq!(rr_error.as_database_error().unwrap().code().as_deref(), Some("0A000"));
    rr.rollback().await.unwrap();

    let claimed = store
        .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].payload, json!({"kind": "key-only"}));
    assert!(
        store
            .claim(&queue, WorkerId::new(), &capabilities, 10, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn concurrency_limit_grants_match_role_boundaries() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    configure_test_roles(&store).await;

    let mut conn = store.pool().acquire().await.unwrap();

    sqlx::query("SET ROLE pgtask_test_producer")
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(can_execute(&mut conn, "pgtask.enqueue_many_keyed(jsonb)").await);
    assert!(
        can_execute(
            &mut conn,
            "pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer)"
        )
        .await
    );
    assert!(!can_execute(&mut conn, "pgtask.put_concurrency_limit(text, text, integer)").await);
    assert!(!can_execute(&mut conn, "pgtask.delete_concurrency_limit(text, text)").await);
    let err = sqlx::query("SELECT count(*) FROM pgtask.concurrency_limits")
        .execute(&mut *conn)
        .await
        .unwrap_err();
    assert_eq!(err.as_database_error().unwrap().code().as_deref(), Some("42501"));
    sqlx::query("RESET ROLE").execute(&mut *conn).await.unwrap();

    sqlx::query("SET ROLE pgtask_test_worker")
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(
        can_execute(
            &mut conn,
            "pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer)"
        )
        .await
    );
    assert!(!can_execute(&mut conn, "pgtask.put_concurrency_limit(text, text, integer)").await);
    assert!(!can_execute(&mut conn, "pgtask.delete_concurrency_limit(text, text)").await);
    sqlx::query("RESET ROLE").execute(&mut *conn).await.unwrap();

    sqlx::query("SET ROLE pgtask_test_observer")
        .execute(&mut *conn)
        .await
        .unwrap();
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM pgtask.concurrency_limit_view")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(visible >= 0);
    assert!(!can_execute(&mut conn, "pgtask.put_concurrency_limit(text, text, integer)").await);
    sqlx::query("RESET ROLE").execute(&mut *conn).await.unwrap();

    sqlx::query("SET ROLE pgtask_test_administrator")
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(can_execute(&mut conn, "pgtask.put_concurrency_limit(text, text, integer)").await);
    assert!(can_execute(&mut conn, "pgtask.delete_concurrency_limit(text, text)").await);
    sqlx::query("RESET ROLE").execute(&mut *conn).await.unwrap();
}
