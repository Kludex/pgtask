use std::{str::FromStr, time::Duration};

use pgtask_core::{
    ConcurrencyKey, EnqueueRequest, HandlerVersion, LeaseToken, QueueName, STORAGE_PROTOCOL_RANGE, ScheduleConfig,
    ScheduleDefinition, ScheduleName, SignalName, StepName, TaskId, TaskName, WorkerId,
};
use pgtask_postgres::{PostgresError, ResultWaitRequest, SignalWaitRequest, Store};
use serde_json::json;
use sqlx::{PgPool, postgres::PgConnectOptions};
use time::{Duration as TimeDelta, OffsetDateTime};
use uuid::Uuid;

fn database_url() -> Option<String> {
    std::env::var("PGTASK_DATABASE_URL").ok()
}

async fn unmigrated_store(database_url: &str) -> (Store, PgPool, String) {
    let database_name = format!("pgtask_corruption_{}", Uuid::new_v4().simple());
    let options = PgConnectOptions::from_str(database_url).unwrap();
    let maintenance = PgPool::connect_with(options.clone().database("postgres"))
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database_name}")))
        .execute(&maintenance)
        .await
        .unwrap();
    let store = Store::from_pool(PgPool::connect_with(options.database(&database_name)).await.unwrap());
    (store, maintenance, database_name)
}

async fn isolated_store(database_url: &str) -> (Store, PgPool, String) {
    let (store, maintenance, database_name) = unmigrated_store(database_url).await;
    store.migrate().await.unwrap();
    (store, maintenance, database_name)
}

async fn drop_isolated_store(store: Store, maintenance: &PgPool, database_name: &str) {
    drop(store);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {database_name} WITH (FORCE)"
    )))
    .execute(maintenance)
    .await
    .unwrap();
}

#[tokio::test]
async fn rejects_corrupted_wait_protocol_rows() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    sqlx::query(
        r"
        CREATE OR REPLACE FUNCTION pgtask.wait_for_signal(
            p_task_id uuid,
            p_attempt integer,
            p_lease_token uuid,
            p_step_name text,
            p_occurrence integer,
            p_signal_name text,
            p_signal_occurrence integer,
            p_timeout_milliseconds bigint
        )
        RETURNS TABLE(status text, checkpoint jsonb)
        LANGUAGE sql
        AS $$ SELECT 'invalid'::text, NULL::jsonb $$
        ",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store
            .wait_for_signal(SignalWaitRequest {
                task_id: TaskId::new(),
                attempt: 1,
                lease_token: LeaseToken::new(),
                step_name: &StepName::new("corrupt-signal").unwrap(),
                occurrence: 0,
                signal_name: &SignalName::new("signal").unwrap(),
                signal_occurrence: 0,
                timeout: None,
            })
            .await,
        Err(PostgresError::InvalidTask(message)) if message.contains("signal wait")
    ));

    sqlx::query(
        r"
        CREATE OR REPLACE FUNCTION pgtask.wait_for_result(
            p_task_id uuid,
            p_attempt integer,
            p_lease_token uuid,
            p_step_name text,
            p_occurrence integer,
            p_result_task_id uuid,
            p_timeout_milliseconds bigint
        )
        RETURNS TABLE(status text, checkpoint jsonb)
        LANGUAGE sql
        AS $$ SELECT 'invalid'::text, NULL::jsonb $$
        ",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store
            .wait_for_result(ResultWaitRequest {
                task_id: TaskId::new(),
                attempt: 1,
                lease_token: LeaseToken::new(),
                step_name: &StepName::new("corrupt-result").unwrap(),
                occurrence: 0,
                result_task_id: TaskId::new(),
                timeout: None,
            })
            .await,
        Err(PostgresError::InvalidTask(message)) if message.contains("result wait")
    ));

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn negotiates_the_storage_protocol_before_and_after_migrating() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = unmigrated_store(&database_url).await;

    assert_eq!(
        store.ensure_storage_protocol(STORAGE_PROTOCOL_RANGE).await.unwrap(),
        None
    );

    store.migrate().await.unwrap();
    let database_protocol = store.storage_protocol_range().await.unwrap();
    assert_eq!((database_protocol.minimum, database_protocol.maximum), (1, 2));
    assert_eq!(
        store.ensure_storage_protocol(STORAGE_PROTOCOL_RANGE).await.unwrap(),
        Some(database_protocol)
    );

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn renews_leases_on_databases_without_nonblocking_renewal() {
    let Some(database_url) = database_url() else { return };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;
    sqlx::query("DROP FUNCTION pgtask.renew_leases_nonblocking(uuid[], integer[], uuid[], bigint)")
        .execute(store.pool())
        .await
        .unwrap();

    let request = EnqueueRequest::new(TaskName::new("legacy-renewal").unwrap(), json!({}));
    store.enqueue(&request).await.unwrap();
    let task = store
        .claim(
            &request.queue_name,
            pgtask_core::WorkerId::new(),
            &[(request.task_name, request.handler_version)],
            1,
            Duration::from_secs(5),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    let lease = pgtask_core::LeaseRenewal {
        task_id: task.id,
        attempt: task.attempt,
        lease_token: task.lease_token.unwrap(),
    };
    let batch = store
        .renew_leases_nonblocking(&[lease], Duration::from_mins(1))
        .await
        .unwrap();
    assert_eq!(batch.renewed, [task.id].into());
    assert!(batch.busy.is_empty());
    assert!(store.get_task(task.id).await.unwrap().unwrap().lease_expires_at > task.lease_expires_at);
    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn rejects_corrupted_storage_protocol_ranges() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    sqlx::query(
        "CREATE OR REPLACE FUNCTION pgtask.storage_protocol_range() \
         RETURNS TABLE(minimum integer, maximum integer) LANGUAGE sql AS $$ SELECT -1, 1 $$",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.storage_protocol_range().await,
        Err(PostgresError::InvalidStorageProtocolRange {
            minimum: -1,
            maximum: 1
        })
    ));

    sqlx::query(
        "CREATE OR REPLACE FUNCTION pgtask.storage_protocol_range() \
         RETURNS TABLE(minimum integer, maximum integer) LANGUAGE sql AS $$ SELECT 1, -1 $$",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.storage_protocol_range().await,
        Err(PostgresError::InvalidStorageProtocolRange {
            minimum: 1,
            maximum: -1
        })
    ));
    // Only an absent schema is tolerated; every other failure reaches the caller.
    assert!(matches!(
        store.ensure_storage_protocol(STORAGE_PROTOCOL_RANGE).await,
        Err(PostgresError::InvalidStorageProtocolRange {
            minimum: 1,
            maximum: -1
        })
    ));

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn rejects_corrupted_schedule_protocol_rows() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    let suffix = Uuid::new_v4();
    let mut schedule = ScheduleConfig::new(
        ScheduleName::new(format!("corrupt-{suffix}")).unwrap(),
        ScheduleDefinition::interval(Duration::from_secs(1)).unwrap(),
        EnqueueRequest::new(TaskName::new(format!("corrupt-task-{suffix}")).unwrap(), json!({})),
    );
    schedule.start_at = Some(OffsetDateTime::now_utc() + TimeDelta::hours(1));
    let schedule_id = store.put_schedule(&schedule).await.unwrap().config.id;
    sqlx::query("ALTER TABLE pgtask.schedules DROP CONSTRAINT schedules_kind_check, DROP CONSTRAINT schedules_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.schedules SET kind = 'invalid' WHERE id = $1")
        .bind(schedule_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_schedule(schedule_id).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("schedule definition")
    ));

    sqlx::query(
        "ALTER TABLE pgtask.schedules DROP CONSTRAINT schedules_misfire_policy_check, \
         DROP CONSTRAINT schedules_check1",
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query(
        "UPDATE pgtask.schedules SET kind = 'interval', misfire_policy = 'invalid', catch_up_limit = NULL \
         WHERE id = $1",
    )
    .bind(schedule_id.as_uuid())
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.get_schedule(schedule_id).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("misfire policy")
    ));

    sqlx::query("ALTER TABLE pgtask.schedules DROP CONSTRAINT schedules_interval_milliseconds_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.schedules SET misfire_policy = 'latest', interval_milliseconds = -1 WHERE id = $1")
        .bind(schedule_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_schedule(schedule_id).await,
        Err(PostgresError::InvalidTask(_))
    ));
    sqlx::query("UPDATE pgtask.schedules SET interval_milliseconds = 0 WHERE id = $1")
        .bind(schedule_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_schedule(schedule_id).await,
        Err(PostgresError::Schedule(_))
    ));

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn rejects_corrupted_task_state() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    let suffix = Uuid::new_v4();
    let task_id = store
        .enqueue(&EnqueueRequest::new(
            TaskName::new(format!("corrupt-state-{suffix}")).unwrap(),
            json!({}),
        ))
        .await
        .unwrap()
        .task_id;
    sqlx::query("ALTER TABLE pgtask.tasks DROP CONSTRAINT tasks_state_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.tasks SET state = 'invalid' WHERE id = $1")
        .bind(task_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.task_result(task_id).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("unknown state")
    ));

    // Also verify corrupted retry policy, concurrency_key, and concurrency_limit rows are rejected.
    sqlx::query("ALTER TABLE pgtask.tasks DROP CONSTRAINT tasks_retry_policy_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.tasks SET state = 'pending', retry_kind = 'bogus' WHERE id = $1")
        .bind(task_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_task(task_id).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("retry policy")
    ));

    sqlx::query("ALTER TABLE pgtask.tasks DROP CONSTRAINT tasks_concurrency_key_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("ALTER TABLE pgtask.tasks DROP CONSTRAINT tasks_concurrency_limit_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.tasks SET retry_kind = NULL, concurrency_key = '' WHERE id = $1")
        .bind(task_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_task(task_id).await,
        Err(PostgresError::InvalidTask(_))
    ));
    sqlx::query("UPDATE pgtask.tasks SET concurrency_key = 'k', concurrency_limit = 0 WHERE id = $1")
        .bind(task_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_task(task_id).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("concurrency_limit is zero")
    ));

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn rejects_corrupted_concurrency_limits_and_closed_pool_queries() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    let queue = QueueName::new("corrupt-conc-queue").unwrap();
    let key = ConcurrencyKey::new("corrupt-key").unwrap();
    store
        .put_concurrency_limit(&queue, &key, std::num::NonZeroU32::new(1).unwrap())
        .await
        .unwrap();
    sqlx::query("ALTER TABLE pgtask.concurrency_limits DROP CONSTRAINT concurrency_limits_max_concurrent_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.concurrency_limits SET max_concurrent = 0 WHERE queue_name = $1")
        .bind(queue.as_str())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.get_concurrency_limit(&queue, &key).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("max_concurrent is zero")
    ));
    assert!(matches!(
        store.list_concurrency_limits(&queue).await,
        Err(PostgresError::InvalidTask(message)) if message.contains("max_concurrent is zero")
    ));

    assert!(store.release_leases(&[]).await.unwrap().is_empty());
    let closed_store = Store::from_pool(store.pool().clone());
    closed_store.pool().close().await;
    assert!(
        closed_store
            .put_concurrency_limit(&queue, &key, std::num::NonZeroU32::new(1).unwrap())
            .await
            .is_err()
    );
    assert!(closed_store.delete_concurrency_limit(&queue, &key).await.is_err());
    assert!(closed_store.get_concurrency_limit(&queue, &key).await.is_err());
    assert!(closed_store.list_concurrency_limits(&queue).await.is_err());

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn rejects_max_attempts_above_u16() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    let queue_name = QueueName::new("max-attempts-bound").unwrap();
    let task_name = TaskName::new("max-attempts-task").unwrap();

    for invalid in [0_i32, 65_536_i32, i32::MAX] {
        assert!(
            sqlx::query(
                "SELECT * FROM pgtask.enqueue($1, '{}'::jsonb, $2, 1, NULL, 0::smallint, $3, NULL, '{}'::jsonb)"
            )
            .bind(task_name.as_str())
            .bind(queue_name.as_str())
            .bind(invalid)
            .execute(store.pool())
            .await
            .is_err()
        );
        assert!(
            sqlx::query(
                "SELECT * FROM pgtask.enqueue($1, '{}'::jsonb, $2, 1, NULL, 0::smallint, $3, NULL, '{}'::jsonb, 'key', 1)"
            )
            .bind(task_name.as_str())
            .bind(queue_name.as_str())
            .bind(invalid)
            .execute(store.pool())
            .await
            .is_err()
        );
        assert!(
            sqlx::query("SELECT * FROM pgtask.enqueue_many($1)")
                .bind(json!([{
                    "task_name": task_name.as_str(),
                    "payload": {},
                    "queue_name": queue_name.as_str(),
                    "max_attempts": invalid
                }]))
                .execute(store.pool())
                .await
                .is_err()
        );
        assert!(
            sqlx::query(
                "SELECT * FROM pgtask.put_schedule(\
                    gen_random_uuid(), $1, 'interval', 10000, NULL, 'latest', NULL, \
                    $2, $3, 1, '{}'::jsonb, '{}'::jsonb, 0::smallint, $4, \
                    statement_timestamp() + interval '1 hour'\
                )"
            )
            .bind(format!("schedule-invalid-{invalid}"))
            .bind(queue_name.as_str())
            .bind(task_name.as_str())
            .bind(invalid)
            .execute(store.pool())
            .await
            .is_err()
        );
    }

    let mut boundary_request = EnqueueRequest::new(task_name, json!({}));
    boundary_request.queue_name = queue_name;
    boundary_request.max_attempts = u16::MAX;
    let boundary_id = store.enqueue(&boundary_request).await.unwrap().task_id;
    let schedule = store
        .put_schedule(&ScheduleConfig::new(
            ScheduleName::new("schedule-boundary").unwrap(),
            ScheduleDefinition::interval(Duration::from_mins(1)).unwrap(),
            boundary_request,
        ))
        .await
        .unwrap();
    assert_eq!(schedule.config.task.max_attempts, u16::MAX);

    assert!(
        sqlx::query("UPDATE pgtask.tasks SET max_attempts = 65536 WHERE id = $1")
            .bind(boundary_id.as_uuid())
            .execute(store.pool())
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE pgtask.schedules SET max_attempts = 65536 WHERE id = $1")
            .bind(schedule.config.id.as_uuid())
            .execute(store.pool())
            .await
            .is_err()
    );

    drop_isolated_store(store, &maintenance, &database_name).await;
}

#[tokio::test]
async fn claim_skips_undecodable_rows_without_dropping_the_batch() {
    let Some(database_url) = database_url() else {
        return;
    };
    let (store, maintenance, database_name) = isolated_store(&database_url).await;

    let queue_name = QueueName::new("claim-skip-bad").unwrap();
    let task_name = TaskName::new("claim-skip-task").unwrap();

    let mut bad_request = EnqueueRequest::new(task_name.clone(), json!({"which": "bad"}));
    bad_request.queue_name = queue_name.clone();
    bad_request.priority = 10;
    let bad_id = store.enqueue(&bad_request).await.unwrap().task_id;

    let mut first_good = EnqueueRequest::new(task_name.clone(), json!({"which": "good-1"}));
    first_good.queue_name = queue_name.clone();
    let first_good_id = store.enqueue(&first_good).await.unwrap().task_id;

    let mut second_good = EnqueueRequest::new(task_name.clone(), json!({"which": "good-2"}));
    second_good.queue_name = queue_name.clone();
    let second_good_id = store.enqueue(&second_good).await.unwrap().task_id;

    sqlx::query("ALTER TABLE pgtask.tasks DROP CONSTRAINT tasks_max_attempts_check")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE pgtask.tasks SET max_attempts = 65536 WHERE id = $1")
        .bind(bad_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();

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
    let claimed_ids: Vec<TaskId> = claimed.iter().map(|task| task.id).collect();
    assert_eq!(claimed_ids.len(), 2);
    assert!(claimed_ids.contains(&first_good_id));
    assert!(claimed_ids.contains(&second_good_id));
    assert!(!claimed_ids.contains(&bad_id));

    drop_isolated_store(store, &maintenance, &database_name).await;
}
