use std::{num::NonZeroU32, str::FromStr, time::Duration};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use pgtask::{
    core::{
        ConcurrencyKey, EnqueueRequest, HandlerVersion, QueueConfig, QueueName, RetryPolicy, ScheduleConfig,
        ScheduleDefinition, ScheduleName, SignalName, StepName, TaskName, WorkerId,
    },
    postgres::Store,
};
use pgtask_web::{AdministratorConfig, application, application_with_administrator};
use serde_json::json;
use sqlx::{PgPool, postgres::PgConnectOptions};
use time::{Duration as TimeDelta, OffsetDateTime};
use tower::ServiceExt;
use uuid::Uuid;

async fn response(app: &Router, path: &str) -> (StatusCode, String) {
    request(app, Method::GET, path, None).await
}

async fn request(app: &Router, method: Method, path: &str, actor: Option<&str>) -> (StatusCode, String) {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(actor) = actor {
        request = request.header("x-pgtask-actor", actor);
    }
    let response = app.clone().oneshot(request.body(Body::empty()).unwrap()).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn administrator_mode_mutates_through_audited_post_operations() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let (_observer, store, _task_id, schedule_id, _worker_id) = seeded_application(&database_url).await;
    let suffix = Uuid::new_v4();
    let mut task = EnqueueRequest::new(TaskName::new(format!("admin-task-{suffix}")).unwrap(), json!({}));
    task.queue_name = QueueName::new(format!("admin-{suffix}")).unwrap();
    let task_id = store.enqueue(&task).await.unwrap().task_id.as_uuid();
    let app = application_with_administrator(store.pool().clone(), AdministratorConfig::default());

    assert_eq!(
        request(&app, Method::POST, &format!("/admin/tasks/{task_id}/cancel"), None,)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    for (path, actor) in [
        (format!("/admin/tasks/{task_id}/cancel"), "alice@example.com"),
        (format!("/admin/tasks/{task_id}/retry"), "bob@example.com"),
        (format!("/admin/schedules/{schedule_id}/pause"), "alice@example.com"),
    ] {
        assert_eq!(
            request(&app, Method::POST, &path, Some(actor)).await.0,
            StatusCode::SEE_OTHER
        );
    }
    // The list is paginated by name and shared with every other test in the database, so the
    // first page need not hold this schedule. Start the page just before its name and look at
    // its own row, not for "paused" anywhere on the page.
    let schedule_name: String = sqlx::query_scalar("SELECT name FROM pgtask.schedule_view WHERE id = $1")
        .bind(schedule_id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let cursor = &schedule_name[..schedule_name.len() - 1];
    let (_, paused_schedule_page) = response(&app, &format!("/schedules?after={cursor}")).await;
    let schedule_row = paused_schedule_page
        .split("<tr>")
        .find(|row| row.contains(&format!("href=\"/schedules/{schedule_id}\"")))
        .expect("the paused schedule is listed");
    assert!(schedule_row.contains("<td class=\"state\">paused</td>"));
    assert_eq!(
        request(
            &app,
            Method::POST,
            &format!("/admin/schedules/{schedule_id}/resume"),
            Some("bob@example.com"),
        )
        .await
        .0,
        StatusCode::SEE_OTHER
    );
    for path in [
        "/admin/tasks/00000000-0000-0000-0000-000000000000/cancel",
        "/admin/tasks/00000000-0000-0000-0000-000000000000/retry",
        "/admin/schedules/00000000-0000-0000-0000-000000000000/pause",
    ] {
        assert_eq!(
            request(&app, Method::POST, path, Some("admin@example.com")).await.0,
            StatusCode::NOT_FOUND
        );
    }
    let (_, task_page) = response(&app, &format!("/tasks/{task_id}")).await;
    assert!(task_page.contains("task.cancel"));
    assert!(task_page.contains("task.retry"));
    assert!(task_page.contains("alice@example.com"));
    let (_, schedule_page) = response(&app, &format!("/schedules/{schedule_id}")).await;
    assert!(schedule_page.contains("schedule.pause"));
    assert!(schedule_page.contains("schedule.resume"));
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pgtask.administrator_audit_view \
         WHERE task_id = $1 OR schedule_id = $2",
    )
    .bind(task_id)
    .bind(schedule_id)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(audit_count, 4);
}

async fn seeded_application(database_url: &str) -> (Router, Store, Uuid, Uuid, Uuid) {
    let store = Store::connect(database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("web-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("web-task-{suffix}")).unwrap();
    let mut request = EnqueueRequest::new(task_name.clone(), json!({"unsafe": "<script>"}));
    request.queue_name = queue_name.clone();
    let concurrency_key = ConcurrencyKey::new(format!("model/key-{suffix}")).unwrap();
    request.concurrency_key = Some(concurrency_key.clone());
    request.concurrency_limit = Some(NonZeroU32::new(3).unwrap());
    store
        .put_concurrency_limit(&queue_name, &concurrency_key, NonZeroU32::new(5).unwrap())
        .await
        .unwrap();
    let task_id = store.enqueue(&request).await.unwrap().task_id;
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
    let lease_token = task.lease_token.unwrap();
    store
        .commit_checkpoint(
            task_id,
            task.attempt,
            lease_token,
            &StepName::new("render").unwrap(),
            0,
            &json!({"rendered": true}),
        )
        .await
        .unwrap();
    store
        .complete(task_id, task.attempt, lease_token, Some(&json!({"ok": true})))
        .await
        .unwrap();
    store
        .emit_signal(task_id, &SignalName::new("audit").unwrap(), 0, &json!({"seen": true}))
        .await
        .unwrap();

    let mut scheduled_request = EnqueueRequest::new(task_name.clone(), json!({}));
    scheduled_request.queue_name = queue_name.clone();
    let mut schedule = ScheduleConfig::new(
        ScheduleName::new(format!("web-schedule-{suffix}")).unwrap(),
        ScheduleDefinition::interval(Duration::from_mins(1)).unwrap(),
        scheduled_request,
    );
    schedule.start_at = Some(OffsetDateTime::now_utc() - TimeDelta::minutes(1));
    let schedule = store.put_schedule(&schedule).await.unwrap();
    let schedule_id = schedule.config.id;
    let materialized: i64 = sqlx::query_scalar("SELECT pgtask.materialize_schedule($1, $2, $3, $4)")
        .bind(schedule_id.as_uuid())
        .bind(schedule.next_run_at)
        .bind([schedule.next_run_at])
        .bind(schedule.next_run_at + TimeDelta::minutes(1))
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(materialized, 1);

    let worker_id = WorkerId::new();
    store
        .register_worker(
            worker_id,
            &queue_name,
            "test-version",
            &[(task_name, HandlerVersion::default(), RetryPolicy::Never)],
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    (
        application(store.pool().clone()),
        store,
        task_id.as_uuid(),
        schedule_id.as_uuid(),
        worker_id.as_uuid(),
    )
}

#[tokio::test]
async fn database_failures_return_internal_server_errors() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let (app, store, task_id, _schedule_id, _worker_id) = seeded_application(&database_url).await;
    store.pool().close().await;
    for path in ["/".to_owned(), "/healthz".to_owned(), format!("/tasks/{task_id}")] {
        assert_eq!(response(&app, &path).await.0, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

#[tokio::test]
async fn observer_pages_cover_queues_tasks_schedules_workers_and_not_found() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let (app, store, task_id, schedule_id, worker_id) = seeded_application(&database_url).await;
    for path in ["/", "/healthz", "/tasks", "/schedules", "/workers"] {
        assert_eq!(response(&app, path).await.0, StatusCode::OK);
    }
    // The queue list is paginated by name and shared with every other test in the database, so
    // start the page just before this test's queue and look at its own row.
    let queue_name: String = sqlx::query_scalar("SELECT queue_name FROM pgtask.task_view WHERE id = $1")
        .bind(task_id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let cursor = &queue_name[..queue_name.len() - 1];
    let (_, queues) = response(&app, &format!("/?after={cursor}")).await;
    assert!(queues.contains("Routable"));
    assert!(queues.contains("Unroutable"));
    assert!(queues.contains("Concurrency limits"));
    let queue_row = queues
        .split("<tr>")
        .find(|row| row.contains(&format!("<td>{queue_name}</td>")))
        .expect("the seeded queue is listed");
    assert!(queue_row.contains("<td class=\"state\">active</td>"));
    let (_, tasks) = response(&app, "/tasks?query=%3Cscript%3E").await;
    assert!(tasks.contains("&lt;script&gt;"));
    assert!(!tasks.contains("value=\"<script>\""));
    let (_, tasks_by_key) = response(&app, "/tasks?query=model%2Fkey-").await;
    assert!(tasks_by_key.contains(&task_id.to_string()));
    assert!(tasks_by_key.contains("(max 3)"));
    let suffix = Uuid::new_v4();
    let key_only = ConcurrencyKey::new(format!("key-only-{suffix}")).unwrap();
    let mut key_only_req = EnqueueRequest::new(TaskName::new(format!("web-key-only-{suffix}")).unwrap(), json!({}));
    key_only_req.queue_name = QueueName::new(queue_name.clone()).unwrap();
    key_only_req.concurrency_key = Some(key_only.clone());
    store.enqueue(&key_only_req).await.unwrap();
    let mut task_cap_req = EnqueueRequest::new(TaskName::new(format!("web-task-cap-{suffix}")).unwrap(), json!({}));
    task_cap_req.queue_name = QueueName::new(queue_name.clone()).unwrap();
    task_cap_req.concurrency_key = Some(ConcurrencyKey::new(format!("task-cap-{suffix}")).unwrap());
    task_cap_req.concurrency_limit = Some(NonZeroU32::new(2).unwrap());
    store.enqueue(&task_cap_req).await.unwrap();
    let queue_cap_key = ConcurrencyKey::new(format!("queue-cap-{suffix}")).unwrap();
    store
        .put_concurrency_limit(
            &QueueName::new(queue_name.clone()).unwrap(),
            &queue_cap_key,
            NonZeroU32::new(4).unwrap(),
        )
        .await
        .unwrap();
    let mut queue_cap_req = EnqueueRequest::new(TaskName::new(format!("web-queue-cap-{suffix}")).unwrap(), json!({}));
    queue_cap_req.queue_name = QueueName::new(queue_name.clone()).unwrap();
    queue_cap_req.concurrency_key = Some(queue_cap_key);
    store.enqueue(&queue_cap_req).await.unwrap();
    let (_, all_tasks) = response(&app, "/tasks").await;
    assert!(all_tasks.contains(&format!("<code class=\"key\">{key_only}</code>")));
    assert!(all_tasks.contains("(max 2)"));
    assert!(all_tasks.contains("(max 4)"));
    let (_, task) = response(&app, &format!("/tasks/{task_id}")).await;
    assert!(task.contains("&lt;script&gt;"));
    assert!(task.contains("render"));
    assert!(task.contains("audit"));
    assert!(task.contains("Concurrency:"));
    assert!(task.contains("task limit 3"));
    assert!(task.contains("queue limit 5"));
    let (_, schedule) = response(&app, &format!("/schedules/{schedule_id}")).await;
    assert!(schedule.contains("web-schedule"));
    let (_, worker) = response(&app, &format!("/workers/{worker_id}")).await;
    assert!(worker.contains("test-version"));
    for path in [
        "/tasks/00000000-0000-0000-0000-000000000000",
        "/schedules/00000000-0000-0000-0000-000000000000",
        "/workers/00000000-0000-0000-0000-000000000000",
    ] {
        assert_eq!(response(&app, path).await.0, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn queue_list_is_paginated() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let prefix = format!("page-{}-", Uuid::new_v4());
    for index in 0..105 {
        let queue_name = QueueName::new(format!("{prefix}{index:03}")).unwrap();
        store.put_queue(&QueueConfig::new(queue_name)).await.unwrap();
    }

    let app = application(store.pool().clone());
    let (_, first_page) = response(&app, "/").await;
    assert_eq!(first_page.matches("<td class=\"state\">").count(), 100);
    assert!(first_page.contains("Next page"));

    // No other queue sorts between these names, so a page starting at the prefix holds the
    // first 100 of them and links to the rest.
    let (_, own_page) = response(&app, &format!("/?after={prefix}")).await;
    assert!(own_page.contains(&format!("<td>{prefix}000</td>")));
    assert!(own_page.contains(&format!("<td>{prefix}099</td>")));
    assert!(!own_page.contains(&format!("<td>{prefix}100</td>")));
    assert!(own_page.contains(&format!("<a href=\"/?after={prefix}099\">Next page</a>")));

    let (_, next_page) = response(&app, &format!("/?after={prefix}099")).await;
    assert!(!next_page.contains(&format!("<td>{prefix}099</td>")));
    let first_queue = next_page.find(&format!("<td>{prefix}100</td>")).unwrap();
    let last_queue = next_page.find(&format!("<td>{prefix}104</td>")).unwrap();
    assert!(first_queue < last_queue);
}

#[tokio::test]
async fn schedule_and_worker_lists_are_paginated() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("cap-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("cap-task-{suffix}")).unwrap();

    for index in 0..105 {
        let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
        request.queue_name = queue_name.clone();
        let schedule = ScheduleConfig::new(
            ScheduleName::new(format!("cap-{suffix}-{index:03}")).unwrap(),
            ScheduleDefinition::interval(Duration::from_mins(1)).unwrap(),
            request,
        );
        store.put_schedule(&schedule).await.unwrap();

        store
            .register_worker(
                WorkerId::new(),
                &queue_name,
                "cap-test",
                &[(task_name.clone(), HandlerVersion::default(), RetryPolicy::Never)],
                Duration::from_secs(30),
            )
            .await
            .unwrap();
    }

    let app = application(store.pool().clone());
    let (_, schedules) = response(&app, "/schedules").await;
    let (_, workers) = response(&app, "/workers").await;
    assert_eq!(schedules.matches("<td class=\"state\">").count(), 100);
    assert_eq!(workers.matches("<td class=\"state\">").count(), 100);
    assert!(schedules.contains("Next page"));
    assert!(workers.contains("Next page"));

    let schedule_cursor = format!("cap-{suffix}-099");
    let (_, next_schedules) = response(&app, &format!("/schedules?after={schedule_cursor}")).await;
    let first_schedule = format!("cap-{suffix}-100");
    let last_schedule = format!("cap-{suffix}-104");
    assert!(next_schedules.find(&first_schedule).unwrap() < next_schedules.find(&last_schedule).unwrap());

    let (started_at, worker_id): (OffsetDateTime, Uuid) = sqlx::query_as(
        "SELECT started_at, id FROM pgtask.worker_view WHERE queue_name = $1 \
         ORDER BY started_at DESC, id DESC OFFSET 99 LIMIT 1",
    )
    .bind(queue_name.as_str())
    .fetch_one(store.pool())
    .await
    .unwrap();
    let expected_worker_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM pgtask.worker_view WHERE queue_name = $1 \
         AND (started_at, id) < ($2, $3) ORDER BY started_at DESC, id DESC",
    )
    .bind(queue_name.as_str())
    .bind(started_at)
    .bind(worker_id)
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert_eq!(expected_worker_ids.len(), 5);
    assert!(
        store
            .heartbeat_worker(
                WorkerId::from_uuid(expected_worker_ids[0]),
                Duration::from_secs(30),
                false,
            )
            .await
            .unwrap()
    );

    let path = format!(
        "/workers?after_started={}&after_id={worker_id}",
        started_at
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap()
    );
    let (_, next_workers) = response(&app, &path).await;
    for worker_id in expected_worker_ids {
        assert!(next_workers.contains(&worker_id.to_string()));
    }

    assert_eq!(
        response(&app, "/workers?after_id=00000000-0000-0000-0000-000000000000",)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn application_runs_with_a_role_that_can_only_read_observer_views() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let admin = PgPool::connect(&database_url).await.unwrap();
    Store::connect(&database_url).await.unwrap().migrate().await.unwrap();
    let role = format!("pgtask_ui_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'observer-test'"
    )))
    .execute(&admin)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("GRANT USAGE ON SCHEMA pgtask TO {role}")))
        .execute(&admin)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT ON \
         pgtask.queue_overview, pgtask.task_view, pgtask.task_overview, pgtask.attempt_view, pgtask.worker_view, \
         pgtask.worker_capability_view, pgtask.checkpoint_view, pgtask.schedule_view, \
         pgtask.schedule_occurrence_view, pgtask.signal_view, pgtask.administrator_audit_view, \
         pgtask.concurrency_limit_view, pgtask.concurrency_limit_overview TO {role}"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap()
        .username(&role)
        .password("observer-test");
    let observer = PgPool::connect_with(options).await.unwrap();
    let app = application(observer.clone());
    assert_eq!(response(&app, "/healthz").await.0, StatusCode::OK);
    assert_eq!(response(&app, "/").await.0, StatusCode::OK);
    assert!(
        sqlx::query("DELETE FROM pgtask.tasks")
            .execute(&observer)
            .await
            .is_err()
    );
    drop(app);
    observer.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP OWNED BY {role}")))
        .execute(&admin)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
async fn concurrency_limits_track_running_counts_per_queue_escape_html_and_paginate() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_a = QueueName::new(format!("cl-a-{suffix}")).unwrap();
    let queue_b = QueueName::new(format!("cl-b-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("cl-task-{suffix}")).unwrap();
    let shared_key = ConcurrencyKey::new(format!("<b>  {suffix}</b>")).unwrap();

    store
        .put_concurrency_limit(&queue_a, &shared_key, NonZeroU32::new(2).unwrap())
        .await
        .unwrap();
    store
        .put_concurrency_limit(&queue_b, &shared_key, NonZeroU32::new(4).unwrap())
        .await
        .unwrap();

    let mut req_a = EnqueueRequest::new(task_name.clone(), json!({}));
    req_a.queue_name = queue_a.clone();
    req_a.concurrency_key = Some(shared_key.clone());
    let running_id = store.enqueue(&req_a).await.unwrap().task_id;
    let pending_id = store.enqueue(&req_a).await.unwrap().task_id;
    let claimed = store
        .claim(
            &queue_a,
            WorkerId::new(),
            &[(task_name.clone(), HandlerVersion::default())],
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_ne!(running_id, pending_id);

    let mut req_b = EnqueueRequest::new(task_name, json!({}));
    req_b.queue_name = queue_b.clone();
    req_b.concurrency_key = Some(shared_key.clone());
    store.enqueue(&req_b).await.unwrap();

    let app = application(store.pool().clone());
    let (_, dashboard_page) = response(&app, "/?after_limit_queue=cl-a-&after_limit_key=").await;
    let escaped_key = format!("&lt;b&gt;  {suffix}&lt;/b&gt;");
    let row_a = dashboard_page
        .split("<tr>")
        .find(|row| row.contains(&format!("<td>{queue_a}</td>")) && row.contains(&escaped_key))
        .expect("queue_a concurrency limit row");
    assert!(
        row_a.contains("<td>1/2</td>"),
        "running count should exclude pending: {row_a}"
    );
    let row_b = dashboard_page
        .split("<tr>")
        .find(|row| row.contains(&format!("<td>{queue_b}</td>")) && row.contains(&escaped_key))
        .expect("queue_b concurrency limit row");
    assert!(
        row_b.contains("<td>0/4</td>"),
        "same key in queue_b is independent: {row_b}"
    );
    assert!(!dashboard_page.contains(&format!("<b>  {suffix}</b>")));

    let (_, task_list) = response(&app, &format!("/tasks?query={suffix}")).await;
    assert!(task_list.contains(&escaped_key));
    assert!(!task_list.contains(&format!("<b>  {suffix}</b>")));
    let (_, task_detail) = response(&app, &format!("/tasks/{}", running_id.as_uuid())).await;
    assert!(task_detail.contains(&escaped_key));
    assert!(!task_detail.contains(&format!("<b>  {suffix}</b>")));

    // Paginate > 100 concurrency limits.
    let page_queue = QueueName::new(format!("cl-page-{suffix}")).unwrap();
    for index in 0..105 {
        let key = ConcurrencyKey::new(format!("k-{index:03}")).unwrap();
        store
            .put_concurrency_limit(&page_queue, &key, NonZeroU32::new(1).unwrap())
            .await
            .unwrap();
    }
    let (_, page_one) = response(&app, &format!("/?after_limit_queue={page_queue}&after_limit_key=k-")).await;
    assert!(page_one.contains("k-000"));
    assert!(page_one.contains("k-099"));
    assert!(!page_one.contains("k-100"));
    assert!(page_one.contains("Next limits page"));

    let (_, page_two) = response(&app, &format!("/?after_limit_queue={page_queue}&after_limit_key=k-099")).await;
    assert!(!page_two.contains("k-099"));
    assert!(page_two.contains("k-100"));
    assert!(page_two.contains("k-104"));

    assert_eq!(
        response(&app, "/?after_limit_queue=only-one").await.0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn large_checkpoint_values_are_truncated_or_omitted_on_task_detail() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let suffix = Uuid::new_v4();
    let queue_name = QueueName::new(format!("web-large-cp-{suffix}")).unwrap();
    let task_name = TaskName::new(format!("web-large-cp-task-{suffix}")).unwrap();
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
    let lease = task.lease_token.unwrap();

    // Small value: rendered in full.
    store
        .commit_checkpoint(
            task_id,
            task.attempt,
            lease,
            &StepName::new("small").unwrap(),
            0,
            &json!({"ok": true}),
        )
        .await
        .unwrap()
        .unwrap();

    // Compressible value over 4096 chars (stored_bytes <= 64 KiB): truncated preview.
    let repeated = "x".repeat(10_000);
    store
        .commit_checkpoint(
            task_id,
            task.attempt,
            lease,
            &StepName::new("truncated").unwrap(),
            0,
            &json!(repeated),
        )
        .await
        .unwrap()
        .unwrap();

    // Incompressible value over 64 KiB stored on disk: omitted without detoasting.
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut incompressible = String::with_capacity(150_000);
    for _ in 0..150_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let ch = b'!' + u8::try_from(state % 90).unwrap();
        let ch = if matches!(ch, b'"' | b'\\') { b'~' } else { ch };
        incompressible.push(char::from(ch));
    }
    let sentinel = &incompressible[..32];
    store
        .commit_checkpoint(
            task_id,
            task.attempt,
            lease,
            &StepName::new("omitted").unwrap(),
            0,
            &json!(incompressible),
        )
        .await
        .unwrap()
        .unwrap();

    let app = application(store.pool().clone());
    let (status, page) = response(&app, &format!("/tasks/{}", task_id.as_uuid())).await;
    assert_eq!(status, StatusCode::OK);
    assert!(page.contains(r#"{"ok": true}"#));
    assert!(page.contains("Truncated preview (first 4096 characters;"));
    assert!(page.contains('…'));
    assert!(!page.contains(&"x".repeat(5_000)));
    assert!(page.contains("Value omitted ("));
    assert!(page.contains("bytes stored)"));
    assert!(!page.contains(sentinel));
    assert!(
        page.len() < 20_000,
        "unexpectedly large task page: {} bytes",
        page.len()
    );
}
