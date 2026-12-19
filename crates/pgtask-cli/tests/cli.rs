use std::process::Command;

use pgtask::{
    core::{ConcurrencyKey, EnqueueRequest, QueueName, TaskId, TaskName},
    postgres::Store,
};
use serde_json::json;

#[test]
fn help_describes_the_administrative_commands() {
    let output = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .arg("--help")
        .output()
        .unwrap();

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("health"));
    assert!(stdout.contains("migrate"));
    assert!(stdout.contains("queue"));
    assert!(stdout.contains("cancel"));
    assert!(stdout.contains("retry"));
    assert!(stdout.contains("retention"));
    assert!(stdout.contains("configure-grants"));

    let output = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["queue", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("put"));
    assert!(stdout.contains("pause"));
    assert!(stdout.contains("resume"));
    assert!(stdout.contains("concurrency"));
}

#[tokio::test]
async fn reports_database_health_through_the_cli() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let output = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .arg("health")
        .env("PGTASK_DATABASE_URL", database_url)
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "healthy\n");
}

#[tokio::test]
async fn configures_a_queue_through_the_cli() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("cli-{}", TaskId::new())).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args([
            "queue",
            "put",
            queue_name.as_str(),
            "--terminal-retention-seconds",
            "60",
            "--idempotency-retention-seconds",
            "120",
            "--max-outstanding-tasks",
            "25",
            "--starvation-timeout-seconds",
            "45",
        ])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(
        store
            .get_queue(&queue_name)
            .await
            .unwrap()
            .unwrap()
            .terminal_retention
            .as_secs(),
        60
    );
    assert_eq!(
        store
            .get_queue(&queue_name)
            .await
            .unwrap()
            .unwrap()
            .idempotency_retention
            .as_secs(),
        120
    );
    let queue = store.get_queue(&queue_name).await.unwrap().unwrap();
    assert_eq!(queue.max_outstanding_tasks.unwrap().get(), 25);
    assert_eq!(queue.starvation_timeout.as_secs(), 45);
}

#[tokio::test]
async fn cancels_a_task_through_the_cli() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let task_id = store
        .enqueue(&EnqueueRequest::new(
            TaskName::new(format!("cli-cancel-{}", TaskId::new())).unwrap(),
            json!({}),
        ))
        .await
        .unwrap()
        .task_id;

    let output = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["cancel", &task_id.to_string()])
        .env("PGTASK_DATABASE_URL", database_url)
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("task {task_id} cancelled\n")
    );
}

#[tokio::test]
async fn retries_a_task_through_the_cli() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let task_id = store
        .enqueue(&EnqueueRequest::new(
            TaskName::new(format!("cli-retry-{}", TaskId::new())).unwrap(),
            json!({}),
        ))
        .await
        .unwrap()
        .task_id;
    assert!(store.cancel(task_id).await.unwrap());

    let actor = format!("cli-ops-{}", TaskId::new());
    let retried = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["retry", &task_id.to_string(), "--actor", &actor])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();

    assert!(retried.status.success(), "{}", String::from_utf8_lossy(&retried.stderr));
    assert_eq!(
        String::from_utf8(retried.stdout).unwrap(),
        format!("task {task_id} retried\n")
    );
    assert_eq!(
        store.task_result(task_id).await.unwrap().unwrap().state,
        pgtask::core::TaskState::Pending
    );

    let not_retryable = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["retry", &task_id.to_string()])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();

    assert!(
        not_retryable.status.success(),
        "{}",
        String::from_utf8_lossy(&not_retryable.stderr)
    );
    assert_eq!(
        String::from_utf8(not_retryable.stdout).unwrap(),
        format!("task {task_id} is not retryable\n")
    );

    let queue_name = QueueName::new(format!("cli-retry-failed-{}", TaskId::new())).unwrap();
    let task_name = TaskName::new("cli-retry-failed").unwrap();
    let mut failed_request = EnqueueRequest::new(task_name.clone(), json!({}));
    failed_request.queue_name = queue_name.clone();
    failed_request.max_attempts = 1;
    let failed_id = store.enqueue(&failed_request).await.unwrap().task_id;
    let claimed = store
        .claim(
            &queue_name,
            pgtask::core::WorkerId::new(),
            &[(task_name, pgtask::core::HandlerVersion::default())],
            1,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store
            .fail(
                claimed.id,
                claimed.attempt,
                claimed.lease_token.unwrap(),
                &json!({"type": "handler_error", "message": "boom"}),
                None,
            )
            .await
            .unwrap(),
        Some(pgtask::core::TaskState::Failed)
    );
    let retried_default = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["retry", &failed_id.to_string()])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();
    assert!(
        retried_default.status.success(),
        "{}",
        String::from_utf8_lossy(&retried_default.stderr)
    );
    assert_eq!(
        String::from_utf8(retried_default.stdout).unwrap(),
        format!("task {failed_id} retried\n")
    );
    assert_eq!(
        store.task_result(failed_id).await.unwrap().unwrap().state,
        pgtask::core::TaskState::Pending
    );

    let empty_actor = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["retry", &failed_id.to_string(), "--actor", ""])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();
    assert!(!empty_actor.status.success());
}

#[tokio::test]
async fn manages_queue_concurrency_limits_through_the_cli() {
    let Ok(database_url) = std::env::var("PGTASK_DATABASE_URL") else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let queue_name = QueueName::new(format!("cli-conc-{}", TaskId::new())).unwrap();
    let key = ConcurrencyKey::new("openrouter/kimi-k2.6").unwrap();

    let set = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args([
            "queue",
            "concurrency",
            "set",
            queue_name.as_str(),
            key.as_str(),
            "--limit",
            "3",
        ])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();
    assert!(set.status.success(), "{}", String::from_utf8_lossy(&set.stderr));
    assert_eq!(
        store
            .get_concurrency_limit(&queue_name, &key)
            .await
            .unwrap()
            .unwrap()
            .max_concurrent
            .get(),
        3
    );

    let delete = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["queue", "concurrency", "delete", queue_name.as_str(), key.as_str()])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();
    assert!(delete.status.success(), "{}", String::from_utf8_lossy(&delete.stderr));
    assert_eq!(store.get_concurrency_limit(&queue_name, &key).await.unwrap(), None);

    let missing = Command::new(env!("CARGO_BIN_EXE_pgtask"))
        .args(["queue", "concurrency", "delete", queue_name.as_str(), key.as_str()])
        .env("PGTASK_DATABASE_URL", &database_url)
        .output()
        .unwrap();
    assert!(!missing.status.success());
}
