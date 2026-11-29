//! Deterministic tests for individual documented guarantees.
//!
//! `model.rs` explores randomly, which is good at finding states nobody thought
//! of but bad at guaranteeing a specific boundary is ever reached. These pin the
//! boundaries directly: one guarantee per test, no timing, no concurrency.

use std::{num::NonZeroU32, time::Duration};

use pgtask_core::{
    EnqueueRequest, HandlerVersion, LeaseToken, QueueName, SignalName, StepName, Task, TaskId, TaskName, TaskState,
    WorkerId,
};
use pgtask_postgres::{SpawnRequest, Store};
use serde_json::json;
use time::{Duration as TimeDelta, OffsetDateTime};
use uuid::Uuid;

fn database_url() -> Option<String> {
    std::env::var("PGTASK_DATABASE_URL").ok()
}

fn request(task_name: &TaskName, queue_name: &QueueName, max_attempts: u16, priority: i16) -> EnqueueRequest {
    let mut request = EnqueueRequest::new(task_name.clone(), json!({}));
    request.queue_name = queue_name.clone();
    request.max_attempts = max_attempts;
    request.priority = priority;
    request
}

async fn claim(store: &Store, queue: &QueueName, name: &TaskName, limit: u16) -> Vec<Task> {
    store
        .claim(
            queue,
            WorkerId::new(),
            &[(name.clone(), HandlerVersion::default())],
            limit,
            Duration::from_mins(10),
        )
        .await
        .unwrap()
}

async fn reclaim(store: &Store, prefix: &str) -> (Task, Task) {
    let (queue, task_name) = names(prefix);
    store.enqueue(&request(&task_name, &queue, 2, 0)).await.unwrap();
    let stale = claim(store, &queue, &task_name, 1).await.pop().unwrap();

    sqlx::query("UPDATE pgtask.tasks SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = $1")
        .bind(stale.id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(store.recover_expired(&queue, 1).await.unwrap(), 1);

    let live = claim(store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(live.id, stale.id);
    assert_ne!(live.attempt, stale.attempt);
    assert_ne!(live.lease_token, stale.lease_token);
    (stale, live)
}

/// A fresh queue and task name, so tests never see each other's rows.
fn names(prefix: &str) -> (QueueName, TaskName) {
    let suffix = Uuid::new_v4();
    (
        QueueName::new(format!("{prefix}-{suffix}")).unwrap(),
        TaskName::new(format!("{prefix}-task-{suffix}")).unwrap(),
    )
}

#[tokio::test]
async fn claim_skips_a_task_that_has_exhausted_its_failure_budget() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("exhausted");

    let task_id = store.enqueue(&request(&task_name, &queue, 2, 0)).await.unwrap().task_id;
    sqlx::query("UPDATE pgtask.tasks SET attempt = max_attempts, failed_attempts = max_attempts WHERE id = $1")
        .bind(task_id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();

    let claimed = claim(&store, &queue, &task_name, 10).await;
    assert!(
        claimed.is_empty(),
        "claim handed out a task that had already used all {} failed attempts",
        2
    );
}

/// Recovery must retire a task whose lease expired on its last attempt, rather
/// than returning it to `pending` where nothing would ever claim it.
#[tokio::test]
async fn recovery_fails_a_task_with_no_attempts_left() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("no-attempts");

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(task.attempt, 1, "the only attempt");

    sqlx::query("UPDATE pgtask.tasks SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = $1")
        .bind(task.id.as_uuid())
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(store.recover_expired(&queue, 10).await.unwrap(), 1);

    let recovered = store.get_task(task.id).await.unwrap().unwrap();
    assert_eq!(
        recovered.state,
        TaskState::Failed,
        "a task out of attempts must be retired, not left pending where no worker can take it"
    );
}

#[tokio::test]
async fn failure_does_not_retry_after_the_last_attempt() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("final-failure");

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(task.attempt, 1);

    assert_eq!(
        store
            .fail(
                task.id,
                task.attempt,
                task.lease_token.unwrap(),
                &json!({"type": "test"}),
                Some(Duration::ZERO),
            )
            .await
            .unwrap(),
        Some(TaskState::Failed),
        "a task must not retry after using its last attempt"
    );
}

#[tokio::test]
async fn a_stale_lease_cannot_complete_a_reclaimed_task() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (stale, live) = reclaim(&store, "stale-complete").await;

    assert!(
        !store
            .complete(
                stale.id,
                stale.attempt,
                stale.lease_token.unwrap(),
                Some(&json!({"stale": true}))
            )
            .await
            .unwrap(),
        "a superseded lease completed a task claimed by another worker"
    );
    assert!(
        store
            .complete(live.id, live.attempt, live.lease_token.unwrap(), Some(&json!({})))
            .await
            .unwrap(),
        "the live lease could not complete the reclaimed task"
    );
}

#[tokio::test]
async fn a_stale_lease_cannot_fail_a_reclaimed_task() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (stale, live) = reclaim(&store, "stale-fail").await;

    assert_eq!(
        store
            .fail(
                stale.id,
                stale.attempt,
                stale.lease_token.unwrap(),
                &json!({"stale": true}),
                None,
            )
            .await
            .unwrap(),
        None,
        "a superseded lease failed a task claimed by another worker"
    );
    assert!(
        store
            .complete(live.id, live.attempt, live.lease_token.unwrap(), Some(&json!({})))
            .await
            .unwrap(),
        "the live lease could not complete the reclaimed task"
    );
}

/// Higher priority is claimed first.
#[tokio::test]
async fn higher_priority_is_claimed_first() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("priority");

    // Enqueued low first, so claim order cannot be explained by insertion order.
    let low = store.enqueue(&request(&task_name, &queue, 5, 0)).await.unwrap().task_id;
    let high = store.enqueue(&request(&task_name, &queue, 5, 9)).await.unwrap().task_id;

    let first = claim(&store, &queue, &task_name, 1).await.pop().expect("a task");
    assert_eq!(
        first.id, high,
        "claim took the priority 0 task before the priority 9 one"
    );
    assert_ne!(first.id, low);
}

/// A parent reaching a terminal state cancels its unfinished descendants, and
/// leaves the finished ones alone.
#[tokio::test]
async fn a_finished_parent_cancels_only_its_unfinished_children() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, parent_name) = names("descendants");
    let child_name = TaskName::new(format!("{parent_name}-child")).unwrap();

    store.enqueue(&request(&parent_name, &queue, 5, 0)).await.unwrap();
    let parent = claim(&store, &queue, &parent_name, 1).await.pop().unwrap();

    let mut children = Vec::new();
    for occurrence in 0..2 {
        children.push(
            store
                .spawn_task(SpawnRequest {
                    parent_task_id: parent.id,
                    parent_attempt: parent.attempt,
                    parent_lease_token: parent.lease_token.unwrap(),
                    step_name: &StepName::new("spawn").unwrap(),
                    occurrence,
                    task: &request(&child_name, &queue, 5, 0),
                })
                .await
                .unwrap()
                .unwrap()
                .task_id,
        );
    }

    // Finish one child; leave the other pending.
    let claimed = claim(&store, &queue, &child_name, 2).await;
    let finished = claimed.iter().find(|task| task.id == children[0]).unwrap();
    assert!(
        store
            .complete(
                finished.id,
                finished.attempt,
                finished.lease_token.unwrap(),
                Some(&json!({"ok": true}))
            )
            .await
            .unwrap()
    );

    assert!(
        store
            .complete(parent.id, parent.attempt, parent.lease_token.unwrap(), Some(&json!({})))
            .await
            .unwrap()
    );

    assert_eq!(
        store.get_task(children[0]).await.unwrap().unwrap().state,
        TaskState::Succeeded,
        "a child that had already succeeded must not be rewritten to cancelled"
    );
    assert_eq!(
        store.get_task(children[1]).await.unwrap().unwrap().state,
        TaskState::Cancelled,
        "the unfinished child must be cancelled with its parent"
    );
}

/// A durable sleep is not a failure, so resuming from one must leave the task
/// claimable — including on its last attempt.
#[tokio::test]
async fn a_task_that_sleeps_on_its_final_attempt_is_still_claimable() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("strand-sleep");

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(task.attempt, 1);

    store
        .sleep_for(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("nap").unwrap(),
            0,
            Duration::ZERO,
        )
        .await
        .unwrap()
        .expect("the sleep is accepted");

    let woken = store.get_task(task.id).await.unwrap().unwrap();
    assert_eq!(woken.state, TaskState::Pending, "the task parks as pending");

    assert!(
        !claim(&store, &queue, &task_name, 10).await.is_empty(),
        "a task that slept on its final attempt must still be claimable"
    );
}

/// The same, via a signal wait.
#[tokio::test]
async fn a_task_woken_by_a_signal_on_its_final_attempt_is_still_claimable() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("strand-signal");
    let signal_name = SignalName::new("go").unwrap();

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();

    store
        .wait_for_signal(pgtask_postgres::SignalWaitRequest {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
            step_name: &StepName::new("await").unwrap(),
            occurrence: 0,
            signal_name: &signal_name,
            signal_occurrence: 0,
            timeout: None,
        })
        .await
        .unwrap()
        .expect("the wait is accepted");
    store.emit_signal(task.id, &signal_name, 0, &json!({})).await.unwrap();

    assert_eq!(
        store.get_task(task.id).await.unwrap().unwrap().state,
        TaskState::Pending,
        "the signal wakes the task back to pending"
    );
    assert!(
        !claim(&store, &queue, &task_name, 10).await.is_empty(),
        "a task woken by a signal on its final attempt must still be claimable"
    );
}

/// `claim` routes work by `(task_name, handler_version)`, not `task_name`
/// alone -- a worker declaring capability for a different version of a
/// handler must not be handed a task written for another one.
///
/// This is what makes it safe to roll old and new handler code out side by
/// side: a task enqueued under the version the old code understands stays
/// untouched by a worker that only declares the new one, and vice versa.
#[tokio::test]
async fn claim_ignores_a_task_whose_handler_version_it_does_not_declare() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("wrong-version");
    let v1 = HandlerVersion::default();
    let v2 = HandlerVersion::new(NonZeroU32::new(2).unwrap());

    let mut enqueued = request(&task_name, &queue, 5, 0);
    enqueued.handler_version = v1;
    let task_id = store.enqueue(&enqueued).await.unwrap().task_id;
    enqueued.run_at = Some(OffsetDateTime::now_utc() - TimeDelta::minutes(10));
    let starved_task_id = store.enqueue(&enqueued).await.unwrap().task_id;

    let mismatched = store
        .claim(
            &queue,
            WorkerId::new(),
            &[(task_name.clone(), v2)],
            10,
            Duration::from_mins(10),
        )
        .await
        .unwrap();
    assert!(
        mismatched.is_empty(),
        "a worker capable only of handler_version {} claimed a task written for {}",
        v2.get(),
        v1.get()
    );
    for task_id in [task_id, starved_task_id] {
        assert_eq!(
            store.get_task(task_id).await.unwrap().unwrap().attempt,
            0,
            "a capability mismatch must not consume an attempt"
        );
    }

    let matched = store
        .claim(&queue, WorkerId::new(), &[(task_name, v1)], 10, Duration::from_mins(10))
        .await
        .unwrap();
    assert_eq!(
        matched.into_iter().map(|task| task.id).collect::<Vec<_>>(),
        vec![starved_task_id, task_id],
        "a worker declaring the task's own handler_version must claim both paths"
    );
}

/// The same, via a signal wait that times out rather than fires.
///
/// `recover_wait_timeouts` is a different resume path from `emit_signal`, and a
/// task only reaches it when nothing ever signalled it -- so if this one strands,
/// it strands the tasks nobody is watching.
#[tokio::test]
async fn a_task_whose_signal_wait_times_out_on_its_final_attempt_is_still_claimable() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("strand-wait-timeout");

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();

    store
        .wait_for_signal(pgtask_postgres::SignalWaitRequest {
            task_id: task.id,
            attempt: task.attempt,
            lease_token: task.lease_token.unwrap(),
            step_name: &StepName::new("await").unwrap(),
            occurrence: 0,
            signal_name: &SignalName::new("never").unwrap(),
            signal_occurrence: 0,
            timeout: Some(Duration::from_millis(1)),
        })
        .await
        .unwrap()
        .expect("the wait is accepted");

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(store.recover_wait_timeouts(10).await.unwrap(), 1);

    assert!(
        !claim(&store, &queue, &task_name, 10).await.is_empty(),
        "a task whose signal wait timed out on its final attempt must still be claimable"
    );
}

/// The same, via a child result.
///
/// This path runs inside the `resolve_task_result` trigger rather than a
/// function the worker calls, so it is the one most easily missed.
#[tokio::test]
async fn a_task_woken_by_a_child_result_on_its_final_attempt_is_still_claimable() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, parent_name) = names("strand-result");
    let child_name = TaskName::new(format!("{parent_name}-child")).unwrap();

    store.enqueue(&request(&parent_name, &queue, 1, 0)).await.unwrap();
    let parent = claim(&store, &queue, &parent_name, 1).await.pop().unwrap();
    assert_eq!(parent.attempt, 1, "the parent is on its only attempt");

    let child_id = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("spawn").unwrap(),
            occurrence: 0,
            task: &request(&child_name, &queue, 5, 0),
        })
        .await
        .unwrap()
        .unwrap()
        .task_id;

    store
        .wait_for_result(pgtask_postgres::ResultWaitRequest {
            task_id: parent.id,
            attempt: parent.attempt,
            lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("await-child").unwrap(),
            occurrence: 0,
            result_task_id: child_id,
            timeout: None,
        })
        .await
        .unwrap()
        .expect("the wait is accepted");

    let child = claim(&store, &queue, &child_name, 1).await.pop().unwrap();
    assert!(
        store
            .complete(child.id, child.attempt, child.lease_token.unwrap(), Some(&json!({})))
            .await
            .unwrap()
    );

    assert_eq!(
        store.get_task(parent.id).await.unwrap().unwrap().state,
        TaskState::Pending,
        "the child's result wakes the parent back to pending"
    );
    assert!(
        !claim(&store, &queue, &parent_name, 10).await.is_empty(),
        "a parent woken by its child on its final attempt must still be claimable"
    );
}

/// The same, via a child result that never arrives.
#[tokio::test]
async fn a_task_whose_result_wait_times_out_on_its_final_attempt_is_still_claimable() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, parent_name) = names("strand-result-timeout");
    let child_name = TaskName::new(format!("{parent_name}-child")).unwrap();

    store.enqueue(&request(&parent_name, &queue, 1, 0)).await.unwrap();
    let parent = claim(&store, &queue, &parent_name, 1).await.pop().unwrap();

    let child_id = store
        .spawn_task(SpawnRequest {
            parent_task_id: parent.id,
            parent_attempt: parent.attempt,
            parent_lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("spawn").unwrap(),
            occurrence: 0,
            task: &request(&child_name, &queue, 5, 0),
        })
        .await
        .unwrap()
        .unwrap()
        .task_id;

    store
        .wait_for_result(pgtask_postgres::ResultWaitRequest {
            task_id: parent.id,
            attempt: parent.attempt,
            lease_token: parent.lease_token.unwrap(),
            step_name: &StepName::new("await-child").unwrap(),
            occurrence: 0,
            result_task_id: child_id,
            timeout: Some(Duration::from_millis(1)),
        })
        .await
        .unwrap()
        .expect("the wait is accepted");

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(store.recover_result_wait_timeouts(10).await.unwrap(), 1);

    assert!(
        !claim(&store, &queue, &parent_name, 10).await.is_empty(),
        "a parent whose result wait timed out on its final attempt must still be claimable"
    );
}

#[tokio::test]
async fn resuming_with_budget_left_does_not_raise_the_attempt_ceiling() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("headroom");

    store.enqueue(&request(&task_name, &queue, 5, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();

    store
        .sleep_for(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("nap").unwrap(),
            0,
            Duration::ZERO,
        )
        .await
        .unwrap()
        .expect("the sleep is accepted");

    assert_eq!(
        max_attempts_of(&store, task.id).await,
        5,
        "a task with attempts to spare must keep the ceiling the caller asked for"
    );
}

#[tokio::test]
async fn resuming_on_the_final_attempt_preserves_the_configured_ceiling() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("headroom-final");

    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let task = claim(&store, &queue, &task_name, 1).await.pop().unwrap();

    store
        .sleep_for(
            task.id,
            task.attempt,
            task.lease_token.unwrap(),
            &StepName::new("nap").unwrap(),
            0,
            Duration::ZERO,
        )
        .await
        .unwrap()
        .expect("the sleep is accepted");

    assert_eq!(
        max_attempts_of(&store, task.id).await,
        1,
        "resuming must not rewrite the retry limit configured by the caller"
    );

    let resumed = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(resumed.attempt, 2, "the resumed run is the second execution");
    assert_eq!(resumed.failed_attempts, 0, "suspension is not a failure");

    assert_eq!(
        store
            .fail(
                resumed.id,
                resumed.attempt,
                resumed.lease_token.unwrap(),
                &json!({"type": "boom"}),
                Some(Duration::ZERO),
            )
            .await
            .unwrap(),
        Some(TaskState::Failed),
        "the resumed run is still the last one, so failing it is terminal rather than a retry"
    );
}

#[tokio::test]
async fn repeated_sleeps_do_not_spend_the_failure_budget() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("sleep-budget");

    store.enqueue(&request(&task_name, &queue, 5, 0)).await.unwrap();

    for nap in 0..5 {
        let task = claim(&store, &queue, &task_name, 1)
            .await
            .pop()
            .unwrap_or_else(|| panic!("nap {nap} must be claimable"));
        assert_eq!(task.attempt, nap + 1, "each resume is a fresh attempt");
        store
            .sleep_for(
                task.id,
                task.attempt,
                task.lease_token.unwrap(),
                &StepName::new(format!("nap-{nap}")).unwrap(),
                0,
                Duration::ZERO,
            )
            .await
            .unwrap()
            .expect("the sleep is accepted");
    }

    let resumed = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(resumed.attempt, 6);
    assert_eq!(resumed.failed_attempts, 0);
    assert_eq!(
        store
            .fail(
                resumed.id,
                resumed.attempt,
                resumed.lease_token.unwrap(),
                &json!({"type": "boom"}),
                Some(Duration::ZERO),
            )
            .await
            .unwrap(),
        Some(TaskState::Pending),
        "the first failure must retain the retries configured by the caller"
    );
    let retry = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(retry.failed_attempts, 1);
}

async fn max_attempts_of(store: &Store, task_id: pgtask_core::TaskId) -> i32 {
    sqlx::query_scalar("SELECT max_attempts FROM pgtask.tasks WHERE id = $1")
        .bind(task_id.as_uuid())
        .fetch_one(store.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn releasing_a_lease_is_fenced_and_spends_no_budget() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();

    let (stale, live) = reclaim(&store, "release-fence").await;
    let lease = |task: &Task| pgtask_core::LeaseRenewal {
        task_id: task.id,
        attempt: task.attempt,
        lease_token: task.lease_token.unwrap(),
    };
    assert!(store.release_leases(&[lease(&stale)]).await.unwrap().is_empty());
    assert_eq!(
        store.get_task(live.id).await.unwrap().unwrap().state,
        TaskState::Running
    );
    assert_eq!(store.release_leases(&[lease(&live)]).await.unwrap(), [live.id]);
    let released = store.get_task(live.id).await.unwrap().unwrap();
    assert_eq!(released.state, TaskState::Pending);
    assert_eq!(released.lease_token, None);
    assert_eq!(released.failed_attempts, live.failed_attempts);
    assert!(store.release_leases(&[lease(&live)]).await.unwrap().is_empty());

    // A task on its only attempt comes back claimable.
    let (queue, task_name) = names("release-last-attempt");
    store.enqueue(&request(&task_name, &queue, 1, 0)).await.unwrap();
    let only = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!(store.release_leases(&[lease(&only)]).await.unwrap(), [only.id]);
    let again = claim(&store, &queue, &task_name, 1).await.pop().unwrap();
    assert_eq!((again.id, again.attempt, again.failed_attempts), (only.id, 2, 0));
}

/// The lease token, not the attempt number, is what authorizes a lease-owned
/// transition. An attempt is a small integer anyone who can see the task can
/// guess; only the worker the claim handed the token to has that. So every
/// transition must refuse the current attempt paired with any other token.
///
/// A stale lease differs from the live one in both attempt and token, so the
/// reclaim tests above pass with either check alone. This one pins the token.
#[tokio::test]
async fn the_current_attempt_without_its_lease_token_cannot_drive_a_transition() {
    let Some(database_url) = database_url() else {
        return;
    };
    let store = Store::connect(&database_url).await.unwrap();
    store.migrate().await.unwrap();
    let (queue, task_name) = names("forged-token");
    let step = StepName::new("step").unwrap();
    let forged = LeaseToken::new();
    let other = store
        .enqueue(&request(
            &task_name,
            &QueueName::new(format!("{queue}-other")).unwrap(),
            1,
            0,
        ))
        .await
        .unwrap()
        .task_id;

    let mut leases = Vec::new();
    for _ in 0..6 {
        store.enqueue(&request(&task_name, &queue, 5, 0)).await.unwrap();
        leases.push(claim(&store, &queue, &task_name, 1).await.pop().unwrap());
    }
    let [complete, fail, sleep, signal, result, spawn] = &leases[..] else {
        unreachable!()
    };

    assert!(
        !store
            .complete(complete.id, complete.attempt, forged, Some(&json!({})))
            .await
            .unwrap(),
        "complete"
    );
    assert_eq!(
        store
            .fail(
                fail.id,
                fail.attempt,
                forged,
                &json!({"type": "test"}),
                Some(Duration::ZERO)
            )
            .await
            .unwrap(),
        None,
        "fail"
    );
    assert_eq!(
        store
            .sleep_until(sleep.id, sleep.attempt, forged, &step, 0, OffsetDateTime::now_utc())
            .await
            .unwrap(),
        None,
        "sleep"
    );
    assert_forged_durable_steps_are_rejected(&store, [signal, result, spawn], forged, other, &queue, &task_name).await;

    // Every task is still running under the lease it was claimed with, so the
    // real holder can still finish it.
    for lease in &leases {
        let task = store.get_task(lease.id).await.unwrap().unwrap();
        assert_eq!((task.state, task.lease_token), (TaskState::Running, lease.lease_token));
        assert!(
            store
                .complete(lease.id, lease.attempt, lease.lease_token.unwrap(), None)
                .await
                .unwrap()
        );
    }
}

async fn assert_forged_durable_steps_are_rejected(
    store: &Store,
    [signal, result, spawn]: [&Task; 3],
    forged: LeaseToken,
    other: TaskId,
    queue: &QueueName,
    task_name: &TaskName,
) {
    let step = StepName::new("step").unwrap();
    assert!(
        store
            .wait_for_signal(pgtask_postgres::SignalWaitRequest {
                task_id: signal.id,
                attempt: signal.attempt,
                lease_token: forged,
                step_name: &step,
                occurrence: 0,
                signal_name: &SignalName::new("go").unwrap(),
                signal_occurrence: 0,
                timeout: None,
            })
            .await
            .unwrap()
            .is_none(),
        "wait_for_signal"
    );
    assert!(
        store
            .wait_for_result(pgtask_postgres::ResultWaitRequest {
                task_id: result.id,
                attempt: result.attempt,
                lease_token: forged,
                step_name: &step,
                occurrence: 0,
                result_task_id: other,
                timeout: None,
            })
            .await
            .unwrap()
            .is_none(),
        "wait_for_result"
    );
    assert!(
        store
            .spawn_task(SpawnRequest {
                parent_task_id: spawn.id,
                parent_attempt: spawn.attempt,
                parent_lease_token: forged,
                step_name: &step,
                occurrence: 0,
                task: &request(task_name, queue, 5, 0),
            })
            .await
            .unwrap()
            .is_none(),
        "spawn_task"
    );
}
