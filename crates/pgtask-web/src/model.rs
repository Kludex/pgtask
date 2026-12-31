use sqlx::{FromRow, PgPool};
use time::OffsetDateTime;
use uuid::Uuid;

const PAGE_SIZE: usize = 100;
const CHECKPOINT_PREVIEW_STORED_BYTES: i32 = 65_536;
pub const CHECKPOINT_PREVIEW_CHARS: usize = 4_096;

pub struct Page<T, C> {
    pub items: Vec<T>,
    pub next: Option<C>,
}

#[derive(FromRow)]
pub struct QueueSummary {
    pub name: String,
    pub paused_at: Option<OffsetDateTime>,
    pub pending_count: i64,
    pub ready_count: i64,
    pub routable_count: i64,
    pub unroutable_count: i64,
    pub running_count: i64,
    pub waiting_count: i64,
    pub terminal_count: i64,
    pub outstanding_count: i64,
    pub max_outstanding_tasks: Option<i64>,
    pub starvation_timeout_seconds: i64,
}

impl QueueSummary {
    async fn page(pool: &PgPool, after: Option<&str>) -> Result<Page<Self, String>, sqlx::Error> {
        let mut items: Vec<Self> = sqlx::query_as(
            "SELECT name, paused_at, pending_count, ready_count, routable_count, unroutable_count, \
             running_count, waiting_count, terminal_count, outstanding_count, max_outstanding_tasks, \
             starvation_timeout_seconds \
             FROM pgtask.queue_overview WHERE $1::text IS NULL OR name > $1 \
             ORDER BY name LIMIT 101",
        )
        .bind(after)
        .fetch_all(pool)
        .await?;
        let has_more = items.len() > PAGE_SIZE;
        items.truncate(PAGE_SIZE);
        let next = has_more.then(|| items.last().unwrap().name.clone());
        Ok(Page { items, next })
    }
}

#[derive(FromRow)]
pub struct ConcurrencyLimitSummary {
    pub queue_name: String,
    pub concurrency_key: String,
    pub max_concurrent: i32,
    pub running_count: i64,
    pub updated_at: OffsetDateTime,
}

impl ConcurrencyLimitSummary {
    pub async fn page(pool: &PgPool, after: Option<(&str, &str)>) -> Result<Page<Self, (String, String)>, sqlx::Error> {
        let (after_queue, after_key) = after.unzip();
        let mut items: Vec<Self> = sqlx::query_as(
            "SELECT queue_name, concurrency_key, max_concurrent, running_count, updated_at \
             FROM pgtask.concurrency_limit_overview \
             WHERE $1::text IS NULL OR (queue_name, concurrency_key) > ($1, $2) \
             ORDER BY queue_name, concurrency_key \
             LIMIT 101",
        )
        .bind(after_queue)
        .bind(after_key)
        .fetch_all(pool)
        .await?;
        let has_more = items.len() > PAGE_SIZE;
        items.truncate(PAGE_SIZE);
        let next = has_more.then(|| {
            let limit = items.last().unwrap();
            (limit.queue_name.clone(), limit.concurrency_key.clone())
        });
        Ok(Page { items, next })
    }
}

#[derive(FromRow)]
pub struct TaskSummary {
    pub id: Uuid,
    pub queue_name: String,
    pub task_name: String,
    pub state: String,
    pub attempt: i32,
    pub concurrency_key: Option<String>,
    pub concurrency_limit: Option<i32>,
    pub queue_concurrency_limit: Option<i32>,
    pub created_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
}

impl TaskSummary {
    pub async fn search(pool: &PgPool, query: Option<&str>) -> Result<Vec<Self>, sqlx::Error> {
        sqlx::query_as(
            "WITH page AS ( \
                 SELECT id, queue_name, task_name, state, attempt, concurrency_key, concurrency_limit, \
                        created_at, completed_at \
                 FROM pgtask.task_overview \
                 WHERE $1::text IS NULL OR task_name ILIKE '%' || $1 || '%' \
                     OR concurrency_key ILIKE '%' || $1 || '%' OR id::text = $1 \
                 ORDER BY created_at DESC LIMIT 100 \
             ) \
             SELECT page.id, page.queue_name, page.task_name, page.state, page.attempt, \
                    page.concurrency_key, page.concurrency_limit, \
                    limits.max_concurrent AS queue_concurrency_limit, \
                    page.created_at, page.completed_at \
             FROM page \
             LEFT JOIN pgtask.concurrency_limit_view AS limits \
                 ON limits.queue_name = page.queue_name \
                 AND limits.concurrency_key = page.concurrency_key \
             ORDER BY page.created_at DESC",
        )
        .bind(query)
        .fetch_all(pool)
        .await
    }

    async fn visible_count(pool: &PgPool) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM (SELECT 1 FROM pgtask.task_view LIMIT 100) AS visible")
            .fetch_one(pool)
            .await
    }
}

#[derive(FromRow)]
pub struct Attempt {
    #[sqlx(rename = "attempt")]
    pub number: i32,
    pub state: String,
    pub started_at: OffsetDateTime,
    pub finished_at: Option<OffsetDateTime>,
    pub error: Option<String>,
}

#[derive(FromRow)]
pub struct Checkpoint {
    pub step_name: String,
    pub occurrence: i32,
    pub value: Option<String>,
    pub stored_bytes: i64,
    pub created_at: OffsetDateTime,
}

#[derive(FromRow)]
pub struct Signal {
    #[sqlx(rename = "signal_name")]
    pub name: String,
    pub occurrence: i32,
    pub value: String,
    pub created_at: OffsetDateTime,
}

#[derive(FromRow)]
pub struct AdministratorAudit {
    pub actor: String,
    pub action: String,
    pub occurred_at: OffsetDateTime,
}

#[derive(FromRow)]
pub struct TaskDetail {
    pub id: Uuid,
    pub parent_task_id: Option<Uuid>,
    pub queue_name: String,
    pub task_name: String,
    pub handler_version: i32,
    pub state: String,
    pub attempt: i32,
    pub max_attempts: i32,
    pub concurrency_key: Option<String>,
    pub concurrency_limit: Option<i32>,
    pub queue_concurrency_limit: Option<i32>,
    pub payload: String,
    pub result: Option<String>,
    pub error: Option<String>,
    pub run_at: OffsetDateTime,
    pub created_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
    #[sqlx(skip)]
    pub attempts: Vec<Attempt>,
    #[sqlx(skip)]
    pub checkpoints: Vec<Checkpoint>,
    #[sqlx(skip)]
    pub signals: Vec<Signal>,
    #[sqlx(skip)]
    pub administrator_audit: Vec<AdministratorAudit>,
}

impl TaskDetail {
    pub async fn load(pool: &PgPool, task_id: Uuid) -> Result<Option<Self>, sqlx::Error> {
        let Some(mut task): Option<Self> = sqlx::query_as(
            "SELECT task.id, task.parent_task_id, task.queue_name, task.task_name, task.handler_version, \
             task.state, task.attempt, task.max_attempts, task.concurrency_key, task.concurrency_limit, \
             limits.max_concurrent AS queue_concurrency_limit, \
             task.payload::text AS payload, task.result::text AS result, task.error::text AS error, \
             task.run_at, task.created_at, task.completed_at \
             FROM pgtask.task_overview AS task \
             LEFT JOIN pgtask.concurrency_limit_view AS limits \
                 ON limits.queue_name = task.queue_name \
                 AND limits.concurrency_key = task.concurrency_key \
             WHERE task.id = $1",
        )
        .bind(task_id)
        .fetch_optional(pool)
        .await?
        else {
            return Ok(None);
        };
        let details = tokio::try_join!(
            sqlx::query_as(
                "SELECT attempt, state, started_at, finished_at, error::text AS error \
                 FROM pgtask.attempt_view WHERE task_id = $1 ORDER BY attempt"
            )
            .bind(task_id)
            .fetch_all(pool),
            sqlx::query_as(
                "SELECT step_name, occurrence, \
                 CASE WHEN pg_column_size(value) <= $2 THEN left(value::text, $3) END AS value, \
                 pg_column_size(value)::bigint AS stored_bytes, created_at \
                 FROM pgtask.checkpoint_view WHERE task_id = $1 ORDER BY created_at"
            )
            .bind(task_id)
            .bind(CHECKPOINT_PREVIEW_STORED_BYTES)
            .bind(i32::try_from(CHECKPOINT_PREVIEW_CHARS + 1).expect("preview limit fits in i32"))
            .fetch_all(pool),
            sqlx::query_as(
                "SELECT signal_name, occurrence, value::text AS value, created_at \
                 FROM pgtask.signal_view WHERE task_id = $1 ORDER BY created_at"
            )
            .bind(task_id)
            .fetch_all(pool),
            sqlx::query_as(
                "SELECT actor, action, occurred_at FROM pgtask.administrator_audit_view \
                 WHERE task_id = $1 ORDER BY occurred_at"
            )
            .bind(task_id)
            .fetch_all(pool),
        );
        let (attempts, checkpoints, signals, administrator_audit) = details?;
        task.attempts = attempts;
        task.checkpoints = checkpoints;
        task.signals = signals;
        task.administrator_audit = administrator_audit;
        Ok(Some(task))
    }
}

#[derive(FromRow)]
pub struct ScheduleSummary {
    pub id: Uuid,
    pub name: String,
    pub kind: String,
    pub queue_name: String,
    pub task_name: String,
    pub next_run_at: OffsetDateTime,
    pub paused_at: Option<OffsetDateTime>,
}

impl ScheduleSummary {
    pub async fn page(pool: &PgPool, after: Option<&str>) -> Result<Page<Self, String>, sqlx::Error> {
        let mut items: Vec<Self> = sqlx::query_as(
            "SELECT id, name, kind, queue_name, task_name, next_run_at, paused_at \
             FROM pgtask.schedule_view WHERE $1::text IS NULL OR name > $1 \
             ORDER BY name LIMIT 101",
        )
        .bind(after)
        .fetch_all(pool)
        .await?;
        let has_more = items.len() > PAGE_SIZE;
        items.truncate(PAGE_SIZE);
        let next = has_more.then(|| items.last().unwrap().name.clone());
        Ok(Page { items, next })
    }

    async fn count(pool: &PgPool) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM pgtask.schedule_view")
            .fetch_one(pool)
            .await
    }
}

#[derive(FromRow)]
pub struct ScheduleOccurrence {
    pub scheduled_for: OffsetDateTime,
    pub task_id: Uuid,
    pub state: String,
    pub created_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
}

pub struct ScheduleDetail {
    pub schedule: ScheduleSummary,
    pub occurrences: Vec<ScheduleOccurrence>,
    pub administrator_audit: Vec<AdministratorAudit>,
}

impl ScheduleDetail {
    pub async fn load(pool: &PgPool, schedule_id: Uuid) -> Result<Option<Self>, sqlx::Error> {
        let schedule = sqlx::query_as(
            "SELECT id, name, kind, queue_name, task_name, next_run_at, paused_at \
             FROM pgtask.schedule_view WHERE id = $1",
        )
        .bind(schedule_id)
        .fetch_optional(pool)
        .await?;
        let Some(schedule) = schedule else {
            return Ok(None);
        };
        let occurrences = sqlx::query_as(
            "SELECT scheduled_for, task_id, state, created_at, completed_at \
             FROM pgtask.schedule_occurrence_view WHERE schedule_id = $1 ORDER BY scheduled_for DESC LIMIT 100",
        )
        .bind(schedule_id)
        .fetch_all(pool)
        .await?;
        let administrator_audit = sqlx::query_as(
            "SELECT actor, action, occurred_at FROM pgtask.administrator_audit_view \
             WHERE schedule_id = $1 ORDER BY occurred_at",
        )
        .bind(schedule_id)
        .fetch_all(pool)
        .await?;
        Ok(Some(Self {
            schedule,
            occurrences,
            administrator_audit,
        }))
    }
}

#[derive(FromRow)]
pub struct WorkerSummary {
    pub id: Uuid,
    pub queue_name: String,
    pub version: String,
    pub draining: bool,
    pub live: bool,
    pub started_at: OffsetDateTime,
    pub heartbeat_at: OffsetDateTime,
    pub expires_at: OffsetDateTime,
}

impl WorkerSummary {
    pub async fn page(
        pool: &PgPool,
        after: Option<(OffsetDateTime, Uuid)>,
    ) -> Result<Page<Self, (OffsetDateTime, Uuid)>, sqlx::Error> {
        let (after_started, after_id) = after.unzip();
        let mut items: Vec<Self> = sqlx::query_as(
            "SELECT id, queue_name, version, draining, live, started_at, heartbeat_at, expires_at \
             FROM pgtask.worker_view \
             WHERE $1::timestamptz IS NULL OR (started_at, id) < ($1, $2) \
             ORDER BY started_at DESC, id DESC LIMIT 101",
        )
        .bind(after_started)
        .bind(after_id)
        .fetch_all(pool)
        .await?;
        let has_more = items.len() > PAGE_SIZE;
        items.truncate(PAGE_SIZE);
        let next = has_more.then(|| {
            let worker = items.last().unwrap();
            (worker.started_at, worker.id)
        });
        Ok(Page { items, next })
    }

    async fn count(pool: &PgPool) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM pgtask.worker_view")
            .fetch_one(pool)
            .await
    }
}

#[derive(FromRow)]
pub struct Capability {
    pub task_name: String,
    pub handler_version: i32,
}

pub struct WorkerDetail {
    pub worker: WorkerSummary,
    pub capabilities: Vec<Capability>,
}

impl WorkerDetail {
    pub async fn load(pool: &PgPool, worker_id: Uuid) -> Result<Option<Self>, sqlx::Error> {
        let worker = sqlx::query_as(
            "SELECT id, queue_name, version, draining, live, started_at, heartbeat_at, expires_at \
             FROM pgtask.worker_view WHERE id = $1",
        )
        .bind(worker_id)
        .fetch_optional(pool)
        .await?;
        let Some(worker) = worker else {
            return Ok(None);
        };
        let capabilities = sqlx::query_as(
            "SELECT task_name, handler_version FROM pgtask.worker_capability_view \
             WHERE worker_id = $1 ORDER BY task_name, handler_version",
        )
        .bind(worker_id)
        .fetch_all(pool)
        .await?;
        Ok(Some(Self { worker, capabilities }))
    }
}

pub struct Dashboard {
    pub queues: Page<QueueSummary, String>,
    pub concurrency_limits: Page<ConcurrencyLimitSummary, (String, String)>,
    pub visible_task_count: i64,
    pub schedule_count: i64,
    pub worker_count: i64,
}

impl Dashboard {
    pub async fn load(
        pool: &PgPool,
        after: Option<&str>,
        after_limit: Option<(&str, &str)>,
    ) -> Result<Self, sqlx::Error> {
        let (queues, concurrency_limits, visible_task_count, schedule_count, worker_count) = tokio::try_join!(
            QueueSummary::page(pool, after),
            ConcurrencyLimitSummary::page(pool, after_limit),
            TaskSummary::visible_count(pool),
            ScheduleSummary::count(pool),
            WorkerSummary::count(pool),
        )?;
        Ok(Self {
            queues,
            concurrency_limits,
            visible_task_count,
            schedule_count,
            worker_count,
        })
    }
}
