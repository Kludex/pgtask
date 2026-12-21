use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    hash::Hash,
    num::NonZeroU32,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use pgtask_core::{
    Checkpoint, ConcurrencyKey, ConcurrencyLimit, EnqueueRequest, EnqueueResult, HandlerVersion, LeaseRenewal,
    LeaseToken, MisfirePolicy, Queue, QueueConfig, QueueName, RetryPolicy, Schedule, ScheduleConfig,
    ScheduleDefinition, ScheduleError, ScheduleId, ScheduleName, Signal, SignalName, StepName, StorageProtocolRange,
    Task, TaskId, TaskName, TaskResult, TaskState, WorkerId, WorkerRecord,
};
use serde_json::{Value, json};
use sqlx::{
    FromRow, PgConnection, PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::{Notify, OnceCell, mpsc, oneshot};
use tracing::{Instrument, info_span, warn};
use uuid::Uuid;

static MIGRATION_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const UNDEFINED_SCHEMA: &str = "3F000";
const CHECKPOINT_NOTIFICATION_BATCH: usize = 4_096;
const RESULT_QUERY_BATCH_SIZE: usize = 4_096;
const SINGLE_FILTER_SUBSCRIBER_CAPACITY: usize = 16;
const MULTI_FILTER_SUBSCRIBER_CAPACITY: usize = 1_024;
const CHECKPOINT_NOTIFICATION_DELAY: Duration = Duration::from_millis(10);
const TASK_CHANGES_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const TASK_CHANGES_RESUBSCRIBE_DELAY: Duration = Duration::from_secs(2);

/// How long a schedule that cannot be materialized waits before a worker tries it again.
pub const SCHEDULE_FAILURE_RETRY_DELAY: Duration = Duration::from_mins(1);

#[derive(Debug, Error)]
pub enum PostgresError {
    #[error("database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration failed: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("invalid task data returned by Postgres: {0}")]
    InvalidTask(String),
    #[error("max_attempts must be greater than zero")]
    InvalidMaxAttempts,
    #[error("concurrency_limit requires a concurrency_key")]
    ConcurrencyLimitWithoutKey,
    #[error("concurrency limit exceeds the Postgres integer range")]
    InvalidConcurrencyLimit,
    #[error("claim limit must be greater than zero")]
    InvalidClaimLimit,
    #[error("retention limit must be greater than zero")]
    InvalidRetentionLimit,
    #[error("lease duration must be greater than zero")]
    InvalidLeaseDuration,
    #[error("acquire timeout must be greater than zero")]
    InvalidAcquireTimeout,
    #[error("demand sample interval must be greater than zero")]
    InvalidSampleInterval,
    #[error("at least one handler capability is required")]
    MissingCapabilities,
    #[error("at least one queue is required")]
    MissingQueues,
    #[error("handler version exceeds the Postgres integer range")]
    InvalidHandlerVersion,
    #[error("schedule claim limit must be greater than zero")]
    InvalidScheduleLimit,
    #[error("sleep duration exceeds the PostgreSQL bigint range")]
    InvalidSleepDuration,
    #[error("wait recovery limit must be greater than zero")]
    InvalidWaitLimit,
    #[error("result wait timeout must be greater than zero and fit in the PostgreSQL bigint range")]
    InvalidResultWaitTimeout,
    #[error("retry policy values exceed the PostgreSQL integer range")]
    InvalidRetryPolicy,
    #[error("notification listener failed: {0}")]
    Notification(String),
    #[error("notification listener lost its connection and reconnected; notifications sent meanwhile were missed")]
    NotificationReconnected,
    #[error("invalid storage protocol range {minimum}..={maximum} returned by Postgres")]
    InvalidStorageProtocolRange { minimum: i32, maximum: i32 },
    #[error(
        "database storage protocols {database_minimum}..={database_maximum} are incompatible with client protocols {client_minimum}..={client_maximum}"
    )]
    IncompatibleStorageProtocol {
        database_minimum: u32,
        database_maximum: u32,
        client_minimum: u32,
        client_maximum: u32,
    },
    #[error(transparent)]
    Schedule(#[from] ScheduleError),
}

impl PostgresError {
    /// The SQLSTATE PostgreSQL reported, when the error came from a statement it rejected.
    pub fn database_code(&self) -> Option<String> {
        match self {
            Self::Database(error) => error
                .as_database_error()
                .and_then(sqlx::error::DatabaseError::code)
                .map(std::borrow::Cow::into_owned),
            _ => None,
        }
    }

    /// Whether PostgreSQL rejected a value (SQLSTATE class 22, data exception, class 23, integrity
    /// constraint violation, or 54000/54001, program limit exceeded / statement too complex), so
    /// writing the same value again fails the same way.
    pub fn is_rejected_value(&self) -> bool {
        self.database_code().is_some_and(|code| {
            code.starts_with("22") || code.starts_with("23") || matches!(code.as_str(), "54000" | "54001")
        })
    }

    /// Whether PostgreSQL refused a value on its own merits: a data exception (SQLSTATE class 22), a
    /// `jsonb` program or stack limit (`54000`/`54001`), or a row that broke a table's `CHECK`
    /// constraint. Narrower than [`Self::is_rejected_value`]: a unique or foreign key violation, and a
    /// check violation that a function raises, depend on other rows.
    pub fn is_invalid_value(&self) -> bool {
        let Self::Database(error) = self else {
            return false;
        };
        error
            .as_database_error()
            .is_some_and(|error| match error.code().as_deref() {
                Some("23514") => error.constraint().is_some(),
                Some("54000" | "54001") => true,
                Some(code) => code.starts_with("22"),
                None => false,
            })
    }
}

#[derive(Clone)]
pub struct StoreConfig {
    database_url: String,
    listener_url: String,
    query_connections: NonZeroU32,
    listener_connections: NonZeroU32,
    acquire_timeout: Option<Duration>,
}

impl StoreConfig {
    pub fn new(database_url: impl Into<String>) -> Self {
        let database_url = database_url.into();
        Self {
            listener_url: database_url.clone(),
            database_url,
            query_connections: NonZeroU32::new(10).expect("10 is nonzero"),
            listener_connections: NonZeroU32::MIN,
            acquire_timeout: None,
        }
    }

    #[must_use]
    pub fn with_listener_url(mut self, listener_url: impl Into<String>) -> Self {
        self.listener_url = listener_url.into();
        self
    }

    #[must_use]
    pub const fn with_query_connections(mut self, connections: NonZeroU32) -> Self {
        self.query_connections = connections;
        self
    }

    #[must_use]
    pub const fn with_listener_connections(mut self, connections: NonZeroU32) -> Self {
        self.listener_connections = connections;
        self
    }

    #[must_use]
    pub const fn with_acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = Some(timeout);
        self
    }
}

#[derive(Clone, Debug)]
pub struct Store {
    pool: PgPool,
    notifications: Arc<NotificationHub>,
    checkpoint_notifications: mpsc::Sender<Uuid>,
    nonblocking_renewal: Arc<OnceCell<bool>>,
}

/// Results for a batch of distinct task IDs. A lease in neither set has been lost.
#[derive(Debug, Default)]
pub struct LeaseRenewals {
    pub renewed: HashSet<TaskId>,
    /// The task row was locked. Ownership is uncertain and its deadline did not advance.
    pub busy: HashSet<TaskId>,
}

fn lease_parameters(leases: &[LeaseRenewal]) -> (Vec<Uuid>, Vec<i32>, Vec<Uuid>) {
    leases
        .iter()
        .map(|lease| {
            (
                lease.task_id.as_uuid(),
                i32::from(lease.attempt),
                lease.lease_token.as_uuid(),
            )
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    channel: String,
    payload: String,
}

impl Notification {
    pub fn channel(&self) -> &str {
        &self.channel
    }

    pub fn payload(&self) -> &str {
        &self.payload
    }
}

#[derive(Clone, Debug)]
enum ChannelFilter {
    All,
    Payloads(HashSet<String>),
}

#[derive(Debug, Default)]
struct SubscriberState {
    lagged: bool,
    reconnected: bool,
    disconnected: Option<String>,
    closed: bool,
}

#[derive(Debug)]
pub struct ReadyListener {
    id: u64,
    filters: HashMap<String, ChannelFilter>,
    receiver: mpsc::Receiver<Notification>,
    state: Arc<Mutex<SubscriberState>>,
    control: Arc<Notify>,
    routes: Arc<Mutex<NotificationRoutes>>,
}

impl Drop for ReadyListener {
    fn drop(&mut self) {
        lock_routes(&self.routes).unregister(self.id, &self.filters);
    }
}

impl ReadyListener {
    fn take_control_error(&self) -> Option<PostgresError> {
        let mut state = lock_subscriber(&self.state);
        if let Some(error) = state.disconnected.take() {
            return Some(PostgresError::Notification(error));
        }
        if state.closed {
            return Some(PostgresError::Notification("notification hub stopped".to_owned()));
        }
        if state.reconnected {
            state.reconnected = false;
            return Some(PostgresError::NotificationReconnected);
        }
        if state.lagged {
            state.lagged = false;
            return Some(PostgresError::NotificationReconnected);
        }
        None
    }

    fn has_control_event(&self) -> bool {
        let state = lock_subscriber(&self.state);
        state.disconnected.is_some() || state.closed || state.reconnected || state.lagged
    }

    pub async fn recv(&mut self) -> Result<Notification, PostgresError> {
        loop {
            let notified = self.control.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(error) = self.take_control_error() {
                return Err(error);
            }
            tokio::select! {
                biased;
                () = &mut notified => {}
                notification = self.receiver.recv() => {
                    return notification.ok_or_else(|| {
                        self.take_control_error()
                            .unwrap_or_else(|| PostgresError::Notification("notification hub stopped".to_owned()))
                    });
                }
            }
        }
    }

    async fn recv_batch(&mut self, max_batch: usize) -> Result<Vec<Notification>, PostgresError> {
        let mut batch = vec![self.recv().await?];
        while batch.len() < max_batch {
            if self.has_control_event() {
                break;
            }
            let Ok(notification) = self.receiver.try_recv() else {
                break;
            };
            batch.push(notification);
        }
        Ok(batch)
    }

    // Unlike recv(), a change listener treats a buffer overrun as a wakeup: the caller
    // reads current state, so it doesn't need the notifications it missed.
    async fn recv_change(&mut self) -> bool {
        loop {
            let notified = self.control.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = lock_subscriber(&self.state);
                if state.disconnected.take().is_some() || state.closed {
                    return false;
                }
                if state.reconnected || state.lagged {
                    state.reconnected = false;
                    state.lagged = false;
                    return true;
                }
            }
            tokio::select! {
                biased;
                () = &mut notified => {}
                notification = self.receiver.recv() => {
                    return notification.is_some();
                }
            }
        }
    }
}

/// Wakeups for a task's checkpoints and terminal transitions.
pub struct TaskChanges {
    store: Store,
    task_id: TaskId,
    listener: Option<ReadyListener>,
}

impl TaskChanges {
    /// Wait for a change, a reconnect, a notification buffer overrun or 30 seconds of inactivity.
    ///
    /// Subscription failures after the first are retried until the next refresh, because the caller
    /// rereads state either way.
    pub async fn wait(&mut self) {
        let refresh = tokio::time::Instant::now() + TASK_CHANGES_REFRESH_INTERVAL;
        while tokio::time::Instant::now() < refresh {
            if let Some(listener) = &mut self.listener {
                // A disconnect falls through to resubscribe; the caller rereads after the reconnect.
                if tokio::time::timeout_at(refresh, listener.recv_change()).await != Ok(false) {
                    return;
                }
                self.listener = None;
            }
            match self.store.subscribe_task_changes(self.task_id).await {
                Ok(listener) => {
                    self.listener = Some(listener);
                    return;
                }
                Err(error) => warn!(%error, task_id = %self.task_id, "task change subscription failed"),
            }
            tokio::time::sleep_until(refresh.min(tokio::time::Instant::now() + TASK_CHANGES_RESUBSCRIBE_DELAY)).await;
        }
    }
}

fn checkpoint_channel(result_channel: &str) -> String {
    result_channel.replacen("pgtask_result_", "pgtask_checkpoint_", 1)
}

#[derive(Debug)]
struct Subscriber {
    sender: mpsc::Sender<Notification>,
    state: Arc<Mutex<SubscriberState>>,
    control: Arc<Notify>,
}

impl Subscriber {
    fn deliver(&self, notification: Notification) {
        if matches!(
            self.sender.try_send(notification),
            Err(mpsc::error::TrySendError::Full(_))
        ) {
            lock_subscriber(&self.state).lagged = true;
            self.control.notify_one();
        }
    }

    fn mark_reconnected(&self) {
        lock_subscriber(&self.state).reconnected = true;
        self.control.notify_one();
    }

    fn mark_disconnected(&self, message: String) {
        lock_subscriber(&self.state).disconnected = Some(message);
        self.control.notify_one();
    }

    fn mark_closed(&self) {
        lock_subscriber(&self.state).closed = true;
        self.control.notify_one();
    }
}

#[derive(Debug, Default)]
struct NotificationRoutes {
    next_id: u64,
    subscribers: HashMap<u64, Subscriber>,
    exact: HashMap<(String, String), Vec<u64>>,
    wildcard: HashMap<String, Vec<u64>>,
    listened: HashSet<String>,
    connected: bool,
}

impl NotificationRoutes {
    fn register(
        &mut self,
        filters: &HashMap<String, ChannelFilter>,
        sender: mpsc::Sender<Notification>,
        state: Arc<Mutex<SubscriberState>>,
        control: Arc<Notify>,
    ) -> (u64, Vec<String>) {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.subscribers.insert(id, Subscriber { sender, state, control });
        let mut missing = Vec::new();
        for (channel, filter) in filters {
            match filter {
                ChannelFilter::Payloads(payloads) => {
                    for payload in payloads {
                        self.exact
                            .entry((channel.clone(), payload.clone()))
                            .or_default()
                            .push(id);
                    }
                }
                ChannelFilter::All => self.wildcard.entry(channel.clone()).or_default().push(id),
            }
            if !self.connected || !self.listened.contains(channel) {
                missing.push(channel.clone());
            }
        }
        (id, missing)
    }

    fn unregister(&mut self, id: u64, filters: &HashMap<String, ChannelFilter>) {
        self.subscribers.remove(&id);
        for (channel, filter) in filters {
            match filter {
                ChannelFilter::Payloads(payloads) => {
                    for payload in payloads {
                        remove_subscriber(&mut self.exact, &(channel.clone(), payload.clone()), id);
                    }
                }
                ChannelFilter::All => remove_subscriber(&mut self.wildcard, channel, id),
            }
        }
    }

    fn dispatch_notification(&self, notification: &Notification) {
        self.deliver_to(
            self.exact
                .get(&(notification.channel.clone(), notification.payload.clone())),
            notification,
        );
        self.deliver_to(self.wildcard.get(&notification.channel), notification);
    }

    fn deliver_to(&self, ids: Option<&Vec<u64>>, notification: &Notification) {
        for id in ids.into_iter().flatten() {
            if let Some(subscriber) = self.subscribers.get(id) {
                subscriber.deliver(notification.clone());
            }
        }
    }

    fn mark_reconnected(&self) {
        for subscriber in self.subscribers.values() {
            subscriber.mark_reconnected();
        }
    }

    fn mark_disconnected(&mut self, message: &str) {
        self.connected = false;
        self.listened.clear();
        for subscriber in self.subscribers.values() {
            subscriber.mark_disconnected(message.to_owned());
        }
    }

    fn close_all(&mut self) {
        self.connected = false;
        self.listened.clear();
        self.exact.clear();
        self.wildcard.clear();
        for (_, subscriber) in self.subscribers.drain() {
            subscriber.mark_closed();
        }
    }
}

fn lock_subscriber(state: &Mutex<SubscriberState>) -> std::sync::MutexGuard<'_, SubscriberState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn insert_payload_filter(filters: &mut HashMap<String, ChannelFilter>, channel: String, payload: String) {
    match filters.entry(channel) {
        Entry::Occupied(mut entry) => {
            if let ChannelFilter::Payloads(payloads) = entry.get_mut() {
                payloads.insert(payload);
            }
        }
        Entry::Vacant(entry) => {
            entry.insert(ChannelFilter::Payloads(HashSet::from([payload])));
        }
    }
}

fn remove_subscriber<K: Eq + Hash>(map: &mut HashMap<K, Vec<u64>>, key: &K, id: u64) {
    if let Some(entries) = map.get_mut(key) {
        entries.retain(|entry| *entry != id);
        if entries.is_empty() {
            map.remove(key);
        }
    }
}

fn lock_routes(routes: &Mutex<NotificationRoutes>) -> std::sync::MutexGuard<'_, NotificationRoutes> {
    routes.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct NotificationHub {
    commands: mpsc::Sender<NotificationCommand>,
    routes: Arc<Mutex<NotificationRoutes>>,
}

#[derive(Debug)]
struct NotificationCommand {
    channels: Vec<String>,
    ready: oneshot::Sender<Result<(), String>>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SignalWait {
    Ready(Value),
    Waiting,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ResultWait {
    Ready(Value),
    Waiting,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskResultWait {
    Ready(TaskResult),
    NotFound,
    TimedOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueDemand {
    pub ready_tasks: u64,
    pub capable_tasks: u64,
    pub unroutable_tasks: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TaskCompletion {
    pub task_id: TaskId,
    pub attempt: u16,
    pub lease_token: LeaseToken,
    pub result: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TaskFailure {
    pub task_id: TaskId,
    pub attempt: u16,
    pub lease_token: LeaseToken,
    pub error: Value,
    pub retry_after: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueDemandSample {
    pub sampled: bool,
    pub live_workers: u64,
    pub routable_tasks: u64,
    pub unroutable_tasks: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointCursor {
    pub through: OffsetDateTime,
    pub seen: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TaskSnapshot {
    pub result: TaskResult,
    pub checkpoints: Vec<Checkpoint>,
    pub reset: bool,
}

#[derive(Clone, Debug)]
pub struct SignalWaitRequest<'a> {
    pub task_id: TaskId,
    pub attempt: u16,
    pub lease_token: LeaseToken,
    pub step_name: &'a StepName,
    pub occurrence: u32,
    pub signal_name: &'a SignalName,
    pub signal_occurrence: u32,
    pub timeout: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct ResultWaitRequest<'a> {
    pub task_id: TaskId,
    pub attempt: u16,
    pub lease_token: LeaseToken,
    pub step_name: &'a StepName,
    pub occurrence: u32,
    pub result_task_id: TaskId,
    pub timeout: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct SpawnRequest<'a> {
    pub parent_task_id: TaskId,
    pub parent_attempt: u16,
    pub parent_lease_token: LeaseToken,
    pub step_name: &'a StepName,
    pub occurrence: u32,
    pub task: &'a EnqueueRequest,
}

struct SuspendTaskRequest<'a> {
    task_id: TaskId,
    attempt: u16,
    lease_token: LeaseToken,
    step_name: &'a StepName,
    occurrence: u32,
    wake_at: Option<OffsetDateTime>,
    delay_milliseconds: Option<i64>,
}

impl NotificationHub {
    fn start(pool: PgPool) -> Arc<Self> {
        let (commands, receiver) = mpsc::channel(128);
        let routes = Arc::new(Mutex::new(NotificationRoutes::default()));
        let hub = Arc::new(Self {
            commands,
            routes: Arc::clone(&routes),
        });
        tokio::spawn(run_notification_hub(pool, receiver, routes));
        hub
    }

    async fn subscribe(&self, filters: HashMap<String, ChannelFilter>) -> Result<ReadyListener, PostgresError> {
        let exact_count: usize = filters
            .values()
            .map(|filter| match filter {
                ChannelFilter::Payloads(payloads) => payloads.len(),
                ChannelFilter::All => usize::MAX / 2,
            })
            .fold(0, usize::saturating_add);
        let capacity = if exact_count == 1 {
            SINGLE_FILTER_SUBSCRIBER_CAPACITY
        } else {
            MULTI_FILTER_SUBSCRIBER_CAPACITY
        };
        let (sender, receiver) = mpsc::channel(capacity);
        let state = Arc::new(Mutex::new(SubscriberState::default()));
        let control = Arc::new(Notify::new());
        let (id, missing_channels) = {
            let mut routes = lock_routes(&self.routes);
            routes.register(&filters, sender, Arc::clone(&state), Arc::clone(&control))
        };
        let listener = ReadyListener {
            id,
            filters,
            receiver,
            state,
            control,
            routes: Arc::clone(&self.routes),
        };
        if !missing_channels.is_empty() {
            let (ready, confirmation) = oneshot::channel();
            self.commands
                .send(NotificationCommand {
                    channels: missing_channels,
                    ready,
                })
                .await
                .map_err(|_| PostgresError::Notification("notification hub stopped".to_owned()))?;
            confirmation
                .await
                .map_err(|_| PostgresError::Notification("notification hub stopped".to_owned()))?
                .map_err(PostgresError::Notification)?;
        }
        Ok(listener)
    }
}

async fn notify_checkpoints(pool: PgPool, mut pending: mpsc::Receiver<Uuid>) {
    let mut task_ids = Vec::new();
    while let Some(task_id) = pending.recv().await {
        task_ids.push(task_id);
        tokio::time::sleep(CHECKPOINT_NOTIFICATION_DELAY).await;
        for _ in 1..CHECKPOINT_NOTIFICATION_BATCH {
            let Ok(task_id) = pending.try_recv() else {
                break;
            };
            task_ids.push(task_id);
        }
        task_ids.sort_unstable();
        task_ids.dedup();

        // Match result_channel's shard assignment without requiring the worker role
        // to have EXECUTE on that producer function.
        if let Err(error) = sqlx::query(
            r"
            SELECT pg_notify(
                'pgtask_checkpoint_' || lpad(((hashtextextended(task_id::text, 0) & 63)::integer)::text, 2, '0'),
                task_id::text
            )
            FROM unnest($1::uuid[]) AS tasks(task_id)
            ",
        )
        .bind(&task_ids)
        .execute(&pool)
        .await
        {
            warn!(%error, "checkpoint wakeup batch could not be sent");
        }
        task_ids.clear();
    }
}

async fn run_notification_hub(
    pool: PgPool,
    mut commands: mpsc::Receiver<NotificationCommand>,
    routes: Arc<Mutex<NotificationRoutes>>,
) {
    let mut channels = HashSet::new();
    while let Some(command) = commands.recv().await {
        channels.extend(command.channels);
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(mut listener) => {
                // Reconnect inside try_recv, before it reports the lost connection, so the
                // channels are listened to again by the time listeners are told to catch up.
                listener.eager_reconnect(true);
                listener
            }
            Err(error) => {
                let _ = command.ready.send(Err(error.to_string()));
                continue;
            }
        };
        if let Err(error) = listen_to_channels(&mut listener, &channels).await {
            let _ = command.ready.send(Err(error.to_string()));
            continue;
        }
        {
            let mut routes = lock_routes(&routes);
            routes.connected = true;
            routes.listened.clone_from(&channels);
        }
        let _ = command.ready.send(Ok(()));

        'connected: loop {
            tokio::select! {
                command = commands.recv() => {
                    let Some(command) = command else {
                        lock_routes(&routes).close_all();
                        return;
                    };
                    let new_channels: Vec<_> = command
                        .channels
                        .into_iter()
                        .filter(|channel| channels.insert(channel.clone()))
                        .collect();
                    for channel in new_channels {
                        if let Err(error) = listener.listen(&channel).await {
                            let message = error.to_string();
                            let _ = command.ready.send(Err(message.clone()));
                            lock_routes(&routes).mark_disconnected(&message);
                            break 'connected;
                        }
                        lock_routes(&routes).listened.insert(channel);
                    }
                    let _ = command.ready.send(Ok(()));
                }
                // recv() would reconnect silently after EOF and similar I/O errors; try_recv()
                // reports it, so listeners can catch up on what they missed.
                notification = listener.try_recv() => {
                    match notification {
                        Ok(Some(notification)) => {
                            let event = Notification {
                                channel: notification.channel().to_owned(),
                                payload: notification.payload().to_owned(),
                            };
                            lock_routes(&routes).dispatch_notification(&event);
                        }
                        Ok(None) => {
                            lock_routes(&routes).mark_reconnected();
                        }
                        Err(error) => {
                            lock_routes(&routes).mark_disconnected(&error.to_string());
                            break 'connected;
                        }
                    }
                }
            }
        }
    }
    lock_routes(&routes).close_all();
}

async fn listen_to_channels(listener: &mut PgListener, channels: &HashSet<String>) -> Result<(), sqlx::Error> {
    for channel in channels {
        listener.listen(channel).await?;
    }
    Ok(())
}

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self, PostgresError> {
        Self::connect_with_config(&StoreConfig::new(database_url)).await
    }

    pub async fn connect_with_config(config: &StoreConfig) -> Result<Self, PostgresError> {
        if let Some(timeout) = config.acquire_timeout
            && timeout.is_zero()
        {
            return Err(PostgresError::InvalidAcquireTimeout);
        }
        let mut pool_options = PgPoolOptions::new().max_connections(config.query_connections.get());
        let mut listener_options = PgPoolOptions::new().max_connections(config.listener_connections.get());
        if let Some(timeout) = config.acquire_timeout {
            pool_options = pool_options.acquire_timeout(timeout);
            listener_options = listener_options.acquire_timeout(timeout);
        }
        let pool = pool_options.connect(&config.database_url).await?;
        let listener_pool = listener_options.connect(&config.listener_url).await?;
        Ok(Self::from_pools(pool, listener_pool))
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self::from_pools(pool.clone(), pool)
    }

    pub fn from_pools(pool: PgPool, listener_pool: PgPool) -> Self {
        let (checkpoint_notifications, pending) = mpsc::channel(CHECKPOINT_NOTIFICATION_BATCH);
        tokio::spawn(notify_checkpoints(pool.clone(), pending));
        Self {
            pool,
            notifications: NotificationHub::start(listener_pool),
            checkpoint_notifications,
            nonblocking_renewal: Arc::new(OnceCell::new()),
        }
    }

    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn health(&self) -> Result<(), PostgresError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    pub async fn storage_protocol_version(&self) -> Result<u32, PostgresError> {
        let version: i32 = sqlx::query_scalar("SELECT pgtask.storage_protocol_version()")
            .fetch_one(&self.pool)
            .await?;
        u32::try_from(version).map_err(invalid_number)
    }

    pub async fn storage_protocol_range(&self) -> Result<StorageProtocolRange, PostgresError> {
        let (minimum, maximum): (i32, i32) =
            sqlx::query_as("SELECT minimum, maximum FROM pgtask.storage_protocol_range()")
                .fetch_one(&self.pool)
                .await?;
        let Ok(minimum_value) = u32::try_from(minimum) else {
            return Err(PostgresError::InvalidStorageProtocolRange { minimum, maximum });
        };
        let Ok(maximum_value) = u32::try_from(maximum) else {
            return Err(PostgresError::InvalidStorageProtocolRange { minimum, maximum });
        };
        StorageProtocolRange::new(minimum_value, maximum_value)
            .ok_or(PostgresError::InvalidStorageProtocolRange { minimum, maximum })
    }

    /// Returns `None` when the schema is absent, so a caller may still migrate it.
    pub async fn ensure_storage_protocol(
        &self,
        client: StorageProtocolRange,
    ) -> Result<Option<StorageProtocolRange>, PostgresError> {
        let database = match self.storage_protocol_range().await {
            Ok(database) => database,
            Err(PostgresError::Database(sqlx::Error::Database(error)))
                if error.code().as_deref() == Some(UNDEFINED_SCHEMA) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if database.overlaps(client) {
            return Ok(Some(database));
        }
        Err(PostgresError::IncompatibleStorageProtocol {
            database_minimum: database.minimum,
            database_maximum: database.maximum,
            client_minimum: client.minimum,
            client_maximum: client.maximum,
        })
    }

    pub async fn ready_listener(&self, queue_name: &QueueName) -> Result<ReadyListener, PostgresError> {
        self.ready_listener_for(std::slice::from_ref(queue_name)).await
    }

    pub async fn ready_listener_for(&self, queue_names: &[QueueName]) -> Result<ReadyListener, PostgresError> {
        if queue_names.is_empty() {
            return Err(PostgresError::MissingQueues);
        }
        let mut channels = HashMap::from([
            ("pgtask_schedule".to_owned(), ChannelFilter::All),
            ("pgtask_wait".to_owned(), ChannelFilter::All),
        ]);
        for queue_name in queue_names {
            let channel: String = sqlx::query_scalar("SELECT pgtask.ready_channel($1)")
                .bind(queue_name.as_str())
                .fetch_one(&self.pool)
                .await?;
            insert_payload_filter(&mut channels, channel, queue_name.to_string());
        }
        self.notifications.subscribe(channels).await
    }

    pub async fn result_listener(&self, task_id: TaskId) -> Result<ReadyListener, PostgresError> {
        let channel = self.task_result_channel(task_id).await?;
        self.notifications
            .subscribe(HashMap::from([(
                channel,
                ChannelFilter::Payloads(HashSet::from([task_id.to_string()])),
            )]))
            .await
    }

    /// Register for task changes before reading the initial snapshot.
    pub async fn task_changes(&self, task_id: TaskId) -> Result<TaskChanges, PostgresError> {
        Ok(TaskChanges {
            store: self.clone(),
            task_id,
            listener: Some(self.subscribe_task_changes(task_id).await?),
        })
    }

    async fn subscribe_task_changes(&self, task_id: TaskId) -> Result<ReadyListener, PostgresError> {
        let channel = self.task_result_channel(task_id).await?;
        let payload = task_id.to_string();
        self.notifications
            .subscribe(HashMap::from([
                (
                    checkpoint_channel(&channel),
                    ChannelFilter::Payloads(HashSet::from([payload.clone()])),
                ),
                (channel, ChannelFilter::Payloads(HashSet::from([payload]))),
            ]))
            .await
    }

    /// Queue a best-effort wakeup for readers of a task whose checkpoints just committed.
    fn wake_task_changes(&self, task_id: TaskId) {
        // A full queue only drops a hint.
        let _ = self.checkpoint_notifications.try_send(task_id.as_uuid());
    }

    async fn task_result_channel(&self, task_id: TaskId) -> Result<String, PostgresError> {
        Ok(sqlx::query_scalar("SELECT pgtask.result_channel($1)")
            .bind(task_id.as_uuid())
            .fetch_one(&self.pool)
            .await?)
    }

    pub async fn register_worker(
        &self,
        worker_id: WorkerId,
        queue_name: &QueueName,
        version: &str,
        capabilities: &[(TaskName, HandlerVersion, RetryPolicy)],
        ttl: Duration,
    ) -> Result<(), PostgresError> {
        if capabilities.is_empty() {
            return Err(PostgresError::MissingCapabilities);
        }
        let ttl_milliseconds = i64::try_from(ttl.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)?;
        if ttl_milliseconds == 0 {
            return Err(PostgresError::InvalidLeaseDuration);
        }
        let task_names: Vec<_> = capabilities.iter().map(|(name, _, _)| name.as_str()).collect();
        let handler_versions: Vec<_> = capabilities
            .iter()
            .map(|(_, handler_version, _)| {
                i32::try_from(handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)
            })
            .collect::<Result<_, _>>()?;
        let policies = capabilities
            .iter()
            .map(|(_, _, policy)| retry_policy_columns(*policy))
            .collect::<Result<Vec<_>, _>>()?;
        let retry_kinds: Vec<_> = policies.iter().map(|policy| policy.kind).collect();
        let base_delays: Vec<_> = policies.iter().map(|policy| policy.base_delay).collect();
        let factors: Vec<_> = policies.iter().map(|policy| policy.factor).collect();
        let max_delays: Vec<_> = policies.iter().map(|policy| policy.max_delay).collect();
        sqlx::query("SELECT pgtask.register_worker($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)")
            .bind(worker_id.as_uuid())
            .bind(queue_name.as_str())
            .bind(version)
            .bind(&task_names)
            .bind(&handler_versions)
            .bind(&retry_kinds)
            .bind(&base_delays)
            .bind(&factors)
            .bind(&max_delays)
            .bind(ttl_milliseconds)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn heartbeat_worker(
        &self,
        worker_id: WorkerId,
        ttl: Duration,
        draining: bool,
    ) -> Result<bool, PostgresError> {
        let ttl_milliseconds = i64::try_from(ttl.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)?;
        if ttl_milliseconds == 0 {
            return Err(PostgresError::InvalidLeaseDuration);
        }
        let updated = sqlx::query_scalar("SELECT pgtask.heartbeat_worker($1, $2, $3)")
            .bind(worker_id.as_uuid())
            .bind(ttl_milliseconds)
            .bind(draining)
            .fetch_one(&self.pool)
            .await?;
        Ok(updated)
    }

    pub async fn sample_queue_demand(
        &self,
        queue_name: &QueueName,
        sample_interval: Duration,
    ) -> Result<QueueDemandSample, PostgresError> {
        let sample_interval_milliseconds =
            i64::try_from(sample_interval.as_millis()).map_err(|_| PostgresError::InvalidSampleInterval)?;
        if sample_interval_milliseconds == 0 {
            return Err(PostgresError::InvalidSampleInterval);
        }
        let row: QueueDemandSampleRow = sqlx::query_as("SELECT * FROM pgtask.sample_queue_demand($1, $2)")
            .bind(queue_name.as_str())
            .bind(sample_interval_milliseconds)
            .fetch_one(&self.pool)
            .await?;
        Ok(QueueDemandSample {
            sampled: row.sampled,
            live_workers: u64::try_from(row.live_workers).map_err(invalid_number)?,
            routable_tasks: u64::try_from(row.routable_tasks).map_err(invalid_number)?,
            unroutable_tasks: u64::try_from(row.unroutable_tasks).map_err(invalid_number)?,
        })
    }

    pub async fn live_worker_count(&self, queue_name: &QueueName) -> Result<u64, PostgresError> {
        let count: i64 = sqlx::query_scalar("SELECT pgtask.live_worker_count($1)")
            .bind(queue_name.as_str())
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(count).map_err(invalid_number)
    }

    pub async fn get_worker(&self, worker_id: WorkerId) -> Result<Option<WorkerRecord>, PostgresError> {
        let row: Option<WorkerRow> = sqlx::query_as(
            r"
            SELECT id, queue_name, version, draining, started_at, heartbeat_at, expires_at
            FROM pgtask.workers
            WHERE id = $1
            ",
        )
        .bind(worker_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let capabilities: Vec<CapabilityRow> = sqlx::query_as(
            r"
            SELECT task_name, handler_version
            FROM pgtask.worker_capabilities
            WHERE worker_id = $1
            ORDER BY task_name, handler_version
            ",
        )
        .bind(worker_id.as_uuid())
        .fetch_all(&self.pool)
        .await?;
        Ok(Some(row.try_into_record(capabilities)?))
    }

    pub async fn migrate(&self) -> Result<(), PostgresError> {
        let _process_guard = MIGRATION_LOCK.lock().await;
        let mut migrations = sqlx::migrate!();
        migrations.dangerous_set_table_name("public._sqlx_migrations");
        let mut connection = self.pool.acquire().await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(123_656_071_951_211_i64)
            .execute(&mut *connection)
            .await?;
        let migration = migrations.run(&mut *connection).await;
        let unlock = sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(123_656_071_951_211_i64)
            .execute(&mut *connection)
            .await;
        migration?;
        unlock?;
        Ok(())
    }

    pub async fn configure_grants(
        &self,
        owner: &str,
        producer: &str,
        worker: &str,
        observer: &str,
        administrator: &str,
    ) -> Result<(), PostgresError> {
        sqlx::query("SELECT pgtask.configure_grants($1::regrole, $2::regrole, $3::regrole, $4::regrole, $5::regrole)")
            .bind(owner)
            .bind(producer)
            .bind(worker)
            .bind(observer)
            .bind(administrator)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn put_queue(&self, config: &QueueConfig) -> Result<Queue, PostgresError> {
        let retention_seconds = i64::try_from(config.terminal_retention.as_secs())
            .map_err(|_| PostgresError::InvalidTask("queue retention exceeds the Postgres bigint range".to_owned()))?;
        let idempotency_retention_seconds = i64::try_from(config.idempotency_retention.as_secs()).map_err(|_| {
            PostgresError::InvalidTask("idempotency retention exceeds the Postgres bigint range".to_owned())
        })?;
        let max_outstanding_tasks = config
            .max_outstanding_tasks
            .map(|maximum| i64::try_from(maximum.get()))
            .transpose()
            .map_err(|_| PostgresError::InvalidTask("queue capacity exceeds the Postgres bigint range".to_owned()))?;
        let starvation_timeout_seconds = i64::try_from(config.starvation_timeout.as_secs()).map_err(|_| {
            PostgresError::InvalidTask("starvation timeout exceeds the Postgres bigint range".to_owned())
        })?;
        let row: QueueRow = sqlx::query_as(
            "SELECT name, terminal_retention_seconds, idempotency_retention_seconds, max_outstanding_tasks, starvation_timeout_seconds, paused_at, created_at, updated_at FROM pgtask.put_queue($1, $2, $3, $4, $5)",
        )
        .bind(config.name.as_str())
        .bind(retention_seconds)
        .bind(idempotency_retention_seconds)
        .bind(max_outstanding_tasks)
        .bind(starvation_timeout_seconds)
        .fetch_one(&self.pool)
        .await?;
        Queue::try_from(row)
    }

    pub async fn get_queue(&self, queue_name: &QueueName) -> Result<Option<Queue>, PostgresError> {
        let row: Option<QueueRow> = sqlx::query_as(
            r"
            SELECT name, terminal_retention_seconds, idempotency_retention_seconds, max_outstanding_tasks,
                starvation_timeout_seconds, paused_at, created_at, updated_at
            FROM pgtask.queues
            WHERE name = $1
            ",
        )
        .bind(queue_name.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Queue::try_from).transpose()
    }

    pub async fn queue_demand(
        &self,
        queue_name: &QueueName,
        capabilities: &[(TaskName, HandlerVersion)],
    ) -> Result<QueueDemand, PostgresError> {
        if capabilities.is_empty() {
            return Err(PostgresError::MissingCapabilities);
        }
        let task_names: Vec<_> = capabilities.iter().map(|(name, _)| name.as_str()).collect();
        let handler_versions: Vec<_> = capabilities
            .iter()
            .map(|(_, version)| i32::try_from(version.get()).map_err(|_| PostgresError::InvalidHandlerVersion))
            .collect::<Result<_, _>>()?;
        let row: QueueDemandRow = sqlx::query_as("SELECT * FROM pgtask.queue_demand($1, $2, $3)")
            .bind(queue_name.as_str())
            .bind(&task_names)
            .bind(&handler_versions)
            .fetch_one(&self.pool)
            .await?;
        Ok(QueueDemand {
            ready_tasks: u64::try_from(row.ready).map_err(invalid_number)?,
            capable_tasks: u64::try_from(row.capable).map_err(invalid_number)?,
            unroutable_tasks: u64::try_from(row.unroutable).map_err(invalid_number)?,
        })
    }

    pub async fn set_queue_paused(&self, queue_name: &QueueName, paused: bool) -> Result<Option<Queue>, PostgresError> {
        let row: Option<QueueRow> = sqlx::query_as(
            "SELECT name, terminal_retention_seconds, idempotency_retention_seconds, max_outstanding_tasks, starvation_timeout_seconds, paused_at, created_at, updated_at FROM pgtask.set_queue_paused($1, $2)",
        )
        .bind(queue_name.as_str())
        .bind(paused)
        .fetch_optional(&self.pool)
        .await?;
        row.map(Queue::try_from).transpose()
    }

    pub async fn put_concurrency_limit(
        &self,
        queue_name: &QueueName,
        concurrency_key: &ConcurrencyKey,
        max_concurrent: NonZeroU32,
    ) -> Result<ConcurrencyLimit, PostgresError> {
        let max_concurrent = i32::try_from(max_concurrent.get()).map_err(|_| PostgresError::InvalidConcurrencyLimit)?;
        let row: ConcurrencyLimitRow = sqlx::query_as(
            "SELECT queue_name, concurrency_key, max_concurrent, created_at, updated_at \
             FROM pgtask.put_concurrency_limit($1, $2, $3)",
        )
        .bind(queue_name.as_str())
        .bind(concurrency_key.as_str())
        .bind(max_concurrent)
        .fetch_one(&self.pool)
        .await?;
        ConcurrencyLimit::try_from(row)
    }

    pub async fn delete_concurrency_limit(
        &self,
        queue_name: &QueueName,
        concurrency_key: &ConcurrencyKey,
    ) -> Result<bool, PostgresError> {
        let deleted = sqlx::query_scalar("SELECT pgtask.delete_concurrency_limit($1, $2)")
            .bind(queue_name.as_str())
            .bind(concurrency_key.as_str())
            .fetch_one(&self.pool)
            .await?;
        Ok(deleted)
    }

    pub async fn get_concurrency_limit(
        &self,
        queue_name: &QueueName,
        concurrency_key: &ConcurrencyKey,
    ) -> Result<Option<ConcurrencyLimit>, PostgresError> {
        let row: Option<ConcurrencyLimitRow> = sqlx::query_as(
            "SELECT queue_name, concurrency_key, max_concurrent, created_at, updated_at \
             FROM pgtask.concurrency_limit_view \
             WHERE queue_name = $1 AND concurrency_key = $2",
        )
        .bind(queue_name.as_str())
        .bind(concurrency_key.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(ConcurrencyLimit::try_from).transpose()
    }

    pub async fn list_concurrency_limits(
        &self,
        queue_name: &QueueName,
    ) -> Result<Vec<ConcurrencyLimit>, PostgresError> {
        let rows: Vec<ConcurrencyLimitRow> = sqlx::query_as(
            "SELECT queue_name, concurrency_key, max_concurrent, created_at, updated_at \
             FROM pgtask.concurrency_limit_view \
             WHERE queue_name = $1 \
             ORDER BY concurrency_key",
        )
        .bind(queue_name.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(ConcurrencyLimit::try_from).collect()
    }

    pub async fn put_schedule(&self, config: &ScheduleConfig) -> Result<Schedule, PostgresError> {
        Self::validate_request(&config.task)?;
        let now: OffsetDateTime = sqlx::query_scalar("SELECT statement_timestamp()")
            .fetch_one(&self.pool)
            .await?;
        // A schedule with no occurrence after its first due time could never be materialized.
        let first_due = config.start_at.map_or(now, |start_at| start_at.max(now));
        let next_occurrence = config.definition.next_after(first_due)?;
        let next_run_at = config.start_at.unwrap_or(next_occurrence);
        let (kind, interval_milliseconds, cron_expression) = match &config.definition {
            ScheduleDefinition::Interval { every } => {
                ScheduleDefinition::interval(*every)?;
                (
                    "interval",
                    Some(i64::try_from(every.as_millis()).map_err(|_| ScheduleError::IntervalOutOfRange)?),
                    None,
                )
            }
            ScheduleDefinition::Cron { expression } => ("cron", None, Some(expression.as_str())),
        };
        let (misfire_policy, catch_up_limit) = match config.misfire_policy {
            MisfirePolicy::Skip => ("skip", None),
            MisfirePolicy::Latest => ("latest", None),
            MisfirePolicy::CatchUp { limit } => ("catch_up", Some(i32::from(limit.get()))),
        };
        let handler_version =
            i32::try_from(config.task.handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)?;
        let row: ScheduleRow = sqlx::query_as(
            r"
            SELECT id, name, kind, interval_milliseconds, cron_expression, misfire_policy, catch_up_limit,
                queue_name, task_name, handler_version, payload, headers, priority, max_attempts,
                next_run_at, paused_at, created_at, updated_at
            FROM pgtask.put_schedule($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ",
        )
        .bind(config.id.as_uuid())
        .bind(config.name.as_str())
        .bind(kind)
        .bind(interval_milliseconds)
        .bind(cron_expression)
        .bind(misfire_policy)
        .bind(catch_up_limit)
        .bind(config.task.queue_name.as_str())
        .bind(config.task.task_name.as_str())
        .bind(handler_version)
        .bind(&config.task.payload)
        .bind(Value::Object(config.task.headers.clone()))
        .bind(config.task.priority)
        .bind(i32::from(config.task.max_attempts))
        .bind(next_run_at)
        .fetch_one(&self.pool)
        .await?;
        Schedule::try_from(row)
    }

    pub async fn get_schedule(&self, schedule_id: ScheduleId) -> Result<Option<Schedule>, PostgresError> {
        let row: Option<ScheduleRow> = sqlx::query_as(
            r"
            SELECT id, name, kind, interval_milliseconds, cron_expression, misfire_policy, catch_up_limit,
                queue_name, task_name, handler_version, payload, headers, priority, max_attempts,
                next_run_at, paused_at, created_at, updated_at
            FROM pgtask.get_schedule($1)
            ",
        )
        .bind(schedule_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Schedule::try_from).transpose()
    }

    pub async fn set_schedule_paused(
        &self,
        schedule_id: ScheduleId,
        paused: bool,
    ) -> Result<Option<Schedule>, PostgresError> {
        let row: Option<ScheduleRow> = sqlx::query_as(
            r"
            SELECT id, name, kind, interval_milliseconds, cron_expression, misfire_policy, catch_up_limit,
                queue_name, task_name, handler_version, payload, headers, priority, max_attempts,
                next_run_at, paused_at, created_at, updated_at
            FROM pgtask.set_schedule_paused($1, $2)
            ",
        )
        .bind(schedule_id.as_uuid())
        .bind(paused)
        .fetch_optional(&self.pool)
        .await?;
        row.map(Schedule::try_from).transpose()
    }

    pub async fn delete_schedule(&self, schedule_id: ScheduleId) -> Result<bool, PostgresError> {
        let deleted = sqlx::query_scalar("SELECT pgtask.delete_schedule($1)")
            .bind(schedule_id.as_uuid())
            .fetch_one(&self.pool)
            .await?;
        Ok(deleted)
    }

    pub async fn materialize_due_schedules(&self, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidScheduleLimit);
        }
        let started_at = std::time::Instant::now();
        let mut transaction = self.pool.begin().await?;
        let now: OffsetDateTime = sqlx::query_scalar("SELECT statement_timestamp()")
            .fetch_one(&mut *transaction)
            .await?;
        let rows: Vec<ScheduleRow> = sqlx::query_as(
            r"
            SELECT id, name, kind, interval_milliseconds, cron_expression, misfire_policy, catch_up_limit,
                queue_name, task_name, handler_version, payload, headers, priority, max_attempts,
                next_run_at, paused_at, created_at, updated_at
            FROM pgtask.claim_due_schedules($1)
            ",
        )
        .bind(i32::from(limit))
        .fetch_all(&mut *transaction)
        .await?;
        let mut total = 0_u64;
        for row in rows {
            let (schedule_id, schedule_name, expected_next_run_at) = (row.id, row.name.clone(), row.next_run_at);
            // Each schedule gets its own savepoint, so one that cannot be materialized does not
            // roll back the others claimed in this transaction.
            let mut savepoint = sqlx::Acquire::begin(&mut *transaction).await?;
            match materialize_claimed_schedule(&mut savepoint, row, now).await {
                Ok(materialized) => {
                    savepoint.commit().await?;
                    total = total
                        .checked_add(materialized)
                        .ok_or_else(|| PostgresError::InvalidTask("materialized task count overflowed".to_owned()))?;
                }
                Err(error) if is_deterministic_schedule_failure(&error) => {
                    savepoint.rollback().await?;
                    let retry_at = now
                        .checked_add(time::Duration::try_from(SCHEDULE_FAILURE_RETRY_DELAY).map_err(invalid_number)?)
                        .ok_or(ScheduleError::DateOutOfRange)?;
                    tracing::warn!(
                        %error,
                        schedule.id = %schedule_id,
                        schedule.name = %schedule_name,
                        %retry_at,
                        "could not materialize schedule; deferring it"
                    );
                    defer_schedule(&mut transaction, schedule_id, expected_next_run_at, retry_at).await?;
                }
                Err(error) => return Err(error),
            }
        }
        transaction.commit().await?;
        pgtask_otel::record_schedule_materialization(started_at.elapsed());
        Ok(total)
    }

    pub async fn next_schedule_delay(&self) -> Result<Option<Duration>, PostgresError> {
        let milliseconds: Option<i64> = sqlx::query_scalar("SELECT pgtask.next_schedule_delay_milliseconds()")
            .fetch_one(&self.pool)
            .await?;
        milliseconds
            .map(|milliseconds| u64::try_from(milliseconds).map(Duration::from_millis))
            .transpose()
            .map_err(invalid_number)
    }

    pub async fn next_task_delay(
        &self,
        queue_name: &QueueName,
        capabilities: &[(TaskName, HandlerVersion)],
    ) -> Result<Option<Duration>, PostgresError> {
        if capabilities.is_empty() {
            return Err(PostgresError::MissingCapabilities);
        }
        let task_names: Vec<_> = capabilities.iter().map(|(name, _)| name.as_str()).collect();
        let handler_versions: Vec<_> = capabilities
            .iter()
            .map(|(_, version)| i32::try_from(version.get()).map_err(|_| PostgresError::InvalidHandlerVersion))
            .collect::<Result<_, _>>()?;
        let milliseconds: Option<i64> = sqlx::query_scalar("SELECT pgtask.next_task_delay_milliseconds($1, $2, $3)")
            .bind(queue_name.as_str())
            .bind(&task_names)
            .bind(&handler_versions)
            .fetch_one(&self.pool)
            .await?;
        milliseconds
            .map(|milliseconds| u64::try_from(milliseconds).map(Duration::from_millis))
            .transpose()
            .map_err(invalid_number)
    }

    pub async fn delete_expired_terminal(&self, queue_name: &QueueName, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidRetentionLimit);
        }
        let deleted: i64 = sqlx::query_scalar("SELECT pgtask.delete_expired_terminal($1, $2)")
            .bind(queue_name.as_str())
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(deleted).map_err(invalid_number)
    }

    pub async fn delete_expired_idempotency_keys(
        &self,
        queue_name: &QueueName,
        limit: u16,
    ) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidRetentionLimit);
        }
        let deleted: i64 = sqlx::query_scalar("SELECT pgtask.delete_expired_idempotency_keys($1, $2)")
            .bind(queue_name.as_str())
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(deleted).map_err(invalid_number)
    }

    /// Deletes up to `limit` worker rows, with their capabilities, that expired more than `grace` ago.
    pub async fn delete_expired_workers(&self, grace: Duration, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidRetentionLimit);
        }
        let grace_milliseconds = i64::try_from(grace.as_millis()).map_err(invalid_number)?;
        let deleted: i64 = sqlx::query_scalar("SELECT pgtask.delete_expired_workers($1, $2)")
            .bind(grace_milliseconds)
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(deleted).map_err(invalid_number)
    }

    pub async fn enqueue(&self, request: &EnqueueRequest) -> Result<EnqueueResult, PostgresError> {
        let mut connection = self.pool.acquire().await?;
        Self::enqueue_on(&mut connection, request).await
    }

    pub async fn spawn_task(&self, request: SpawnRequest<'_>) -> Result<Option<EnqueueResult>, PostgresError> {
        Self::validate_request(request.task)?;
        let parent_occurrence = i32::try_from(request.occurrence).map_err(invalid_number)?;
        let handler_version =
            i32::try_from(request.task.handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)?;
        let concurrency_limit = request
            .task
            .concurrency_limit
            .map(|limit| i32::try_from(limit.get()).map_err(|_| PostgresError::InvalidConcurrencyLimit))
            .transpose()?;
        let span = info_span!(
            "pgtask.spawn",
            otel.kind = "producer",
            pgtask.task.parent_id = %request.parent_task_id,
            pgtask.task.name = %request.task.task_name,
            pgtask.queue.name = %request.task.queue_name,
            pgtask.step.name = %request.step_name,
            pgtask.step.occurrence = request.occurrence,
        );
        let headers = pgtask_otel::inject_span_context(&request.task.headers, &span);
        let query = if request.task.concurrency_key.is_some() {
            "SELECT task_id, created FROM pgtask.spawn_task($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)"
        } else {
            "SELECT task_id, created FROM pgtask.spawn_task($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"
        };
        let mut statement = sqlx::query_as::<_, EnqueueRow>(query)
            .bind(request.parent_task_id.as_uuid())
            .bind(i32::from(request.parent_attempt))
            .bind(request.parent_lease_token.as_uuid())
            .bind(request.step_name.as_str())
            .bind(parent_occurrence)
            .bind(request.task.task_name.as_str())
            .bind(&request.task.payload)
            .bind(request.task.queue_name.as_str())
            .bind(handler_version)
            .bind(request.task.run_at)
            .bind(request.task.priority)
            .bind(i32::from(request.task.max_attempts))
            .bind(Value::Object(headers));
        if let Some(concurrency_key) = &request.task.concurrency_key {
            statement = statement.bind(concurrency_key.as_str()).bind(concurrency_limit);
        }
        let row = statement.fetch_optional(&self.pool).instrument(span).await?;
        let result = row.map(EnqueueResult::from);
        if let Some(result) = result {
            self.wake_task_changes(request.parent_task_id);
            if result.created {
                pgtask_otel::record_enqueued(request.task.queue_name.as_str(), request.task.task_name.as_str(), 1);
            }
        }
        Ok(result)
    }

    pub async fn enqueue_on(
        connection: &mut PgConnection,
        request: &EnqueueRequest,
    ) -> Result<EnqueueResult, PostgresError> {
        Self::validate_request(request)?;
        let handler_version =
            i32::try_from(request.handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)?;
        let concurrency_limit = request
            .concurrency_limit
            .map(|limit| i32::try_from(limit.get()).map_err(|_| PostgresError::InvalidConcurrencyLimit))
            .transpose()?;
        let span = info_span!(
            "pgtask.enqueue",
            otel.kind = "producer",
            pgtask.task.name = %request.task_name,
            pgtask.queue.name = %request.queue_name,
        );
        let headers = pgtask_otel::inject_span_context(&request.headers, &span);
        let query = if request.concurrency_key.is_some() {
            "SELECT task_id, created FROM pgtask.enqueue($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
        } else {
            "SELECT task_id, created FROM pgtask.enqueue($1, $2, $3, $4, $5, $6, $7, $8, $9)"
        };
        let mut statement = sqlx::query_as::<_, EnqueueRow>(query)
            .bind(request.task_name.as_str())
            .bind(&request.payload)
            .bind(request.queue_name.as_str())
            .bind(handler_version)
            .bind(request.run_at)
            .bind(request.priority)
            .bind(i32::from(request.max_attempts))
            .bind(&request.idempotency_key)
            .bind(Value::Object(headers));
        if let Some(concurrency_key) = &request.concurrency_key {
            statement = statement.bind(concurrency_key.as_str()).bind(concurrency_limit);
        }
        let row = statement.fetch_one(connection).instrument(span).await?;

        let result: EnqueueResult = row.into();
        if result.created {
            pgtask_otel::record_enqueued(request.queue_name.as_str(), request.task_name.as_str(), 1);
        }
        Ok(result)
    }

    pub async fn enqueue_many(&self, requests: &[EnqueueRequest]) -> Result<Vec<EnqueueResult>, PostgresError> {
        let mut connection = self.pool.acquire().await?;
        Self::enqueue_many_on(&mut connection, requests).await
    }

    pub async fn enqueue_many_on(
        connection: &mut PgConnection,
        requests: &[EnqueueRequest],
    ) -> Result<Vec<EnqueueResult>, PostgresError> {
        for request in requests {
            Self::validate_request(request)?;
            i32::try_from(request.handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)?;
        }
        let span = info_span!(
            "pgtask.enqueue_many",
            otel.kind = "producer",
            pgtask.task.count = requests.len()
        );
        let requests_with_context: Vec<_> = requests
            .iter()
            .cloned()
            .map(|mut request| {
                request.headers = pgtask_otel::inject_span_context(&request.headers, &span);
                request
            })
            .collect();
        let query = if requests.iter().any(|request| request.concurrency_key.is_some()) {
            "SELECT request_index, task_id, created FROM pgtask.enqueue_many_keyed($1) ORDER BY request_index"
        } else {
            "SELECT request_index, task_id, created FROM pgtask.enqueue_many($1) ORDER BY request_index"
        };
        let rows: Vec<BatchEnqueueRow> = sqlx::query_as(query)
            .bind(
                serde_json::to_value(&requests_with_context)
                    .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            )
            .fetch_all(connection)
            .instrument(span)
            .await?;
        Self::batch_results(rows, requests)
    }

    fn batch_results(
        rows: Vec<BatchEnqueueRow>,
        requests: &[EnqueueRequest],
    ) -> Result<Vec<EnqueueResult>, PostgresError> {
        if rows.len() != requests.len()
            || rows
                .iter()
                .enumerate()
                .any(|(index, row)| usize::try_from(row.request_index) != Ok(index))
        {
            return Err(PostgresError::InvalidTask(
                "batch enqueue returned an invalid result set".to_owned(),
            ));
        }
        Ok(rows
            .into_iter()
            .zip(requests)
            .map(|(row, request)| {
                if row.created {
                    pgtask_otel::record_enqueued(request.queue_name.as_str(), request.task_name.as_str(), 1);
                }
                EnqueueResult {
                    task_id: TaskId::from_uuid(row.task_id),
                    created: row.created,
                }
            })
            .collect())
    }

    fn validate_request(request: &EnqueueRequest) -> Result<(), PostgresError> {
        if request.max_attempts == 0 {
            return Err(PostgresError::InvalidMaxAttempts);
        }
        if request.concurrency_limit.is_some() && request.concurrency_key.is_none() {
            return Err(PostgresError::ConcurrencyLimitWithoutKey);
        }
        if let Some(limit) = request.concurrency_limit {
            i32::try_from(limit.get()).map_err(|_| PostgresError::InvalidConcurrencyLimit)?;
        }
        Ok(())
    }

    pub async fn claim(
        &self,
        queue_name: &QueueName,
        worker_id: WorkerId,
        capabilities: &[(TaskName, HandlerVersion)],
        limit: u16,
        lease_duration: Duration,
    ) -> Result<Vec<Task>, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidClaimLimit);
        }
        if lease_duration.is_zero() {
            return Err(PostgresError::InvalidLeaseDuration);
        }
        if capabilities.is_empty() {
            return Err(PostgresError::MissingCapabilities);
        }

        let task_names: Vec<&str> = capabilities.iter().map(|(name, _)| name.as_str()).collect();
        let handler_versions: Vec<i32> = capabilities
            .iter()
            .map(|(_, version)| i32::try_from(version.get()).map_err(|_| PostgresError::InvalidHandlerVersion))
            .collect::<Result<_, _>>()?;
        let lease_milliseconds =
            i64::try_from(lease_duration.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)?;

        let span = info_span!(
            "pgtask.claim",
            pgtask.queue.name = %queue_name,
            pgtask.claim.limit = limit,
        );
        let rows: Vec<TaskRow> = sqlx::query_as(
            r"
            SELECT id, queue_name, task_name, handler_version, payload, headers, state, priority,
                run_at, scheduled_for, attempt,
                COALESCE((to_jsonb(claimed)->>'failed_attempts')::integer, attempt) AS failed_attempts,
                max_attempts,
                to_jsonb(claimed)->>'concurrency_key' AS concurrency_key,
                (to_jsonb(claimed)->>'concurrency_limit')::integer AS concurrency_limit,
                lease_token, lease_owner, lease_expires_at, created_at, updated_at,
                completed_at, result, error, parent_task_id, retry_kind, retry_base_delay_milliseconds,
                retry_factor, retry_max_delay_milliseconds
            FROM pgtask.claim($1, $2, $3, $4, $5, $6) AS claimed
            ",
        )
        .bind(queue_name.as_str())
        .bind(worker_id.as_uuid())
        .bind(&task_names)
        .bind(&handler_versions)
        .bind(i32::from(limit))
        .bind(lease_milliseconds)
        .fetch_all(&self.pool)
        .instrument(span)
        .await?;

        let mut claimed = Vec::with_capacity(rows.len());
        for row in rows {
            let task_id = row.id;
            let row_queue = row.queue_name.clone();
            match Task::try_from(row) {
                Ok(task) => {
                    pgtask_otel::record_claimed(task.queue_name.as_str(), task.task_name.as_str());
                    claimed.push(task);
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        pgtask.task.id = %task_id,
                        pgtask.queue.name = %row_queue,
                        "claimed task row could not be decoded"
                    );
                }
            }
        }
        Ok(claimed)
    }

    pub async fn get_task(&self, task_id: TaskId) -> Result<Option<Task>, PostgresError> {
        let row: Option<TaskRow> = sqlx::query_as(
            r"
            SELECT id, queue_name, task_name, handler_version, payload, headers, state, priority,
                run_at, scheduled_for, attempt,
                COALESCE((to_jsonb(task)->>'failed_attempts')::integer, attempt) AS failed_attempts,
                max_attempts,
                to_jsonb(task)->>'concurrency_key' AS concurrency_key,
                (to_jsonb(task)->>'concurrency_limit')::integer AS concurrency_limit,
                lease_token, lease_owner, lease_expires_at, created_at, updated_at,
                completed_at, result, error, parent_task_id, retry_kind, retry_base_delay_milliseconds,
                retry_factor, retry_max_delay_milliseconds
            FROM pgtask.get_task($1) AS task
            ",
        )
        .bind(task_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Task::try_from).transpose()
    }

    pub async fn task_count_by_state(&self, queue_name: &QueueName, state: TaskState) -> Result<u64, PostgresError> {
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pgtask.task_view WHERE queue_name = $1 AND state = $2")
                .bind(queue_name.as_str())
                .bind(state.as_str())
                .fetch_one(&self.pool)
                .await?;
        Ok(u64::try_from(count).expect("PostgreSQL count is nonnegative"))
    }

    pub async fn get_checkpoint(
        &self,
        task_id: TaskId,
        handler_version: HandlerVersion,
        step_name: &StepName,
        occurrence: u32,
    ) -> Result<Option<Checkpoint>, PostgresError> {
        let handler_version = i32::try_from(handler_version.get()).map_err(|_| PostgresError::InvalidHandlerVersion)?;
        let occurrence = i32::try_from(occurrence).map_err(invalid_number)?;
        let row: Option<CheckpointRow> = sqlx::query_as(
            r"
            SELECT task_id, handler_version, step_name, occurrence, value, created_at
            FROM pgtask.get_checkpoint($1, $2, $3, $4)
            ",
        )
        .bind(task_id.as_uuid())
        .bind(handler_version)
        .bind(step_name.as_str())
        .bind(occurrence)
        .fetch_optional(&self.pool)
        .await?;
        row.map(Checkpoint::try_from).transpose()
    }

    /// A task's checkpoints, oldest first.
    pub async fn task_checkpoints(&self, task_id: TaskId) -> Result<Vec<Checkpoint>, PostgresError> {
        let rows: Vec<CheckpointRow> = sqlx::query_as(
            r"
            SELECT task_id, handler_version, step_name, occurrence, value, created_at
            FROM pgtask.task_checkpoints($1)
            ",
        )
        .bind(task_id.as_uuid())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Checkpoint::try_from).collect()
    }

    /// A task's current outcome together with either all checkpoints (`reset == true`) or only
    /// checkpoints recorded after `cursor` (`reset == false`), read in one statement snapshot.
    pub async fn task_snapshot(
        &self,
        task_id: TaskId,
        cursor: Option<CheckpointCursor>,
    ) -> Result<Option<TaskSnapshot>, PostgresError> {
        let (through, seen) = match cursor {
            Some(cursor) => (
                Some(cursor.through),
                Some(i64::try_from(cursor.seen).map_err(invalid_number)?),
            ),
            None => (None, None),
        };
        let rows: Vec<TaskSnapshotRow> = sqlx::query_as(
            r"
            WITH result_row AS MATERIALIZED (
                SELECT state, result, error, completed_at
                FROM pgtask.task_result($1)
            ),
            all_checkpoints AS MATERIALIZED (
                SELECT c.task_id, c.handler_version, c.step_name, c.occurrence, c.value, c.created_at, c.ordinality
                FROM pgtask.task_checkpoints($1) WITH ORDINALITY AS c
                WHERE EXISTS (SELECT 1 FROM result_row)
            ),
            prefix AS MATERIALIZED (
                SELECT
                    $2::timestamptz IS NULL
                    OR count(*) IS DISTINCT FROM $3::bigint AS reset
                FROM all_checkpoints
                WHERE created_at <= $2::timestamptz
            ),
            delta AS (
                SELECT
                    prefix.reset,
                    c.task_id,
                    c.handler_version,
                    c.step_name,
                    c.occurrence,
                    c.value,
                    c.created_at,
                    row_number() OVER (ORDER BY c.ordinality) AS row_num
                FROM prefix
                LEFT JOIN all_checkpoints AS c
                    ON prefix.reset OR c.created_at > $2::timestamptz
            )
            SELECT
                CASE WHEN d.row_num = 1 THEN r.state END AS state,
                CASE WHEN d.row_num = 1 THEN r.result END AS result,
                CASE WHEN d.row_num = 1 THEN r.error END AS error,
                CASE WHEN d.row_num = 1 THEN r.completed_at END AS completed_at,
                d.reset,
                d.task_id,
                d.handler_version,
                d.step_name,
                d.occurrence,
                d.value,
                d.created_at
            FROM result_row AS r
            CROSS JOIN delta AS d
            ORDER BY d.row_num
            ",
        )
        .bind(task_id.as_uuid())
        .bind(through)
        .bind(seen)
        .fetch_all(&self.pool)
        .await?;

        let mut rows = rows.into_iter();
        let Some(first) = rows.next() else {
            return Ok(None);
        };
        let (result, reset, first_checkpoint) = first.into_parts()?;
        let result =
            result.ok_or_else(|| PostgresError::InvalidTask("missing task result in task_snapshot".to_owned()))?;
        let mut checkpoints = Vec::with_capacity(rows.len() + 1);
        if let Some(checkpoint) = first_checkpoint {
            checkpoints.push(checkpoint);
        }
        for row in rows {
            if let (_, _, Some(checkpoint)) = row.into_parts()? {
                checkpoints.push(checkpoint);
            }
        }
        Ok(Some(TaskSnapshot {
            result,
            checkpoints,
            reset,
        }))
    }

    pub async fn commit_checkpoint(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        step_name: &StepName,
        occurrence: u32,
        value: &Value,
    ) -> Result<Option<Checkpoint>, PostgresError> {
        let occurrence = i32::try_from(occurrence).map_err(invalid_number)?;
        let row: Option<CheckpointRow> = sqlx::query_as(
            r"
            SELECT task_id, handler_version, step_name, occurrence, value, created_at
            FROM pgtask.commit_checkpoint($1, $2, $3, $4, $5, $6)
            ",
        )
        .bind(task_id.as_uuid())
        .bind(i32::from(attempt))
        .bind(lease_token.as_uuid())
        .bind(step_name.as_str())
        .bind(occurrence)
        .bind(value)
        .fetch_optional(&self.pool)
        .await?;
        let checkpoint = row.map(Checkpoint::try_from).transpose()?;
        if checkpoint.is_some() {
            self.wake_task_changes(task_id);
        }
        Ok(checkpoint)
    }

    pub async fn sleep_until(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        step_name: &StepName,
        occurrence: u32,
        wake_at: OffsetDateTime,
    ) -> Result<Option<OffsetDateTime>, PostgresError> {
        self.suspend_task(SuspendTaskRequest {
            task_id,
            attempt,
            lease_token,
            step_name,
            occurrence,
            wake_at: Some(wake_at),
            delay_milliseconds: None,
        })
        .await
    }

    pub async fn sleep_for(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        step_name: &StepName,
        occurrence: u32,
        duration: Duration,
    ) -> Result<Option<OffsetDateTime>, PostgresError> {
        let delay_milliseconds =
            i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidSleepDuration)?;
        self.suspend_task(SuspendTaskRequest {
            task_id,
            attempt,
            lease_token,
            step_name,
            occurrence,
            wake_at: None,
            delay_milliseconds: Some(delay_milliseconds),
        })
        .await
    }

    async fn suspend_task(&self, request: SuspendTaskRequest<'_>) -> Result<Option<OffsetDateTime>, PostgresError> {
        let occurrence = i32::try_from(request.occurrence).map_err(invalid_number)?;
        let wake_at: Option<OffsetDateTime> =
            sqlx::query_scalar("SELECT pgtask.suspend_task($1, $2, $3, $4, $5, $6, $7)")
                .bind(request.task_id.as_uuid())
                .bind(i32::from(request.attempt))
                .bind(request.lease_token.as_uuid())
                .bind(request.step_name.as_str())
                .bind(occurrence)
                .bind(request.wake_at)
                .bind(request.delay_milliseconds)
                .fetch_one(&self.pool)
                .await?;
        if wake_at.is_some() {
            self.wake_task_changes(request.task_id);
        }
        Ok(wake_at)
    }

    pub async fn emit_signal(
        &self,
        task_id: TaskId,
        signal_name: &SignalName,
        occurrence: u32,
        value: &Value,
    ) -> Result<Signal, PostgresError> {
        let occurrence = i32::try_from(occurrence).map_err(invalid_number)?;
        let row: SignalRow = sqlx::query_as(
            "SELECT task_id, signal_name, occurrence, value, created_at FROM pgtask.emit_signal($1, $2, $3, $4)",
        )
        .bind(task_id.as_uuid())
        .bind(signal_name.as_str())
        .bind(occurrence)
        .bind(value)
        .fetch_one(&self.pool)
        .await?;
        // The signal may resolve a registered wait with a checkpoint.
        self.wake_task_changes(task_id);
        Signal::try_from(row)
    }

    pub async fn wait_for_signal(&self, request: SignalWaitRequest<'_>) -> Result<Option<SignalWait>, PostgresError> {
        let occurrence = i32::try_from(request.occurrence).map_err(invalid_number)?;
        let signal_occurrence = i32::try_from(request.signal_occurrence).map_err(invalid_number)?;
        let timeout_milliseconds = request
            .timeout
            .map(|duration| i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidSleepDuration))
            .transpose()?;
        let row: Option<SignalWaitRow> =
            sqlx::query_as("SELECT status, checkpoint FROM pgtask.wait_for_signal($1, $2, $3, $4, $5, $6, $7, $8)")
                .bind(request.task_id.as_uuid())
                .bind(i32::from(request.attempt))
                .bind(request.lease_token.as_uuid())
                .bind(request.step_name.as_str())
                .bind(occurrence)
                .bind(request.signal_name.as_str())
                .bind(signal_occurrence)
                .bind(timeout_milliseconds)
                .fetch_optional(&self.pool)
                .await?;
        let wait = row.map(SignalWait::try_from).transpose()?;
        if matches!(wait, Some(SignalWait::Ready(_))) {
            self.wake_task_changes(request.task_id);
        }
        Ok(wait)
    }

    pub async fn wait_for_result(&self, request: ResultWaitRequest<'_>) -> Result<Option<ResultWait>, PostgresError> {
        let occurrence = i32::try_from(request.occurrence).map_err(invalid_number)?;
        let timeout_milliseconds = request
            .timeout
            .map(|duration| {
                if duration.is_zero() {
                    return Err(PostgresError::InvalidResultWaitTimeout);
                }
                i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidResultWaitTimeout)
            })
            .transpose()?;
        let row: Option<ResultWaitRow> =
            sqlx::query_as("SELECT status, checkpoint FROM pgtask.wait_for_result($1, $2, $3, $4, $5, $6, $7)")
                .bind(request.task_id.as_uuid())
                .bind(i32::from(request.attempt))
                .bind(request.lease_token.as_uuid())
                .bind(request.step_name.as_str())
                .bind(occurrence)
                .bind(request.result_task_id.as_uuid())
                .bind(timeout_milliseconds)
                .fetch_optional(&self.pool)
                .await?;
        let wait = row.map(ResultWait::try_from).transpose()?;
        if matches!(wait, Some(ResultWait::Ready(_))) {
            self.wake_task_changes(request.task_id);
        }
        Ok(wait)
    }

    pub async fn task_result(&self, task_id: TaskId) -> Result<Option<TaskResult>, PostgresError> {
        let row: Option<TaskResultRow> =
            sqlx::query_as("SELECT state, result, error, completed_at FROM pgtask.task_result($1)")
                .bind(task_id.as_uuid())
                .fetch_optional(&self.pool)
                .await?;
        row.map(TaskResult::try_from).transpose()
    }

    pub async fn task_results(&self, task_ids: &[TaskId]) -> Result<Vec<Option<TaskResult>>, PostgresError> {
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(task_ids.len());
        for chunk in task_ids.chunks(RESULT_QUERY_BATCH_SIZE) {
            let uuids: Vec<Uuid> = chunk.iter().map(|task_id| task_id.as_uuid()).collect();
            let rows: Vec<OptionalTaskResultRow> = sqlx::query_as(
                r"
                SELECT
                    result.state,
                    result.result,
                    result.error,
                    result.completed_at
                FROM unnest($1::uuid[]) WITH ORDINALITY AS requested(task_id, ordinality)
                LEFT JOIN LATERAL pgtask.task_result(requested.task_id) AS result ON true
                ORDER BY requested.ordinality
                ",
            )
            .bind(&uuids)
            .fetch_all(&self.pool)
            .await?;
            for row in rows {
                results.push(row.into_task_result()?);
            }
        }
        Ok(results)
    }

    async fn task_results_with_channels(
        &self,
        task_ids: &[TaskId],
    ) -> Result<Vec<(String, Option<TaskResult>)>, PostgresError> {
        let mut results = Vec::with_capacity(task_ids.len());
        for chunk in task_ids.chunks(RESULT_QUERY_BATCH_SIZE) {
            let uuids: Vec<Uuid> = chunk.iter().map(|task_id| task_id.as_uuid()).collect();
            let rows: Vec<ChannelTaskResultRow> = sqlx::query_as(
                r"
                SELECT
                    pgtask.result_channel(requested.task_id) AS channel,
                    result.state,
                    result.result,
                    result.error,
                    result.completed_at
                FROM unnest($1::uuid[]) WITH ORDINALITY AS requested(task_id, ordinality)
                LEFT JOIN LATERAL pgtask.task_result(requested.task_id) AS result ON true
                ORDER BY requested.ordinality
                ",
            )
            .bind(&uuids)
            .fetch_all(&self.pool)
            .await?;
            for row in rows {
                let channel = row.channel;
                let result = row.result.into_task_result()?;
                results.push((channel, result));
            }
        }
        Ok(results)
    }

    pub async fn wait_for_task_result(
        &self,
        task_id: TaskId,
        timeout: Option<Duration>,
    ) -> Result<TaskResultWait, PostgresError> {
        let mut results = self.wait_for_task_results(&[task_id], timeout).await?;
        Ok(results.pop().expect("single task wait returns one outcome"))
    }

    pub async fn wait_for_task_results(
        &self,
        task_ids: &[TaskId],
        timeout: Option<Duration>,
    ) -> Result<Vec<TaskResultWait>, PostgresError> {
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }

        let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
        let mut unique_ids = Vec::with_capacity(task_ids.len());
        let mut positions: HashMap<TaskId, Vec<usize>> = HashMap::with_capacity(task_ids.len());
        for (index, &task_id) in task_ids.iter().enumerate() {
            positions
                .entry(task_id)
                .or_insert_with(|| {
                    unique_ids.push(task_id);
                    Vec::new()
                })
                .push(index);
        }

        let mut outcomes = vec![TaskResultWait::TimedOut; task_ids.len()];
        let initial = self.task_results_with_channels(&unique_ids).await?;
        let mut pending = HashSet::new();
        let mut channels = HashMap::new();
        for (task_id, (channel, result)) in unique_ids.into_iter().zip(initial) {
            match result {
                None => record_wait_outcome(&mut outcomes, &positions[&task_id], &TaskResultWait::NotFound),
                Some(result) if result.state.is_terminal() => {
                    record_wait_outcome(&mut outcomes, &positions[&task_id], &TaskResultWait::Ready(result));
                }
                Some(_) => {
                    pending.insert(task_id);
                    insert_payload_filter(&mut channels, channel, task_id.to_string());
                }
            }
        }
        if pending.is_empty() {
            return Ok(outcomes);
        }

        let wait = async {
            let mut listener = self.notifications.subscribe(channels).await?;
            let initial_pending: Vec<TaskId> = pending.iter().copied().collect();
            self.apply_batch_results(&initial_pending, &mut pending, &mut outcomes, &positions)
                .await?;
            while !pending.is_empty() {
                let ids_to_check = match listener.recv_batch(RESULT_QUERY_BATCH_SIZE).await {
                    Ok(notifications) => {
                        let mut ready_ids = Vec::new();
                        for notification in &notifications {
                            collect_pending_notification(notification, &pending, &mut ready_ids);
                        }
                        ready_ids.sort_unstable();
                        ready_ids.dedup();
                        ready_ids
                    }
                    Err(PostgresError::NotificationReconnected) => pending.iter().copied().collect(),
                    Err(error) => return Err(error),
                };
                if !ids_to_check.is_empty() {
                    self.apply_batch_results(&ids_to_check, &mut pending, &mut outcomes, &positions)
                        .await?;
                }
            }
            Ok(())
        };

        match deadline {
            Some(deadline) => {
                if let Ok(result) = tokio::time::timeout_at(deadline, wait).await {
                    result?;
                }
            }
            None => wait.await?,
        }
        Ok(outcomes)
    }

    async fn apply_batch_results(
        &self,
        ids: &[TaskId],
        pending: &mut HashSet<TaskId>,
        outcomes: &mut [TaskResultWait],
        positions: &HashMap<TaskId, Vec<usize>>,
    ) -> Result<(), PostgresError> {
        let results = self.task_results(ids).await?;
        for (&task_id, result) in ids.iter().zip(results) {
            let result = result
                .ok_or_else(|| PostgresError::InvalidTask("task disappeared while waiting for result".to_owned()))?;
            if result.state.is_terminal() {
                pending.remove(&task_id);
                record_wait_outcome(outcomes, &positions[&task_id], &TaskResultWait::Ready(result));
            }
        }
        Ok(())
    }

    pub async fn recover_wait_timeouts(&self, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidWaitLimit);
        }
        let recovered: i64 = sqlx::query_scalar("SELECT pgtask.recover_wait_timeouts($1)")
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(recovered).map_err(invalid_number)
    }

    pub async fn recover_result_wait_timeouts(&self, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidWaitLimit);
        }
        let recovered: i64 = sqlx::query_scalar("SELECT pgtask.recover_result_wait_timeouts($1)")
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        u64::try_from(recovered).map_err(invalid_number)
    }

    pub async fn next_wait_delay(&self) -> Result<Option<Duration>, PostgresError> {
        let milliseconds: Option<i64> = sqlx::query_scalar("SELECT pgtask.next_wait_delay_milliseconds()")
            .fetch_one(&self.pool)
            .await?;
        milliseconds
            .map(|milliseconds| u64::try_from(milliseconds).map(Duration::from_millis))
            .transpose()
            .map_err(invalid_number)
    }

    pub async fn cancel(&self, task_id: TaskId) -> Result<bool, PostgresError> {
        let cancelled: Option<CancelledTaskRow> =
            sqlx::query_as("SELECT queue_name, task_name FROM pgtask.cancel_task($1)")
                .bind(task_id.as_uuid())
                .fetch_optional(&self.pool)
                .await?;
        if let Some(cancelled) = cancelled {
            pgtask_otel::record_cancelled(&cancelled.queue_name, &cancelled.task_name);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn admin_retry_task(&self, task_id: TaskId, actor: &str) -> Result<bool, PostgresError> {
        let retried: bool = sqlx::query_scalar("SELECT pgtask.admin_retry_task($1, $2)")
            .bind(task_id.as_uuid())
            .bind(actor)
            .fetch_one(&self.pool)
            .await?;
        Ok(retried)
    }

    pub async fn renew_lease(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        lease_duration: Duration,
    ) -> Result<bool, PostgresError> {
        let renewed = self
            .renew_leases(
                &[LeaseRenewal {
                    task_id,
                    attempt,
                    lease_token,
                }],
                lease_duration,
            )
            .await?;
        Ok(renewed.contains(&task_id))
    }

    pub async fn renew_leases(
        &self,
        leases: &[LeaseRenewal],
        lease_duration: Duration,
    ) -> Result<Vec<TaskId>, PostgresError> {
        if lease_duration.is_zero() {
            return Err(PostgresError::InvalidLeaseDuration);
        }
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        let lease_milliseconds =
            i64::try_from(lease_duration.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)?;
        let (task_ids, attempts, lease_tokens) = lease_parameters(leases);
        let renewed: Vec<Uuid> = sqlx::query_scalar("SELECT * FROM pgtask.renew_leases($1, $2, $3, $4)")
            .bind(&task_ids)
            .bind(&attempts)
            .bind(&lease_tokens)
            .bind(lease_milliseconds)
            .fetch_all(&self.pool)
            .await?;
        Ok(renewed.into_iter().map(TaskId::from_uuid).collect())
    }

    /// Renew independent leases without waiting for locked task rows. On databases predating
    /// migration 0021, fall back to the blocking protocol for the lifetime of this store.
    pub async fn renew_leases_nonblocking(
        &self,
        leases: &[LeaseRenewal],
        lease_duration: Duration,
    ) -> Result<LeaseRenewals, PostgresError> {
        if lease_duration.is_zero() {
            return Err(PostgresError::InvalidLeaseDuration);
        }
        if leases.is_empty() {
            return Ok(LeaseRenewals::default());
        }
        let supported = self
            .nonblocking_renewal
            .get_or_try_init(|| {
                sqlx::query_scalar::<_, bool>(
                    "SELECT to_regprocedure('pgtask.renew_leases_nonblocking(uuid[],integer[],uuid[],bigint)') IS NOT NULL",
                )
                .fetch_one(&self.pool)
            })
            .await?;
        if !supported {
            return Ok(LeaseRenewals {
                renewed: self.renew_leases(leases, lease_duration).await?.into_iter().collect(),
                busy: HashSet::new(),
            });
        }

        let lease_milliseconds =
            i64::try_from(lease_duration.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)?;
        let (task_ids, attempts, lease_tokens) = lease_parameters(leases);
        let rows: Vec<(Uuid, bool)> =
            sqlx::query_as("SELECT task_id, renewed FROM pgtask.renew_leases_nonblocking($1, $2, $3, $4)")
                .bind(&task_ids)
                .bind(&attempts)
                .bind(&lease_tokens)
                .bind(lease_milliseconds)
                .fetch_all(&self.pool)
                .await?;
        let mut result = LeaseRenewals::default();
        for (id, renewed) in rows {
            if renewed {
                result.renewed.insert(TaskId::from_uuid(id));
            } else {
                result.busy.insert(TaskId::from_uuid(id));
            }
        }
        Ok(result)
    }

    /// Hands leased tasks back without charging an attempt, for a worker that stops before their
    /// handlers finish. Each task becomes pending and claimable at once, and its attempt is
    /// recorded as `released`. Returns the tasks this lease still owned.
    pub async fn release_leases(&self, leases: &[LeaseRenewal]) -> Result<Vec<TaskId>, PostgresError> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        let (task_ids, attempts, lease_tokens) = lease_parameters(leases);
        let released: Vec<Uuid> = sqlx::query_scalar("SELECT * FROM pgtask.release_tasks($1, $2, $3)")
            .bind(&task_ids)
            .bind(&attempts)
            .bind(&lease_tokens)
            .fetch_all(&self.pool)
            .await?;
        Ok(released.into_iter().map(TaskId::from_uuid).collect())
    }

    pub async fn complete(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        result: Option<&Value>,
    ) -> Result<bool, PostgresError> {
        let completed = sqlx::query_scalar("SELECT pgtask.complete_task($1, $2, $3, $4)")
            .bind(task_id.as_uuid())
            .bind(i32::from(attempt))
            .bind(lease_token.as_uuid())
            .bind(result)
            .fetch_one(&self.pool)
            .await?;
        Ok(completed)
    }

    pub async fn fail(
        &self,
        task_id: TaskId,
        attempt: u16,
        lease_token: LeaseToken,
        error: &Value,
        retry_after: Option<Duration>,
    ) -> Result<Option<TaskState>, PostgresError> {
        let retry_milliseconds = retry_after
            .map(|duration| i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration))
            .transpose()?;
        let state: Option<String> = sqlx::query_scalar("SELECT pgtask.fail_task($1, $2, $3, $4, $5)")
            .bind(task_id.as_uuid())
            .bind(i32::from(attempt))
            .bind(lease_token.as_uuid())
            .bind(error)
            .bind(retry_milliseconds)
            .fetch_one(&self.pool)
            .await?;
        state.map(|value| parse_state(&value)).transpose()
    }

    pub async fn complete_many(&self, completions: &[TaskCompletion]) -> Result<Vec<bool>, PostgresError> {
        if completions.is_empty() {
            return Ok(Vec::new());
        }
        if completions
            .iter()
            .map(|completion| completion.task_id)
            .collect::<HashSet<_>>()
            .len()
            != completions.len()
        {
            return Err(PostgresError::InvalidTask(
                "batch completions must contain unique task ids".to_owned(),
            ));
        }
        let payload = Value::Array(
            completions
                .iter()
                .map(|completion| {
                    json!({
                        "task_id": completion.task_id,
                        "attempt": completion.attempt,
                        "lease_token": completion.lease_token,
                        "has_result": completion.result.is_some(),
                        "result": completion.result,
                    })
                })
                .collect(),
        );
        let completed = sqlx::query_scalar("SELECT completed FROM pgtask.complete_tasks($1) ORDER BY request_index")
            .bind(payload)
            .fetch_all(&self.pool)
            .await?;
        Ok(completed)
    }

    pub async fn fail_many(&self, failures: &[TaskFailure]) -> Result<Vec<Option<TaskState>>, PostgresError> {
        if failures.is_empty() {
            return Ok(Vec::new());
        }
        if failures
            .iter()
            .map(|failure| failure.task_id)
            .collect::<HashSet<_>>()
            .len()
            != failures.len()
        {
            return Err(PostgresError::InvalidTask(
                "batch failures must contain unique task ids".to_owned(),
            ));
        }
        let payload = Value::Array(
            failures
                .iter()
                .map(|failure| {
                    let retry_milliseconds = failure
                        .retry_after
                        .map(|duration| {
                            i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidLeaseDuration)
                        })
                        .transpose()?;
                    Ok(json!({
                        "task_id": failure.task_id,
                        "attempt": failure.attempt,
                        "lease_token": failure.lease_token,
                        "error": failure.error,
                        "retry_milliseconds": retry_milliseconds,
                    }))
                })
                .collect::<Result<_, PostgresError>>()?,
        );
        let states: Vec<Option<String>> =
            sqlx::query_scalar("SELECT state FROM pgtask.fail_tasks($1) ORDER BY request_index")
                .bind(payload)
                .fetch_all(&self.pool)
                .await?;
        states
            .into_iter()
            .map(|state| state.map(|state| parse_state(&state)).transpose())
            .collect()
    }

    pub async fn recover_expired(&self, queue_name: &QueueName, limit: u16) -> Result<u64, PostgresError> {
        if limit == 0 {
            return Err(PostgresError::InvalidClaimLimit);
        }
        let recovered: i64 = sqlx::query_scalar("SELECT pgtask.recover_expired($1, $2)")
            .bind(queue_name.as_str())
            .bind(i32::from(limit))
            .fetch_one(&self.pool)
            .await?;
        let recovered = u64::try_from(recovered).map_err(invalid_number)?;
        if recovered > 0 {
            pgtask_otel::record_recovered(queue_name.as_str(), recovered);
        }
        Ok(recovered)
    }
}

/// Materializes one claimed schedule inside the caller's savepoint and returns how many tasks it created.
async fn materialize_claimed_schedule(
    connection: &mut PgConnection,
    row: ScheduleRow,
    now: OffsetDateTime,
) -> Result<u64, PostgresError> {
    let schedule = Schedule::try_from(row)?;
    let materialization =
        schedule
            .config
            .definition
            .materialize(schedule.next_run_at, now, schedule.config.misfire_policy)?;
    let span = info_span!(
        "pgtask.schedule.materialize",
        pgtask.schedule.name = %schedule.config.name,
        pgtask.schedule.occurrences = materialization.occurrences.len(),
    );
    let materialized: i64 = sqlx::query_scalar("SELECT pgtask.materialize_schedule($1, $2, $3, $4)")
        .bind(schedule.config.id.as_uuid())
        .bind(schedule.next_run_at)
        .bind(&materialization.occurrences)
        .bind(materialization.next_run_at)
        .fetch_one(&mut *connection)
        .instrument(span)
        .await?;
    let materialized = u64::try_from(materialized).map_err(invalid_number)?;
    let kind = match schedule.config.definition {
        ScheduleDefinition::Interval { .. } => "interval",
        ScheduleDefinition::Cron { .. } => "cron",
    };
    let lag = materialization
        .occurrences
        .first()
        .map_or(Duration::ZERO, |occurrence| {
            Duration::try_from(now - *occurrence).unwrap_or_default()
        });
    pgtask_otel::record_schedule_occurrences(
        schedule.config.task.queue_name.as_str(),
        schedule.config.task.task_name.as_str(),
        kind,
        materialized,
        materialization.skipped,
        lag,
    );
    Ok(materialized)
}

/// A failure that repeats every time this worker sees the row: it cannot parse the row, the
/// definition has no next occurrence, or PostgreSQL rejects the materialized values.
fn is_deterministic_schedule_failure(error: &PostgresError) -> bool {
    matches!(error, PostgresError::Schedule(_) | PostgresError::InvalidTask(_)) || error.is_rejected_value()
}

/// Moves a schedule's next run forward without creating tasks, so it stops being due.
///
/// `materialize_schedule` with no occurrences does exactly that, fenced on the `next_run_at` this
/// worker claimed, so no new SQL function is needed.
async fn defer_schedule(
    connection: &mut PgConnection,
    schedule_id: Uuid,
    expected_next_run_at: OffsetDateTime,
    retry_at: OffsetDateTime,
) -> Result<(), PostgresError> {
    sqlx::query_scalar::<_, i64>("SELECT pgtask.materialize_schedule($1, $2, $3, $4)")
        .bind(schedule_id)
        .bind(expected_next_run_at)
        .bind(Vec::<OffsetDateTime>::new())
        .bind(retry_at)
        .fetch_one(&mut *connection)
        .await?;
    Ok(())
}

#[derive(FromRow)]
struct EnqueueRow {
    task_id: Uuid,
    created: bool,
}

#[derive(FromRow)]
struct QueueDemandRow {
    #[sqlx(rename = "ready_tasks")]
    ready: i64,
    #[sqlx(rename = "capable_tasks")]
    capable: i64,
    #[sqlx(rename = "unroutable_tasks")]
    unroutable: i64,
}

#[derive(FromRow)]
struct QueueDemandSampleRow {
    sampled: bool,
    live_workers: i64,
    routable_tasks: i64,
    unroutable_tasks: i64,
}

#[derive(FromRow)]
struct BatchEnqueueRow {
    request_index: i64,
    task_id: Uuid,
    created: bool,
}

#[derive(FromRow)]
struct QueueRow {
    name: String,
    terminal_retention_seconds: i64,
    idempotency_retention_seconds: i64,
    max_outstanding_tasks: Option<i64>,
    starvation_timeout_seconds: i64,
    paused_at: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

#[derive(FromRow)]
struct ConcurrencyLimitRow {
    queue_name: String,
    concurrency_key: String,
    max_concurrent: i32,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

#[derive(FromRow)]
struct ScheduleRow {
    id: Uuid,
    name: String,
    kind: String,
    interval_milliseconds: Option<i64>,
    cron_expression: Option<String>,
    misfire_policy: String,
    catch_up_limit: Option<i32>,
    queue_name: String,
    task_name: String,
    handler_version: i32,
    payload: Value,
    headers: Value,
    priority: i16,
    max_attempts: i32,
    next_run_at: OffsetDateTime,
    paused_at: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

#[derive(FromRow)]
struct WorkerRow {
    id: Uuid,
    queue_name: String,
    version: String,
    draining: bool,
    started_at: OffsetDateTime,
    heartbeat_at: OffsetDateTime,
    expires_at: OffsetDateTime,
}

#[derive(FromRow)]
struct CapabilityRow {
    task_name: String,
    handler_version: i32,
}

#[derive(FromRow)]
struct CheckpointRow {
    task_id: Uuid,
    handler_version: i32,
    step_name: String,
    occurrence: i32,
    value: Value,
    created_at: OffsetDateTime,
}

#[derive(FromRow)]
struct SignalRow {
    task_id: Uuid,
    signal_name: String,
    occurrence: i32,
    value: Value,
    created_at: OffsetDateTime,
}

#[derive(FromRow)]
struct SignalWaitRow {
    status: String,
    checkpoint: Option<Value>,
}

#[derive(FromRow)]
struct ResultWaitRow {
    status: String,
    checkpoint: Option<Value>,
}

#[derive(FromRow)]
struct TaskResultRow {
    state: String,
    result: Option<Value>,
    error: Option<Value>,
    completed_at: Option<OffsetDateTime>,
}

#[derive(FromRow)]
struct OptionalTaskResultRow {
    state: Option<String>,
    result: Option<Value>,
    error: Option<Value>,
    completed_at: Option<OffsetDateTime>,
}

impl OptionalTaskResultRow {
    fn into_task_result(self) -> Result<Option<TaskResult>, PostgresError> {
        self.state
            .map(|state| {
                TaskResult::try_from(TaskResultRow {
                    state,
                    result: self.result,
                    error: self.error,
                    completed_at: self.completed_at,
                })
            })
            .transpose()
    }
}

#[derive(FromRow)]
struct ChannelTaskResultRow {
    channel: String,
    #[sqlx(flatten)]
    result: OptionalTaskResultRow,
}

#[derive(FromRow)]
struct TaskSnapshotRow {
    #[sqlx(flatten)]
    result: OptionalTaskResultRow,
    reset: bool,
    task_id: Option<Uuid>,
    handler_version: Option<i32>,
    step_name: Option<String>,
    occurrence: Option<i32>,
    value: Option<Value>,
    created_at: Option<OffsetDateTime>,
}

impl TaskSnapshotRow {
    fn into_parts(self) -> Result<(Option<TaskResult>, bool, Option<Checkpoint>), PostgresError> {
        let result = self.result.into_task_result()?;
        let checkpoint = match (
            self.task_id,
            self.handler_version,
            self.step_name,
            self.occurrence,
            self.value,
            self.created_at,
        ) {
            (
                Some(task_id),
                Some(handler_version),
                Some(step_name),
                Some(occurrence),
                Some(value),
                Some(created_at),
            ) => Some(Checkpoint::try_from(CheckpointRow {
                task_id,
                handler_version,
                step_name,
                occurrence,
                value,
                created_at,
            })?),
            _ => None,
        };
        Ok((result, self.reset, checkpoint))
    }
}

fn record_wait_outcome(outcomes: &mut [TaskResultWait], positions: &[usize], outcome: &TaskResultWait) {
    for &position in positions {
        outcomes[position] = outcome.clone();
    }
}

fn collect_pending_notification(notification: &Notification, pending: &HashSet<TaskId>, ready_ids: &mut Vec<TaskId>) {
    if let Ok(task_id) = notification.payload().parse::<TaskId>()
        && pending.contains(&task_id)
    {
        ready_ids.push(task_id);
    }
}

impl TryFrom<CheckpointRow> for Checkpoint {
    type Error = PostgresError;

    fn try_from(row: CheckpointRow) -> Result<Self, Self::Error> {
        Ok(Self {
            task_id: TaskId::from_uuid(row.task_id),
            handler_version: HandlerVersion::new(
                NonZeroU32::new(u32::try_from(row.handler_version).map_err(invalid_number)?)
                    .ok_or_else(|| PostgresError::InvalidTask("handler version is zero".to_owned()))?,
            ),
            step_name: StepName::new(row.step_name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            occurrence: u32::try_from(row.occurrence).map_err(invalid_number)?,
            value: row.value,
            created_at: row.created_at,
        })
    }
}

impl TryFrom<SignalRow> for Signal {
    type Error = PostgresError;

    fn try_from(row: SignalRow) -> Result<Self, Self::Error> {
        Ok(Self {
            task_id: TaskId::from_uuid(row.task_id),
            name: SignalName::new(row.signal_name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            occurrence: u32::try_from(row.occurrence).map_err(invalid_number)?,
            value: row.value,
            created_at: row.created_at,
        })
    }
}

impl TryFrom<SignalWaitRow> for SignalWait {
    type Error = PostgresError;

    fn try_from(row: SignalWaitRow) -> Result<Self, Self::Error> {
        match (row.status.as_str(), row.checkpoint) {
            ("ready", Some(checkpoint)) => Ok(Self::Ready(checkpoint)),
            ("waiting", None) => Ok(Self::Waiting),
            _ => Err(PostgresError::InvalidTask("invalid signal wait result".to_owned())),
        }
    }
}

impl TryFrom<ResultWaitRow> for ResultWait {
    type Error = PostgresError;

    fn try_from(row: ResultWaitRow) -> Result<Self, Self::Error> {
        match (row.status.as_str(), row.checkpoint) {
            ("ready", Some(checkpoint)) => Ok(Self::Ready(checkpoint)),
            ("waiting", None) => Ok(Self::Waiting),
            _ => Err(PostgresError::InvalidTask("invalid result wait response".to_owned())),
        }
    }
}

impl TryFrom<TaskResultRow> for TaskResult {
    type Error = PostgresError;

    fn try_from(row: TaskResultRow) -> Result<Self, Self::Error> {
        Ok(Self {
            state: parse_state(&row.state)?,
            result: row.result,
            error: row.error,
            completed_at: row.completed_at,
        })
    }
}

impl WorkerRow {
    fn try_into_record(self, capabilities: Vec<CapabilityRow>) -> Result<WorkerRecord, PostgresError> {
        let capabilities = capabilities
            .into_iter()
            .map(|capability| -> Result<_, PostgresError> {
                Ok((
                    TaskName::new(capability.task_name)
                        .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
                    HandlerVersion::new(
                        NonZeroU32::new(u32::try_from(capability.handler_version).map_err(invalid_number)?)
                            .ok_or_else(|| PostgresError::InvalidTask("handler version is zero".to_owned()))?,
                    ),
                ))
            })
            .collect::<Result<_, _>>()?;
        Ok(WorkerRecord {
            id: WorkerId::from_uuid(self.id),
            queue_name: QueueName::new(self.queue_name)
                .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            version: self.version,
            draining: self.draining,
            started_at: self.started_at,
            heartbeat_at: self.heartbeat_at,
            expires_at: self.expires_at,
            capabilities,
        })
    }
}

impl TryFrom<ConcurrencyLimitRow> for ConcurrencyLimit {
    type Error = PostgresError;

    fn try_from(row: ConcurrencyLimitRow) -> Result<Self, Self::Error> {
        Ok(Self {
            queue_name: QueueName::new(row.queue_name)
                .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            concurrency_key: ConcurrencyKey::new(row.concurrency_key)
                .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            max_concurrent: NonZeroU32::new(u32::try_from(row.max_concurrent).map_err(invalid_number)?)
                .ok_or_else(|| PostgresError::InvalidTask("max_concurrent is zero".to_owned()))?,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

impl TryFrom<QueueRow> for Queue {
    type Error = PostgresError;

    fn try_from(row: QueueRow) -> Result<Self, Self::Error> {
        Ok(Self {
            name: QueueName::new(row.name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            terminal_retention: Duration::from_secs(
                u64::try_from(row.terminal_retention_seconds).map_err(invalid_number)?,
            ),
            idempotency_retention: Duration::from_secs(
                u64::try_from(row.idempotency_retention_seconds).map_err(invalid_number)?,
            ),
            max_outstanding_tasks: row
                .max_outstanding_tasks
                .map(|maximum| {
                    u64::try_from(maximum)
                        .map_err(invalid_number)
                        .and_then(|maximum| std::num::NonZeroU64::new(maximum).ok_or_else(|| invalid_number(maximum)))
                })
                .transpose()?,
            starvation_timeout: Duration::from_secs(
                u64::try_from(row.starvation_timeout_seconds).map_err(invalid_number)?,
            ),
            paused_at: row.paused_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

impl TryFrom<ScheduleRow> for Schedule {
    type Error = PostgresError;

    fn try_from(row: ScheduleRow) -> Result<Self, Self::Error> {
        let definition = match (row.kind.as_str(), row.interval_milliseconds, row.cron_expression) {
            ("interval", Some(milliseconds), None) => ScheduleDefinition::interval(Duration::from_millis(
                u64::try_from(milliseconds).map_err(invalid_number)?,
            ))?,
            ("cron", None, Some(expression)) => ScheduleDefinition::cron(expression)?,
            _ => return Err(PostgresError::InvalidTask("invalid schedule definition".to_owned())),
        };
        let misfire_policy = match (row.misfire_policy.as_str(), row.catch_up_limit) {
            ("skip", None) => MisfirePolicy::Skip,
            ("latest", None) => MisfirePolicy::Latest,
            ("catch_up", Some(limit)) => MisfirePolicy::CatchUp {
                limit: std::num::NonZeroU16::new(u16::try_from(limit).map_err(invalid_number)?)
                    .ok_or_else(|| PostgresError::InvalidTask("catch-up limit is zero".to_owned()))?,
            },
            _ => return Err(PostgresError::InvalidTask("invalid schedule misfire policy".to_owned())),
        };
        let headers = row
            .headers
            .as_object()
            .cloned()
            .ok_or_else(|| PostgresError::InvalidTask("schedule headers are not an object".to_owned()))?;
        let mut task = EnqueueRequest::new(
            TaskName::new(row.task_name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            row.payload,
        );
        task.handler_version = HandlerVersion::new(
            NonZeroU32::new(u32::try_from(row.handler_version).map_err(invalid_number)?)
                .ok_or_else(|| PostgresError::InvalidTask("handler version is zero".to_owned()))?,
        );
        task.queue_name =
            QueueName::new(row.queue_name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?;
        task.priority = row.priority;
        task.max_attempts = u16::try_from(row.max_attempts).map_err(invalid_number)?;
        task.headers = headers;
        Ok(Self {
            config: ScheduleConfig {
                id: ScheduleId::from_uuid(row.id),
                name: ScheduleName::new(row.name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
                definition,
                misfire_policy,
                task,
                start_at: None,
            },
            next_run_at: row.next_run_at,
            paused_at: row.paused_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

impl From<EnqueueRow> for EnqueueResult {
    fn from(row: EnqueueRow) -> Self {
        Self {
            task_id: TaskId::from_uuid(row.task_id),
            created: row.created,
        }
    }
}

#[derive(FromRow)]
struct TaskRow {
    id: Uuid,
    parent_task_id: Option<Uuid>,
    queue_name: String,
    task_name: String,
    handler_version: i32,
    payload: Value,
    headers: Value,
    state: String,
    priority: i16,
    run_at: OffsetDateTime,
    scheduled_for: Option<OffsetDateTime>,
    attempt: i32,
    failed_attempts: i32,
    max_attempts: i32,
    concurrency_key: Option<String>,
    concurrency_limit: Option<i32>,
    retry_kind: Option<String>,
    retry_base_delay_milliseconds: Option<i64>,
    retry_factor: Option<i32>,
    retry_max_delay_milliseconds: Option<i64>,
    lease_token: Option<Uuid>,
    lease_owner: Option<Uuid>,
    lease_expires_at: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
    completed_at: Option<OffsetDateTime>,
    result: Option<Value>,
    error: Option<Value>,
}

#[derive(FromRow)]
struct CancelledTaskRow {
    queue_name: String,
    task_name: String,
}

impl TryFrom<TaskRow> for Task {
    type Error = PostgresError;

    fn try_from(row: TaskRow) -> Result<Self, Self::Error> {
        let headers = row
            .headers
            .as_object()
            .cloned()
            .ok_or_else(|| PostgresError::InvalidTask("headers are not an object".to_owned()))?;
        Ok(Self {
            id: TaskId::from_uuid(row.id),
            parent_task_id: row.parent_task_id.map(TaskId::from_uuid),
            queue_name: QueueName::new(row.queue_name)
                .map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            task_name: TaskName::new(row.task_name).map_err(|error| PostgresError::InvalidTask(error.to_string()))?,
            handler_version: HandlerVersion::new(
                NonZeroU32::new(u32::try_from(row.handler_version).map_err(invalid_number)?)
                    .ok_or_else(|| PostgresError::InvalidTask("handler version is zero".to_owned()))?,
            ),
            payload: row.payload,
            headers,
            state: parse_state(&row.state)?,
            priority: row.priority,
            run_at: row.run_at,
            scheduled_for: row.scheduled_for,
            attempt: u16::try_from(row.attempt).map_err(invalid_number)?,
            failed_attempts: u16::try_from(row.failed_attempts).map_err(invalid_number)?,
            max_attempts: u16::try_from(row.max_attempts).map_err(invalid_number)?,
            concurrency_key: row
                .concurrency_key
                .map(|key| ConcurrencyKey::new(key).map_err(|error| PostgresError::InvalidTask(error.to_string())))
                .transpose()?,
            concurrency_limit: row
                .concurrency_limit
                .map(|limit| {
                    NonZeroU32::new(u32::try_from(limit).map_err(invalid_number)?)
                        .ok_or_else(|| PostgresError::InvalidTask("concurrency_limit is zero".to_owned()))
                })
                .transpose()?,
            retry_policy: parse_retry_policy(
                row.retry_kind.as_deref(),
                row.retry_base_delay_milliseconds,
                row.retry_factor,
                row.retry_max_delay_milliseconds,
            )?,
            lease_token: row.lease_token.map(LeaseToken::from_uuid),
            lease_owner: row.lease_owner.map(WorkerId::from_uuid),
            lease_expires_at: row.lease_expires_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            completed_at: row.completed_at,
            result: row.result,
            error: row.error,
        })
    }
}

fn parse_state(value: &str) -> Result<TaskState, PostgresError> {
    match value {
        "pending" => Ok(TaskState::Pending),
        "running" => Ok(TaskState::Running),
        "waiting" => Ok(TaskState::Waiting),
        "succeeded" => Ok(TaskState::Succeeded),
        "failed" => Ok(TaskState::Failed),
        "cancelled" => Ok(TaskState::Cancelled),
        other => Err(PostgresError::InvalidTask(format!("unknown state {other:?}"))),
    }
}

struct RetryPolicyColumns {
    kind: &'static str,
    base_delay: Option<i64>,
    factor: Option<i32>,
    max_delay: Option<i64>,
}

fn retry_policy_columns(policy: RetryPolicy) -> Result<RetryPolicyColumns, PostgresError> {
    let milliseconds =
        |duration: Duration| i64::try_from(duration.as_millis()).map_err(|_| PostgresError::InvalidRetryPolicy);
    match policy {
        RetryPolicy::Never => Ok(RetryPolicyColumns {
            kind: "never",
            base_delay: None,
            factor: None,
            max_delay: None,
        }),
        RetryPolicy::Fixed { delay } => Ok(RetryPolicyColumns {
            kind: "fixed",
            base_delay: Some(milliseconds(delay)?),
            factor: None,
            max_delay: None,
        }),
        RetryPolicy::Exponential {
            base_delay,
            factor,
            max_delay,
        } => Ok(RetryPolicyColumns {
            kind: "exponential",
            base_delay: Some(milliseconds(base_delay)?),
            factor: Some(i32::try_from(factor).map_err(|_| PostgresError::InvalidRetryPolicy)?),
            max_delay: Some(milliseconds(max_delay)?),
        }),
    }
}

fn parse_retry_policy(
    kind: Option<&str>,
    base_delay_milliseconds: Option<i64>,
    factor: Option<i32>,
    max_delay_milliseconds: Option<i64>,
) -> Result<Option<RetryPolicy>, PostgresError> {
    let duration = |milliseconds: i64| {
        u64::try_from(milliseconds)
            .map(Duration::from_millis)
            .map_err(invalid_number)
    };
    match (kind, base_delay_milliseconds, factor, max_delay_milliseconds) {
        (None, None, None, None) => Ok(None),
        (Some("never"), None, None, None) => Ok(Some(RetryPolicy::Never)),
        (Some("fixed"), Some(delay), None, None) => Ok(Some(RetryPolicy::Fixed {
            delay: duration(delay)?,
        })),
        (Some("exponential"), Some(base_delay), Some(factor), Some(max_delay)) => Ok(Some(RetryPolicy::Exponential {
            base_delay: duration(base_delay)?,
            factor: u32::try_from(factor).map_err(invalid_number)?,
            max_delay: duration(max_delay)?,
        })),
        _ => Err(PostgresError::InvalidTask("invalid retry policy".to_owned())),
    }
}

fn invalid_number(error: impl std::fmt::Display) -> PostgresError {
    PostgresError::InvalidTask(error.to_string())
}
