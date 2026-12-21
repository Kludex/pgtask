#![doc = "Python bindings for pgtask."]

mod telemetry;

use std::{
    collections::HashSet,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, Mutex},
    time::Duration,
};

use opentelemetry::trace::FutureExt as _;

use pgtask::{
    core::{
        ConcurrencyKey, EnqueueRequest, HandlerVersion, MisfirePolicy, QueueName, RetryPolicy, Schedule,
        ScheduleConfig, ScheduleDefinition, ScheduleId, ScheduleName, SignalName, StepName, Task, TaskId, TaskName,
        TaskResult,
    },
    postgres::{CheckpointCursor, PostgresError, Store, StoreConfig, TaskChanges, TaskResultWait},
    worker::{HandlerError, HandlerRegistry, TaskContext, Worker, WorkerConfig},
};
use pyo3::{
    create_exception,
    exceptions::{PyException, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyAny, PyDict, PyModule, PyTuple},
};
use pythonize::{depythonize, pythonize};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339, macros::format_description};
use tokio_util::sync::CancellationToken;

pub use pgtask::core::{STORAGE_PROTOCOL_MAX_VERSION, STORAGE_PROTOCOL_MIN_VERSION, STORAGE_PROTOCOL_VERSION};

create_exception!(_native, TaskSuspended, PyException);
create_exception!(_native, NonRetryableError, PyException);

#[pyclass(name = "Client")]
struct PythonClient {
    config: StoreConfig,
    store: Store,
}

#[pyclass(name = "TaskChanges")]
struct PythonTaskChanges {
    changes: Arc<tokio::sync::Mutex<TaskChanges>>,
}

#[pymethods]
impl PythonTaskChanges {
    fn wait<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let changes = self.changes.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            changes.lock().await.wait().await;
            Ok(())
        })
    }
}

#[derive(Clone)]
struct PythonHandler {
    function: Arc<Py<PyAny>>,
    name: TaskName,
    retry_policy: RetryPolicy,
    version: HandlerVersion,
}

#[pyclass(name = "Worker")]
struct PythonWorker {
    concurrency: NonZeroU16,
    config: StoreConfig,
    declared_schedules: Vec<ScheduleConfig>,
    handlers: Mutex<Vec<PythonHandler>>,
    lease_duration: Duration,
    poll_interval: Duration,
    retention: RetentionOptions,
    shutdown_grace: Duration,
    health_address: Option<SocketAddr>,
    queues: Vec<QueueName>,
    shutdown: CancellationToken,
}

#[derive(Clone, Copy)]
struct RetentionOptions {
    enabled: bool,
    batch_size: NonZeroU16,
    interval: Duration,
}

const fn default_backoff_base_delay() -> f64 {
    1.0
}

const fn default_backoff_factor() -> u32 {
    2
}

const fn default_backoff_max_delay() -> f64 {
    60.0
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PythonExponentialBackoff {
    #[serde(default = "default_backoff_base_delay")]
    base_delay: f64,
    #[serde(default = "default_backoff_factor")]
    factor: u32,
    #[serde(default = "default_backoff_max_delay")]
    max_delay: f64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PythonRetryDelay {
    Fixed(f64),
    Exponential(PythonExponentialBackoff),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PythonScheduleConfig {
    id: Option<String>,
    name: String,
    cron: Option<String>,
    interval_milliseconds: Option<u64>,
    misfire_policy: String,
    catch_up_limit: Option<u16>,
    task: EnqueueRequest,
    start_at: Option<String>,
}

#[derive(Serialize)]
struct PythonSchedule {
    id: String,
    name: String,
    cron: Option<String>,
    interval_milliseconds: Option<u64>,
    misfire_policy: &'static str,
    catch_up_limit: Option<u16>,
    task: EnqueueRequest,
    next_run_at: String,
    paused_at: Option<String>,
    created_at: String,
    updated_at: String,
}

#[derive(Deserialize)]
struct PythonWorkerOptions {
    concurrency: u16,
    poll_interval: f64,
    lease_duration: f64,
    health_address: Option<String>,
    listener_url: Option<String>,
    max_query_connections: u32,
    max_listener_connections: u32,
    acquire_timeout: Option<f64>,
    retention_enabled: bool,
    retention_batch_size: u16,
    retention_interval: f64,
    shutdown_grace: f64,
    #[serde(default)]
    declared_schedules: Vec<PythonScheduleConfig>,
}

struct PythonFutureGuard {
    future: Py<PyAny>,
}

#[pyclass(name = "TaskContext")]
struct PythonTaskContext {
    inner: TaskContext,
    lease_token: pgtask::core::LeaseToken,
}

impl Drop for PythonFutureGuard {
    fn drop(&mut self) {
        Python::attach(|py| {
            let _result = self.future.call_method0(py, "cancel");
        });
    }
}

#[pymethods]
impl PythonClient {
    #[staticmethod]
    #[pyo3(signature = (database_url, *, listener_url=None, max_query_connections=10, max_listener_connections=1, acquire_timeout=None))]
    fn connect(
        py: Python<'_>,
        database_url: String,
        listener_url: Option<String>,
        max_query_connections: u32,
        max_listener_connections: u32,
        acquire_timeout: Option<f64>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let config = store_config(
            database_url,
            listener_url,
            max_query_connections,
            max_listener_connections,
            acquire_timeout,
        )?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let store = Store::connect_with_config(&config).await.map_err(runtime_error)?;
            store
                .ensure_storage_protocol(pgtask::core::STORAGE_PROTOCOL_RANGE)
                .await
                .map_err(runtime_error)?;
            Ok(Self { config, store })
        })
    }

    fn migrate<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.config.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            tokio::task::spawn_blocking(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(runtime_error)?
                    .block_on(async move {
                        let store = Store::connect_with_config(&config).await.map_err(runtime_error)?;
                        store.migrate().await.map_err(runtime_error)
                    })
            })
            .await
            .map_err(runtime_error)??;
            Ok(())
        })
    }

    fn enqueue<'py>(&self, py: Python<'py>, request: &Bound<'_, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let request: EnqueueRequest = depythonize(request).map_err(value_error)?;
        let parent_cx = telemetry::parent_context_from_python(py);
        let store = self.store.clone();
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move {
                let result = store.enqueue(&request).await.map_err(runtime_error)?;
                Ok((result.task_id.to_string(), result.created))
            }
            .with_context(parent_cx),
        )
    }

    fn enqueue_many<'py>(&self, py: Python<'py>, requests: &Bound<'_, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let requests: Vec<EnqueueRequest> = depythonize(requests).map_err(value_error)?;
        let parent_cx = telemetry::parent_context_from_python(py);
        let store = self.store.clone();
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move {
                let results = store.enqueue_many(&requests).await.map_err(runtime_error)?;
                Ok(results
                    .into_iter()
                    .map(|result| (result.task_id.to_string(), result.created))
                    .collect::<Vec<_>>())
            }
            .with_context(parent_cx),
        )
    }

    fn task_result<'py>(&self, py: Python<'py>, task_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id = task_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let result = store.task_result(task_id).await.map_err(runtime_error)?;
            result_to_python(result)
        })
    }

    fn task_results<'py>(&self, py: Python<'py>, task_ids: Vec<String>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_ids = task_ids
            .into_iter()
            .map(|task_id| task_id.parse())
            .collect::<Result<Vec<TaskId>, _>>()
            .map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = store.task_results(&task_ids).await.map_err(runtime_error)?;
            results_to_python(results)
        })
    }

    fn wait_result<'py>(&self, py: Python<'py>, task_id: &str, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id = task_id.parse().map_err(value_error)?;
        let timeout = timeout
            .map(|seconds| Duration::try_from_secs_f64(seconds).map_err(value_error))
            .transpose()?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let result = store
                .wait_for_task_result(task_id, timeout)
                .await
                .map_err(runtime_error)?;
            match result {
                TaskResultWait::Ready(result) => result_to_python(Some(result)),
                TaskResultWait::NotFound | TaskResultWait::TimedOut => result_to_python(None),
            }
        })
    }

    fn wait_results<'py>(
        &self,
        py: Python<'py>,
        task_ids: Vec<String>,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_ids = task_ids
            .into_iter()
            .map(|task_id| task_id.parse())
            .collect::<Result<Vec<TaskId>, _>>()
            .map_err(value_error)?;
        let timeout = timeout
            .map(|seconds| Duration::try_from_secs_f64(seconds).map_err(value_error))
            .transpose()?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = store
                .wait_for_task_results(&task_ids, timeout)
                .await
                .map_err(runtime_error)?;
            results_to_python(
                results
                    .into_iter()
                    .map(|wait| match wait {
                        TaskResultWait::Ready(result) => Some(result),
                        TaskResultWait::NotFound | TaskResultWait::TimedOut => None,
                    })
                    .collect(),
            )
        })
    }

    #[pyo3(signature = (task_id, through = None, seen = 0))]
    fn task_snapshot<'py>(
        &self,
        py: Python<'py>,
        task_id: &str,
        through: Option<&str>,
        seen: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id = task_id.parse().map_err(value_error)?;
        let cursor = through
            .map(|value| OffsetDateTime::parse(value, &Rfc3339).map_err(value_error))
            .transpose()?
            .map(|through| CheckpointCursor { through, seen });
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let Some(snapshot) = store.task_snapshot(task_id, cursor).await.map_err(runtime_error)? else {
                return result_to_python(None);
            };
            let mut value = serde_json::to_value(snapshot.result).map_err(runtime_error)?;
            value["checkpoints"] = serde_json::to_value(snapshot.checkpoints).map_err(runtime_error)?;
            value["reset"] = Value::Bool(snapshot.reset);
            Python::attach(|py| pythonize(py, &value).map(Bound::unbind).map_err(value_error))
        })
    }

    fn task_changes<'py>(&self, py: Python<'py>, task_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id = task_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let changes = store.task_changes(task_id).await.map_err(runtime_error)?;
            Ok(PythonTaskChanges {
                changes: Arc::new(tokio::sync::Mutex::new(changes)),
            })
        })
    }

    fn emit_signal<'py>(
        &self,
        py: Python<'py>,
        task_id: &str,
        name: String,
        occurrence: u32,
        value: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id: TaskId = task_id.parse().map_err(value_error)?;
        let name = SignalName::new(name).map_err(value_error)?;
        let value: Value = depythonize(value).map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let signal = store
                .emit_signal(task_id, &name, occurrence, &value)
                .await
                .map_err(runtime_error)?;
            Python::attach(|py| pythonize(py, &signal.value).map(Bound::unbind).map_err(value_error))
        })
    }

    fn cancel<'py>(&self, py: Python<'py>, task_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let task_id = task_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move { store.cancel(task_id).await.map_err(runtime_error) },
        )
    }

    fn set_concurrency_limit<'py>(
        &self,
        py: Python<'py>,
        queue_name: String,
        concurrency_key: String,
        max_concurrent: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let queue_name = QueueName::new(queue_name).map_err(value_error)?;
        let concurrency_key = ConcurrencyKey::new(concurrency_key).map_err(value_error)?;
        let max_concurrent =
            NonZeroU32::new(max_concurrent).ok_or_else(|| PyValueError::new_err("max_concurrent must be positive"))?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store
                .put_concurrency_limit(&queue_name, &concurrency_key, max_concurrent)
                .await
                .map_err(runtime_error)?;
            Ok(())
        })
    }

    fn delete_concurrency_limit<'py>(
        &self,
        py: Python<'py>,
        queue_name: String,
        concurrency_key: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let queue_name = QueueName::new(queue_name).map_err(value_error)?;
        let concurrency_key = ConcurrencyKey::new(concurrency_key).map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store
                .delete_concurrency_limit(&queue_name, &concurrency_key)
                .await
                .map_err(runtime_error)
        })
    }

    fn put_schedule<'py>(&self, py: Python<'py>, config: &Bound<'_, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let config: PythonScheduleConfig = depythonize(config).map_err(value_error)?;
        let config = parse_schedule_config(config)?;
        let store = self.store.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let schedule = store.put_schedule(&config).await.map_err(schedule_store_error)?;
            schedule_to_python(Some(schedule))
        })
    }

    fn get_schedule<'py>(&self, py: Python<'py>, schedule_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let schedule_id: ScheduleId = schedule_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let schedule = store.get_schedule(schedule_id).await.map_err(runtime_error)?;
            schedule_to_python(schedule)
        })
    }

    fn set_schedule_paused<'py>(
        &self,
        py: Python<'py>,
        schedule_id: &str,
        paused: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let schedule_id: ScheduleId = schedule_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let schedule = store
                .set_schedule_paused(schedule_id, paused)
                .await
                .map_err(runtime_error)?;
            schedule_to_python(schedule)
        })
    }

    fn delete_schedule<'py>(&self, py: Python<'py>, schedule_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let schedule_id: ScheduleId = schedule_id.parse().map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.delete_schedule(schedule_id).await.map_err(runtime_error)
        })
    }
}

#[pymethods]
impl PythonTaskContext {
    // Keep the lease out of the public Python Task and use the same name validation as step.
    fn step_lease(&self, name: String, occurrence: i32) -> PyResult<String> {
        StepName::new(name).map_err(value_error)?;
        if occurrence < 0 {
            return Err(PyValueError::new_err("step occurrence must be non-negative"));
        }
        if self.inner.cancellation_token().is_cancelled() {
            return Err(PyRuntimeError::new_err("task lease is no longer active"));
        }
        Ok(self.lease_token.to_string())
    }

    fn step<'py>(
        &self,
        py: Python<'py>,
        name: String,
        occurrence: u32,
        operation: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !operation.bind(py).is_callable() {
            return Err(PyValueError::new_err("step operation must be callable"));
        }
        let context = self.inner.clone();
        let step_name = StepName::new(name).map_err(value_error)?;
        let parent_cx = telemetry::parent_context_from_python(py);
        let locals = pyo3_async_runtimes::TaskLocals::with_running_loop(py)?.copy_context(py)?;
        pyo3_async_runtimes::tokio::future_into_py_with_locals(
            py,
            locals.clone(),
            async move {
                let raised = StepException::default();
                let value = context
                    .step(&step_name, occurrence, || {
                        run_python_operation(operation, locals, raised.clone())
                    })
                    .await
                    .map_err(|error| raised.take().unwrap_or_else(|| handler_error(&error)))?;
                Python::attach(|py| pythonize(py, &value).map(Bound::unbind).map_err(value_error))
            }
            .with_context(parent_cx),
        )
    }

    fn sleep_for<'py>(
        &self,
        py: Python<'py>,
        name: String,
        occurrence: u32,
        seconds: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = self.inner.clone();
        let step_name = StepName::new(name).map_err(value_error)?;
        let duration = Duration::try_from_secs_f64(seconds).map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            context
                .sleep_for(&step_name, occurrence, duration)
                .await
                .map_err(|error| handler_error(&error))
        })
    }

    fn sleep_until<'py>(
        &self,
        py: Python<'py>,
        name: String,
        occurrence: u32,
        wake_at: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = self.inner.clone();
        let step_name = StepName::new(name).map_err(value_error)?;
        let wake_at = OffsetDateTime::parse(wake_at, &Rfc3339).map_err(value_error)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            context
                .sleep_until(&step_name, occurrence, wake_at)
                .await
                .map_err(|error| handler_error(&error))
        })
    }

    #[pyo3(signature = (step_name, occurrence, signal_name, signal_occurrence=0, timeout=None))]
    fn wait_for_signal<'py>(
        &self,
        py: Python<'py>,
        step_name: String,
        occurrence: u32,
        signal_name: String,
        signal_occurrence: u32,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = self.inner.clone();
        let step_name = StepName::new(step_name).map_err(value_error)?;
        let signal_name = SignalName::new(signal_name).map_err(value_error)?;
        let timeout = timeout
            .map(|seconds| Duration::try_from_secs_f64(seconds).map_err(value_error))
            .transpose()?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let value = context
                .wait_for_signal(&step_name, occurrence, &signal_name, signal_occurrence, timeout)
                .await
                .map_err(|error| handler_error(&error))?;
            Python::attach(|py| pythonize(py, &value).map(Bound::unbind).map_err(value_error))
        })
    }

    fn spawn<'py>(
        &self,
        py: Python<'py>,
        step_name: String,
        occurrence: u32,
        request: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = self.inner.clone();
        let step_name = StepName::new(step_name).map_err(value_error)?;
        let request: EnqueueRequest = depythonize(request).map_err(value_error)?;
        let parent_cx = telemetry::parent_context_from_python(py);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move {
                context
                    .spawn(&step_name, occurrence, &request)
                    .await
                    .map(|task_id| task_id.to_string())
                    .map_err(|error| handler_error(&error))
            }
            .with_context(parent_cx),
        )
    }

    #[pyo3(signature = (step_name, occurrence, task_id, timeout=None))]
    fn wait_for_result<'py>(
        &self,
        py: Python<'py>,
        step_name: String,
        occurrence: u32,
        task_id: &str,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = self.inner.clone();
        let step_name = StepName::new(step_name).map_err(value_error)?;
        let task_id = task_id.parse().map_err(value_error)?;
        let timeout = timeout
            .map(|seconds| Duration::try_from_secs_f64(seconds).map_err(value_error))
            .transpose()?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let value = context
                .wait_for_result(&step_name, occurrence, task_id, timeout)
                .await
                .map_err(|error| handler_error(&error))?;
            Python::attach(|py| pythonize(py, &value).map(Bound::unbind).map_err(value_error))
        })
    }
}

#[pymethods]
impl PythonWorker {
    #[new]
    fn new(database_url: String, queue_names: Vec<String>, options: &Bound<'_, PyAny>) -> PyResult<Self> {
        let options: PythonWorkerOptions = depythonize(options).map_err(value_error)?;
        let declared_schedules = options
            .declared_schedules
            .into_iter()
            .map(parse_schedule_config)
            .collect::<PyResult<_>>()?;
        Ok(Self {
            concurrency: NonZeroU16::new(options.concurrency)
                .ok_or_else(|| PyValueError::new_err("concurrency must be positive"))?,
            config: store_config(
                database_url,
                options.listener_url,
                options.max_query_connections,
                options.max_listener_connections,
                options.acquire_timeout,
            )?,
            declared_schedules,
            handlers: Mutex::new(Vec::new()),
            lease_duration: Duration::try_from_secs_f64(options.lease_duration).map_err(value_error)?,
            poll_interval: Duration::try_from_secs_f64(options.poll_interval).map_err(value_error)?,
            retention: RetentionOptions {
                enabled: options.retention_enabled,
                batch_size: NonZeroU16::new(options.retention_batch_size)
                    .ok_or_else(|| PyValueError::new_err("retention_batch_size must be positive"))?,
                interval: Some(Duration::try_from_secs_f64(options.retention_interval).map_err(value_error)?)
                    .filter(|interval| !interval.is_zero())
                    .ok_or_else(|| PyValueError::new_err("retention_interval must be positive"))?,
            },
            shutdown_grace: Duration::try_from_secs_f64(options.shutdown_grace).map_err(value_error)?,
            health_address: options
                .health_address
                .map(|value| value.parse())
                .transpose()
                .map_err(value_error)?,
            queues: queue_names
                .into_iter()
                .map(|name| QueueName::new(&name).map_err(value_error))
                .collect::<PyResult<_>>()?,
            shutdown: CancellationToken::new(),
        })
    }

    #[pyo3(signature = (name, function, handler_version=1, retry_delay=None))]
    fn register(
        &self,
        name: &str,
        function: Py<PyAny>,
        handler_version: u32,
        retry_delay: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let retry_policy = match retry_delay {
            None => RetryPolicy::Never,
            Some(value) => match depythonize::<PythonRetryDelay>(value).map_err(value_error)? {
                PythonRetryDelay::Fixed(delay) => RetryPolicy::Fixed {
                    delay: Duration::try_from_secs_f64(delay).map_err(value_error)?,
                },
                PythonRetryDelay::Exponential(PythonExponentialBackoff {
                    base_delay,
                    factor,
                    max_delay,
                }) => {
                    if factor == 0 {
                        return Err(PyValueError::new_err("factor must be positive"));
                    }
                    let base_delay = Duration::try_from_secs_f64(base_delay).map_err(value_error)?;
                    let max_delay = Duration::try_from_secs_f64(max_delay).map_err(value_error)?;
                    if max_delay < base_delay {
                        return Err(PyValueError::new_err(
                            "max_delay must be greater than or equal to base_delay",
                        ));
                    }
                    RetryPolicy::Exponential {
                        base_delay,
                        factor,
                        max_delay,
                    }
                }
            },
        };
        let handler = PythonHandler {
            function: Arc::new(function),
            name: TaskName::new(name).map_err(value_error)?,
            retry_policy,
            version: HandlerVersion::new(
                NonZeroU32::new(handler_version)
                    .ok_or_else(|| PyValueError::new_err("handler_version must be positive"))?,
            ),
        };
        self.handlers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("handler registry lock is poisoned"))?
            .push(handler);
        Ok(())
    }

    fn run<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let handlers = self
            .handlers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("handler registry lock is poisoned"))?
            .clone();
        if handlers.is_empty() {
            return Err(PyValueError::new_err("at least one handler must be registered"));
        }
        let locals = pyo3_async_runtimes::TaskLocals::with_running_loop(py)?.copy_context(py)?;
        let store_config = self.config.clone();
        let declared_schedules = self.declared_schedules.clone();
        let queues = self.queues.clone();
        let concurrency = self.concurrency;
        let lease_duration = self.lease_duration;
        let poll_interval = self.poll_interval;
        let retention = self.retention;
        let shutdown_grace = self.shutdown_grace;
        let health_address = self.health_address;
        let shutdown = self.shutdown.clone();
        pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals.clone(), async move {
            let store = Store::connect_with_config(&store_config).await.map_err(runtime_error)?;
            let mut registry = HandlerRegistry::new();
            for handler in handlers {
                let function = Arc::clone(&handler.function);
                let handler_locals = locals.clone();
                registry.register_durable(
                    handler.name,
                    handler.version,
                    handler.retry_policy,
                    move |task, context| {
                        run_python_handler(Arc::clone(&function), handler_locals.clone(), task, context)
                    },
                );
            }
            let mut config = WorkerConfig::with_queues(queues);
            config.concurrency = concurrency;
            config.claim_batch_size = concurrency;
            config.lease_duration = lease_duration;
            config.poll_interval = poll_interval;
            config.retention_enabled = retention.enabled;
            config.retention_batch_size = retention.batch_size;
            config.retention_interval = retention.interval;
            config.shutdown_grace = shutdown_grace;
            config.health_address = health_address;
            config.declared_schedules = declared_schedules;
            Worker::new(store, registry, config)
                .map_err(runtime_error)?
                .run(shutdown)
                .await
                .map_err(runtime_error)
        })
    }

    fn shutdown(&self) {
        self.shutdown.cancel();
    }
}

fn store_config(
    database_url: String,
    listener_url: Option<String>,
    max_query_connections: u32,
    max_listener_connections: u32,
    acquire_timeout: Option<f64>,
) -> PyResult<StoreConfig> {
    let mut config = StoreConfig::new(database_url)
        .with_query_connections(
            NonZeroU32::new(max_query_connections)
                .ok_or_else(|| PyValueError::new_err("max_query_connections must be positive"))?,
        )
        .with_listener_connections(
            NonZeroU32::new(max_listener_connections)
                .ok_or_else(|| PyValueError::new_err("max_listener_connections must be positive"))?,
        );
    if let Some(listener_url) = listener_url {
        config = config.with_listener_url(listener_url);
    }
    if let Some(seconds) = acquire_timeout {
        let timeout = Some(Duration::try_from_secs_f64(seconds).map_err(value_error)?)
            .filter(|timeout| !timeout.is_zero())
            .ok_or_else(|| PyValueError::new_err("acquire_timeout must be positive"))?;
        config = config.with_acquire_timeout(timeout);
    }
    Ok(config)
}

async fn run_python_handler(
    function: Arc<Py<PyAny>>,
    locals: pyo3_async_runtimes::TaskLocals,
    mut task: Task,
    context: TaskContext,
) -> Result<Value, HandlerError> {
    task.headers = pgtask::otel::inject_span_context(&task.headers, &tracing::Span::current());
    let (future, _guard) = Python::attach(|py| {
        let handler_locals = locals.clone().with_context(locals.context(py).call_method0("copy")?);
        let lease_token = task
            .lease_token
            .ok_or_else(|| PyRuntimeError::new_err("task has no lease"))?;
        let value = serde_json::to_value(task).map_err(runtime_error)?;
        let argument = pythonize(py, &value).map_err(value_error)?;
        let durable_context = Py::new(
            py,
            PythonTaskContext {
                inner: context,
                lease_token,
            },
        )?;
        let coroutine = handler_locals
            .context(py)
            .call_method1("run", (function.bind(py), argument, durable_context))?;
        let asyncio = py.import("asyncio")?;
        let concurrent = handler_locals.context(py).call_method1(
            "run",
            (
                asyncio.getattr("run_coroutine_threadsafe")?,
                coroutine,
                handler_locals.event_loop(py),
            ),
        );
        let concurrent = concurrent?;
        let keywords = PyDict::new(py);
        keywords.set_item("loop", handler_locals.event_loop(py))?;
        let awaitable = asyncio.call_method("wrap_future", (concurrent.clone(),), Some(&keywords))?;
        let future = pyo3_async_runtimes::into_future_with_locals(&handler_locals, awaitable)?;
        Ok((
            future,
            PythonFutureGuard {
                future: concurrent.unbind(),
            },
        ))
    })
    .map_err(|error: PyErr| HandlerError::retryable(error.to_string()))?;
    let result = future.await.map_err(|error| {
        Python::attach(|py| {
            if error.is_instance_of::<TaskSuspended>(py) {
                HandlerError::suspended()
            } else {
                python_failure(py, &error)
            }
        })
    })?;
    Python::attach(|py| depythonize(result.bind(py)))
        .map_err(|error| HandlerError::terminal(format!("handler returned invalid JSON: {error}")))
}

async fn run_python_operation(
    operation: Py<PyAny>,
    locals: pyo3_async_runtimes::TaskLocals,
    raised: StepException,
) -> Result<Value, HandlerError> {
    let (future, _guard) = Python::attach(|py| {
        let operation_locals = locals.clone().with_context(locals.context(py).call_method0("copy")?);
        let coroutine = operation_locals
            .context(py)
            .call_method1("run", (operation.bind(py),))?;
        let asyncio = py.import("asyncio")?;
        let concurrent = operation_locals.context(py).call_method1(
            "run",
            (
                asyncio.getattr("run_coroutine_threadsafe")?,
                coroutine,
                operation_locals.event_loop(py),
            ),
        );
        let concurrent = concurrent?;
        let keywords = PyDict::new(py);
        keywords.set_item("loop", operation_locals.event_loop(py))?;
        let awaitable = asyncio.call_method("wrap_future", (concurrent.clone(),), Some(&keywords))?;
        let future = pyo3_async_runtimes::into_future_with_locals(&operation_locals, awaitable)?;
        Ok((
            future,
            PythonFutureGuard {
                future: concurrent.unbind(),
            },
        ))
    })
    .map_err(|error: PyErr| HandlerError::retryable(error.to_string()))?;
    let result = future.await.map_err(|error| {
        Python::attach(|py| {
            let failure = python_failure(py, &error);
            raised.keep(py, error);
            failure
        })
    })?;
    Python::attach(|py| step_value(result.bind(py)))
}

fn step_value(result: &Bound<'_, PyAny>) -> Result<Value, HandlerError> {
    depythonize(result).map_err(|error| HandlerError::terminal(format!("step returned invalid JSON: {error}")))
}

// Use the same Value conversion as the Rust store, independent of the application's Psycopg adapters.
#[pyfunction]
fn encode_step_value(result: &Bound<'_, PyAny>) -> PyResult<String> {
    let value = step_value(result).map_err(|error| handler_error(&error))?;
    serde_json::to_string(&value).map_err(value_error)
}

#[pyfunction]
fn decode_step_value<'py>(py: Python<'py>, encoded: &str) -> PyResult<Bound<'py, PyAny>> {
    let value: Value = serde_json::from_str(encoded).map_err(value_error)?;
    pythonize(py, &value).map_err(value_error)
}

fn parse_schedule_config(config: PythonScheduleConfig) -> PyResult<ScheduleConfig> {
    let id = config
        .id
        .map(|value| value.parse::<ScheduleId>().map_err(value_error))
        .transpose()?
        .unwrap_or_default();
    let name = ScheduleName::new(config.name).map_err(value_error)?;
    let definition = match (config.cron, config.interval_milliseconds) {
        (Some(expression), None) => ScheduleDefinition::cron(expression).map_err(value_error)?,
        (None, Some(milliseconds)) => {
            ScheduleDefinition::interval(Duration::from_millis(milliseconds)).map_err(value_error)?
        }
        _ => return Err(PyValueError::new_err("specify exactly one of cron or interval")),
    };
    let misfire_policy = match (config.misfire_policy.as_str(), config.catch_up_limit) {
        ("skip", None) => MisfirePolicy::Skip,
        ("latest", None) => MisfirePolicy::Latest,
        ("catch_up", Some(limit)) => MisfirePolicy::CatchUp {
            limit: NonZeroU16::new(limit).ok_or_else(|| PyValueError::new_err("catch_up_limit must be positive"))?,
        },
        ("catch_up", None) => {
            return Err(PyValueError::new_err(
                "catch_up_limit is required when misfire_policy is 'catch_up'",
            ));
        }
        ("skip" | "latest", Some(_)) => {
            return Err(PyValueError::new_err(
                "catch_up_limit is only valid when misfire_policy is 'catch_up'",
            ));
        }
        (other, _) => return Err(PyValueError::new_err(format!("unknown misfire_policy {other:?}"))),
    };
    let start_at = config
        .start_at
        .map(|value| OffsetDateTime::parse(&value, &Rfc3339).map_err(value_error))
        .transpose()?;
    Ok(ScheduleConfig {
        id,
        name,
        definition,
        misfire_policy,
        task: config.task,
        start_at,
    })
}

fn format_timestamp(value: OffsetDateTime) -> PyResult<String> {
    let value = value.to_offset(UtcOffset::UTC);
    let nanos = value.nanosecond();
    let description = if nanos == 0 {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z")
    } else if nanos.is_multiple_of(1_000_000) {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z")
    } else if nanos.is_multiple_of(1_000) {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:6]Z")
    } else {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:9]Z")
    };
    value.format(description).map_err(runtime_error)
}

fn schedule_to_python(schedule: Option<Schedule>) -> PyResult<Py<PyAny>> {
    let Some(schedule) = schedule else {
        return Python::attach(|py| Ok(py.None()));
    };
    let (cron, interval_milliseconds) = match schedule.config.definition {
        ScheduleDefinition::Cron { expression } => (Some(expression), None),
        ScheduleDefinition::Interval { every } => {
            (None, Some(u64::try_from(every.as_millis()).map_err(runtime_error)?))
        }
    };
    let (misfire_policy, catch_up_limit) = match schedule.config.misfire_policy {
        MisfirePolicy::Skip => ("skip", None),
        MisfirePolicy::Latest => ("latest", None),
        MisfirePolicy::CatchUp { limit } => ("catch_up", Some(limit.get())),
    };
    let value = PythonSchedule {
        id: schedule.config.id.to_string(),
        name: schedule.config.name.as_str().to_owned(),
        cron,
        interval_milliseconds,
        misfire_policy,
        catch_up_limit,
        task: schedule.config.task,
        next_run_at: format_timestamp(schedule.next_run_at)?,
        paused_at: schedule.paused_at.map(format_timestamp).transpose()?,
        created_at: format_timestamp(schedule.created_at)?,
        updated_at: format_timestamp(schedule.updated_at)?,
    };
    Python::attach(|py| {
        let value = serde_json::to_value(value).map_err(runtime_error)?;
        pythonize(py, &value).map(Bound::unbind).map_err(value_error)
    })
}

fn schedule_store_error(error: PostgresError) -> PyErr {
    match error {
        PostgresError::Schedule(_)
        | PostgresError::InvalidMaxAttempts
        | PostgresError::ConcurrencyLimitWithoutKey
        | PostgresError::InvalidConcurrencyLimit
        | PostgresError::InvalidHandlerVersion => value_error(error),
        other => runtime_error(other),
    }
}

fn result_to_python(result: Option<TaskResult>) -> PyResult<Py<PyAny>> {
    Python::attach(|py| match result {
        Some(result) => {
            let value = serde_json::to_value(result).map_err(runtime_error)?;
            pythonize(py, &value).map(Bound::unbind).map_err(value_error)
        }
        None => Ok(py.None()),
    })
}

fn results_to_python(results: Vec<Option<TaskResult>>) -> PyResult<Vec<Py<PyAny>>> {
    Python::attach(|py| {
        results
            .into_iter()
            .map(|result| match result {
                Some(result) => {
                    let value = serde_json::to_value(result).map_err(runtime_error)?;
                    pythonize(py, &value).map(Bound::unbind).map_err(value_error)
                }
                None => Ok(py.None()),
            })
            .collect()
    })
}

fn runtime_error(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

fn value_error(error: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// The exception a step's operation raised, so `step` can raise that same object in the handler.
///
/// A failed step is never checkpointed, so the exception only has to outlive the one `step` call that ran the
/// operation. A failure that did not come from the operation, such as a checkpoint write error, leaves it empty.
#[derive(Clone, Default)]
struct StepException(Arc<Mutex<Option<PyErr>>>);

impl StepException {
    /// Keeps an ordinary exception. `TaskSuspended` and `BaseException`s such as `CancelledError` keep today's
    /// conversion, so raising them inside a step can neither suspend nor cancel the handler.
    fn keep(&self, py: Python<'_>, error: PyErr) {
        if error.is_instance_of::<PyException>(py) && !error.is_instance_of::<TaskSuspended>(py) {
            *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
        }
    }

    fn take(&self) -> Option<PyErr> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }
}

/// Fails terminally when the exception is a `NonRetryableError` or holds one.
fn python_failure(py: Python<'_>, error: &PyErr) -> HandlerError {
    if holds_non_retryable(py, error) {
        HandlerError::terminal(error.to_string())
    } else {
        HandlerError::retryable(error.to_string())
    }
}

/// Searches the exception, its `__cause__` chain and, for an exception group, every exception it holds at any depth
/// for a `NonRetryableError`. `__context__` is not followed: an error raised while handling another is not caused by
/// it.
fn holds_non_retryable(py: Python<'_>, error: &PyErr) -> bool {
    let groups = exception_group_types(py);
    let mut seen = HashSet::new();
    let mut pending = vec![error.clone_ref(py)];
    while let Some(exception) = pending.pop() {
        if !seen.insert(exception.value(py).as_ptr()) {
            continue;
        }
        if exception.is_instance_of::<NonRetryableError>(py) {
            return true;
        }
        pending.extend(exception.cause(py));
        let value = exception.value(py);
        if groups.iter().any(|group| value.is_instance(group).unwrap_or(false)) {
            let members = value
                .getattr("exceptions")
                .and_then(|members| members.cast_into::<PyTuple>().map_err(PyErr::from));
            pending.extend(members.iter().flatten().map(PyErr::from_value));
        }
    }
    false
}

/// `BaseExceptionGroup` (Python 3.11+), and the `exceptiongroup` backport's when it has been imported, which is how
/// Python 3.10 code such as `anyio` raises groups.
fn exception_group_types(py: Python<'_>) -> Vec<Bound<'_, PyAny>> {
    let builtin = py
        .import("builtins")
        .and_then(|builtins| builtins.getattr("BaseExceptionGroup"));
    let backport = py
        .import("sys")
        .and_then(|sys| sys.getattr("modules"))
        .and_then(|modules| modules.call_method1("get", ("exceptiongroup",)))
        .and_then(|module| module.getattr("BaseExceptionGroup"));
    builtin.into_iter().chain(backport).collect()
}

fn handler_error(error: &HandlerError) -> PyErr {
    if error.is_suspended() {
        TaskSuspended::new_err("task suspended")
    } else {
        let message = error
            .error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("task handler failed");
        if error.retryable {
            PyRuntimeError::new_err(message.to_owned())
        } else {
            NonRetryableError::new_err(message.to_owned())
        }
    }
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    telemetry::install();
    module.add_class::<PythonClient>()?;
    module.add_class::<PythonTaskChanges>()?;
    module.add_class::<PythonTaskContext>()?;
    module.add_class::<PythonWorker>()?;
    module.add_function(wrap_pyfunction!(encode_step_value, module)?)?;
    module.add_function(wrap_pyfunction!(decode_step_value, module)?)?;
    module.add("TaskSuspended", module.py().get_type::<TaskSuspended>())?;
    module.add("NonRetryableError", module.py().get_type::<NonRetryableError>())?;
    Ok(())
}
