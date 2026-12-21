use std::{
    borrow::Cow,
    sync::{Arc, Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use opentelemetry::{
    Array, Context as OtelContext, InstrumentationScope, KeyValue, Value, global,
    metrics::{
        Counter, Gauge, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter, MeterProvider,
        SyncInstrument,
    },
    trace::{
        Span, SpanBuilder, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
        Tracer,
    },
};
use pyo3::{
    prelude::*,
    types::{PyDict, PyList},
};
use tracing::level_filters::LevelFilter;
use tracing_subscriber::{Layer, filter::Targets, layer::SubscriberExt, util::SubscriberInitExt};

pub fn install() {
    pgtask::otel::configure_propagation();
    global::set_meter_provider(PythonMeterProvider);
    let filter = Targets::new()
        .with_target("pgtask", LevelFilter::INFO)
        .with_target("pgtask_core", LevelFilter::INFO)
        .with_target("pgtask_otel", LevelFilter::INFO)
        .with_target("pgtask_postgres", LevelFilter::INFO)
        .with_target("pgtask_worker", LevelFilter::INFO);
    let layer = tracing_opentelemetry::layer()
        .with_tracer(PythonTracer)
        .with_location(false)
        .with_threads(false)
        .with_target(false)
        .with_level(false)
        .with_filter(filter);
    let _ = tracing_subscriber::registry().with(layer).try_init();
}

pub fn parent_context_from_python(py: Python<'_>) -> OtelContext {
    let Ok(trace) = py.import("opentelemetry.trace") else {
        return OtelContext::new();
    };
    let Ok(span) = trace.call_method0("get_current_span") else {
        return OtelContext::new();
    };
    let Ok(span_context) = span.call_method0("get_span_context") else {
        return OtelContext::new();
    };
    let Some(context) = span_context_from_python(&span_context) else {
        return OtelContext::new();
    };
    if !context.is_valid() {
        return OtelContext::new();
    }
    OtelContext::new().with_remote_span_context(context)
}

#[derive(Clone, Debug)]
struct PythonTracer;

struct PythonSpan {
    inner: Option<Py<PyAny>>,
    span_context: SpanContext,
    recording: bool,
}

impl Tracer for PythonTracer {
    type Span = PythonSpan;

    fn build_with_context(&self, builder: SpanBuilder, parent_cx: &OtelContext) -> Self::Span {
        Python::try_attach(|py| start_python_span(py, builder, parent_cx))
            .flatten()
            .unwrap_or_else(|| PythonSpan {
                inner: None,
                span_context: SpanContext::empty_context(),
                recording: false,
            })
    }
}

impl Span for PythonSpan {
    fn add_event_with_timestamp<T: Into<Cow<'static, str>>>(
        &mut self,
        name: T,
        timestamp: SystemTime,
        attributes: Vec<KeyValue>,
    ) {
        if !self.recording {
            return;
        }
        let Some(span) = &self.inner else {
            return;
        };
        let name = name.into();
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let kwargs = PyDict::new(py);
            if !attributes.is_empty() {
                kwargs.set_item("attributes", attributes_to_python(py, &attributes)?)?;
            }
            if let Some(nanos) = timestamp_nanos(timestamp) {
                kwargs.set_item("timestamp", nanos)?;
            }
            span.bind(py)
                .call_method("add_event", (name.as_ref(),), Some(&kwargs))?;
            Ok(())
        });
    }

    fn span_context(&self) -> &SpanContext {
        &self.span_context
    }

    fn is_recording(&self) -> bool {
        self.recording
    }

    fn set_attribute(&mut self, attribute: KeyValue) {
        if !self.recording {
            return;
        }
        let Some(span) = &self.inner else {
            return;
        };
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let value = value_to_python(py, &attribute.value)?;
            span.bind(py)
                .call_method1("set_attribute", (attribute.key.as_str(), value))?;
            Ok(())
        });
    }

    fn set_status(&mut self, status: Status) {
        if !self.recording || matches!(status, Status::Unset) {
            return;
        }
        let Some(span) = &self.inner else {
            return;
        };
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let trace = py.import("opentelemetry.trace")?;
            let status_code = trace.getattr("StatusCode")?;
            let status_class = trace.getattr("Status")?;
            let py_status = match &status {
                Status::Ok => status_class.call1((status_code.getattr("OK")?,))?,
                Status::Error { description } => {
                    status_class.call1((status_code.getattr("ERROR")?, description.as_ref()))?
                }
                Status::Unset => return Ok(()),
            };
            span.bind(py).call_method1("set_status", (py_status,))?;
            Ok(())
        });
    }

    fn update_name<T: Into<Cow<'static, str>>>(&mut self, new_name: T) {
        if !self.recording {
            return;
        }
        let Some(span) = &self.inner else {
            return;
        };
        let new_name = new_name.into();
        let _ = Python::try_attach(|py| -> PyResult<()> {
            span.bind(py).call_method1("update_name", (new_name.as_ref(),))?;
            Ok(())
        });
    }

    fn add_link(&mut self, span_context: SpanContext, attributes: Vec<KeyValue>) {
        if !self.recording {
            return;
        }
        let Some(span) = &self.inner else {
            return;
        };
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let py_context = span_context_to_python(py, &span_context)?;
            let kwargs = PyDict::new(py);
            if !attributes.is_empty() {
                kwargs.set_item("attributes", attributes_to_python(py, &attributes)?)?;
            }
            span.bind(py).call_method("add_link", (py_context,), Some(&kwargs))?;
            Ok(())
        });
    }

    fn end_with_timestamp(&mut self, timestamp: SystemTime) {
        self.recording = false;
        let Some(span) = self.inner.take() else {
            return;
        };
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let kwargs = PyDict::new(py);
            if let Some(nanos) = timestamp_nanos(timestamp) {
                kwargs.set_item("end_time", nanos)?;
            }
            span.bind(py).call_method("end", (), Some(&kwargs))?;
            Ok(())
        });
    }
}

impl Drop for PythonSpan {
    fn drop(&mut self) {
        if let Some(span) = self.inner.take() {
            let _ = Python::try_attach(|py| {
                let _ = span.bind(py).call_method0("end");
            });
        }
    }
}

fn start_python_span(py: Python<'_>, builder: SpanBuilder, parent_cx: &OtelContext) -> Option<PythonSpan> {
    let trace = py.import("opentelemetry.trace").ok()?;
    let context_module = py.import("opentelemetry.context").ok()?;
    let tracer = trace.call_method1("get_tracer", ("pgtask",)).ok()?;

    let empty_context = context_module.getattr("Context").ok()?.call0().ok()?;
    let py_parent = if parent_cx.has_active_span() {
        let parent_ref = parent_cx.span();
        let parent_sc = parent_ref.span_context();
        if parent_sc.is_valid() {
            let py_sc = span_context_to_python(py, parent_sc).ok()?;
            let non_recording = trace.getattr("NonRecordingSpan").ok()?.call1((py_sc,)).ok()?;
            let kwargs = PyDict::new(py);
            kwargs.set_item("context", &empty_context).ok()?;
            trace
                .call_method("set_span_in_context", (non_recording,), Some(&kwargs))
                .ok()?
        } else {
            empty_context
        }
    } else {
        empty_context
    };

    let span_kind = trace.getattr("SpanKind").ok()?;
    let py_kind = match builder.span_kind.unwrap_or(SpanKind::Internal) {
        SpanKind::Client => span_kind.getattr("CLIENT").ok()?,
        SpanKind::Server => span_kind.getattr("SERVER").ok()?,
        SpanKind::Producer => span_kind.getattr("PRODUCER").ok()?,
        SpanKind::Consumer => span_kind.getattr("CONSUMER").ok()?,
        SpanKind::Internal => span_kind.getattr("INTERNAL").ok()?,
    };

    let kwargs = PyDict::new(py);
    kwargs.set_item("context", py_parent).ok()?;
    kwargs.set_item("kind", py_kind).ok()?;
    if let Some(attributes) = &builder.attributes
        && !attributes.is_empty()
    {
        kwargs
            .set_item("attributes", attributes_to_python(py, attributes).ok()?)
            .ok()?;
    }
    if let Some(start_time) = builder.start_time.and_then(timestamp_nanos) {
        kwargs.set_item("start_time", start_time).ok()?;
    }

    let py_span = tracer
        .call_method("start_span", (builder.name.as_ref(),), Some(&kwargs))
        .ok()?;
    let recording = py_span
        .call_method0("is_recording")
        .and_then(|value| value.extract::<bool>())
        .unwrap_or(false);
    let span_context = py_span
        .call_method0("get_span_context")
        .ok()
        .and_then(|value| span_context_from_python(&value))
        .unwrap_or_else(SpanContext::empty_context);

    if recording && let Some(events) = builder.events {
        for event in events {
            let event_kwargs = PyDict::new(py);
            if !event.attributes.is_empty()
                && let Ok(py_attrs) = attributes_to_python(py, &event.attributes)
            {
                let _ = event_kwargs.set_item("attributes", py_attrs);
            }
            if let Some(nanos) = timestamp_nanos(event.timestamp) {
                let _ = event_kwargs.set_item("timestamp", nanos);
            }
            let _ = py_span.call_method("add_event", (event.name.as_ref(),), Some(&event_kwargs));
        }
    }

    Some(PythonSpan {
        inner: Some(py_span.unbind()),
        span_context,
        recording,
    })
}

fn span_context_from_python(span_context: &Bound<'_, PyAny>) -> Option<SpanContext> {
    let trace_id: u128 = span_context.getattr("trace_id").ok()?.extract().ok()?;
    let span_id: u64 = span_context.getattr("span_id").ok()?.extract().ok()?;
    if trace_id == 0 || span_id == 0 {
        return None;
    }
    let trace_flags: u8 = span_context.getattr("trace_flags").ok()?.extract().ok()?;
    let is_remote: bool = span_context
        .getattr("is_remote")
        .ok()
        .and_then(|value| value.extract().ok())
        .unwrap_or(false);
    let trace_state = span_context
        .getattr("trace_state")
        .ok()
        .and_then(|state| state.call_method0("items").ok())
        .and_then(|items| items.try_iter().ok())
        .map(|iter| {
            iter.filter_map(|item| item.ok().and_then(|pair| pair.extract::<(String, String)>().ok()))
                .collect::<Vec<_>>()
        })
        .and_then(|pairs| TraceState::from_key_value(pairs).ok())
        .unwrap_or_default();
    Some(SpanContext::new(
        TraceId::from(trace_id),
        SpanId::from(span_id),
        TraceFlags::new(trace_flags),
        is_remote,
        trace_state,
    ))
}

fn span_context_to_python<'py>(py: Python<'py>, context: &SpanContext) -> PyResult<Bound<'py, PyAny>> {
    let trace = py.import("opentelemetry.trace")?;
    let trace_flags = trace.getattr("TraceFlags")?.call1((context.trace_flags().to_u8(),))?;
    let trace_state_header = context.trace_state().header();
    let trace_state = if trace_state_header.is_empty() {
        trace.getattr("TraceState")?.call0()?
    } else {
        trace
            .getattr("TraceState")?
            .call_method1("from_header", (vec![trace_state_header],))?
    };
    let kwargs = PyDict::new(py);
    kwargs.set_item("trace_id", u128::from_be_bytes(context.trace_id().to_bytes()))?;
    kwargs.set_item("span_id", u64::from_be_bytes(context.span_id().to_bytes()))?;
    kwargs.set_item("is_remote", context.is_remote())?;
    kwargs.set_item("trace_flags", trace_flags)?;
    kwargs.set_item("trace_state", trace_state)?;
    trace.getattr("SpanContext")?.call((), Some(&kwargs))
}

fn attributes_to_python<'py>(py: Python<'py>, attributes: &[KeyValue]) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for kv in attributes {
        dict.set_item(kv.key.as_str(), value_to_python(py, &kv.value)?)?;
    }
    Ok(dict)
}

fn value_to_python<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
    match value {
        Value::Bool(v) => Ok(v.into_pyobject(py)?.to_owned().into_any()),
        Value::I64(v) => Ok(v.into_pyobject(py)?.into_any()),
        Value::F64(v) => Ok(v.into_pyobject(py)?.into_any()),
        Value::String(v) => Ok(v.as_str().into_pyobject(py)?.into_any()),
        Value::Array(array) => match array {
            Array::Bool(values) => Ok(PyList::new(py, values)?.into_any()),
            Array::I64(values) => Ok(PyList::new(py, values)?.into_any()),
            Array::F64(values) => Ok(PyList::new(py, values)?.into_any()),
            Array::String(values) => {
                let strings: Vec<&str> = values.iter().map(opentelemetry::StringValue::as_str).collect();
                Ok(PyList::new(py, strings)?.into_any())
            }
            _ => Ok(array.to_string().into_pyobject(py)?.into_any()),
        },
        _ => Ok(value.as_str().into_pyobject(py)?.into_any()),
    }
}

fn timestamp_nanos(timestamp: SystemTime) -> Option<u128> {
    timestamp
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_nanos())
}

#[derive(Debug)]
struct PythonMeterProvider;

impl MeterProvider for PythonMeterProvider {
    fn meter_with_scope(&self, scope: InstrumentationScope) -> Meter {
        Meter::new(Arc::new(PythonInstrumentProvider {
            meter_name: scope.name().to_owned(),
        }))
    }
}

#[derive(Debug)]
struct PythonInstrumentProvider {
    meter_name: String,
}

impl InstrumentProvider for PythonInstrumentProvider {
    fn u64_counter(&self, builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        Counter::new(Arc::new(PythonInstrument::new(
            self.meter_name.clone(),
            builder.name.into_owned(),
            builder.unit.map(Cow::into_owned),
            builder.description.map(Cow::into_owned),
            PythonInstrumentKind::Counter,
        )))
    }

    fn f64_histogram(&self, builder: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
        Histogram::new(Arc::new(PythonInstrument::new(
            self.meter_name.clone(),
            builder.name.into_owned(),
            builder.unit.map(Cow::into_owned),
            builder.description.map(Cow::into_owned),
            PythonInstrumentKind::Histogram,
        )))
    }

    fn u64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
        Gauge::new(Arc::new(PythonInstrument::new(
            self.meter_name.clone(),
            builder.name.into_owned(),
            builder.unit.map(Cow::into_owned),
            builder.description.map(Cow::into_owned),
            PythonInstrumentKind::Gauge,
        )))
    }

    fn f64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<f64>>) -> Gauge<f64> {
        Gauge::new(Arc::new(PythonInstrument::new(
            self.meter_name.clone(),
            builder.name.into_owned(),
            builder.unit.map(Cow::into_owned),
            builder.description.map(Cow::into_owned),
            PythonInstrumentKind::Gauge,
        )))
    }
}

#[derive(Clone, Copy, Debug)]
enum PythonInstrumentKind {
    Counter,
    Histogram,
    Gauge,
}

impl PythonInstrumentKind {
    const fn factory_method(self) -> &'static str {
        match self {
            Self::Counter => "create_counter",
            Self::Histogram => "create_histogram",
            Self::Gauge => "create_gauge",
        }
    }

    const fn record_method(self) -> &'static str {
        match self {
            Self::Counter => "add",
            Self::Histogram => "record",
            Self::Gauge => "set",
        }
    }
}

#[derive(Debug)]
struct PythonInstrument {
    meter_name: String,
    name: String,
    unit: Option<String>,
    description: Option<String>,
    kind: PythonInstrumentKind,
    cached: Mutex<Option<(usize, Py<PyAny>)>>,
}

impl PythonInstrument {
    fn new(
        meter_name: String,
        name: String,
        unit: Option<String>,
        description: Option<String>,
        kind: PythonInstrumentKind,
    ) -> Self {
        Self {
            meter_name,
            name,
            unit,
            description,
            kind,
            cached: Mutex::new(None),
        }
    }

    fn record<'py, T>(&self, value: T, attributes: &[KeyValue])
    where
        T: for<'a> IntoPyObject<'a>,
    {
        let _ = Python::try_attach(|py| -> PyResult<()> {
            let metrics = py.import("opentelemetry.metrics")?;
            let provider = metrics.call_method0("get_meter_provider")?;
            let provider_ptr = provider.as_ptr() as usize;

            let instrument = {
                let mut cached = self.cached.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some((cached_ptr, instrument)) = cached.as_ref()
                    && *cached_ptr == provider_ptr
                {
                    instrument.clone_ref(py)
                } else {
                    let meter = provider.call_method1("get_meter", (&self.meter_name,))?;
                    let kwargs = PyDict::new(py);
                    if let Some(unit) = &self.unit {
                        kwargs.set_item("unit", unit)?;
                    }
                    if let Some(description) = &self.description {
                        kwargs.set_item("description", description)?;
                    }
                    let created = meter.call_method(self.kind.factory_method(), (&self.name,), Some(&kwargs))?;
                    let unbound = created.unbind();
                    let copy = unbound.clone_ref(py);
                    *cached = Some((provider_ptr, unbound));
                    copy
                }
            };

            let py_attributes = attributes_to_python(py, attributes)?;
            instrument
                .bind(py)
                .call_method1(self.kind.record_method(), (value, py_attributes))?;
            Ok(())
        });
    }
}

impl SyncInstrument<u64> for PythonInstrument {
    fn measure(&self, measurement: u64, attributes: &[KeyValue]) {
        self.record(measurement, attributes);
    }
}

impl SyncInstrument<f64> for PythonInstrument {
    fn measure(&self, measurement: f64, attributes: &[KeyValue]) {
        self.record(measurement, attributes);
    }
}
