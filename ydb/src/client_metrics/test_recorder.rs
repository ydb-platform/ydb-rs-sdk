//! Stateful in-memory [`MetricsBackend`] for unit tests.
//!
//! The recorder keeps per-key state: counter totals, gauge values, and
//! histogram observations, so unit tests can assert recorded values and labels
//! without depending on the external `metrics` crate.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::grpc_wrapper::metrics_interceptor::GrpcCode;

use super::backend::{
    Counter, CounterHandle, Gauge, Histogram, HistogramHandle, MetricDescription, MetricLabel,
    MetricsBackend, noop_counter, noop_histogram,
};

/// Per-key metric state shared between the recorder and emitted handles.
#[derive(Default)]
struct MetricState {
    counter: u64,
    gauge: f64,
    gauge_observations: Vec<f64>,
    observations: Vec<f64>,
}

impl MetricState {
    fn change_gauge(&mut self, delta: f64) {
        self.gauge += delta;
        self.gauge_observations.push(self.gauge);
    }

    fn set_gauge(&mut self, value: f64) {
        self.gauge = value;
        self.gauge_observations.push(self.gauge);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TestKey {
    name: String,
    labels: Vec<(String, String)>,
}

impl TestKey {
    fn name(&self) -> &str {
        &self.name
    }
}

/// State for the one-shot endpoint-removal pause.
#[derive(Default)]
struct RemoveGateState {
    reached: bool,
    resumed: bool,
}

/// Coordinates `pause_next_remove` → `wait_until_remove_paused` → `resume_remove`.
/// An early `resume_remove` is safe: a later pause observes it and continues.
pub(crate) struct RemoveGate {
    state: Mutex<RemoveGateState>,
    changed: Condvar,
}

impl RemoveGate {
    pub(crate) fn wait_until_remove_paused(&self, timeout: Duration) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| !state.reached)
            .unwrap();
        state.reached
    }

    pub(crate) fn resume_remove(&self) {
        self.state.lock().unwrap().resumed = true;
        self.changed.notify_all();
    }

    fn pause_remove_until_resumed(&self) {
        let mut state = self.state.lock().unwrap();
        state.reached = true;
        self.changed.notify_all();
        while !state.resumed {
            state = self.changed.wait(state).unwrap();
        }
    }
}

#[derive(Default)]
struct Inner {
    states: Mutex<HashMap<TestKey, Arc<Mutex<MetricState>>>>,
    /// Insertion order of keys, for label assertions on the latest series.
    order: Mutex<Vec<TestKey>>,
    remove_gate: Mutex<Option<Arc<RemoveGate>>>,
    removed_endpoints: Mutex<Vec<Arc<str>>>,
}

impl Inner {
    fn state_for(&self, key: &TestKey) -> Arc<Mutex<MetricState>> {
        let mut states = self.states.lock().unwrap();
        states
            .entry(key.clone())
            .or_insert_with(|| {
                self.order.lock().unwrap().push(key.clone());
                Arc::new(Mutex::new(MetricState::default()))
            })
            .clone()
    }
}

struct CounterHandleImpl(Arc<Mutex<MetricState>>);

impl Counter for CounterHandleImpl {
    fn increment(&self, value: u64) {
        self.0.lock().unwrap().counter += value;
    }
}

struct GaugeHandleImpl(Arc<Mutex<MetricState>>);

impl Gauge for GaugeHandleImpl {
    fn increment(&self, value: f64) {
        self.0.lock().unwrap().change_gauge(value);
    }

    fn decrement(&self, value: f64) {
        self.0.lock().unwrap().change_gauge(-value);
    }

    fn set(&self, value: f64) {
        self.0.lock().unwrap().set_gauge(value);
    }
}

struct HistogramHandleImpl(Arc<Mutex<MetricState>>);

impl Histogram for HistogramHandleImpl {
    fn record(&self, value: f64) {
        self.0.lock().unwrap().observations.push(value);
    }
}

/// No-op handles backing the client-metric getters, which tests never assert on.
#[derive(Clone)]
struct NoopHandles {
    counter: CounterHandle,
    histogram: HistogramHandle,
}

/// In-memory backend capturing counters, gauges, and histograms by key.
#[derive(Clone)]
pub struct TestRecorder {
    inner: Arc<Inner>,
    noop: NoopHandles,
}

struct TestGrpcEndpointMetrics {
    recorder: TestRecorder,
    endpoint: Arc<str>,
}

impl crate::client_metrics::GrpcEndpointMetrics for TestGrpcEndpointMetrics {
    fn grpc_connections_add(&self, state: crate::client_metrics::GrpcConnectionState, delta: f64) {
        self.recorder
            .grpc_connections_add(&self.endpoint, state, delta);
    }

    fn grpc_connection_establish(&self, ok: bool, duration: Duration) {
        self.recorder
            .grpc_connection_establish(&self.endpoint, ok, duration);
    }

    fn grpc_request(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        grpc_code: GrpcCode,
        duration: Duration,
    ) {
        self.recorder
            .grpc_request(&self.endpoint, service, method, grpc_code, duration);
    }

    fn grpc_stream_message(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        direction: crate::client_metrics::StreamDirection,
    ) {
        self.recorder
            .grpc_stream_message(&self.endpoint, service, method, direction);
    }
}

impl Default for TestRecorder {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner::default()),
            noop: NoopHandles {
                counter: noop_counter(),
                histogram: noop_histogram(),
            },
        }
    }
}

impl TestRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pauses the next endpoint removal once; the returned gate resumes it.
    /// Call `wait_until_remove_paused`, always call `resume_remove`, then assert.
    pub(crate) fn pause_next_remove(&self) -> Arc<RemoveGate> {
        let gate = Arc::new(RemoveGate {
            state: Mutex::new(RemoveGateState::default()),
            changed: Condvar::new(),
        });
        *self.inner.remove_gate.lock().unwrap() = Some(Arc::clone(&gate));
        gate
    }

    fn state_for(&self, key: &TestKey) -> Arc<Mutex<MetricState>> {
        self.inner.state_for(key)
    }

    fn increment_counter_key(&self, name: &str, labels: &[(&str, &str)], value: u64) {
        let key = owned_key(name, labels);
        self.state_for(&key).lock().unwrap().counter += value;
    }

    fn record_observation(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        let key = owned_key(name, labels);
        self.state_for(&key)
            .lock()
            .unwrap()
            .observations
            .push(value);
    }

    fn change_gauge_key(&self, name: &str, labels: &[(&str, &str)], delta: f64) {
        let key = owned_key(name, labels);
        self.state_for(&key).lock().unwrap().change_gauge(delta);
    }

    fn last_key(&self, name: &str) -> Option<TestKey> {
        self.inner
            .order
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|key| key.name() == name)
            .cloned()
    }

    /// Total recorded for `name`, summed over all label combinations.
    pub fn counter_value(&self, name: &str) -> u64 {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name)
            .map(|(_, state)| state.lock().unwrap().counter)
            .sum()
    }

    /// Counter total for `name` with a specific label value, e.g. `result=ok`.
    pub fn counter_value_with_label(&self, name: &str, label: &str, value: &str) -> u64 {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name && labels_contain(key, label, value))
            .map(|(_, state)| state.lock().unwrap().counter)
            .sum()
    }

    /// Recorded histogram observation count for `name`, over all label combinations.
    pub fn histogram_count(&self, name: &str) -> usize {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name)
            .map(|(_, state)| state.lock().unwrap().observations.len())
            .sum()
    }

    /// All recorded observations for `name`.
    pub fn histogram_observations(&self, name: &str) -> Vec<f64> {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name)
            .flat_map(|(_, state)| state.lock().unwrap().observations.clone())
            .collect()
    }

    /// Current gauge value for `name`, summed over all label combinations.
    #[allow(dead_code)]
    pub fn gauge_value(&self, name: &str) -> f64 {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name)
            .map(|(_, state)| state.lock().unwrap().gauge)
            .sum()
    }

    /// Gauge values observed after every change, across all label combinations.
    pub fn gauge_observations(&self, name: &str) -> Vec<f64> {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name)
            .flat_map(|(_, state)| state.lock().unwrap().gauge_observations.clone())
            .collect()
    }

    /// Gauge values observed for one label value, e.g. `state=idle`.
    pub fn gauge_observations_with_label(&self, name: &str, label: &str, value: &str) -> Vec<f64> {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name && labels_contain(key, label, value))
            .flat_map(|(_, state)| state.lock().unwrap().gauge_observations.clone())
            .collect()
    }

    /// Gauge value for `name` with a specific label value, e.g. `state=active`.
    pub fn gauge_value_with_label(&self, name: &str, label: &str, value: &str) -> f64 {
        self.inner
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.name() == name && labels_contain(key, label, value))
            .map(|(_, state)| state.lock().unwrap().gauge)
            .sum()
    }

    /// Sum of active gRPC connection gauges across all endpoints.
    pub fn active_grpc_connections(&self) -> f64 {
        self.gauge_value_with_label("ydb.grpc.client.connections", "state", "active")
    }

    /// Label value of the most recently recorded series of `name`.
    pub fn label_of_last(&self, name: &str, label: &str) -> Option<String> {
        let key = self.last_key(name)?;
        key.labels
            .iter()
            .find(|(key, _)| key == label)
            .map(|(_, value)| value.clone())
    }

    /// All keys recorded for `name` (used for cardinality assertions).
    #[allow(dead_code)]
    pub fn keys(&self, name: &str) -> Vec<TestKey> {
        self.inner
            .order
            .lock()
            .unwrap()
            .iter()
            .filter(|key| key.name() == name)
            .cloned()
            .collect()
    }

    pub(crate) fn removed_endpoints(&self) -> Vec<Arc<str>> {
        self.inner.removed_endpoints.lock().unwrap().clone()
    }

    fn grpc_connections_add(
        &self,
        endpoint: &Arc<str>,
        state: crate::client_metrics::GrpcConnectionState,
        delta: f64,
    ) {
        self.change_gauge_key(
            "ydb.grpc.client.connections",
            &[("endpoint", endpoint.as_ref()), ("state", state.as_label())],
            delta,
        );
    }

    fn grpc_connection_establish(&self, endpoint: &Arc<str>, ok: bool, duration: Duration) {
        self.record_observation(
            "ydb.grpc.client.connection.establish.duration",
            &[
                ("endpoint", endpoint.as_ref()),
                ("result", if ok { "ok" } else { "error" }),
            ],
            duration.as_secs_f64(),
        );
    }

    fn grpc_request(
        &self,
        endpoint: &Arc<str>,
        service: &Arc<str>,
        method: &Arc<str>,
        grpc_code: GrpcCode,
        duration: Duration,
    ) {
        self.increment_counter_key(
            "ydb.grpc.client.requests",
            &[
                ("endpoint", endpoint.as_ref()),
                ("service", service.as_ref()),
                ("method", method.as_ref()),
                ("grpc_code", grpc_code.as_label()),
            ],
            1,
        );
        self.record_observation(
            "ydb.grpc.client.request.duration",
            &[
                ("endpoint", endpoint.as_ref()),
                ("service", service.as_ref()),
                ("method", method.as_ref()),
            ],
            duration.as_secs_f64(),
        );
        if grpc_code != GrpcCode::Ok {
            self.increment_counter_key(
                "ydb.grpc.client.errors",
                &[
                    ("endpoint", endpoint.as_ref()),
                    ("grpc_code", grpc_code.as_label()),
                ],
                1,
            );
        }
    }

    fn grpc_stream_message(
        &self,
        endpoint: &Arc<str>,
        service: &Arc<str>,
        method: &Arc<str>,
        direction: crate::client_metrics::StreamDirection,
    ) {
        self.increment_counter_key(
            "ydb.grpc.client.stream.messages",
            &[
                ("endpoint", endpoint.as_ref()),
                ("service", service.as_ref()),
                ("method", method.as_ref()),
                ("direction", direction.as_label()),
            ],
            1,
        );
    }
}

fn backend_key(description: &MetricDescription, labels: &[MetricLabel]) -> TestKey {
    TestKey {
        name: description.name().to_string(),
        labels: labels
            .iter()
            .map(|label| (label.key().to_string(), label.value().to_string()))
            .collect(),
    }
}

fn owned_key(name: &str, labels: &[(&str, &str)]) -> TestKey {
    TestKey {
        name: name.to_string(),
        labels: labels
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect(),
    }
}

fn labels_contain(key: &TestKey, name: &str, value: &str) -> bool {
    key.labels
        .iter()
        .any(|(key, current)| key == name && current == value)
}

impl MetricsBackend for TestRecorder {
    fn register_counter(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Counter> {
        Arc::new(CounterHandleImpl(
            self.state_for(&backend_key(description, labels)),
        ))
    }

    fn register_gauge(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Gauge> {
        Arc::new(GaugeHandleImpl(
            self.state_for(&backend_key(description, labels)),
        ))
    }

    fn register_histogram(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Histogram> {
        Arc::new(HistogramHandleImpl(
            self.state_for(&backend_key(description, labels)),
        ))
    }
}

impl crate::client_metrics::MetricsRecorder for TestRecorder {
    fn grpc_endpoint(
        &self,
        endpoint: &Arc<str>,
    ) -> Arc<dyn crate::client_metrics::GrpcEndpointMetrics> {
        Arc::new(TestGrpcEndpointMetrics {
            recorder: self.clone(),
            endpoint: Arc::clone(endpoint),
        })
    }

    fn grpc_remove_endpoint(&self, endpoint: &Arc<str>) {
        self.inner
            .removed_endpoints
            .lock()
            .unwrap()
            .push(Arc::clone(endpoint));
        let gate = self.inner.remove_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pause_remove_until_resumed();
        }
    }

    fn client_new_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_new_table_client_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_new_query_client_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_new_scheme_client_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_new_topic_client_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_query_row_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_transaction_query_row_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_transaction_exec_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_transaction_commit_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_transaction_rollback_counter(&self) -> &CounterHandle {
        &self.noop.counter
    }

    fn client_retry_duration(&self) -> &HistogramHandle {
        &self.noop.histogram
    }

    fn client_transaction_row_query_time_histogram(&self) -> &HistogramHandle {
        &self.noop.histogram
    }

    fn session_pool_gauges(
        &self,
        previous: crate::client_metrics::SessionPoolGaugeSnapshot,
        current: crate::client_metrics::SessionPoolGaugeSnapshot,
    ) {
        self.change_gauge_key(
            "ydb.query.session.count",
            &[("ydb.query.session.state", "idle")],
            current.idle - previous.idle,
        );
        self.change_gauge_key(
            "ydb.query.session.count",
            &[("ydb.query.session.state", "used")],
            current.active - previous.active,
        );
        self.change_gauge_key(
            "ydb.query.session.creating",
            &[],
            current.creating - previous.creating,
        );
        self.change_gauge_key("ydb.query.session.max", &[], current.limit - previous.limit);
        self.change_gauge_key(
            "ydb.query.session.acquire.pending",
            &[],
            current.pending - previous.pending,
        );
    }

    fn session_pool_acquire(
        &self,
        result: crate::client_metrics::SessionPoolAcquireResult,
        duration: Duration,
    ) {
        self.increment_counter_key(
            "ydb.query.session.acquire.completed",
            &[("result", result.as_label())],
            1,
        );
        self.record_observation(
            "ydb.query.session.acquire.duration",
            &[("result", result.as_label())],
            duration.as_secs_f64(),
        );
    }

    fn session_pool_session_create(&self, duration: Duration) {
        self.record_observation("ydb.query.session.create_time", &[], duration.as_secs_f64());
    }

    fn session_pool_session_created(&self) {
        self.increment_counter_key("ydb.query.session.created", &[], 1);
    }

    fn session_pool_session_closed(&self, reason: crate::client_metrics::SessionPoolCloseReason) {
        let name = session_pool_close_family(reason.as_label());
        self.increment_counter_key(name, &[("reason", reason.as_label())], 1);
    }

    fn session_pool_session_use(&self, duration: Duration) {
        self.record_observation(
            "ydb.query.session.use.duration",
            &[],
            duration.as_secs_f64(),
        );
    }

    fn session_pool_attach_stream_closed(
        &self,
        reason: crate::client_metrics::SessionPoolAttachStreamCloseReason,
    ) {
        self.increment_counter_key(
            "ydb.query.session.attach_stream.closed",
            &[("reason", reason.as_label())],
            1,
        );
    }
}

/// Literal expected closed/retired family split, independent of production
/// `METRIC_NAMES` so production family changes fail tests loudly.
pub(crate) fn session_pool_close_family(reason_label: &str) -> &'static str {
    match reason_label {
        "usage_limit" | "max_age" | "pool_full" => "ydb.query.session.retired",
        _ => "ydb.query.session.closed",
    }
}
