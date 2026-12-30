//! Shared helpers for mock-server metric tests: isolated recorder construction,
//! client wiring, and registry assertions.
//!
//! Every test builds its own `prometheus::Registry` + `PrometheusBackend`
//! and injects it via `ClientBuilder::with_metrics_recorder`, so tests run in
//! parallel and never touch the process-global recorder.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus::{
    GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry, proto::MetricFamily,
};
use ydb::{
    Client, ClientBuilder, Counter, Gauge, Histogram, MetricDescription, MetricLabel,
    MetricsBackend, MetricsDetail, YdbResult,
};

use crate::mock_server::server::MockServer;

pub const DATABASE: &str = "/local";

/// Assertion polling deadline for asynchronous emissions (watchers, background
/// release, stream delivery). One short sleep inside `wait_for` expresses the
/// poll interval only; the deadline bounds the total wait.
pub const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Poll `condition` until it returns `true` or the deadline expires.
pub async fn wait_for(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT_TIMEOUT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition was not met before the deadline");
}

/// Isolated recorder: a private registry plus the backend bound to it.
pub fn test_recorder() -> (Registry, PrometheusBackend) {
    let registry = Registry::new();
    let recorder = PrometheusBackend {
        registry: registry.clone(),
        vectors: Arc::new(Mutex::new(VectorsByKind::default())),
    };
    (registry, recorder)
}

#[derive(Default)]
struct VectorsByKind {
    counters: HashMap<String, (Vec<String>, IntCounterVec)>,
    gauges: HashMap<String, (Vec<String>, GaugeVec)>,
    histograms: HashMap<String, (Vec<String>, HistogramVec)>,
}

#[derive(Clone)]
pub struct PrometheusBackend {
    registry: Registry,
    vectors: Arc<Mutex<VectorsByKind>>,
}

struct CounterHandle(prometheus::IntCounter);

impl Counter for CounterHandle {
    fn increment(&self, value: u64) {
        self.0.inc_by(value);
    }
}

struct GaugeHandle(prometheus::Gauge);

impl Gauge for GaugeHandle {
    fn increment(&self, value: f64) {
        self.0.add(value);
    }

    fn decrement(&self, value: f64) {
        self.0.sub(value);
    }

    fn set(&self, value: f64) {
        self.0.set(value);
    }
}

struct HistogramHandle(prometheus::Histogram);

impl Histogram for HistogramHandle {
    fn record(&self, value: f64) {
        self.0.observe(value);
    }
}

fn prometheus_name(name: &str) -> String {
    name.replace('.', "_")
}

fn initial_label_names(description: &MetricDescription, labels: &[MetricLabel]) -> Vec<String> {
    let mut names: Vec<String> = labels
        .iter()
        .map(|label| prometheus_name(label.key()))
        .collect();
    if description.name() == "ydb.client.retry.duration"
        && !names.iter().any(|name| name == "transaction_name")
    {
        // Prometheus vector families require uniform label keys. Pad only the
        // test-backend representation; the canonical unpadded label set is
        // pinned by unit test `default_recorder_registers_existing_series_with_labels`.
        names.push("transaction_name".to_string());
    }
    names
}

/// Align values with the fixed label names of the family vector. Missing label
/// values default to `""` (e.g. `transaction_name` on the non-transaction retry
/// series), keeping every series in a family uniform.
fn label_values(label_names: &[String], labels: &[MetricLabel]) -> Vec<String> {
    label_names
        .iter()
        .map(|name| {
            labels
                .iter()
                .find(|label| prometheus_name(label.key()) == name.as_str())
                .map(|label| label.value().to_string())
                .unwrap_or_default()
        })
        .collect()
}

fn str_refs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
}

impl MetricsBackend for PrometheusBackend {
    fn register_counter(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Counter> {
        let name = prometheus_name(description.name());
        let (label_names, vec) = {
            let mut vectors = self.vectors.lock().expect("vectors mutex poisoned");
            match vectors.counters.get(&name) {
                Some(existing) => existing.clone(),
                None => {
                    let label_names = initial_label_names(description, labels);
                    let label_refs = str_refs(&label_names);
                    let vec = IntCounterVec::new(
                        Opts::new(&name, description.description()),
                        &label_refs,
                    )
                    .expect("valid counter options");
                    self.registry
                        .register(Box::new(vec.clone()))
                        .expect("register counter vec");
                    vectors
                        .counters
                        .insert(name, (label_names.clone(), vec.clone()));
                    (label_names, vec)
                }
            }
        };
        let values = label_values(&label_names, labels);
        let counter = vec
            .get_metric_with_label_values(&str_refs(&values))
            .expect("counter label values match vec");
        Arc::new(CounterHandle(counter))
    }

    fn register_gauge(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Gauge> {
        let name = prometheus_name(description.name());
        let (label_names, vec) = {
            let mut vectors = self.vectors.lock().expect("vectors mutex poisoned");
            match vectors.gauges.get(&name) {
                Some(existing) => existing.clone(),
                None => {
                    let label_names = initial_label_names(description, labels);
                    let label_refs = str_refs(&label_names);
                    let vec =
                        GaugeVec::new(Opts::new(&name, description.description()), &label_refs)
                            .expect("valid gauge options");
                    self.registry
                        .register(Box::new(vec.clone()))
                        .expect("register gauge vec");
                    vectors
                        .gauges
                        .insert(name, (label_names.clone(), vec.clone()));
                    (label_names, vec)
                }
            }
        };
        let values = label_values(&label_names, labels);
        let gauge = vec
            .get_metric_with_label_values(&str_refs(&values))
            .expect("gauge label values match vec");
        Arc::new(GaugeHandle(gauge))
    }

    fn register_histogram(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Histogram> {
        let name = prometheus_name(description.name());
        let (label_names, vec) = {
            let mut vectors = self.vectors.lock().expect("vectors mutex poisoned");
            match vectors.histograms.get(&name) {
                Some(existing) => existing.clone(),
                None => {
                    let label_names = initial_label_names(description, labels);
                    let label_refs = str_refs(&label_names);
                    let vec = HistogramVec::new(
                        HistogramOpts::new(&name, description.description()),
                        &label_refs,
                    )
                    .expect("valid histogram options");
                    self.registry
                        .register(Box::new(vec.clone()))
                        .expect("register histogram vec");
                    vectors
                        .histograms
                        .insert(name, (label_names.clone(), vec.clone()));
                    (label_names, vec)
                }
            }
        };
        let values = label_values(&label_names, labels);
        let histogram = vec
            .get_metric_with_label_values(&str_refs(&values))
            .expect("histogram label values match vec");
        Arc::new(HistogramHandle(histogram))
    }
}

/// Adapter for `ClientBuilder::with_metrics_recorder`.
pub fn backend(recorder: PrometheusBackend) -> PrometheusBackend {
    recorder
}

/// Client against `server` with `use_discovery=false` and the given recorder.
pub async fn make_client(server: &MockServer, recorder: PrometheusBackend) -> YdbResult<Client> {
    make_client_with_labels(server, recorder, Vec::<(String, String)>::new()).await
}

/// Client with per-endpoint gRPC metric series enabled explicitly.
pub async fn make_client_with_endpoint_metrics(
    server: &MockServer,
    recorder: PrometheusBackend,
) -> YdbResult<Client> {
    ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_metrics_detail(MetricsDetail::Endpoints)
    .with_metrics_recorder(backend(recorder))
    .build()
    .await
}

/// Like [`make_client`], plus custom static metric labels.
pub async fn make_client_with_labels<I, K, V>(
    server: &MockServer,
    recorder: PrometheusBackend,
    labels: I,
) -> YdbResult<Client>
where
    I: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_metrics_labels(labels)
    .with_metrics_recorder(backend(recorder))
    .build()
    .await
}

/// gRPC authority label of the mock server (`server.endpoint()` without the
/// `grpc://` scheme), as emitted by the transport metrics interceptor.
pub fn endpoint_authority(server: &MockServer) -> &str {
    server
        .endpoint()
        .strip_prefix("grpc://")
        .expect("mock server endpoint always carries the grpc:// scheme")
}

fn metric_family<'a>(gathered: &'a [MetricFamily], name: &str) -> Option<&'a MetricFamily> {
    gathered.iter().find(|mf| mf.name() == name)
}

/// HELP text of a registered metric family.
pub fn metric_help(registry: &Registry, name: &str) -> String {
    metric_family(&registry.gather(), name)
        .unwrap_or_else(|| panic!("metric family {name} must be registered"))
        .help()
        .to_string()
}

/// Every series of a family must have the same label keys, ignoring their order.
pub fn assert_uniform_label_keys(registry: &Registry, name: &str) {
    let gathered = registry.gather();
    let family = metric_family(&gathered, name)
        .unwrap_or_else(|| panic!("metric family {name} must be registered"));
    let mut expected: Option<Vec<&str>> = None;
    for metric in &family.metric {
        let mut keys: Vec<&str> = metric.label.iter().map(|label| label.name()).collect();
        keys.sort_unstable();
        if let Some(expected) = &expected {
            assert_eq!(
                &keys, expected,
                "metric family {name} has inconsistent labels"
            );
        } else {
            expected = Some(keys);
        }
    }
}

fn has_label(metric: &prometheus::proto::Metric, key: &str, value: &str) -> bool {
    metric
        .label
        .iter()
        .any(|label| label.name() == key && label.value() == value)
}

/// Sum of a counter across all its series; 0 when the metric is absent.
pub fn counter_value(registry: &Registry, name: &str) -> u64 {
    metric_family(&registry.gather(), name)
        .map(|mf| mf.metric.iter().map(|m| m.counter.value() as u64).sum())
        .unwrap_or(0)
}

/// A label value from the first series of a counter; `None` when absent.
pub fn counter_label_value(registry: &Registry, name: &str, key: &str) -> Option<String> {
    metric_family(&registry.gather(), name)
        .and_then(|mf| mf.metric.first())
        .and_then(|m| {
            m.label
                .iter()
                .find(|l| l.name() == key)
                .map(|l| l.value().to_string())
        })
}

/// A label value from the counter series identified by another label.
pub fn counter_label_value_for_series(
    registry: &Registry,
    name: &str,
    series_key: &str,
    series_value: &str,
    key: &str,
) -> Option<String> {
    metric_family(&registry.gather(), name)
        .and_then(|mf| {
            mf.metric
                .iter()
                .find(|m| has_label(m, series_key, series_value))
        })
        .and_then(|m| {
            m.label
                .iter()
                .find(|l| l.name() == key)
                .map(|l| l.value().to_string())
        })
}

/// Sum of a counter over the series carrying `key=value`.
pub fn counter_value_with_label(registry: &Registry, name: &str, key: &str, value: &str) -> u64 {
    counter_value_with_labels(registry, name, &[(key, value)])
}

/// Sum of a counter over the series carrying all requested labels.
pub fn counter_value_with_labels(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> u64 {
    metric_family(&registry.gather(), name)
        .map(|mf| {
            mf.metric
                .iter()
                .filter(|metric| {
                    labels
                        .iter()
                        .all(|(key, value)| has_label(metric, key, value))
                })
                .map(|m| m.counter.value() as u64)
                .sum()
        })
        .unwrap_or(0)
}

/// Sample count of a histogram summed over all its series; 0 when absent.
pub fn histogram_sample_count(registry: &Registry, name: &str) -> u64 {
    metric_family(&registry.gather(), name)
        .map(|mf| mf.metric.iter().map(|m| m.histogram.sample_count()).sum())
        .unwrap_or(0)
}

/// Sample count of a histogram over the series carrying `key=value`.
pub fn histogram_sample_count_with_label(
    registry: &Registry,
    name: &str,
    key: &str,
    value: &str,
) -> u64 {
    histogram_sample_count_with_labels(registry, name, &[(key, value)])
}

/// Sample count of a histogram over the series carrying all requested labels.
pub fn histogram_sample_count_with_labels(
    registry: &Registry,
    name: &str,
    labels: &[(&str, &str)],
) -> u64 {
    metric_family(&registry.gather(), name)
        .map(|mf| {
            mf.metric
                .iter()
                .filter(|metric| {
                    labels
                        .iter()
                        .all(|(key, value)| has_label(metric, key, value))
                })
                .map(|m| m.histogram.sample_count())
                .sum()
        })
        .unwrap_or(0)
}

/// Sum of observations of a histogram over all its series; 0.0 when absent.
pub fn histogram_sum(registry: &Registry, name: &str) -> f64 {
    metric_family(&registry.gather(), name)
        .map(|mf| mf.metric.iter().map(|m| m.histogram.sample_sum()).sum())
        .unwrap_or(0.0)
}

/// Current value of a gauge over the series carrying `key=value`; 0.0 when absent.
pub fn gauge_value_with_label(registry: &Registry, name: &str, key: &str, value: &str) -> f64 {
    metric_family(&registry.gather(), name)
        .and_then(|mf| {
            mf.metric
                .iter()
                .find(|m| has_label(m, key, value))
                .map(|m| m.gauge.value())
        })
        .unwrap_or(0.0)
}

/// Current value of the first gauge series of a metric; 0.0 when absent.
pub fn gauge_value(registry: &Registry, name: &str) -> f64 {
    metric_family(&registry.gather(), name)
        .and_then(|mf| mf.metric.first())
        .map(|m| m.gauge.value())
        .unwrap_or(0.0)
}

/// Whether the metric is registered with at least one series.
pub fn metric_present(registry: &Registry, name: &str) -> bool {
    metric_family(&registry.gather(), name).is_some()
}

/// Whether the metric has a series carrying `key=value`.
pub fn metric_series_present(registry: &Registry, name: &str, key: &str, value: &str) -> bool {
    metric_family(&registry.gather(), name)
        .map(|mf| mf.metric.iter().any(|m| has_label(m, key, value)))
        .unwrap_or(false)
}
