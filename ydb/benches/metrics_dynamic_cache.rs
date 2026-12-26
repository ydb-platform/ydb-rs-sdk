//! CPU cost of dynamic metric series access: backend registration on every
//! emission versus cached SDK counter handles.
//!
//! Both paths emit the same gRPC request counter series —
//! `ydb.grpc.client.requests` with `driver_name + endpoint + service + method +
//! grpc_code` labels — into the same minimal in-memory [`MetricsBackend`],
//! round-robin over a growing number of unique service/method pairs.
//!
//! * `register_per_emission` — every emission materializes owned path label
//!   values and calls `register_counter` on the backend.
//! * `cached_handles` — one counter handle per canonical label combination is
//!   registered up front and retained in nested `Arc<str>` service/method maps
//!   with a closed numeric gRPC-code leaf. Each emission performs one borrowed
//!   read-locked lookup and clones only the counter handle before the atomic
//!   increment, matching the steady-state dynamic-cache access. The backend sees
//!   exactly one registration per unique label combination (asserted below
//!   before timing).
//!
//! The benchmark receives canonical path `Arc<str>` values directly. Parsing,
//! the bounded 256-entry canonical path cache, endpoint partitioning, and cache
//! eviction are covered by unit tests and are outside this measurement. The
//! backend hands out atomic-backed counters behind a map lookup, modeling what
//! an exporter does per `register_counter`; per-increment work is identical for
//! both paths, so the measured difference is the access strategy. The benchmark
//! uses only the public backend API and does not expose SDK-internal recorder or
//! gRPC-status types. Duration, error, and stream-message series are outside its
//! scope.
//!
//! Run: `cargo bench -p ydb --bench metrics_dynamic_cache`

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use ydb::{Counter, Gauge, Histogram, MetricDescription, MetricLabel, MetricUnit, MetricsBackend};

const METRIC_NAME: &str = "ydb.grpc.client.requests";
const DRIVER_NAME: &str = "bench";
const ENDPOINT: &str = "bench:2135";
const SERVICE: &str = "ydb.bench.v1.BenchService";
const GRPC_CODE_OK_INDEX: u8 = 0;
const UNIQUE_LABEL_COUNTS: [usize; 5] = [100, 200, 500, 750, 1000];

type CodeHandles = HashMap<u8, Arc<dyn Counter>>;
type MethodHandles = HashMap<Arc<str>, CodeHandles>;
type ServiceHandles = HashMap<Arc<str>, MethodHandles>;

fn unique_rpc_paths(count: usize) -> Vec<(Arc<str>, Arc<str>)> {
    (0..count)
        .map(|index| (Arc::from(SERVICE), Arc::from(format!("Execute{index:05}"))))
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BenchKey {
    name: String,
    labels: Vec<(String, String)>,
}

impl BenchKey {
    fn new(description: &MetricDescription, labels: &[MetricLabel]) -> Self {
        Self {
            name: description.name().to_string(),
            labels: labels
                .iter()
                .map(|label| (label.key().to_string(), label.value().to_string()))
                .collect(),
        }
    }
}

struct CounterState(Arc<AtomicU64>);

impl Counter for CounterState {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }
}

struct NoopHandle;

impl Gauge for NoopHandle {
    fn increment(&self, _value: f64) {}

    fn decrement(&self, _value: f64) {}

    fn set(&self, _value: f64) {}
}

impl Histogram for NoopHandle {
    fn record(&self, _value: f64) {}
}

/// Minimal in-memory backend: one atomic counter per key.
#[derive(Default)]
struct BenchBackend {
    counters: RwLock<HashMap<BenchKey, Arc<AtomicU64>>>,
    request_registrations: AtomicUsize,
}

impl BenchBackend {
    fn request_registrations(&self) -> usize {
        self.request_registrations.load(Ordering::Relaxed)
    }

    fn shared_counter(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Counter> {
        let key = BenchKey::new(description, labels);
        if let Some(state) = self.counters.read().unwrap().get(&key).cloned() {
            return Arc::new(CounterState(state));
        }
        let state = self
            .counters
            .write()
            .unwrap()
            .entry(key)
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone();
        Arc::new(CounterState(state))
    }
}

impl MetricsBackend for BenchBackend {
    fn register_counter(
        &self,
        description: &MetricDescription,
        labels: &[MetricLabel],
    ) -> Arc<dyn Counter> {
        if description.name() == METRIC_NAME {
            self.request_registrations.fetch_add(1, Ordering::Relaxed);
        }
        self.shared_counter(description, labels)
    }

    fn register_gauge(
        &self,
        _description: &MetricDescription,
        _labels: &[MetricLabel],
    ) -> Arc<dyn Gauge> {
        Arc::new(NoopHandle)
    }

    fn register_histogram(
        &self,
        _description: &MetricDescription,
        _labels: &[MetricLabel],
    ) -> Arc<dyn Histogram> {
        Arc::new(NoopHandle)
    }
}

fn labels(service: &str, method: &str) -> Vec<MetricLabel> {
    vec![
        MetricLabel::new("driver_name", DRIVER_NAME),
        MetricLabel::new("endpoint", ENDPOINT),
        MetricLabel::new("service", service.to_string()),
        MetricLabel::new("method", method.to_string()),
        MetricLabel::new("grpc_code", "ok"),
    ]
}

fn cached_handles(
    paths: &[(Arc<str>, Arc<str>)],
    backend: &BenchBackend,
    description: &MetricDescription,
) -> RwLock<ServiceHandles> {
    let mut handles = ServiceHandles::new();
    for (service, method) in paths {
        let counter = backend.register_counter(description, &labels(service, method));
        handles
            .entry(Arc::clone(service))
            .or_default()
            .entry(Arc::clone(method))
            .or_default()
            .insert(GRPC_CODE_OK_INDEX, counter);
    }
    RwLock::new(handles)
}

fn bench_counter_emission(c: &mut Criterion) {
    let mut group = c.benchmark_group("grpc_request_counter_emission");
    group
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(3))
        .sample_size(50);

    for &unique in &UNIQUE_LABEL_COUNTS {
        let paths = unique_rpc_paths(unique);
        let description = MetricDescription::new(
            METRIC_NAME,
            MetricUnit::Count,
            "Number of gRPC requests by status.",
        );
        group.throughput(Throughput::Elements(unique as u64));

        let registering_backend = BenchBackend::default();
        group.bench_function(
            format!("register_per_emission/unique_labels={unique}"),
            |b| {
                b.iter(|| {
                    for (service, method) in &paths {
                        registering_backend
                            .register_counter(&description, &labels(service, method))
                            .increment(1);
                    }
                })
            },
        );

        let cached_backend = BenchBackend::default();
        let handles = cached_handles(&paths, &cached_backend, &description);
        assert_eq!(
            cached_backend.request_registrations(),
            unique,
            "cached access must register each series exactly once"
        );

        group.bench_function(format!("cached_handles/unique_labels={unique}"), |b| {
            b.iter(|| {
                for (service, method) in &paths {
                    let counter = {
                        let cache = handles.read().unwrap();
                        Arc::clone(
                            cache
                                .get(service.as_ref())
                                .and_then(|methods| methods.get(method.as_ref()))
                                .and_then(|codes| codes.get(&GRPC_CODE_OK_INDEX))
                                .expect("pre-registered gRPC request handle"),
                        )
                    };
                    counter.increment(1);
                }
            })
        });
    }
    group.finish();
}

criterion_group!(benches, bench_counter_emission);
criterion_main!(benches);
