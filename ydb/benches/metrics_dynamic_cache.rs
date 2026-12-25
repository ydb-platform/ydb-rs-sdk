//! CPU cost of dynamic metric series access: backend registration on every
//! emission versus cached SDK counter handles.
//!
//! Both paths emit the same named-query counter series —
//! `ydb_query_named_operations_total` with `driver_name + query_name + result`
//! labels — into the same minimal in-memory [`MetricsBackend`], round-robin over
//! a growing number of unique query names.
//!
//! * `register_per_emission` — every emission materializes owned label values
//!   and calls `register_counter` on the backend.
//! * `cached_handles` — one counter handle per canonical query-name string is
//!   registered up front and retained behind the SDK's two cache levels. Each
//!   emission clones the query entry after a borrowed read-locked string lookup,
//!   then clones its result counter after a second read-locked lookup before the
//!   atomic increment, matching `query_named_operation`. The backend sees exactly
//!   one registration per unique label combination (asserted below before timing).
//!   Working sets never exceed the SDK capacity of 1000 entries; CLOCK eviction
//!   and re-registration are covered by unit tests rather than this benchmark.
//!
//! The backend hands out atomic-backed counters behind a map lookup, modeling
//! what an exporter does per `register_counter`; per-increment work is identical
//! for both paths, so the measured difference is the access strategy. The
//! benchmark uses only the public backend API and does not expose SDK-internal
//! recorder types. It measures the counter-emission path; duration and result
//! size histograms are outside its scope.
//!
//! Run: `cargo bench -p ydb --bench metrics_dynamic_cache`

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use ydb::{Counter, Gauge, Histogram, MetricDescription, MetricLabel, MetricUnit, MetricsBackend};

const METRIC_NAME: &str = "ydb_query_named_operations_total";
const DRIVER_NAME: &str = "bench";
const OK_RESULT_INDEX: usize = 0;
const UNIQUE_LABEL_COUNTS: [usize; 5] = [100, 200, 500, 750, 1000];

fn unique_query_names(count: usize) -> Vec<String> {
    (0..count)
        .map(|index| format!("query_{index:05}"))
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
    named_registrations: AtomicUsize,
}

impl BenchBackend {
    fn named_registrations(&self) -> usize {
        self.named_registrations.load(Ordering::Relaxed)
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
            self.named_registrations.fetch_add(1, Ordering::Relaxed);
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

/// Labels for the outside-transaction named-query path.
fn labels(query_name: &str) -> Vec<MetricLabel> {
    vec![
        MetricLabel::new("driver_name", DRIVER_NAME),
        MetricLabel::new("transaction_name", ""),
        MetricLabel::new("query_name", query_name.to_string()),
        MetricLabel::new("result", "ok"),
    ]
}

struct CachedNamedHandles {
    operations: RwLock<HashMap<usize, Arc<dyn Counter>>>,
}

fn bench_counter_emission(c: &mut Criterion) {
    let mut group = c.benchmark_group("counter_emission");
    group
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(3))
        .sample_size(50);

    for &unique in &UNIQUE_LABEL_COUNTS {
        let query_names = unique_query_names(unique);
        let description = MetricDescription::new(
            METRIC_NAME,
            MetricUnit::Count,
            "Number of named query operations.",
        );
        group.throughput(Throughput::Elements(unique as u64));

        let registering_backend = BenchBackend::default();
        group.bench_function(
            format!("register_per_emission/unique_labels={unique}"),
            |b| {
                b.iter(|| {
                    for query_name in &query_names {
                        registering_backend
                            .register_counter(&description, &labels(query_name))
                            .increment(1);
                    }
                })
            },
        );

        let cached_backend = BenchBackend::default();
        let handles = RwLock::new(
            query_names
                .iter()
                .map(|query_name| {
                    let counter =
                        cached_backend.register_counter(&description, &labels(query_name));
                    let handles = CachedNamedHandles {
                        operations: RwLock::new(HashMap::from([(OK_RESULT_INDEX, counter)])),
                    };
                    (query_name.as_str(), Arc::new(handles))
                })
                .collect::<HashMap<&str, Arc<CachedNamedHandles>>>(),
        );
        assert_eq!(
            cached_backend.named_registrations(),
            unique,
            "cached access must register each series exactly once"
        );

        group.bench_function(format!("cached_handles/unique_labels={unique}"), |b| {
            b.iter(|| {
                for query_name in &query_names {
                    let named = {
                        let cache = handles.read().unwrap();
                        Arc::clone(&cache[query_name.as_str()])
                    };
                    let counter = {
                        let operations = named.operations.read().unwrap();
                        Arc::clone(&operations[&OK_RESULT_INDEX])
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
