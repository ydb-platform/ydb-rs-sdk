//! Per-recorder handle caches for dynamic metric series.
//!
//! Handles are registered only on the first emission of each distinct label
//! combination. Endpoint caches use the original address as a per-recorder
//! `Arc<str>` key: lookup borrows a `&str`, while allocation happens only on
//! insertion. Basic detail uses a separate aggregated map and never retains an
//! endpoint address.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, OnceLock, RwLock};

use crate::grpc_wrapper::metrics_interceptor::GrpcCode;

use super::backend::{CounterHandle, GaugeHandle, HistogramHandle};

// Path caches use the canonical Arc<str> values returned by parse_grpc_path.
// Nested maps provide borrowed &str lookups without constructing Arc keys on hit.
// The leaf key mirrors the remaining label set: duration has no grpc_code and
// therefore uses `()`, while stream messages use the direction index.
type GrpcMethodCache<K, H> = HashMap<Arc<str>, HashMap<K, H>>;

/// Per-recorder handle cache by `(service, method, leaf_key)`.
///
/// Not separately capacity-bounded: the set of gRPC service/method pairs called by
/// the SDK is closed, and leaf keys come from closed label sets (`GrpcCode`, stream
/// direction index, or `()`). A first-seen entry costs only two `Arc` clones plus
/// one write-lock map insert on the miss path.
pub(crate) struct GrpcPathCache<K, H> {
    services: HashMap<Arc<str>, GrpcMethodCache<K, H>>,
}

impl<K, H> Default for GrpcPathCache<K, H> {
    fn default() -> Self {
        Self {
            services: HashMap::new(),
        }
    }
}

impl<K, H> GrpcPathCache<K, H>
where
    K: Eq + Hash,
{
    fn get(&self, service: &str, method: &str, leaf: &K) -> Option<&H> {
        self.services.get(service)?.get(method)?.get(leaf)
    }

    fn insert(&mut self, service: Arc<str>, method: Arc<str>, leaf: K, handle: H) {
        self.services
            .entry(service)
            .or_default()
            .entry(method)
            .or_default()
            .insert(leaf, handle);
    }
}

pub(crate) type GrpcRequestsCache = GrpcPathCache<GrpcCode, CounterHandle>;
pub(crate) type GrpcRequestDurationCache = GrpcPathCache<(), HistogramHandle>;
pub(crate) type GrpcStreamMessagesCache = GrpcPathCache<usize, CounterHandle>;
pub(crate) type QueryOperationKey = usize;
pub(crate) type QueryErrorsKey = (usize, &'static str);
pub(crate) type QueryTransactionRetriesKey = &'static str;

/// All handles owned by one canonical transaction/query-name pair. Duration and
/// result sizes are registered with the entry; result and status variants are
/// nested lazy caches with the same eviction lifetime.
pub(crate) struct QueryNamedHandles {
    pub(crate) transaction_name: Arc<str>,
    pub(crate) query_name: Arc<str>,
    pub(crate) operations: RwLock<HashMap<usize, CounterHandle>>,
    pub(crate) duration: HistogramHandle,
    pub(crate) errors: RwLock<HashMap<&'static str, CounterHandle>>,
    pub(crate) result_rows: HistogramHandle,
    pub(crate) result_bytes: HistogramHandle,
}

/// Series of one operation inside one named transaction, registered when that
/// operation is first recorded.
pub(crate) struct QueryOperationSeries {
    pub(crate) operations_total: [CounterHandle; super::names::QUERY_RESULT_COUNT],
    pub(crate) duration: HistogramHandle,
    pub(crate) result_rows: HistogramHandle,
    pub(crate) result_bytes: HistogramHandle,
}

/// All handles for one canonical transaction name in the shared query cache.
/// Terminal handles are lazy so common and named queries do not register
/// transaction-outcome series before a transaction result is recorded.
pub(crate) struct QueryTransactionHandles {
    pub(crate) transaction_name: Arc<str>,
    pub(crate) terminal: OnceLock<QueryTerminalHandles>,
    /// Test-only hook run before every `query_terminal_handles` call (ahead of
    /// `OnceLock::get_or_init`, on cache hits too) to interleave concurrent callers.
    #[cfg(test)]
    pub(crate) before_terminal_handles: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Keyed by `QueryOperation::index()`; an operation that never runs inside the
    /// transaction never registers its series.
    pub(crate) operations: RwLock<HashMap<QueryOperationKey, Arc<QueryOperationSeries>>>,
    pub(crate) errors: RwLock<HashMap<QueryErrorsKey, CounterHandle>>,
}

/// Terminal and retry handles for one canonical transaction name.
pub(crate) struct QueryTerminalHandles {
    pub(crate) transactions_total: [CounterHandle; super::QueryTransactionResult::LABEL_COUNT],
    pub(crate) duration: HistogramHandle,
    pub(crate) retries: RwLock<HashMap<QueryTransactionRetriesKey, CounterHandle>>,
}

/// Handles for one gRPC metric family, partitioned by endpoint only in
/// [`MetricsDetail::Endpoints`](super::MetricsDetail::Endpoints) mode.
pub(crate) type EndpointPartition<C> = Arc<RwLock<C>>;

pub(crate) struct EndpointSeriesCache<C> {
    aggregated: C,
    endpoints: HashMap<Arc<str>, EndpointPartition<C>>,
}

impl<C: Default> Default for EndpointSeriesCache<C> {
    fn default() -> Self {
        Self {
            aggregated: C::default(),
            endpoints: HashMap::new(),
        }
    }
}

macro_rules! define_grpc_dynamic_caches {
    ($( $field:ident => $cache:ty ),+ $(,)?) => {
        /// The six gRPC families share endpoint partitioning and discovery cleanup.
        #[derive(Default)]
        pub(crate) struct GrpcDynamicCaches {
            $(pub(crate) $field: RwLock<EndpointSeriesCache<$cache>>),+
        }

        /// Detachable per-endpoint partitions retained by in-flight operations.
        pub(crate) struct GrpcEndpointPartitions {
            $(pub(crate) $field: EndpointPartition<$cache>),+
        }

        impl GrpcDynamicCaches {
            pub(crate) fn endpoint_partitions(
                &self,
                endpoint: &Arc<str>,
            ) -> GrpcEndpointPartitions {
                GrpcEndpointPartitions {
                    $($field: endpoint_partition_or_insert(&self.$field, endpoint)),+
                }
            }

            pub(crate) fn remove_endpoint(&self, endpoint: &str) {
                $(remove_endpoint(&self.$field, endpoint);)+
            }
        }
    };
}

// One list drives cache ownership, partition construction, and discovery purge.
define_grpc_dynamic_caches! {
    grpc_requests => GrpcRequestsCache,
    grpc_request_duration => GrpcRequestDurationCache,
    grpc_errors => HashMap<GrpcCode, CounterHandle>,
    grpc_stream_messages => GrpcStreamMessagesCache,
    grpc_connections => HashMap<usize, GaugeHandle>,
    grpc_connection_establish => HashMap<bool, HistogramHandle>,
}

/// Handle caches for the dynamic series (runtime string labels), stored inside
/// [`MetricsNames`](super::names::MetricsNames) (so handles stay bound to its
/// recorder's backend).
#[derive(Default)]
pub(crate) struct DynamicCaches {
    pub(crate) grpc: GrpcDynamicCaches,
    /// `ydb.query.operation.failed` keyed by (operation index, static status code).
    pub(crate) query_errors: RwLock<HashMap<QueryErrorsKey, CounterHandle>>,
    /// `ydb.query.transaction.retry.started` keyed by static status code.
    pub(crate) query_tx_retries: RwLock<HashMap<QueryTransactionRetriesKey, CounterHandle>>,
    /// One CLOCK cache and budget for all transaction/query-name combinations.
    pub(crate) query_handles: super::query_names::QueryHandleCache,
}

/// Shared lock and double-check implementation for dynamic handle maps and caches.
/// The owned key is constructed only after both lookups miss.
pub(crate) fn cached_in<C, Q: ?Sized, K, H>(
    cache: &RwLock<C>,
    lookup_key: &Q,
    owned_key: impl FnOnce() -> K,
    get: impl Fn(&C, &Q) -> Option<H>,
    insert: impl FnOnce(&mut C, K, H),
    build: impl FnOnce() -> H,
) -> H
where
    H: Clone,
{
    if let Some(hit) = get(
        &cache
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        lookup_key,
    ) {
        return hit;
    }

    let mut cache = cache
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(hit) = get(&cache, lookup_key) {
        return hit;
    }
    let key = owned_key();
    let handle = build();
    insert(&mut cache, key, handle.clone());
    handle
}

/// Cached handle lookup with a borrowed key on both hit and double-check paths.
/// The owned key is cloned only after both lookups miss.
pub(crate) fn cached<K, Q, H>(
    cache: &RwLock<HashMap<K, H>>,
    key: &Q,
    build: impl FnOnce() -> H,
) -> H
where
    K: Borrow<Q> + Eq + Hash,
    Q: ToOwned<Owned = K> + Eq + Hash + ?Sized,
    H: Clone,
{
    cached_in(
        cache,
        key,
        || key.to_owned(),
        |map, key| map.get(key).cloned(),
        |map, key, handle| {
            map.insert(key, handle);
        },
        build,
    )
}

/// Look up a Basic-mode handle without retaining an endpoint address.
pub(crate) fn cached_aggregated<K, Q, H>(
    cache: &RwLock<EndpointSeriesCache<HashMap<K, H>>>,
    key: &Q,
    build: impl FnOnce() -> H,
) -> H
where
    K: Borrow<Q> + Eq + Hash,
    Q: ToOwned<Owned = K> + Eq + Hash + ?Sized,
    H: Clone,
{
    cached_in(
        cache,
        key,
        || key.to_owned(),
        |cache, key| cache.aggregated.get(key).cloned(),
        |cache, key, handle| {
            cache.aggregated.insert(key, handle);
        },
        build,
    )
}

fn cached_path<K, H>(
    cache: &RwLock<GrpcPathCache<K, H>>,
    service: &Arc<str>,
    method: &Arc<str>,
    leaf: K,
    build: impl FnOnce() -> H,
) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    let lookup = (service.as_ref(), method.as_ref(), leaf);
    cached_in(
        cache,
        &lookup,
        || (Arc::clone(service), Arc::clone(method), leaf),
        |cache, key| cache.get(key.0, key.1, &key.2).cloned(),
        |cache, key, handle| cache.insert(key.0, key.1, key.2, handle),
        build,
    )
}

fn cached_path_aggregated<K, H>(
    cache: &RwLock<EndpointSeriesCache<GrpcPathCache<K, H>>>,
    service: &Arc<str>,
    method: &Arc<str>,
    leaf: K,
    build: impl FnOnce() -> H,
) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    let lookup = (service.as_ref(), method.as_ref(), leaf);
    cached_in(
        cache,
        &lookup,
        || (Arc::clone(service), Arc::clone(method), leaf),
        |cache, key| cache.aggregated.get(key.0, key.1, &key.2).cloned(),
        |cache, key, handle| {
            cache.aggregated.insert(key.0, key.1, key.2, handle);
        },
        build,
    )
}

/// Return the shared handle partition for an endpoint. Active operations keep
/// this `Arc` after discovery removes the partition from the recorder's index.
pub(crate) fn endpoint_partition_or_insert<C: Default>(
    cache: &RwLock<EndpointSeriesCache<C>>,
    endpoint: &Arc<str>,
) -> EndpointPartition<C> {
    if let Some(hit) = cache
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .endpoints
        .get(endpoint.as_ref())
    {
        return Arc::clone(hit);
    }

    Arc::clone(
        cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .endpoints
            .entry(Arc::clone(endpoint))
            .or_default(),
    )
}

/// Use a previously bound partition in Endpoints mode or the aggregated Basic
/// cache otherwise. A detached partition never re-enters the shared index.
pub(crate) fn cached_with_partition<K, Q, H>(
    cache: &RwLock<EndpointSeriesCache<HashMap<K, H>>>,
    partition: Option<&EndpointPartition<HashMap<K, H>>>,
    key: &Q,
    build: impl FnOnce() -> H,
) -> H
where
    K: Borrow<Q> + Eq + Hash,
    Q: ToOwned<Owned = K> + Eq + Hash + ?Sized,
    H: Clone,
{
    match partition {
        Some(partition) => cached(partition, key, build),
        None => cached_aggregated(cache, key, build),
    }
}

pub(crate) fn cached_path_with_partition<K, H>(
    cache: &RwLock<EndpointSeriesCache<GrpcPathCache<K, H>>>,
    partition: Option<&EndpointPartition<GrpcPathCache<K, H>>>,
    service: &Arc<str>,
    method: &Arc<str>,
    leaf: K,
    build: impl FnOnce() -> H,
) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    match partition {
        Some(partition) => cached_path(partition, service, method, leaf, build),
        None => cached_path_aggregated(cache, service, method, leaf, build),
    }
}

/// Remove only endpoint-partitioned handles; aggregated Basic handles remain.
pub(crate) fn remove_endpoint<C>(cache: &RwLock<EndpointSeriesCache<C>>, endpoint: &str) {
    cache
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .endpoints
        .remove(endpoint);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_in_hit_uses_borrowed_lookup_without_constructing_an_owned_key() {
        let cache = RwLock::new(HashMap::<Arc<str>, CounterHandle>::new());
        let get = |map: &HashMap<Arc<str>, CounterHandle>, key: &str| map.get(key).cloned();
        let insert =
            |map: &mut HashMap<Arc<str>, CounterHandle>, key: Arc<str>, value: CounterHandle| {
                map.insert(key, value);
            };
        let first = cached_in(
            &cache,
            "shared-service",
            || Arc::from("shared-service"),
            get,
            insert,
            crate::client_metrics::backend::noop_counter,
        );

        let key_constructed = std::sync::atomic::AtomicBool::new(false);
        let second = cached_in(
            &cache,
            "shared-service",
            || {
                key_constructed.store(true, std::sync::atomic::Ordering::SeqCst);
                Arc::from("shared-service")
            },
            get,
            insert,
            || panic!("a cache hit must not build another handle"),
        );

        assert!(Arc::ptr_eq(&first, &second));
        assert!(!key_constructed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn grpc_path_hit_reuses_handles_without_cloning_path_keys() {
        let cache = RwLock::new(GrpcRequestsCache::default());
        let service: Arc<str> = Arc::from("shared-service");
        let method: Arc<str> = Arc::from("shared-method");
        let first = cached_path(
            &cache,
            &service,
            &method,
            GrpcCode::Ok,
            crate::client_metrics::backend::noop_counter,
        );
        let service_references = Arc::strong_count(&service);
        let method_references = Arc::strong_count(&method);

        let second = cached_path(&cache, &service, &method, GrpcCode::Ok, || {
            panic!("a cache hit must not build another handle")
        });

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(Arc::strong_count(&service), service_references);
        assert_eq!(Arc::strong_count(&method), method_references);
    }

    #[test]
    fn cached_registers_once_per_key() {
        let cache = RwLock::new(HashMap::<usize, CounterHandle>::new());
        let registrations = std::sync::atomic::AtomicUsize::new(0);

        let handles: Vec<_> = (0..5)
            .map(|_| {
                cached(&cache, &7, || {
                    registrations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    crate::client_metrics::backend::noop_counter()
                })
            })
            .collect();

        assert_eq!(
            registrations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "builder must run exactly once for one key"
        );
        assert_eq!(cache.read().unwrap().len(), 1);
        assert_eq!(handles.len(), 5);
    }
}
