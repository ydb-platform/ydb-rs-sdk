//! Per-recorder handle caches for dynamic metric series.
//!
//! Handles are registered only on the first emission of each distinct label
//! combination. Endpoint caches use the original address as a per-recorder
//! `Arc<str>` key: lookup borrows a `&str`, while allocation happens only on
//! insertion. Basic detail uses a separate aggregated map and never retains an
//! endpoint address.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, RwLock};

use crate::grpc_wrapper::metrics_interceptor::GrpcCode;

use super::backend::{CounterHandle, GaugeHandle, HistogramHandle};
use super::interning;

/// Cache key component for the `grpc_code` label: the closed gRPC status set
/// as a discriminant, with an interned fallback for values outside it.
///
/// The SDK itself only passes codes from [`GrpcCode::as_label`], so the common
/// path never interns; the fallback keeps arbitrary caller-supplied codes
/// correct.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum GrpcCodeKey {
    Code(GrpcCode),
    Interned(usize),
}

impl GrpcCodeKey {
    pub(crate) fn from_label(label: &str) -> Self {
        match GrpcCode::from_label(label) {
            Some(code) => Self::Code(code),
            None => Self::Interned(interning::intern(label)),
        }
    }

    pub(crate) fn is_ok(self) -> bool {
        self == Self::Code(GrpcCode::Ok)
    }

    pub(crate) fn label_value(self) -> Option<String> {
        match self {
            Self::Code(code) => Some(code.as_label().to_string()),
            Self::Interned(id) => interning::resolve(id),
        }
    }
}

// One key type per series, exactly mirroring its label set apart from the
// endpoint, which is the outer key of EndpointSeriesCache. Series with different
// label sets must not share a key: `ydb_grpc_request_duration_seconds` has no
// `grpc_code` label.
pub(crate) type GrpcRequestsKey = (usize, usize, GrpcCodeKey);
pub(crate) type GrpcRequestDurationKey = (usize, usize);
pub(crate) type GrpcErrorsKey = GrpcCodeKey;
pub(crate) type GrpcStreamMessagesKey = (usize, usize, usize);
pub(crate) type GrpcConnectionsKey = usize;
pub(crate) type GrpcConnectionEstablishKey = bool;
pub(crate) type QueryOperationKey = usize;
pub(crate) type QueryErrorsKey = (usize, usize);
pub(crate) type QueryTransactionRetriesKey = usize;

/// All handles owned by one canonical transaction/query-name pair. Duration and
/// result sizes are registered with the entry; result and status variants are
/// nested lazy caches with the same eviction lifetime.
pub(crate) struct QueryNamedHandles {
    pub(crate) transaction_name: Arc<str>,
    pub(crate) query_name: Arc<str>,
    pub(crate) operations: RwLock<HashMap<usize, CounterHandle>>,
    pub(crate) duration: HistogramHandle,
    pub(crate) errors: RwLock<HashMap<usize, CounterHandle>>,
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

/// Common and named query handles inherited by every step of one named transaction.
pub(crate) struct QueryOperationHandles {
    pub(crate) transaction_name: Arc<str>,
    /// Keyed by `QueryOperation::index()`; an operation that never runs inside the
    /// transaction never registers its series.
    pub(crate) operations: RwLock<HashMap<QueryOperationKey, Arc<QueryOperationSeries>>>,
    pub(crate) errors: RwLock<HashMap<QueryErrorsKey, CounterHandle>>,
    pub(crate) named: super::query_names::QueryNameCache<QueryNamedHandles>,
}

/// Terminal and retry handles for one canonical transaction name.
pub(crate) struct QueryTransactionHandles {
    pub(crate) transaction_name: Arc<str>,
    pub(crate) transactions_total: [CounterHandle; super::QueryTransactionResult::LABEL_COUNT],
    pub(crate) duration: HistogramHandle,
    pub(crate) retries: RwLock<HashMap<QueryTransactionRetriesKey, CounterHandle>>,
}

/// Handles for one gRPC metric family, partitioned by endpoint only in
/// [`MetricsDetail::Endpoints`](super::MetricsDetail::Endpoints) mode.
pub(crate) type EndpointPartition<K, H> = Arc<RwLock<HashMap<K, H>>>;

pub(crate) struct EndpointSeriesCache<K, H> {
    aggregated: HashMap<K, H>,
    endpoints: HashMap<Arc<str>, EndpointPartition<K, H>>,
}

impl<K, H> Default for EndpointSeriesCache<K, H> {
    fn default() -> Self {
        Self {
            aggregated: HashMap::new(),
            endpoints: HashMap::new(),
        }
    }
}

macro_rules! define_grpc_dynamic_caches {
    ($( $field:ident => ($key:ty, $handle:ty) ),+ $(,)?) => {
        /// The six gRPC families share endpoint partitioning and discovery cleanup.
        #[derive(Default)]
        pub(crate) struct GrpcDynamicCaches {
            $(pub(crate) $field: RwLock<EndpointSeriesCache<$key, $handle>>),+
        }

        /// Detachable per-endpoint partitions retained by in-flight operations.
        pub(crate) struct GrpcEndpointPartitions {
            $(pub(crate) $field: EndpointPartition<$key, $handle>),+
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
    grpc_requests => (GrpcRequestsKey, CounterHandle),
    grpc_request_duration => (GrpcRequestDurationKey, HistogramHandle),
    grpc_errors => (GrpcErrorsKey, CounterHandle),
    grpc_stream_messages => (GrpcStreamMessagesKey, CounterHandle),
    grpc_connections => (GrpcConnectionsKey, GaugeHandle),
    grpc_connection_establish => (GrpcConnectionEstablishKey, HistogramHandle),
}

/// Handle caches for the dynamic series (runtime string labels), stored inside
/// [`MetricsNames`](super::names::MetricsNames) (so handles stay bound to its
/// recorder's backend).
#[derive(Default)]
pub(crate) struct DynamicCaches {
    pub(crate) grpc: GrpcDynamicCaches,
    /// `ydb_query_errors_total` keyed by (operation index, interned status code).
    pub(crate) query_errors: RwLock<HashMap<QueryErrorsKey, CounterHandle>>,
    /// `ydb_query_transaction_retries_total` keyed by interned status code.
    pub(crate) query_tx_retries: RwLock<HashMap<QueryTransactionRetriesKey, CounterHandle>>,
    /// Named transaction handles keyed by canonical string with bounded FIFO eviction.
    pub(crate) query_transactions: super::query_names::QueryNameCache<QueryTransactionHandles>,
    /// Transaction-scoped common query handles with nested named-query caches.
    pub(crate) query_operations: super::query_names::QueryNameCache<QueryOperationHandles>,
    /// Named query handles outside transactions, keyed by canonical string.
    pub(crate) query_named: super::query_names::QueryNameCache<QueryNamedHandles>,
}

/// Shared lock and double-check implementation for dynamic handle maps and caches.
pub(crate) fn cached_in<C, K, H>(
    cache: &RwLock<C>,
    key: K,
    get: impl Fn(&C, &K) -> Option<H>,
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
        &key,
    ) {
        return hit;
    }

    let mut cache = cache
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(hit) = get(&cache, &key) {
        return hit;
    }
    let handle = build();
    insert(&mut cache, key, handle.clone());
    handle
}

/// Cached handle lookup: a read lock on hit; on miss, build the handle under
/// the write lock with a double-check, because another thread may have
/// inserted the same series while this thread waited.
pub(crate) fn cached<K, H>(cache: &RwLock<HashMap<K, H>>, key: K, build: impl FnOnce() -> H) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    cached_in(
        cache,
        key,
        |map, key| map.get(key).cloned(),
        |map, key, handle| {
            map.insert(key, handle);
        },
        build,
    )
}

/// Look up a Basic-mode handle without retaining an endpoint address.
pub(crate) fn cached_aggregated<K, H>(
    cache: &RwLock<EndpointSeriesCache<K, H>>,
    key: K,
    build: impl FnOnce() -> H,
) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    cached_in(
        cache,
        key,
        |cache, key| cache.aggregated.get(key).cloned(),
        |cache, key, handle| {
            cache.aggregated.insert(key, handle);
        },
        build,
    )
}

/// Return the shared handle partition for an endpoint. Active operations keep
/// this `Arc` after discovery removes the partition from the recorder's index.
pub(crate) fn endpoint_partition_or_insert<K, H>(
    cache: &RwLock<EndpointSeriesCache<K, H>>,
    endpoint: &Arc<str>,
) -> EndpointPartition<K, H> {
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
pub(crate) fn cached_with_partition<K, H>(
    cache: &RwLock<EndpointSeriesCache<K, H>>,
    partition: Option<&EndpointPartition<K, H>>,
    key: K,
    build: impl FnOnce() -> H,
) -> H
where
    K: Copy + Eq + Hash,
    H: Clone,
{
    match partition {
        Some(partition) => cached(partition, key, build),
        None => cached_aggregated(cache, key, build),
    }
}

/// Remove only endpoint-partitioned handles; aggregated Basic handles remain.
pub(crate) fn remove_endpoint<K, H>(cache: &RwLock<EndpointSeriesCache<K, H>>, endpoint: &str) {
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
    fn grpc_code_key_uses_discriminant_for_known_labels() {
        assert_eq!(
            GrpcCodeKey::from_label("ok"),
            GrpcCodeKey::Code(GrpcCode::Ok)
        );
        assert_eq!(
            GrpcCodeKey::from_label("unavailable"),
            GrpcCodeKey::Code(GrpcCode::Unavailable)
        );
        assert!(GrpcCodeKey::from_label("ok").is_ok());
        assert!(!GrpcCodeKey::from_label("unavailable").is_ok());
    }

    #[test]
    fn grpc_code_key_interns_unknown_labels_round_trip() {
        let key = GrpcCodeKey::from_label("exotic-code");
        assert_eq!(
            key,
            GrpcCodeKey::Interned(interning::intern("exotic-code")),
            "unknown codes must be interned, not remapped"
        );
        assert_eq!(key.label_value().as_deref(), Some("exotic-code"));
        assert!(!key.is_ok());
    }

    #[test]
    fn cached_registers_once_per_key() {
        let cache = RwLock::new(HashMap::<usize, CounterHandle>::new());
        let registrations = std::sync::atomic::AtomicUsize::new(0);

        let handles: Vec<_> = (0..5)
            .map(|_| {
                cached(&cache, 7, || {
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
