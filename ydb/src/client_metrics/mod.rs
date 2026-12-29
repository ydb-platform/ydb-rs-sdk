use std::sync::Arc;
use std::time::Duration;

use ydb_grpc::ydb_proto::status_ids::StatusCode;

use crate::errors::YdbError;
use crate::grpc_wrapper::metrics_interceptor::GrpcCode;

pub(crate) mod backend;
pub(crate) mod dynamic;
pub(crate) mod endpoints;
#[cfg(feature = "metrics")]
pub(crate) mod metrics_facade;
pub(crate) mod names;
pub(crate) mod query_names;
#[cfg(test)]
pub(crate) mod test_recorder;

pub use backend::{
    Counter, Gauge, Histogram, MetricDescription, MetricLabel, MetricUnit, MetricsBackend,
};
pub use endpoints::MetricsDetail;

use backend::{CounterHandle, HistogramHandle};

/// Independent application-chosen labels for one query service operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QueryLabels<'a> {
    pub(crate) transaction_name: Option<&'a str>,
    pub(crate) query_name: Option<&'a str>,
}

impl<'a> QueryLabels<'a> {
    pub(crate) fn new(transaction_name: Option<&'a str>, query_name: Option<&'a str>) -> Self {
        Self {
            transaction_name,
            query_name,
        }
    }
}

/// SDK-owned driver name label key with its dedicated builder setter.
pub(crate) const DRIVER_NAME_LABEL_KEY: &str = "driver_name";

/// Metric names and operation label values shared by pre-registered and lazy series.
pub(crate) const CLIENT_RETRY_DURATION_METRIC: &str = "ydb.client.retry.duration";
pub(crate) const CLIENT_OPERATION_DURATION_METRIC: &str = "ydb.client.operation.duration";
pub(crate) const SESSION_POOL_COUNT_METRIC: &str = "ydb.query.session.count";
pub(crate) const OPERATION_NAME_LABEL_KEY: &str = "operation.name";
pub(crate) const OPERATION_NAME_EXECUTE_QUERY: &str = "ExecuteQuery";
pub(crate) const OPERATION_NAME_RETRY_TRANSACTION: &str = "RetryTransaction";

/// Label keys owned by SDK metric series and rejected as user static labels.
pub(crate) const RESERVED_METRIC_LABEL_KEYS: &[&str] = &[
    DRIVER_NAME_LABEL_KEY,
    "endpoint",
    "service",
    "method",
    "grpc_code",
    "direction",
    "state",
    "result",
    "reason",
    "database",
    OPERATION_NAME_LABEL_KEY,
    "query.operation",
    "ydb.query.session.pool.name",
    "ydb.query.session.state",
    "status_code",
    "query_name",
    "transaction_name",
];

/// Connection state label for the `ydb.grpc.client.connections` gauge.
///
/// The `idle` state from the metrics spec is not emitted: pool channels are created
/// with `connect_lazy`, so an idle live-socket state cannot be observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GrpcConnectionState {
    Connecting,
    Active,
}

impl GrpcConnectionState {
    /// Number of label values.
    pub(crate) const LABEL_COUNT: usize = 2;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = ["connecting", "active"];

    /// Index of the value in [`MetricsNames`](names::MetricsNames) handle
    /// arrays and in dynamic cache keys.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Connecting => 0,
            Self::Active => 1,
        }
    }

    pub(crate) fn as_label(self) -> &'static str {
        Self::LABELS[self.index()]
    }
}

/// Direction of a gRPC stream message (`ydb.grpc.client.stream.messages`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamDirection {
    Sent,
    Received,
}

impl StreamDirection {
    /// Number of label values.
    pub(crate) const LABEL_COUNT: usize = 2;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = ["sent", "received"];

    /// Index of the value in dynamic cache keys.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Sent => 0,
            Self::Received => 1,
        }
    }

    pub(crate) fn as_label(self) -> &'static str {
        Self::LABELS[self.index()]
    }
}

/// Acquire outcome for `ydb.query.session.acquire.*` metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionPoolAcquireResult {
    Ok,
    Timeout,
    Error,
    Cancelled,
}

impl SessionPoolAcquireResult {
    /// Number of label values; sizes the pre-registered
    /// `ydb.query.session.acquire.*` handle arrays in
    /// [`MetricsNames`](names::MetricsNames).
    pub(crate) const LABEL_COUNT: usize = 4;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] =
        ["ok", "timeout", "error", "cancelled"];

    pub(crate) fn index(self) -> usize {
        match self {
            Self::Ok => 0,
            Self::Timeout => 1,
            Self::Error => 2,
            Self::Cancelled => 3,
        }
    }

    /// Label of the value; used by the test recorder (production code indexes
    /// the pre-registered handle arrays via [`Self::index`]).
    #[cfg(test)]
    pub(crate) fn as_label(self) -> &'static str {
        Self::LABELS[self.index()]
    }
}

macro_rules! define_session_pool_close_reasons {
    ($( $variant:ident => ($index:literal, $label:literal, $metric:literal) ),+ $(,)?) => {
        /// Why a session was closed or retired from the pool.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum SessionPoolCloseReason {
            $($variant),+
        }

        impl SessionPoolCloseReason {
            /// Number of label values across the disjoint closed and retired families.
            pub(crate) const LABEL_COUNT: usize = [$($index),+].len();
            pub(crate) const METRIC_NAMES: [&'static str; Self::LABEL_COUNT] = [$($metric),+];
            /// Label values in [`Self::index`] order.
            pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = [$($label),+];

            pub(crate) fn index(self) -> usize {
                match self {
                    $(Self::$variant => $index),+
                }
            }

            /// Label of the value; used by the test recorder (production code indexes
            /// the pre-registered handle arrays via [`Self::index`]).
            #[cfg(test)]
            pub(crate) fn as_label(self) -> &'static str {
                Self::LABELS[self.index()]
            }
        }
    };
}

// One table drives enum variants, indices, labels, and closed/retired family names.
define_session_pool_close_reasons! {
    PoolIdleTimeout => (0, "pool_idle_timeout", "ydb.query.session.closed"),
    UsageLimit => (1, "usage_limit", "ydb.query.session.retired"),
    MaxAge => (2, "max_age", "ydb.query.session.retired"),
    PoolFull => (3, "pool_full", "ydb.query.session.retired"),
    BadSession => (4, "bad_session", "ydb.query.session.closed"),
    PoolGracefulShutdown => (5, "pool_graceful_shutdown", "ydb.query.session.closed"),
    TransportError => (6, "transport_error", "ydb.query.session.closed"),
    SessionShutdown => (7, "session_shutdown", "ydb.query.session.closed"),
    NodeShutdown => (8, "node_shutdown", "ydb.query.session.closed"),
    AttachClosed => (9, "attach_closed", "ydb.query.session.closed"),
}

/// Why an AttachSession listener terminated
/// (`ydb.query.session.attach_stream.closed`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionPoolAttachStreamCloseReason {
    SessionShutdown,
    NodeShutdown,
    StreamClosed,
    Error,
}

impl SessionPoolAttachStreamCloseReason {
    pub(crate) const LABEL_COUNT: usize = 4;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = [
        "session_shutdown",
        "node_shutdown",
        "attach_closed",
        "transport_error",
    ];

    pub(crate) fn index(self) -> usize {
        match self {
            Self::SessionShutdown => 0,
            Self::NodeShutdown => 1,
            Self::StreamClosed => 2,
            Self::Error => 3,
        }
    }

    #[cfg(test)]
    pub(crate) fn as_label(self) -> &'static str {
        Self::LABELS[self.index()]
    }
}

/// SDK operation label for the `ydb.query.*` metric series.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueryOperation {
    Exec,
    QueryRow,
    QueryResultSet,
    Query,
    ExecuteScript,
    FetchScriptResults,
    Explain,
}

impl QueryOperation {
    /// Number of label values; sizes the pre-registered `ydb.query.*` handle
    /// arrays in [`MetricsNames`](names::MetricsNames).
    pub(crate) const LABEL_COUNT: usize = 7;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = [
        "exec",
        "query_row",
        "query_result_set",
        "query",
        "execute_script",
        "fetch_script_results",
        "explain",
    ];

    pub(crate) const ALL: [Self; Self::LABEL_COUNT] = [
        Self::Exec,
        Self::QueryRow,
        Self::QueryResultSet,
        Self::Query,
        Self::ExecuteScript,
        Self::FetchScriptResults,
        Self::Explain,
    ];

    pub(crate) fn operation_name(self) -> &'static str {
        match self {
            Self::ExecuteScript => "ExecuteScript",
            Self::FetchScriptResults => "FetchScriptResults",
            _ => OPERATION_NAME_EXECUTE_QUERY,
        }
    }

    pub(crate) fn index(self) -> usize {
        match self {
            Self::Exec => 0,
            Self::QueryRow => 1,
            Self::QueryResultSet => 2,
            Self::Query => 3,
            Self::ExecuteScript => 4,
            Self::FetchScriptResults => 5,
            Self::Explain => 6,
        }
    }
}

/// Outcome label for `ydb.query.transaction.completed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueryTransactionResult {
    /// The transaction committed successfully.
    Commit,
    /// The transaction rolled back explicitly, or a business callback error
    /// was followed by a successful rollback.
    Rollback,
    /// Commit, rollback, transport, or other infrastructure processing failed.
    Error,
}

impl QueryTransactionResult {
    /// Number of label values; sizes the pre-registered
    /// `ydb.query.transaction.completed` handle array in
    /// [`MetricsNames`](names::MetricsNames).
    pub(crate) const LABEL_COUNT: usize = 3;

    /// Label values in [`Self::index`] order.
    pub(crate) const LABELS: [&'static str; Self::LABEL_COUNT] = ["commit", "rollback", "error"];

    pub(crate) fn index(self) -> usize {
        match self {
            Self::Commit => 0,
            Self::Rollback => 1,
            Self::Error => 2,
        }
    }
}

/// `status_code` label value for the error and retry series: the native
/// `Ydb.StatusIds.StatusCode` name, transport-level errors mapped to the closest
/// native status, client-side shape/conversion errors to `CLIENT_ERROR`, and
/// unknown numeric codes to `STATUS_CODE_UNSPECIFIED`.
pub(crate) fn ydb_status_code_label(error: &YdbError) -> &'static str {
    match error {
        YdbError::YdbStatusError(status) => StatusCode::try_from(status.operation_status)
            .map(|code| code.as_str_name())
            .unwrap_or(StatusCode::Unspecified.as_str_name()),
        YdbError::TransportGRPCStatus(status) => match status.code() {
            tonic::Code::DeadlineExceeded => StatusCode::Timeout.as_str_name(),
            tonic::Code::Cancelled => StatusCode::Cancelled.as_str_name(),
            tonic::Code::ResourceExhausted => StatusCode::Overloaded.as_str_name(),
            _ => StatusCode::Unavailable.as_str_name(),
        },
        YdbError::TransportDial(_) | YdbError::Transport(_) => {
            StatusCode::Unavailable.as_str_name()
        }
        YdbError::DeadlineExceeded => StatusCode::Timeout.as_str_name(),
        YdbError::Custom(_) | YdbError::Convert(_) | YdbError::NoRows => "CLIENT_ERROR",
        YdbError::InternalError(_) | YdbError::EndpointHasNoHost(_) => {
            StatusCode::GenericError.as_str_name()
        }
    }
}

/// Synchronous session pool gauge values, re-emitted by the pool at every mutation
/// site (never sampled by a timer).
///
/// The values are derived from the pool's own counters, so they are always consistent
/// with `SessionPool::stats()`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct SessionPoolGaugeSnapshot {
    /// Sessions waiting in the idle stack (`state="idle"`).
    pub idle: f64,
    /// Sessions leased to callers (`ydb.query.session.state="used"`).
    pub active: f64,
    /// CreateSession RPCs in flight (`ydb.query.session.creating`).
    pub creating: f64,
    /// Configured pool size limit (`ydb.query.session.max`).
    pub limit: f64,
    /// Callers waiting for a free session (`ydb.query.session.acquire.pending`).
    pub pending: f64,
}

impl SessionPoolGaugeSnapshot {
    /// Zero contribution used as the baseline for per-pool gauge deltas.
    pub(crate) fn zero() -> Self {
        Self {
            idle: 0.0,
            active: 0.0,
            creating: 0.0,
            limit: 0.0,
            pending: 0.0,
        }
    }

    /// Snapshot of a freshly created pool: nothing idle, active, or pending.
    pub(crate) fn initial(limit: usize) -> Self {
        Self {
            limit: limit as f64,
            ..Self::zero()
        }
    }
}

/// gRPC handles bound to one pool entry. The context retains its endpoint
/// partitions after discovery removes them from the recorder's shared index.
pub(crate) trait GrpcEndpointMetrics: Send + Sync {
    fn grpc_connections_add(&self, state: GrpcConnectionState, delta: f64);
    fn grpc_connection_establish(&self, ok: bool, duration: Duration);
    fn grpc_request(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        grpc_code: GrpcCode,
        duration: Duration,
    );
    fn grpc_stream_message(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        direction: StreamDirection,
    );
}

/// Internal component-facing access to the SDK's individual metric handles.
///
/// External backends implement [`MetricsBackend`]; component metric names and
/// label enums remain crate-private.
pub(crate) trait MetricsRecorder: Send + Sync {
    fn grpc_endpoint(&self, endpoint: &Arc<str>) -> Arc<dyn GrpcEndpointMetrics>;

    fn client_new_counter(&self) -> &CounterHandle;
    fn client_new_table_client_counter(&self) -> &CounterHandle;
    fn client_new_query_client_counter(&self) -> &CounterHandle;
    fn client_new_scheme_client_counter(&self) -> &CounterHandle;
    fn client_new_topic_client_counter(&self) -> &CounterHandle;
    fn client_query_row_counter(&self) -> &CounterHandle;
    fn client_transaction_query_row_counter(&self) -> &CounterHandle;
    fn client_transaction_exec_counter(&self) -> &CounterHandle;
    fn client_transaction_commit_counter(&self) -> &CounterHandle;
    fn client_transaction_rollback_counter(&self) -> &CounterHandle;
    fn client_retry_duration(&self) -> &HistogramHandle;
    fn client_transaction_row_query_time_histogram(&self) -> &HistogramHandle;

    /// Drop SDK-owned dynamic handles for an endpoint removed by discovery.
    /// External backends may retain the already registered series.
    /// The default no-op supports recorders without endpoint partitions.
    fn grpc_remove_endpoint(&self, _endpoint: &Arc<str>) {}

    /// Apply the delta between two snapshots of one pool's gauge contribution.
    fn session_pool_gauges(
        &self,
        _previous: SessionPoolGaugeSnapshot,
        _current: SessionPoolGaugeSnapshot,
    ) {
    }

    /// Record one acquire attempt outcome and its duration.
    fn session_pool_acquire(&self, _result: SessionPoolAcquireResult, _duration: Duration) {}

    /// Record a CreateSession(+Attach) duration (successful creations only).
    fn session_pool_session_create(&self, _duration: Duration) {}

    /// Count a successfully created session.
    fn session_pool_session_created(&self) {}

    /// Count a session close with its reason.
    fn session_pool_session_closed(&self, _reason: SessionPoolCloseReason) {}

    /// Record how long a session was leased to one caller.
    fn session_pool_session_use(&self, _duration: Duration) {}

    /// Record why an AttachSession stream listener terminated.
    fn session_pool_attach_stream_closed(&self, _reason: SessionPoolAttachStreamCloseReason) {}

    /// Record one query service operation and its duration.
    fn query_operation(
        &self,
        _transaction_name: Option<&str>,
        _operation: QueryOperation,
        _ok: bool,
        _duration: Duration,
    ) {
    }

    /// Record the status of a failed query service operation.
    /// Called right after [`Self::query_operation`] for the same operation.
    fn query_operation_error(
        &self,
        _transaction_name: Option<&str>,
        _operation: QueryOperation,
        _status_code: &'static str,
    ) {
    }

    /// Record the result size of a query service operation.
    fn query_operation_result(
        &self,
        _transaction_name: Option<&str>,
        _operation: QueryOperation,
        _rows: u64,
        _bytes: u64,
    ) {
    }

    /// Record the outcome and duration of a whole retried transaction.
    fn query_transaction(
        &self,
        _transaction_name: Option<&str>,
        _result: QueryTransactionResult,
        _duration: Duration,
    ) {
    }

    /// Record one retryable error inside a retried transaction.
    fn query_transaction_retry(&self, _transaction_name: Option<&str>, _status_code: &'static str) {
    }

    /// Record one named query service operation and its duration.
    fn query_named_operation(
        &self,
        _transaction_name: Option<&str>,
        _query_name: &str,
        _ok: bool,
        _duration: Duration,
    ) {
    }

    /// Record the status of a failed named query service operation.
    fn query_named_operation_error(
        &self,
        _transaction_name: Option<&str>,
        _query_name: &str,
        _status_code: &'static str,
    ) {
    }

    /// Record the result size of a named query service operation.
    fn query_named_operation_result(
        &self,
        _transaction_name: Option<&str>,
        _query_name: &str,
        _rows: u64,
        _bytes: u64,
    ) {
    }
}

/// Default internal [`MetricsRecorder`] implementation.
///
/// Handles are registered through the SDK [`MetricsBackend`]. With no explicit
/// backend, the `metrics` feature (enabled by default) selects the ambient facade
/// adapter; without that feature the default backend is a no-op.
#[derive(Clone)]
pub(crate) struct DefaultMetricsRecorder {
    names: Arc<names::MetricsNames>,
    metrics_detail: MetricsDetail,
}

struct DefaultGrpcEndpointMetrics {
    names: Arc<names::MetricsNames>,
    detail: GrpcEndpointDetail,
}

enum GrpcEndpointDetail {
    Basic,
    Endpoints {
        endpoint: Arc<str>,
        partitions: dynamic::GrpcEndpointPartitions,
    },
}

impl DefaultMetricsRecorder {
    /// Default recorder with an empty `MetricsTarget` (`endpoint=""`, `database=""`).
    /// Used by `ConnectionPool::default()` and internal/test components without a
    /// concrete target: empty strings are ordinary label values and never panic,
    /// while `ClientBuilder` builds its recorder via `from_parts_with_target`.
    pub(crate) fn new() -> Self {
        Self::from_parts(None, Vec::new(), None)
    }

    /// Recorder for internal auxiliary clients that must not emit SDK metrics.
    pub(crate) fn noop() -> Self {
        Self::from_parts(
            None,
            Vec::new(),
            Some(Arc::new(backend::NoopMetricsBackend)),
        )
    }

    #[cfg(test)]
    pub(crate) fn with_backend<B>(backend: B) -> Self
    where
        B: MetricsBackend + 'static,
    {
        Self::from_parts(None, Vec::new(), Some(Arc::new(backend)))
    }

    pub(crate) fn from_parts(
        driver_name: Option<String>,
        extra_labels: Vec<(String, String)>,
        backend: Option<Arc<dyn MetricsBackend>>,
    ) -> Self {
        Self::from_parts_with_target(
            driver_name,
            extra_labels,
            names::MetricsTarget::default(),
            backend,
        )
    }

    pub(crate) fn from_parts_with_target(
        driver_name: Option<String>,
        extra_labels: Vec<(String, String)>,
        target: names::MetricsTarget,
        backend: Option<Arc<dyn MetricsBackend>>,
    ) -> Self {
        let base = names::base_labels(driver_name, extra_labels);
        let backend = backend.unwrap_or_else(default_backend);
        Self {
            names: Arc::new(names::MetricsNames::new_with_target(base, target, backend)),
            metrics_detail: MetricsDetail::default(),
        }
    }

    pub(crate) fn with_metrics_detail(mut self, detail: MetricsDetail) -> Self {
        self.metrics_detail = detail;
        self
    }

    fn query_transaction_handles(
        &self,
        transaction_name: &str,
    ) -> Arc<dynamic::QueryTransactionHandles> {
        let canonical = query_names::canonical_transaction_name(transaction_name);
        self.names.dynamic.query_handles.transaction(canonical, || {
            Arc::new(dynamic::QueryTransactionHandles {
                transaction_name: Arc::from(canonical),
                terminal: Default::default(),
                #[cfg(test)]
                before_terminal_handles: None,
                operations: Default::default(),
                errors: Default::default(),
            })
        })
    }

    fn query_terminal_handles<'a>(
        &self,
        handles: &'a dynamic::QueryTransactionHandles,
    ) -> &'a dynamic::QueryTerminalHandles {
        #[cfg(test)]
        if let Some(hook) = &handles.before_terminal_handles {
            hook();
        }
        handles.terminal.get_or_init(|| {
            let canonical = handles.transaction_name.as_ref();
            let labels = |dynamic| self.transaction_name_labels(canonical, dynamic);
            let transactions_total = std::array::from_fn(|index| {
                self.names.counter(
                    "ydb.query.transaction.completed",
                    MetricUnit::Count,
                    names::QUERY_TRANSACTIONS_TOTAL_DESCRIPTION,
                    &labels(vec![MetricLabel::new(
                        "result",
                        QueryTransactionResult::LABELS[index],
                    )]),
                )
            });
            let duration_labels = names::with_transaction_name(
                self.names
                    .client_operation_labels(OPERATION_NAME_RETRY_TRANSACTION, Vec::new()),
                canonical,
            );
            let duration = self.names.histogram(
                CLIENT_RETRY_DURATION_METRIC,
                MetricUnit::Seconds,
                names::QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION,
                &duration_labels,
            );
            dynamic::QueryTerminalHandles {
                transactions_total,
                duration,
                retries: Default::default(),
            }
        })
    }

    fn query_operation_series(
        &self,
        handles: &dynamic::QueryTransactionHandles,
        operation: QueryOperation,
    ) -> Arc<dynamic::QueryOperationSeries> {
        let operation_index = operation.index();
        dynamic::cached(&handles.operations, &operation_index, || {
            let labels = |dynamic: Vec<MetricLabel>| {
                names::with_transaction_name(
                    self.names.query_operation_labels(operation, dynamic),
                    &handles.transaction_name,
                )
            };
            Arc::new(dynamic::QueryOperationSeries {
                operations_total: std::array::from_fn(|result| {
                    self.names.counter(
                        "ydb.query.operation.completed",
                        MetricUnit::Count,
                        names::QUERY_OPERATIONS_TOTAL_DESCRIPTION,
                        &labels(vec![MetricLabel::new(
                            "result",
                            names::QUERY_RESULT_LABELS[result],
                        )]),
                    )
                }),
                duration: self.names.histogram(
                    "ydb.query.operation.duration",
                    MetricUnit::Seconds,
                    names::QUERY_OPERATION_DURATION_SECONDS_DESCRIPTION,
                    &labels(Vec::new()),
                ),
                result_rows: self.names.histogram(
                    "ydb.query.operation.result.rows",
                    MetricUnit::Count,
                    names::QUERY_RESULT_ROWS_DESCRIPTION,
                    &labels(Vec::new()),
                ),
                result_bytes: self.names.histogram(
                    "ydb.query.operation.result.bytes",
                    MetricUnit::Bytes,
                    names::QUERY_RESULT_BYTES_DESCRIPTION,
                    &labels(Vec::new()),
                ),
            })
        })
    }

    fn transaction_name_labels(
        &self,
        transaction_name: &str,
        dynamic: Vec<MetricLabel>,
    ) -> Vec<MetricLabel> {
        names::with_transaction_name(self.names.dynamic_labels(dynamic), transaction_name)
    }

    fn query_named_handles(
        &self,
        transaction_name: Option<&str>,
        query_name: &str,
    ) -> Arc<dynamic::QueryNamedHandles> {
        let transaction_handles = transaction_name.map(|name| self.query_transaction_handles(name));
        let transaction_name = transaction_handles
            .as_ref()
            .map_or("", |handles| handles.transaction_name.as_ref());
        let canonical = query_names::canonical_query_name(query_name);
        self.names
            .dynamic
            .query_handles
            .named(transaction_name, canonical, || {
                let labels = || self.query_name_labels(transaction_name, canonical, Vec::new());
                let duration = self.names.histogram(
                    "ydb.query.named.operation.duration",
                    MetricUnit::Seconds,
                    names::QUERY_NAMED_OPERATION_DURATION_SECONDS_DESCRIPTION,
                    &labels(),
                );
                let result_rows = self.names.histogram(
                    "ydb.query.named.result.rows",
                    MetricUnit::Count,
                    names::QUERY_NAMED_RESULT_ROWS_DESCRIPTION,
                    &labels(),
                );
                let result_bytes = self.names.histogram(
                    "ydb.query.named.result.bytes",
                    MetricUnit::Bytes,
                    names::QUERY_NAMED_RESULT_BYTES_DESCRIPTION,
                    &labels(),
                );
                Arc::new(dynamic::QueryNamedHandles {
                    transaction_name: Arc::from(transaction_name),
                    query_name: Arc::from(canonical),
                    operations: Default::default(),
                    duration,
                    errors: Default::default(),
                    result_rows,
                    result_bytes,
                })
            })
    }

    fn query_name_labels(
        &self,
        transaction_name: &str,
        query_name: &str,
        mut dynamic: Vec<MetricLabel>,
    ) -> Vec<MetricLabel> {
        dynamic.insert(0, MetricLabel::new("query_name", query_name.to_string()));
        self.transaction_name_labels(transaction_name, dynamic)
    }
}

impl Default for DefaultMetricsRecorder {
    fn default() -> Self {
        Self::new()
    }
}

fn default_backend() -> Arc<dyn MetricsBackend> {
    #[cfg(feature = "metrics")]
    {
        Arc::new(metrics_facade::MetricsFacadeBackend::ambient())
    }
    #[cfg(not(feature = "metrics"))]
    {
        Arc::new(backend::NoopMetricsBackend)
    }
}

impl MetricsRecorder for DefaultMetricsRecorder {
    fn grpc_endpoint(&self, endpoint: &Arc<str>) -> Arc<dyn GrpcEndpointMetrics> {
        let detail = match self.metrics_detail {
            MetricsDetail::Basic => GrpcEndpointDetail::Basic,
            MetricsDetail::Endpoints => GrpcEndpointDetail::Endpoints {
                endpoint: Arc::clone(endpoint),
                partitions: self.names.dynamic.grpc.endpoint_partitions(endpoint),
            },
        };
        Arc::new(DefaultGrpcEndpointMetrics {
            names: Arc::clone(&self.names),
            detail,
        })
    }

    fn client_new_counter(&self) -> &CounterHandle {
        &self.names.client_new_counter
    }

    fn client_new_table_client_counter(&self) -> &CounterHandle {
        &self.names.client_new_table_client_counter
    }

    fn client_new_query_client_counter(&self) -> &CounterHandle {
        &self.names.client_new_query_client_counter
    }

    fn client_new_scheme_client_counter(&self) -> &CounterHandle {
        &self.names.client_new_scheme_client_counter
    }

    fn client_new_topic_client_counter(&self) -> &CounterHandle {
        &self.names.client_new_topic_client_counter
    }

    fn client_query_row_counter(&self) -> &CounterHandle {
        &self.names.client_query_row_counter
    }

    fn client_transaction_query_row_counter(&self) -> &CounterHandle {
        &self.names.client_transaction_query_row_counter
    }

    fn client_transaction_exec_counter(&self) -> &CounterHandle {
        &self.names.client_transaction_exec_counter
    }

    fn client_transaction_commit_counter(&self) -> &CounterHandle {
        &self.names.client_transaction_commit_counter
    }

    fn client_transaction_rollback_counter(&self) -> &CounterHandle {
        &self.names.client_transaction_rollback_counter
    }

    fn client_retry_duration(&self) -> &HistogramHandle {
        &self.names.client_retry_duration
    }

    fn client_transaction_row_query_time_histogram(&self) -> &HistogramHandle {
        &self.names.client_transaction_row_query_time_histogram
    }

    fn grpc_remove_endpoint(&self, endpoint: &Arc<str>) {
        self.names.dynamic.grpc.remove_endpoint(endpoint);
    }

    fn session_pool_gauges(
        &self,
        previous: SessionPoolGaugeSnapshot,
        current: SessionPoolGaugeSnapshot,
    ) {
        self.names
            .session_pool_sessions_idle
            .increment(current.idle - previous.idle);
        self.names
            .session_pool_sessions_active
            .increment(current.active - previous.active);
        self.names
            .session_pool_sessions_creating
            .increment(current.creating - previous.creating);
        self.names
            .session_pool_size_limit
            .increment(current.limit - previous.limit);
        self.names
            .session_pool_pending_requests
            .increment(current.pending - previous.pending);
    }

    fn session_pool_acquire(&self, result: SessionPoolAcquireResult, duration: Duration) {
        self.names.session_pool_acquire_total[result.index()].increment(1);
        self.names.session_pool_acquire_seconds[result.index()].record(duration.as_secs_f64());
    }

    fn session_pool_session_create(&self, duration: Duration) {
        self.names
            .session_pool_session_create_seconds
            .record(duration.as_secs_f64());
    }

    fn session_pool_session_created(&self) {
        self.names.session_pool_sessions_created_total.increment(1);
    }

    fn session_pool_session_closed(&self, reason: SessionPoolCloseReason) {
        self.names.session_pool_sessions_closed_total[reason.index()].increment(1);
    }

    fn session_pool_session_use(&self, duration: Duration) {
        self.names
            .session_pool_session_use_seconds
            .record(duration.as_secs_f64());
    }

    fn session_pool_attach_stream_closed(&self, reason: SessionPoolAttachStreamCloseReason) {
        self.names.session_pool_attach_stream_closed_total[reason.index()].increment(1);
    }

    fn query_operation(
        &self,
        transaction_name: Option<&str>,
        operation: QueryOperation,
        ok: bool,
        duration: Duration,
    ) {
        if let Some(transaction_name) = transaction_name {
            let handles = self.query_transaction_handles(transaction_name);
            let series = self.query_operation_series(&handles, operation);
            series.operations_total[usize::from(!ok)].increment(1);
            series.duration.record(duration.as_secs_f64());
            return;
        }

        self.names.query_operations_total[operation.index()][usize::from(!ok)].increment(1);
        self.names.query_operation_duration_seconds[operation.index()]
            .record(duration.as_secs_f64());
    }

    fn query_operation_error(
        &self,
        transaction_name: Option<&str>,
        operation: QueryOperation,
        status_code: &'static str,
    ) {
        let key = (operation.index(), status_code);
        if let Some(transaction_name) = transaction_name {
            let handles = self.query_transaction_handles(transaction_name);
            dynamic::cached(&handles.errors, &key, || {
                let labels = names::with_transaction_name(
                    self.names.query_operation_labels(
                        operation,
                        vec![MetricLabel::new("status_code", status_code)],
                    ),
                    &handles.transaction_name,
                );
                self.names.counter(
                    "ydb.query.operation.failed",
                    MetricUnit::Count,
                    names::QUERY_ERRORS_TOTAL_DESCRIPTION,
                    &labels,
                )
            })
            .increment(1);
            return;
        }

        dynamic::cached(&self.names.dynamic.query_errors, &key, || {
            let labels = names::with_transaction_name(
                self.names.query_operation_labels(
                    operation,
                    vec![MetricLabel::new("status_code", status_code)],
                ),
                "",
            );
            self.names.counter(
                "ydb.query.operation.failed",
                MetricUnit::Count,
                names::QUERY_ERRORS_TOTAL_DESCRIPTION,
                &labels,
            )
        })
        .increment(1);
    }

    fn query_operation_result(
        &self,
        transaction_name: Option<&str>,
        operation: QueryOperation,
        rows: u64,
        bytes: u64,
    ) {
        if let Some(transaction_name) = transaction_name {
            let handles = self.query_transaction_handles(transaction_name);
            let series = self.query_operation_series(&handles, operation);
            series.result_rows.record(rows as f64);
            series.result_bytes.record(bytes as f64);
            return;
        }

        self.names.query_result_rows[operation.index()].record(rows as f64);
        self.names.query_result_bytes[operation.index()].record(bytes as f64);
    }

    fn query_transaction(
        &self,
        transaction_name: Option<&str>,
        result: QueryTransactionResult,
        duration: Duration,
    ) {
        if let Some(transaction_name) = transaction_name {
            let handles = self.query_transaction_handles(transaction_name);
            let terminal = self.query_terminal_handles(&handles);
            terminal.transactions_total[result.index()].increment(1);
            terminal.duration.record(duration.as_secs_f64());
            return;
        }

        self.names.query_transactions_total[result.index()].increment(1);
        self.names
            .query_transaction_retry_duration
            .record(duration.as_secs_f64());
    }

    fn query_transaction_retry(&self, transaction_name: Option<&str>, status_code: &'static str) {
        if let Some(transaction_name) = transaction_name {
            let handles = self.query_transaction_handles(transaction_name);
            let terminal = self.query_terminal_handles(&handles);
            dynamic::cached(&terminal.retries, &status_code, || {
                let labels = self.transaction_name_labels(
                    &handles.transaction_name,
                    vec![MetricLabel::new("status_code", status_code)],
                );
                self.names.counter(
                    "ydb.query.transaction.retry.started",
                    MetricUnit::Count,
                    names::QUERY_TRANSACTION_RETRIES_TOTAL_DESCRIPTION,
                    &labels,
                )
            })
            .increment(1);
            return;
        }

        dynamic::cached(&self.names.dynamic.query_tx_retries, &status_code, || {
            let labels = self
                .transaction_name_labels("", vec![MetricLabel::new("status_code", status_code)]);
            self.names.counter(
                "ydb.query.transaction.retry.started",
                MetricUnit::Count,
                names::QUERY_TRANSACTION_RETRIES_TOTAL_DESCRIPTION,
                &labels,
            )
        })
        .increment(1);
    }

    fn query_named_operation(
        &self,
        transaction_name: Option<&str>,
        query_name: &str,
        ok: bool,
        duration: Duration,
    ) {
        let handles = self.query_named_handles(transaction_name, query_name);
        let result = usize::from(!ok);
        dynamic::cached(&handles.operations, &result, || {
            let labels = self.query_name_labels(
                &handles.transaction_name,
                &handles.query_name,
                vec![MetricLabel::new(
                    "result",
                    names::QUERY_RESULT_LABELS[result],
                )],
            );
            self.names.counter(
                "ydb.query.named.operation.completed",
                MetricUnit::Count,
                names::QUERY_NAMED_OPERATIONS_TOTAL_DESCRIPTION,
                &labels,
            )
        })
        .increment(1);
        handles.duration.record(duration.as_secs_f64());
    }

    fn query_named_operation_error(
        &self,
        transaction_name: Option<&str>,
        query_name: &str,
        status_code: &'static str,
    ) {
        let handles = self.query_named_handles(transaction_name, query_name);
        dynamic::cached(&handles.errors, &status_code, || {
            let labels = self.query_name_labels(
                &handles.transaction_name,
                &handles.query_name,
                vec![MetricLabel::new("status_code", status_code)],
            );
            self.names.counter(
                "ydb.query.named.operation.failed",
                MetricUnit::Count,
                names::QUERY_NAMED_ERRORS_TOTAL_DESCRIPTION,
                &labels,
            )
        })
        .increment(1);
    }

    fn query_named_operation_result(
        &self,
        transaction_name: Option<&str>,
        query_name: &str,
        rows: u64,
        bytes: u64,
    ) {
        let handles = self.query_named_handles(transaction_name, query_name);
        handles.result_rows.record(rows as f64);
        handles.result_bytes.record(bytes as f64);
    }
}

impl DefaultGrpcEndpointMetrics {
    fn grpc_labels(&self, mut dynamic: Vec<MetricLabel>) -> Vec<MetricLabel> {
        if let GrpcEndpointDetail::Endpoints { endpoint, .. } = &self.detail {
            dynamic.insert(0, MetricLabel::new("endpoint", endpoint.to_string()));
        }
        self.names.dynamic_labels(dynamic)
    }

    fn partitions(&self) -> Option<&dynamic::GrpcEndpointPartitions> {
        match &self.detail {
            GrpcEndpointDetail::Basic => None,
            GrpcEndpointDetail::Endpoints { partitions, .. } => Some(partitions),
        }
    }
}

impl GrpcEndpointMetrics for DefaultGrpcEndpointMetrics {
    fn grpc_connections_add(&self, state: GrpcConnectionState, delta: f64) {
        dynamic::cached_with_partition(
            &self.names.dynamic.grpc.grpc_connections,
            self.partitions()
                .map(|partitions| &partitions.grpc_connections),
            &state.index(),
            || {
                let labels = self.grpc_labels(vec![MetricLabel::new("state", state.as_label())]);
                self.names.gauge(
                    "ydb.grpc.client.connections",
                    MetricUnit::Count,
                    "ydb gRPC connection pool entries by state",
                    &labels,
                )
            },
        )
        .increment(delta);
    }

    fn grpc_connection_establish(&self, ok: bool, duration: Duration) {
        dynamic::cached_with_partition(
            &self.names.dynamic.grpc.grpc_connection_establish,
            self.partitions()
                .map(|partitions| &partitions.grpc_connection_establish),
            &ok,
            || {
                let labels = self.grpc_labels(vec![MetricLabel::new(
                    "result",
                    if ok { "ok" } else { "error" },
                )]);
                self.names.histogram(
                    "ydb.grpc.client.connection.establish.duration",
                    MetricUnit::Seconds,
                    "ydb gRPC connection establishment duration by result",
                    &labels,
                )
            },
        )
        .record(duration.as_secs_f64());
    }

    fn grpc_request(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        grpc_code: GrpcCode,
        duration: Duration,
    ) {
        dynamic::cached_path_with_partition(
            &self.names.dynamic.grpc.grpc_requests,
            self.partitions()
                .map(|partitions| &partitions.grpc_requests),
            service,
            method,
            grpc_code,
            || {
                let labels = self.grpc_labels(vec![
                    MetricLabel::new("service", service.to_string()),
                    MetricLabel::new("method", method.to_string()),
                    MetricLabel::new("grpc_code", grpc_code.as_label()),
                ]);
                self.names.counter(
                    "ydb.grpc.client.requests",
                    MetricUnit::Count,
                    "ydb gRPC requests by status",
                    &labels,
                )
            },
        )
        .increment(1);

        // No `grpc_code` label in this series: it must not share a cache key
        // with `ydb.grpc.client.requests`, or each observation would be recorded
        // through both handles.
        dynamic::cached_path_with_partition(
            &self.names.dynamic.grpc.grpc_request_duration,
            self.partitions()
                .map(|partitions| &partitions.grpc_request_duration),
            service,
            method,
            (),
            || {
                let labels = self.grpc_labels(vec![
                    MetricLabel::new("service", service.to_string()),
                    MetricLabel::new("method", method.to_string()),
                ]);
                self.names.histogram(
                    "ydb.grpc.client.request.duration",
                    MetricUnit::Seconds,
                    "ydb gRPC request duration",
                    &labels,
                )
            },
        )
        .record(duration.as_secs_f64());

        if grpc_code != GrpcCode::Ok {
            dynamic::cached_with_partition(
                &self.names.dynamic.grpc.grpc_errors,
                self.partitions().map(|partitions| &partitions.grpc_errors),
                &grpc_code,
                || {
                    let labels =
                        self.grpc_labels(vec![MetricLabel::new("grpc_code", grpc_code.as_label())]);
                    self.names.counter(
                        "ydb.grpc.client.errors",
                        MetricUnit::Count,
                        "ydb gRPC transport errors by status",
                        &labels,
                    )
                },
            )
            .increment(1);
        }
    }

    fn grpc_stream_message(
        &self,
        service: &Arc<str>,
        method: &Arc<str>,
        direction: StreamDirection,
    ) {
        dynamic::cached_path_with_partition(
            &self.names.dynamic.grpc.grpc_stream_messages,
            self.partitions()
                .map(|partitions| &partitions.grpc_stream_messages),
            service,
            method,
            direction.index(),
            || {
                let labels = self.grpc_labels(vec![
                    MetricLabel::new("service", service.to_string()),
                    MetricLabel::new("method", method.to_string()),
                    MetricLabel::new("direction", direction.as_label()),
                ]);
                self.names.counter(
                    "ydb.grpc.client.stream.messages",
                    MetricUnit::Count,
                    "ydb gRPC stream messages by direction",
                    &labels,
                )
            },
        )
        .increment(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn arc_key(value: &str) -> Arc<str> {
        Arc::from(value)
    }

    #[test]
    fn query_labels_keep_transaction_and_query_names_independent() {
        let labels = QueryLabels::new(Some("transfer"), Some("debit_account"));
        assert_eq!(labels.transaction_name, Some("transfer"));
        assert_eq!(labels.query_name, Some("debit_account"));

        let unnamed = QueryLabels::default();
        assert_eq!((unnamed.transaction_name, unnamed.query_name), (None, None));
    }

    #[test]
    fn otel_reason_labels_distinguish_close_retire_and_attach_transport_events() {
        assert_eq!(
            SessionPoolCloseReason::LABELS.as_slice(),
            [
                "pool_idle_timeout",
                "usage_limit",
                "max_age",
                "pool_full",
                "bad_session",
                "pool_graceful_shutdown",
                "transport_error",
                "session_shutdown",
                "node_shutdown",
                "attach_closed",
            ]
            .as_slice()
        );
        assert_eq!(
            SessionPoolAttachStreamCloseReason::LABELS.as_slice(),
            [
                "session_shutdown",
                "node_shutdown",
                "attach_closed",
                "transport_error",
            ]
            .as_slice()
        );
    }

    #[cfg(not(feature = "metrics"))]
    #[test]
    fn default_backend_without_metrics_feature_is_noop() {
        let backend = default_backend();
        let description =
            MetricDescription::new("noop_test", MetricUnit::Count, "No-op backend test");

        backend.register_counter(&description, &[]).increment(1);
        let gauge = backend.register_gauge(&description, &[]);
        gauge.increment(1.0);
        gauge.decrement(0.5);
        gauge.set(2.0);
        backend.register_histogram(&description, &[]).record(1.0);
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum CapturedMetricKind {
        Counter,
        Gauge,
        Histogram,
    }

    #[derive(Clone)]
    struct CapturedMetric {
        name: String,
        kind: CapturedMetricKind,
        unit: MetricUnit,
        description: String,
        labels: Vec<(String, String)>,
    }

    /// Minimal SDK backend capturing counter/gauge/histogram registrations.
    #[derive(Clone, Default)]
    struct CaptureRecorder {
        registered: Arc<Mutex<Vec<CapturedMetric>>>,
    }

    impl CaptureRecorder {
        fn push(
            &self,
            kind: CapturedMetricKind,
            description: &MetricDescription,
            labels: &[MetricLabel],
        ) {
            let labels = labels
                .iter()
                .map(|label| (label.key().to_string(), label.value().to_string()))
                .collect();
            self.registered.lock().unwrap().push(CapturedMetric {
                name: description.name().to_string(),
                kind,
                unit: description.unit(),
                description: description.description().to_string(),
                labels,
            });
        }

        fn registered(&self) -> Vec<CapturedMetric> {
            self.registered.lock().unwrap().clone()
        }

        fn count(&self, name: &str) -> usize {
            self.registered()
                .iter()
                .filter(|metric| metric.name == name)
                .count()
        }

        fn label_of_last(&self, name: &str, key: &str) -> Option<String> {
            self.registered()
                .iter()
                .rev()
                .find(|metric| metric.name == name)?
                .labels
                .iter()
                .find(|(candidate, _)| candidate == key)
                .map(|(_, value)| value.clone())
        }
    }

    impl MetricsBackend for CaptureRecorder {
        fn register_counter(
            &self,
            description: &MetricDescription,
            labels: &[MetricLabel],
        ) -> Arc<dyn Counter> {
            self.push(CapturedMetricKind::Counter, description, labels);
            backend::noop_counter()
        }

        fn register_gauge(
            &self,
            description: &MetricDescription,
            labels: &[MetricLabel],
        ) -> Arc<dyn Gauge> {
            self.push(CapturedMetricKind::Gauge, description, labels);
            backend::noop_gauge()
        }

        fn register_histogram(
            &self,
            description: &MetricDescription,
            labels: &[MetricLabel],
        ) -> Arc<dyn Histogram> {
            self.push(CapturedMetricKind::Histogram, description, labels);
            backend::noop_histogram()
        }
    }

    #[test]
    fn named_and_unnamed_rows_share_metadata_and_label_keys() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);

        recorder.query_operation_error(None, QueryOperation::Exec, "ABORTED");
        recorder.query_transaction_retry(None, "ABORTED");
        recorder.query_named_operation(None, "step", true, Duration::from_millis(1));
        recorder.query_named_operation_error(None, "step", "ABORTED");
        recorder.query_operation(
            Some("transfer"),
            QueryOperation::Exec,
            true,
            Duration::from_millis(1),
        );
        recorder.query_operation_error(Some("transfer"), QueryOperation::Exec, "ABORTED");
        recorder.query_transaction(
            Some("transfer"),
            QueryTransactionResult::Commit,
            Duration::from_millis(1),
        );
        recorder.query_transaction_retry(Some("transfer"), "ABORTED");
        recorder.query_named_operation(Some("transfer"), "step", true, Duration::from_millis(1));
        recorder.query_named_operation_error(Some("transfer"), "step", "ABORTED");

        let registered = capture.registered();
        let mut mismatches = Vec::new();
        for name in [
            "ydb.query.operation.completed",
            "ydb.query.operation.duration",
            "ydb.query.operation.result.rows",
            "ydb.query.operation.result.bytes",
            "ydb.query.transaction.completed",
            "ydb.client.retry.duration",
            "ydb.query.operation.failed",
            "ydb.query.transaction.retry.started",
            "ydb.query.named.operation.completed",
            "ydb.query.named.operation.duration",
            "ydb.query.named.operation.failed",
            "ydb.query.named.result.rows",
            "ydb.query.named.result.bytes",
        ] {
            let find = |transaction_name: &str| {
                registered
                    .iter()
                    .find(|metric| {
                        metric.name == name
                            && metric.labels.iter().any(|(key, value)| {
                                key == "transaction_name" && value == transaction_name
                            })
                    })
                    .unwrap_or_else(|| panic!("missing {name} row for {transaction_name:?}"))
            };
            let unnamed = find("");
            let named = find("transfer");
            let keys = |metric: &CapturedMetric| {
                metric
                    .labels
                    .iter()
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>()
            };
            if unnamed.unit != named.unit {
                mismatches.push(format!(
                    "{name}: unit {:?} != {:?}",
                    unnamed.unit, named.unit
                ));
            }
            if unnamed.description != named.description {
                mismatches.push(format!(
                    "{name}: description {:?} != {:?}",
                    unnamed.description, named.description
                ));
            }
            if keys(unnamed) != keys(named) {
                mismatches.push(format!(
                    "{name}: label keys {:?} != {:?}",
                    keys(unnamed),
                    keys(named)
                ));
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:#?}");
    }

    #[test]
    fn reserved_label_keys_cover_all_registered_sdk_series() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder = DefaultMetricsRecorder::from_parts(
            None,
            Vec::new(),
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        )
        .with_metrics_detail(MetricsDetail::Endpoints);

        recorder
            .grpc_endpoint(&arc_key("host:2135"))
            .grpc_connections_add(GrpcConnectionState::Active, 1.0);
        recorder
            .grpc_endpoint(&arc_key("host:2135"))
            .grpc_connection_establish(true, Duration::from_millis(1));
        recorder.grpc_endpoint(&arc_key("host:2135")).grpc_request(
            &arc_key("Ydb.Query.V1.QueryService"),
            &arc_key("ExecuteQuery"),
            crate::grpc_wrapper::metrics_interceptor::GrpcCode::Ok,
            Duration::from_millis(1),
        );
        recorder
            .grpc_endpoint(&arc_key("host:2135"))
            .grpc_stream_message(
                &arc_key("Ydb.Query.V1.QueryService"),
                &arc_key("ExecuteQuery"),
                StreamDirection::Sent,
            );
        recorder.query_operation_error(None, QueryOperation::Exec, "ABORTED");
        recorder.query_named_operation(None, "named_query", true, Duration::from_millis(1));
        recorder.query_named_operation_error(None, "named_query", "ABORTED");
        recorder.query_named_operation_result(None, "named_query", 1, 1);
        recorder.query_operation(
            Some("transfer"),
            QueryOperation::Exec,
            true,
            Duration::from_millis(1),
        );
        recorder.query_operation_error(Some("transfer"), QueryOperation::Exec, "ABORTED");
        recorder.query_operation_result(Some("transfer"), QueryOperation::Exec, 1, 1);
        recorder.query_transaction(
            Some("transfer"),
            QueryTransactionResult::Commit,
            Duration::from_millis(1),
        );
        recorder.query_transaction_retry(Some("transfer"), "ABORTED");
        recorder.query_named_operation(
            Some("transfer"),
            "named_query",
            true,
            Duration::from_millis(1),
        );
        recorder.query_named_operation_error(Some("transfer"), "named_query", "ABORTED");
        recorder.query_named_operation_result(Some("transfer"), "named_query", 1, 1);

        let registered_keys: std::collections::BTreeSet<String> = capture
            .registered()
            .into_iter()
            .flat_map(|metric| metric.labels)
            .map(|(key, _)| key)
            .collect();
        let reserved_keys: std::collections::BTreeSet<String> = RESERVED_METRIC_LABEL_KEYS
            .iter()
            .map(|key| (*key).to_string())
            .collect();
        assert_eq!(
            registered_keys, reserved_keys,
            "every registered SDK label key must be reserved, with no stale reserved keys"
        );
    }

    pub(crate) fn full_catalog_expectations() -> Vec<(&'static str, CapturedMetricKind, MetricUnit)>
    {
        use CapturedMetricKind::{Counter, Gauge, Histogram};

        vec![
            ("ydb.client.driver.created", Counter, MetricUnit::Count),
            ("ydb.client.table.created", Counter, MetricUnit::Count),
            ("ydb.client.query.created", Counter, MetricUnit::Count),
            ("ydb.client.scheme.created", Counter, MetricUnit::Count),
            ("ydb.client.topic.created", Counter, MetricUnit::Count),
            ("ydb.client.query.row.calls", Counter, MetricUnit::Count),
            (
                "ydb.client.transaction.query.row.calls",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.client.transaction.exec.calls",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.client.transaction.commit.calls",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.client.transaction.rollback.calls",
                Counter,
                MetricUnit::Count,
            ),
            ("ydb.client.retry.duration", Histogram, MetricUnit::Seconds),
            (
                "ydb.client.operation.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            ("ydb.query.session.count", Gauge, MetricUnit::Count),
            ("ydb.query.session.creating", Gauge, MetricUnit::Count),
            ("ydb.query.session.max", Gauge, MetricUnit::Count),
            (
                "ydb.query.session.acquire.pending",
                Gauge,
                MetricUnit::Count,
            ),
            (
                "ydb.query.session.acquire.completed",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.query.session.acquire.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            (
                "ydb.query.session.create_time",
                Histogram,
                MetricUnit::Seconds,
            ),
            ("ydb.query.session.created", Counter, MetricUnit::Count),
            ("ydb.query.session.closed", Counter, MetricUnit::Count),
            ("ydb.query.session.retired", Counter, MetricUnit::Count),
            (
                "ydb.query.session.use.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            (
                "ydb.query.session.attach_stream.closed",
                Counter,
                MetricUnit::Count,
            ),
            ("ydb.query.operation.completed", Counter, MetricUnit::Count),
            (
                "ydb.query.operation.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            (
                "ydb.query.operation.result.rows",
                Histogram,
                MetricUnit::Count,
            ),
            (
                "ydb.query.operation.result.bytes",
                Histogram,
                MetricUnit::Bytes,
            ),
            (
                "ydb.query.transaction.completed",
                Counter,
                MetricUnit::Count,
            ),
            ("ydb.query.operation.failed", Counter, MetricUnit::Count),
            (
                "ydb.query.transaction.retry.started",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.query.named.operation.completed",
                Counter,
                MetricUnit::Count,
            ),
            (
                "ydb.query.named.operation.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            (
                "ydb.query.named.operation.failed",
                Counter,
                MetricUnit::Count,
            ),
            ("ydb.query.named.result.rows", Histogram, MetricUnit::Count),
            ("ydb.query.named.result.bytes", Histogram, MetricUnit::Bytes),
            ("ydb.grpc.client.connections", Gauge, MetricUnit::Count),
            (
                "ydb.grpc.client.connection.establish.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            ("ydb.grpc.client.requests", Counter, MetricUnit::Count),
            (
                "ydb.grpc.client.request.duration",
                Histogram,
                MetricUnit::Seconds,
            ),
            ("ydb.grpc.client.errors", Counter, MetricUnit::Count),
            (
                "ydb.grpc.client.stream.messages",
                Counter,
                MetricUnit::Count,
            ),
        ]
    }

    fn expected_catalog_label_keys(metric: &CapturedMetric) -> Vec<&'static str> {
        let mut keys = vec!["driver_name"];
        match metric.name.as_str() {
            "ydb.client.retry.duration" => {
                keys.extend(["database", "endpoint", "operation.name"]);
                if metric
                    .labels
                    .iter()
                    .any(|(key, value)| key == "operation.name" && value == "RetryTransaction")
                {
                    keys.push("transaction_name");
                }
            }
            "ydb.client.operation.duration" => {
                keys.extend(["database", "endpoint", "operation.name"]);
            }
            "ydb.query.session.count" => {
                keys.extend(["ydb.query.session.pool.name", "ydb.query.session.state"]);
            }
            "ydb.query.session.creating"
            | "ydb.query.session.max"
            | "ydb.query.session.acquire.pending"
            | "ydb.query.session.create_time"
            | "ydb.query.session.created"
            | "ydb.query.session.use.duration" => {
                keys.push("ydb.query.session.pool.name");
            }
            "ydb.query.session.acquire.completed" | "ydb.query.session.acquire.duration" => {
                keys.extend(["ydb.query.session.pool.name", "result"]);
            }
            "ydb.query.session.closed"
            | "ydb.query.session.retired"
            | "ydb.query.session.attach_stream.closed" => {
                keys.extend(["ydb.query.session.pool.name", "reason"]);
            }
            "ydb.query.operation.completed" => {
                keys.extend([
                    "operation.name",
                    "query.operation",
                    "result",
                    "transaction_name",
                ]);
            }
            "ydb.query.operation.duration"
            | "ydb.query.operation.result.rows"
            | "ydb.query.operation.result.bytes" => {
                keys.extend(["operation.name", "query.operation", "transaction_name"]);
            }
            "ydb.query.transaction.completed" => {
                keys.extend(["result", "transaction_name"]);
            }
            "ydb.query.operation.failed" => {
                keys.extend([
                    "operation.name",
                    "query.operation",
                    "status_code",
                    "transaction_name",
                ]);
            }
            "ydb.query.transaction.retry.started" => {
                keys.extend(["status_code", "transaction_name"]);
            }
            "ydb.query.named.operation.completed" => {
                keys.extend(["query_name", "result", "transaction_name"]);
            }
            "ydb.query.named.operation.duration"
            | "ydb.query.named.result.rows"
            | "ydb.query.named.result.bytes" => {
                keys.extend(["query_name", "transaction_name"]);
            }
            "ydb.query.named.operation.failed" => {
                keys.extend(["query_name", "status_code", "transaction_name"]);
            }
            "ydb.grpc.client.connections" => keys.push("state"),
            "ydb.grpc.client.connection.establish.duration" => keys.push("result"),
            "ydb.grpc.client.requests" => keys.extend(["service", "method", "grpc_code"]),
            "ydb.grpc.client.request.duration" => keys.extend(["service", "method"]),
            "ydb.grpc.client.errors" => keys.push("grpc_code"),
            "ydb.grpc.client.stream.messages" => {
                keys.extend(["service", "method", "direction"]);
            }
            _ => {}
        }
        keys
    }

    #[test]
    fn full_metric_catalog_matches_otel_mapping_without_legacy_names() {
        assert_eq!(
            QueryOperation::ExecuteScript.operation_name(),
            "ExecuteScript"
        );
        assert_eq!(
            QueryOperation::FetchScriptResults.operation_name(),
            "FetchScriptResults"
        );
        assert_eq!(QueryOperation::Exec.operation_name(), "ExecuteQuery");
        assert_eq!(QueryOperation::Explain.operation_name(), "ExecuteQuery");

        let capture = Arc::new(CaptureRecorder::default());
        let recorder = DefaultMetricsRecorder::from_parts(
            None,
            Vec::new(),
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        );
        emit_all_grpc_families(&recorder, &arc_key("host:2135"));
        recorder.query_operation_error(None, QueryOperation::Exec, "ABORTED");
        recorder.query_transaction_retry(None, "ABORTED");
        recorder.query_named_operation(None, "named", true, Duration::from_millis(1));
        recorder.query_named_operation_error(None, "named", "ABORTED");
        recorder.query_named_operation_result(None, "named", 1, 1);

        let expected = full_catalog_expectations();
        assert_eq!(expected.len(), 42);
        let registered = capture.registered();
        let mut actual_names = registered
            .iter()
            .map(|metric| metric.name.as_str())
            .collect::<Vec<_>>();
        actual_names.sort_unstable();
        actual_names.dedup();
        let mut expected_names = expected
            .iter()
            .map(|(name, _, _)| *name)
            .collect::<Vec<_>>();
        expected_names.sort_unstable();
        assert_eq!(actual_names, expected_names);

        for (name, kind, unit) in expected {
            let series = registered
                .iter()
                .filter(|metric| metric.name == name)
                .collect::<Vec<_>>();
            assert!(!series.is_empty(), "missing catalog metric {name}");
            for metric in series {
                assert_eq!(metric.kind, kind, "wrong kind for {name}");
                assert_eq!(metric.unit, unit, "wrong unit for {name}");
                assert!(!metric.description.is_empty(), "missing HELP for {name}");
                assert_eq!(
                    metric
                        .labels
                        .iter()
                        .map(|(key, _)| key.as_str())
                        .collect::<Vec<_>>(),
                    expected_catalog_label_keys(metric),
                    "wrong label keys for {name}"
                );
            }
        }
    }

    fn expected_metric_names() -> Vec<&'static str> {
        vec![
            "ydb.client.driver.created",
            "ydb.client.table.created",
            "ydb.client.query.created",
            "ydb.client.scheme.created",
            "ydb.client.topic.created",
            "ydb.client.query.row.calls",
            "ydb.client.transaction.query.row.calls",
            "ydb.client.transaction.exec.calls",
            "ydb.client.transaction.commit.calls",
            "ydb.client.transaction.rollback.calls",
            "ydb.client.retry.duration",
            "ydb.client.operation.duration",
        ]
    }

    #[test]
    fn default_recorder_registers_existing_series_with_labels() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder = DefaultMetricsRecorder::from_parts(
            Some("driver-a".to_string()),
            vec![("env".to_string(), "prod".to_string())],
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        );

        let _ = Arc::new(recorder);

        // The pool series are pre-registered too; this test pins existing only.
        let existing = expected_metric_names();
        let registered: Vec<CapturedMetric> = capture
            .registered()
            .into_iter()
            .filter(|metric| existing.contains(&metric.name.as_str()))
            .collect();
        let mut registered_names: Vec<&str> = registered
            .iter()
            .map(|metric| metric.name.as_str())
            .collect();
        registered_names.sort_unstable();
        registered_names.dedup();
        let mut expected = expected_metric_names();
        expected.sort_unstable();
        assert_eq!(
            registered_names, expected,
            "all existing series must register under their canonical names"
        );

        for metric in &registered {
            let catalog_keys = expected_catalog_label_keys(metric);
            let mut expected_keys = vec!["driver_name", "env"];
            expected_keys.extend_from_slice(&catalog_keys[1..]);
            assert_eq!(
                metric
                    .labels
                    .iter()
                    .map(|(key, _)| key.as_str())
                    .collect::<Vec<_>>(),
                expected_keys,
                "metric {} must keep the full label key order",
                metric.name
            );
            assert_eq!(
                &metric.labels[..2],
                [
                    ("driver_name".to_string(), "driver-a".to_string()),
                    ("env".to_string(), "prod".to_string()),
                ],
                "metric {} must keep the driver_name label first and static labels after",
                metric.name
            );
        }

        let retry_series: Vec<&CapturedMetric> = registered
            .iter()
            .filter(|metric| metric.name == "ydb.client.retry.duration")
            .collect();
        assert!(
            retry_series.iter().any(|metric| metric
                .labels
                .iter()
                .any(|(key, value)| key == "operation.name" && value == "ExecuteQuery")),
            "ydb.client.retry.duration must register the ExecuteQuery series"
        );
        assert!(
            retry_series.iter().any(|metric| {
                metric
                    .labels
                    .iter()
                    .any(|(key, value)| key == "operation.name" && value == "RetryTransaction")
                    && metric
                        .labels
                        .iter()
                        .any(|(key, _)| key == "transaction_name")
            }),
            "ydb.client.retry.duration must register the RetryTransaction series with transaction_name"
        );
    }

    #[test]
    fn default_recorder_without_driver_name_uses_main() {
        let capture = Arc::new(CaptureRecorder::default());
        let _recorder = DefaultMetricsRecorder::from_parts(
            None,
            Vec::new(),
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        );

        for metric in capture.registered() {
            assert_eq!(
                metric
                    .labels
                    .first()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
                Some(("driver_name", "main")),
                "metric {} must default to driver_name=main as the first label",
                metric.name
            );
        }
    }

    #[test]
    fn default_recorder_registers_pool_series_per_enum_label() {
        let capture = Arc::new(CaptureRecorder::default());
        let _recorder = DefaultMetricsRecorder::from_parts(
            Some("driver-pool".to_string()),
            Vec::new(),
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        );

        // One pre-registered series per closed enum label value, each carrying
        // the static labels plus exactly one series label.
        for (name, label, values) in [
            (
                "ydb.query.session.acquire.completed",
                "result",
                SessionPoolAcquireResult::LABELS.to_vec(),
            ),
            (
                "ydb.query.session.acquire.duration",
                "result",
                SessionPoolAcquireResult::LABELS.to_vec(),
            ),
            (
                "ydb.query.session.closed",
                "reason",
                SessionPoolCloseReason::LABELS
                    .iter()
                    .zip(SessionPoolCloseReason::METRIC_NAMES)
                    .filter_map(|(label, name)| {
                        (name == "ydb.query.session.closed").then_some(*label)
                    })
                    .collect(),
            ),
            (
                "ydb.query.session.retired",
                "reason",
                SessionPoolCloseReason::LABELS
                    .iter()
                    .zip(SessionPoolCloseReason::METRIC_NAMES)
                    .filter_map(|(label, name)| {
                        (name == "ydb.query.session.retired").then_some(*label)
                    })
                    .collect(),
            ),
            (
                "ydb.query.session.attach_stream.closed",
                "reason",
                SessionPoolAttachStreamCloseReason::LABELS.to_vec(),
            ),
            (
                "ydb.query.session.count",
                "ydb.query.session.state",
                vec!["idle", "used"],
            ),
        ] {
            let registered: Vec<CapturedMetric> = capture
                .registered()
                .into_iter()
                .filter(|metric| metric.name == name)
                .collect();
            assert_eq!(
                registered.len(),
                values.len(),
                "{name} must register one series per label value"
            );
            let mut seen: Vec<String> = registered
                .iter()
                .map(|metric| {
                    assert_eq!(
                        metric.labels.first().map(|(key, _)| key.as_str()),
                        Some("driver_name"),
                        "{name} must keep driver_name first"
                    );
                    metric
                        .labels
                        .iter()
                        .find(|(key, _)| key == label)
                        .map(|(_, value)| value.clone())
                        .unwrap_or_default()
                })
                .collect();
            seen.sort_unstable();
            let mut expected = values;
            expected.sort_unstable();
            assert_eq!(seen, expected, "{name} label values mismatch");
        }

        for name in [
            "ydb.query.session.max",
            "ydb.query.session.acquire.pending",
            "ydb.query.session.creating",
        ] {
            assert_eq!(capture.count(name), 1, "{name} must register once");
        }
        assert!(capture.registered().iter().any(|metric| {
            metric.name == "ydb.query.session.creating"
                && !metric
                    .labels
                    .iter()
                    .any(|(key, _)| key == "ydb.query.session.state")
        }));
    }

    #[test]
    fn duration_units_and_approximate_size_descriptions_are_registered() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);
        recorder.grpc_endpoint(&arc_key("ep:2135")).grpc_request(
            &arc_key("service"),
            &arc_key("method"),
            GrpcCode::Ok,
            Duration::from_millis(1),
        );
        recorder
            .grpc_endpoint(&arc_key("ep:2135"))
            .grpc_connection_establish(true, Duration::from_millis(1));
        recorder.query_named_operation(None, "named", true, Duration::from_millis(1));
        recorder.query_named_operation_result(None, "named", 1, 1);

        let registered = capture.registered();
        for metric in registered.iter().filter(|metric| {
            metric.name.ends_with("_seconds")
                || matches!(
                    metric.name.as_str(),
                    "ydb.client.retry.duration" | "ydb.client.operation.duration"
                )
        }) {
            assert_eq!(metric.unit, MetricUnit::Seconds, "metric {}", metric.name);
        }
        assert!(
            registered
                .iter()
                .all(|metric| !metric.name.ends_with("_milliseconds"))
        );

        for name in [
            "ydb.query.operation.result.bytes",
            "ydb.query.named.result.bytes",
        ] {
            let metrics: Vec<_> = registered
                .iter()
                .filter(|metric| metric.name == name)
                .collect();
            assert!(!metrics.is_empty(), "{name} must be registered");
            assert!(
                metrics
                    .iter()
                    .all(|metric| metric.description.contains("approximate")),
                "{name} must describe its byte count as approximate"
            );
        }
    }

    #[test]
    fn basic_bound_contexts_aggregate_grpc_series_without_endpoint_labels() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);

        for endpoint in ["r3-basic-a:2135", "r3-basic-b:2135"].map(arc_key) {
            emit_all_grpc_families(&recorder, &endpoint);
        }

        for name in GRPC_DYNAMIC_SERIES {
            assert_eq!(capture.count(name), 1, "{name} must be aggregated");
        }
        let grpc_metrics: Vec<_> = capture
            .registered()
            .into_iter()
            .filter(|metric| metric.name.starts_with("ydb.grpc."))
            .collect();
        assert!(
            !grpc_metrics.is_empty(),
            "the Basic test must inspect registered gRPC metric descriptors"
        );
        for metric in grpc_metrics {
            assert!(
                metric.labels.iter().all(|(key, _)| key != "endpoint"),
                "{} must not carry an endpoint label",
                metric.name
            );
            assert_eq!(
                metric.labels.first().map(|(key, _)| key.as_str()),
                Some("driver_name")
            );
        }
    }

    const ENDPOINT_CARDINALITY: usize = 1_000;

    #[test]
    fn endpoint_detail_preserves_every_original_address() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>)
                .with_metrics_detail(MetricsDetail::Endpoints);

        for index in 0..ENDPOINT_CARDINALITY {
            let endpoint = arc_key(&format!("r10e-endpoint-{index}:2135"));
            recorder.grpc_endpoint(&endpoint).grpc_request(
                &arc_key("ydb.api.v1.QueryService"),
                &arc_key("ExecuteQuery"),
                GrpcCode::Ok,
                Duration::from_millis(1),
            );
        }
        assert_eq!(
            capture.count("ydb.grpc.client.requests"),
            ENDPOINT_CARDINALITY
        );
        assert_eq!(
            capture.count("ydb.grpc.client.request.duration"),
            ENDPOINT_CARDINALITY
        );

        let mut endpoints: Vec<String> = capture
            .registered()
            .into_iter()
            .filter(|metric| metric.name == "ydb.grpc.client.requests")
            .map(|metric| {
                assert_eq!(
                    metric.labels.first().map(|(key, _)| key.as_str()),
                    Some("driver_name")
                );
                metric
                    .labels
                    .into_iter()
                    .find(|(key, _)| key == "endpoint")
                    .map(|(_, value)| value)
                    .expect("endpoint detail must add the endpoint label")
            })
            .collect();
        endpoints.sort_unstable();
        assert!(!endpoints.iter().any(|endpoint| endpoint == "__other__"));
        let mut expected: Vec<String> = (0..ENDPOINT_CARDINALITY)
            .map(|index| format!("r10e-endpoint-{index}:2135"))
            .collect();
        expected.sort_unstable();
        assert_eq!(endpoints, expected);
    }

    fn emit_all_grpc_families(recorder: &DefaultMetricsRecorder, endpoint: &Arc<str>) {
        emit_bound_grpc_families(recorder.grpc_endpoint(endpoint).as_ref());
    }

    fn emit_bound_grpc_families(metrics: &dyn GrpcEndpointMetrics) {
        metrics.grpc_request(
            &arc_key("ydb.api.v1.QueryService"),
            &arc_key("ExecuteQuery"),
            GrpcCode::Unavailable,
            Duration::from_millis(1),
        );
        metrics.grpc_stream_message(
            &arc_key("ydb.api.v1.QueryService"),
            &arc_key("ExecuteQuery"),
            StreamDirection::Received,
        );
        metrics.grpc_connections_add(GrpcConnectionState::Active, 1.0);
        metrics.grpc_connection_establish(false, Duration::from_millis(1));
    }

    const GRPC_DYNAMIC_SERIES: [&str; 6] = [
        "ydb.grpc.client.requests",
        "ydb.grpc.client.request.duration",
        "ydb.grpc.client.errors",
        "ydb.grpc.client.stream.messages",
        "ydb.grpc.client.connections",
        "ydb.grpc.client.connection.establish.duration",
    ];

    #[test]
    fn removing_endpoint_purges_all_six_dynamic_caches() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>)
                .with_metrics_detail(MetricsDetail::Endpoints);

        let removed = arc_key("removed:2135");
        let retained = arc_key("retained:2135");
        emit_all_grpc_families(&recorder, &removed);
        emit_all_grpc_families(&recorder, &retained);
        recorder.grpc_remove_endpoint(&removed);
        emit_all_grpc_families(&recorder, &removed);
        emit_all_grpc_families(&recorder, &retained);

        for name in GRPC_DYNAMIC_SERIES {
            assert_eq!(
                capture.count(name),
                3,
                "{name} must re-register only the removed endpoint"
            );
        }
    }

    #[test]
    fn active_bound_operations_do_not_reinsert_purged_endpoint_caches() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>)
                .with_metrics_detail(MetricsDetail::Endpoints);
        let endpoint = arc_key("removed-during-rpc:2135");
        let bound = recorder.grpc_endpoint(&endpoint);
        emit_bound_grpc_families(bound.as_ref());
        recorder.grpc_remove_endpoint(&endpoint);

        emit_bound_grpc_families(bound.as_ref());
        for name in GRPC_DYNAMIC_SERIES {
            assert_eq!(
                capture.count(name),
                1,
                "{name} must stay detached after the endpoint purge"
            );
        }

        emit_all_grpc_families(&recorder, &endpoint);
        for name in GRPC_DYNAMIC_SERIES {
            assert_eq!(
                capture.count(name),
                2,
                "{name} must not find the detached active-operation partition"
            );
        }
    }

    #[test]
    fn removing_endpoint_preserves_basic_aggregated_handles() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);
        let removed = arc_key("removed:2135");

        emit_all_grpc_families(&recorder, &removed);
        recorder.grpc_remove_endpoint(&removed);
        emit_all_grpc_families(&recorder, &removed);

        for name in GRPC_DYNAMIC_SERIES {
            assert_eq!(
                capture.count(name),
                1,
                "{name} aggregated handle must survive endpoint cleanup"
            );
        }
    }

    #[test]
    fn dynamic_series_register_once_per_label_combination() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>)
                .with_metrics_detail(MetricsDetail::Endpoints);

        for _ in 0..5 {
            recorder.grpc_endpoint(&arc_key("ep-1:2135")).grpc_request(
                &arc_key("ydb.api.v1.TableService"),
                &arc_key("ExecuteDataQuery"),
                GrpcCode::Ok,
                Duration::from_millis(2),
            );
        }

        assert_eq!(
            capture.count("ydb.grpc.client.requests"),
            1,
            "repeated emissions of one series must register exactly once"
        );
        assert_eq!(capture.count("ydb.grpc.client.request.duration"), 1);
        assert_eq!(capture.count("ydb.grpc.client.errors"), 0);

        // A different endpoint is a new series: one more registration each.
        recorder.grpc_endpoint(&arc_key("ep-2:2135")).grpc_request(
            &arc_key("ydb.api.v1.TableService"),
            &arc_key("ExecuteDataQuery"),
            GrpcCode::Ok,
            Duration::from_millis(2),
        );
        assert_eq!(capture.count("ydb.grpc.client.requests"), 2);
        assert_eq!(capture.count("ydb.grpc.client.request.duration"), 2);

        // Known combinations stay cached; emissions keep flowing.
        for _ in 0..5 {
            recorder.grpc_endpoint(&arc_key("ep-1:2135")).grpc_request(
                &arc_key("ydb.api.v1.TableService"),
                &arc_key("ExecuteDataQuery"),
                GrpcCode::Ok,
                Duration::from_millis(2),
            );
        }
        assert_eq!(capture.count("ydb.grpc.client.requests"), 2);
    }

    #[test]
    fn concurrent_first_emissions_register_once() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&capture) as Arc<dyn MetricsBackend>
        ));

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let recorder = Arc::clone(&recorder);
                scope.spawn(move || {
                    for _ in 0..10 {
                        recorder
                            .grpc_endpoint(&arc_key("ep-race:2135"))
                            .grpc_request(
                                &arc_key("ydb.api.v1.TableService"),
                                &arc_key("ExecuteDataQuery"),
                                GrpcCode::Ok,
                                Duration::from_millis(1),
                            );
                    }
                });
            }
        });

        assert_eq!(
            capture.count("ydb.grpc.client.requests"),
            1,
            "80 racing first emissions of one series must register exactly once"
        );
        assert_eq!(capture.count("ydb.grpc.client.request.duration"), 1);
    }

    #[test]
    fn default_recorder_emits_dynamic_series_values_into_backend() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(
            DefaultMetricsRecorder::with_backend(Arc::clone(&test) as Arc<dyn MetricsBackend>)
                .with_metrics_detail(MetricsDetail::Endpoints),
        );

        recorder.grpc_endpoint(&arc_key("ep:2135")).grpc_request(
            &arc_key("ydb.api.v1.QueryService"),
            &arc_key("ExecuteQuery"),
            GrpcCode::Ok,
            Duration::from_millis(5),
        );
        recorder.grpc_endpoint(&arc_key("ep:2135")).grpc_request(
            &arc_key("ydb.api.v1.QueryService"),
            &arc_key("ExecuteQuery"),
            GrpcCode::Unavailable,
            Duration::from_millis(7),
        );

        assert_eq!(test.counter_value("ydb.grpc.client.requests"), 2);
        assert_eq!(test.histogram_count("ydb.grpc.client.request.duration"), 2);
        assert_eq!(
            test.counter_value_with_label("ydb.grpc.client.errors", "grpc_code", "unavailable"),
            1
        );
        // Dynamic series carry the static labels first.
        assert_eq!(
            test.label_of_last("ydb.grpc.client.requests", "driver_name")
                .as_deref(),
            Some("main")
        );
        assert_eq!(
            test.label_of_last("ydb.grpc.client.requests", "endpoint")
                .as_deref(),
            Some("ep:2135")
        );

        recorder
            .grpc_endpoint(&arc_key("ep:2135"))
            .grpc_stream_message(
                &arc_key("ydb.api.v1.QueryService"),
                &arc_key("ExecuteQuery"),
                StreamDirection::Sent,
            );
        assert_eq!(test.counter_value("ydb.grpc.client.stream.messages"), 1);

        recorder
            .grpc_endpoint(&arc_key("ep:2135"))
            .grpc_connections_add(GrpcConnectionState::Active, 1.0);
        assert_eq!(test.active_grpc_connections(), 1.0);

        recorder
            .grpc_endpoint(&arc_key("ep:2135"))
            .grpc_connection_establish(true, Duration::from_millis(10));
        assert_eq!(
            test.histogram_count("ydb.grpc.client.connection.establish.duration"),
            1
        );
    }

    #[test]
    fn default_recorder_emits_pool_series_values_into_backend() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>,
        ));

        recorder.session_pool_acquire(SessionPoolAcquireResult::Ok, Duration::from_millis(3));
        assert_eq!(
            test.counter_value_with_label("ydb.query.session.acquire.completed", "result", "ok"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb.query.session.acquire.duration"),
            1
        );

        recorder.session_pool_session_created();
        recorder.session_pool_session_create(Duration::from_millis(30));
        assert_eq!(test.counter_value("ydb.query.session.created"), 1);
        assert_eq!(test.histogram_count("ydb.query.session.create_time"), 1);

        recorder.session_pool_session_closed(SessionPoolCloseReason::BadSession);
        assert_eq!(
            test.counter_value_with_label("ydb.query.session.closed", "reason", "bad_session"),
            1
        );

        recorder.session_pool_session_use(Duration::from_millis(100));
        assert_eq!(test.histogram_count("ydb.query.session.use.duration"), 1);

        recorder.session_pool_attach_stream_closed(SessionPoolAttachStreamCloseReason::Error);
        recorder
            .session_pool_attach_stream_closed(SessionPoolAttachStreamCloseReason::StreamClosed);
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.session.attach_stream.closed",
                "reason",
                "transport_error"
            ),
            1
        );
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.session.attach_stream.closed",
                "reason",
                "attach_closed"
            ),
            1
        );

        recorder.session_pool_gauges(
            SessionPoolGaugeSnapshot::zero(),
            SessionPoolGaugeSnapshot {
                idle: 1.0,
                active: 2.0,
                creating: 3.0,
                limit: 10.0,
                pending: 4.0,
            },
        );
        assert_eq!(
            test.gauge_value_with_label(
                "ydb.query.session.count",
                "ydb.query.session.state",
                "idle"
            ),
            1.0
        );
        assert_eq!(
            test.gauge_value_with_label(
                "ydb.query.session.count",
                "ydb.query.session.state",
                "used"
            ),
            2.0
        );
        assert_eq!(test.gauge_value("ydb.query.session.creating"), 3.0);
        assert_eq!(test.gauge_value("ydb.query.session.max"), 10.0);
        assert_eq!(test.gauge_value("ydb.query.session.acquire.pending"), 4.0);

        // Pre-registered pool series carry the static labels too.
        assert_eq!(
            test.label_of_last("ydb.query.session.acquire.completed", "driver_name")
                .as_deref(),
            Some("main")
        );
    }

    #[test]
    fn duration_metrics_record_seconds_without_rescaling() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>,
        ));

        recorder.grpc_endpoint(&arc_key("ep")).grpc_request(
            &arc_key("service"),
            &arc_key("method"),
            GrpcCode::Ok,
            Duration::from_millis(5),
        );
        recorder
            .grpc_endpoint(&arc_key("ep"))
            .grpc_connection_establish(true, Duration::from_millis(10));
        recorder.session_pool_acquire(SessionPoolAcquireResult::Ok, Duration::from_millis(3));
        recorder.session_pool_session_create(Duration::from_millis(30));
        recorder.session_pool_session_use(Duration::from_millis(100));
        recorder.query_operation(None, QueryOperation::Exec, true, Duration::from_millis(10));
        recorder.query_transaction(
            None,
            QueryTransactionResult::Commit,
            Duration::from_millis(100),
        );
        recorder.query_named_operation(None, "named", true, Duration::from_millis(12));

        for (name, expected) in [
            ("ydb.grpc.client.request.duration", 0.005),
            ("ydb.grpc.client.connection.establish.duration", 0.010),
            ("ydb.query.session.acquire.duration", 0.003),
            ("ydb.query.session.create_time", 0.030),
            ("ydb.query.session.use.duration", 0.100),
            ("ydb.query.operation.duration", 0.010),
            ("ydb.client.retry.duration", 0.100),
            ("ydb.query.named.operation.duration", 0.012),
        ] {
            assert_eq!(test.histogram_observations(name), vec![expected], "{name}");
        }
    }

    #[test]
    fn default_recorder_with_backend_registers_into_backend() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&capture) as Arc<dyn MetricsBackend>,
        ));

        recorder.client_new_counter().increment(1);

        assert_eq!(
            capture
                .registered()
                .iter()
                .filter(|m| m.name == "ydb.client.driver.created")
                .count(),
            1,
            "with_backend must register handles into the provided backend"
        );
    }

    #[test]
    fn default_recorder_registers_query_series_per_enum_label() {
        let capture = Arc::new(CaptureRecorder::default());
        let _recorder = DefaultMetricsRecorder::from_parts(
            Some("driver-q".to_string()),
            Vec::new(),
            Some(Arc::clone(&capture) as Arc<dyn MetricsBackend>),
        );

        // operations_total: one series per (operation, result) combination.
        let operations: Vec<CapturedMetric> = capture
            .registered()
            .into_iter()
            .filter(|metric| metric.name == "ydb.query.operation.completed")
            .collect();
        assert_eq!(
            operations.len(),
            QueryOperation::LABEL_COUNT * names::QUERY_RESULT_COUNT,
            "one ydb.query.operation.completed series per operation/result pair"
        );
        let mut pairs: Vec<(String, String)> = operations
            .iter()
            .map(|metric| {
                assert_eq!(
                    metric.labels.first().map(|(key, _)| key.as_str()),
                    Some("driver_name"),
                    "driver_name must stay first"
                );
                let value = |name: &str| {
                    metric
                        .labels
                        .iter()
                        .find(|(key, _)| key == name)
                        .map(|(_, value)| value.clone())
                        .unwrap_or_default()
                };
                (value("query.operation"), value("result"))
            })
            .collect();
        pairs.sort();
        let mut expected: Vec<(String, String)> = QueryOperation::LABELS
            .iter()
            .flat_map(|operation| {
                names::QUERY_RESULT_LABELS
                    .iter()
                    .map(move |result| (operation.to_string(), result.to_string()))
            })
            .collect();
        expected.sort();
        assert_eq!(pairs, expected);

        assert_eq!(
            capture.count("ydb.query.operation.duration"),
            QueryOperation::LABEL_COUNT
        );
        assert_eq!(
            capture.count("ydb.query.operation.result.rows"),
            QueryOperation::LABEL_COUNT
        );
        assert_eq!(
            capture.count("ydb.query.operation.result.bytes"),
            QueryOperation::LABEL_COUNT
        );
        assert_eq!(
            capture.count("ydb.query.transaction.completed"),
            QueryTransactionResult::LABEL_COUNT
        );
        assert_eq!(
            capture.count("ydb.client.retry.duration"),
            2,
            "non-transaction and transaction retries share one canonical metric with different operation names"
        );
    }

    #[test]
    fn default_recorder_emits_query_series_values_into_backend() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>,
        ));

        recorder.query_operation(None, QueryOperation::Exec, true, Duration::from_millis(10));
        recorder.query_operation(
            None,
            QueryOperation::QueryRow,
            false,
            Duration::from_millis(20),
        );
        recorder.query_operation_error(None, QueryOperation::Exec, "UNAVAILABLE");
        recorder.query_operation_error(None, QueryOperation::QueryRow, "ABORTED");
        recorder.query_operation_result(None, QueryOperation::Exec, 5, 128);
        recorder.query_operation_result(None, QueryOperation::Query, 3, 24);
        recorder.query_transaction(
            None,
            QueryTransactionResult::Commit,
            Duration::from_millis(100),
        );
        recorder.query_transaction(
            None,
            QueryTransactionResult::Error,
            Duration::from_millis(50),
        );
        recorder.query_transaction_retry(None, "ABORTED");
        recorder.query_transaction_retry(None, "ABORTED");

        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.operation.completed",
                "query.operation",
                "exec"
            ),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb.query.operation.completed", "result", "error"),
            1
        );
        assert_eq!(test.histogram_count("ydb.query.operation.duration"), 2);
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.operation.failed",
                "status_code",
                "UNAVAILABLE"
            ),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb.query.operation.failed", "status_code", "ABORTED"),
            1
        );
        let mut rows = test.histogram_observations("ydb.query.operation.result.rows");
        rows.sort_by(|a, b| a.total_cmp(b));
        assert_eq!(rows, vec![3.0, 5.0]);
        let mut bytes = test.histogram_observations("ydb.query.operation.result.bytes");
        bytes.sort_by(|a, b| a.total_cmp(b));
        assert_eq!(bytes, vec![24.0, 128.0]);
        assert_eq!(
            test.counter_value_with_label("ydb.query.transaction.completed", "result", "commit"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb.query.transaction.completed", "result", "error"),
            1
        );
        assert_eq!(test.histogram_count("ydb.client.retry.duration"), 2);
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.transaction.retry.started",
                "status_code",
                "ABORTED"
            ),
            2
        );
        // Dynamic series carry the static labels too.
        assert_eq!(
            test.label_of_last("ydb.query.operation.failed", "driver_name")
                .as_deref(),
            Some("main")
        );
        assert_eq!(
            test.label_of_last("ydb.query.transaction.retry.started", "driver_name")
                .as_deref(),
            Some("main")
        );
    }

    #[test]
    fn default_recorder_emits_named_query_series_into_backend() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>,
        ));

        recorder.query_named_operation(
            None,
            "get_account_balance",
            true,
            Duration::from_millis(12),
        );
        recorder.query_named_operation(
            None,
            "get_account_balance",
            false,
            Duration::from_millis(34),
        );
        recorder.query_named_operation_error(None, "get_account_balance", "ABORTED");
        recorder.query_named_operation_result(None, "get_account_balance", 7, 256);

        assert_eq!(
            test.counter_value_with_label("ydb.query.named.operation.completed", "result", "ok"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb.query.named.operation.completed", "result", "error"),
            1
        );
        assert_eq!(
            test.label_of_last("ydb.query.named.operation.completed", "query_name")
                .as_deref(),
            Some("get_account_balance")
        );
        assert_eq!(
            test.histogram_count("ydb.query.named.operation.duration"),
            2
        );
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.named.operation.failed",
                "status_code",
                "ABORTED"
            ),
            1
        );
        assert_eq!(
            test.histogram_observations("ydb.query.named.result.rows"),
            vec![7.0]
        );
        assert_eq!(
            test.histogram_observations("ydb.query.named.result.bytes"),
            vec![256.0]
        );
        // Named dynamic series carry the static labels first.
        assert_eq!(
            test.label_of_last("ydb.query.named.operation.completed", "driver_name")
                .as_deref(),
            Some("main")
        );
    }

    #[test]
    fn named_series_register_once_per_query_name() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);

        for _ in 0..5 {
            recorder.query_named_operation(None, "named_q", true, Duration::from_millis(1));
        }
        assert_eq!(capture.count("ydb.query.named.operation.completed"), 1);
        assert_eq!(capture.count("ydb.query.named.operation.duration"), 1);

        recorder.query_named_operation(None, "other_q", true, Duration::from_millis(1));
        assert_eq!(capture.count("ydb.query.named.operation.completed"), 2);
    }

    #[test]
    fn transaction_and_named_queries_share_one_client_budget() {
        let recorder = DefaultMetricsRecorder::with_backend(
            crate::client_metrics::backend::NoopMetricsBackend,
        );

        for index in 0..query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            let transaction_name = format!("tx_{index}");
            let query_name = format!("query_{index}");
            recorder.query_named_operation(
                Some(&transaction_name),
                &query_name,
                true,
                Duration::from_millis(1),
            );
        }
        recorder.query_named_operation(None, "outside", true, Duration::from_millis(1));

        assert_eq!(
            recorder.names.dynamic.query_handles.len(),
            query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY,
            "transaction roots, nested named queries, and unnamed-transaction queries must share one budget"
        );
    }

    #[test]
    fn transaction_terminal_and_common_handles_share_one_cache_entry() {
        let recorder = DefaultMetricsRecorder::with_backend(
            crate::client_metrics::backend::NoopMetricsBackend,
        );
        recorder.query_transaction(
            Some("transfer"),
            QueryTransactionResult::Commit,
            Duration::from_millis(1),
        );
        recorder.query_operation(
            Some("transfer"),
            QueryOperation::Exec,
            true,
            Duration::from_millis(1),
        );

        let terminal_owner = recorder.query_transaction_handles("transfer");
        let common_owner = recorder.query_transaction_handles("transfer");
        assert!(Arc::ptr_eq(&terminal_owner, &common_owner));
        assert!(terminal_owner.terminal.get().is_some());
        assert_eq!(recorder.names.dynamic.query_handles.len(), 1);
    }

    #[test]
    fn terminal_handles_after_root_eviction_keep_label_and_observation() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>
        ));
        let registration_started = Arc::new(std::sync::Barrier::new(2));
        let resume_registration = Arc::new(std::sync::Barrier::new(2));
        let root = recorder
            .names
            .dynamic
            .query_handles
            .transaction("transfer", || {
                let registration_started = Arc::clone(&registration_started);
                let resume_registration = Arc::clone(&resume_registration);
                Arc::new(dynamic::QueryTransactionHandles {
                    transaction_name: Arc::from("transfer"),
                    terminal: Default::default(),
                    before_terminal_handles: Some(Arc::new(move || {
                        registration_started.wait();
                        resume_registration.wait();
                    })),
                    operations: Default::default(),
                    errors: Default::default(),
                })
            });

        let thread_recorder = Arc::clone(&recorder);
        let thread_root = Arc::clone(&root);
        let task = std::thread::spawn(move || {
            let terminal = thread_recorder.query_terminal_handles(&thread_root);
            terminal.transactions_total[QueryTransactionResult::Commit.index()].increment(1);
            terminal
                .duration
                .record(Duration::from_millis(1).as_secs_f64());
        });

        registration_started.wait();
        for index in 0..query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            recorder.query_transaction_handles(&format!("tx_{index}"));
        }
        let replacement = recorder.query_transaction_handles("transfer");
        let root_was_evicted = !Arc::ptr_eq(&root, &replacement);
        let cache_len = recorder.names.dynamic.query_handles.len();
        resume_registration.wait();
        task.join()
            .expect("terminal registration thread must finish");

        assert!(root_was_evicted, "the original root must leave the cache");
        assert_eq!(cache_len, query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY);
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.transaction.completed",
                "transaction_name",
                "transfer"
            ),
            1,
            "the in-flight commit must be observed exactly once"
        );
        assert_eq!(
            test.counter_value_with_label("ydb.query.transaction.completed", "result", "commit"),
            1
        );
        assert_eq!(test.histogram_count("ydb.client.retry.duration"), 1);
        assert_eq!(
            test.label_of_last("ydb.client.retry.duration", "transaction_name")
                .as_deref(),
            Some("transfer")
        );
    }

    #[test]
    fn named_query_does_not_eagerly_register_transaction_terminal_series() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);
        let transaction_duration_before = capture.count("ydb.client.retry.duration");
        let transaction_totals_before = capture.count("ydb.query.transaction.completed");
        let operation_duration_before = capture.count("ydb.query.operation.duration");

        recorder.query_named_operation(Some("transfer"), "step", true, Duration::from_millis(1));

        assert_eq!(
            capture.count("ydb.client.retry.duration"),
            transaction_duration_before
        );
        assert_eq!(
            capture.count("ydb.query.transaction.completed"),
            transaction_totals_before
        );
        assert_eq!(
            capture.count("ydb.query.operation.duration"),
            operation_duration_before
        );
        assert_eq!(capture.count("ydb.query.named.operation.duration"), 1);
        assert_eq!(recorder.names.dynamic.query_handles.len(), 2);
    }

    #[test]
    fn evicted_query_name_reregisters_with_its_original_label() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);

        for index in 0..=query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            recorder.query_named_operation(
                None,
                &format!("query_{index}"),
                true,
                Duration::from_millis(1),
            );
        }
        assert_eq!(
            capture.count("ydb.query.named.operation.duration"),
            query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY + 1
        );
        assert_eq!(
            recorder.names.dynamic.query_handles.len(),
            query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY,
            "1001 distinct names must not grow the SDK cache beyond its capacity"
        );

        recorder.query_named_operation(None, "query_0", true, Duration::from_millis(1));
        assert_eq!(
            capture.count("ydb.query.named.operation.duration"),
            query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY + 2,
            "the oldest entry must have been evicted and registered again"
        );
        assert_eq!(
            capture.label_of_last("ydb.query.named.operation.duration", "query_name"),
            Some("query_0".to_string())
        );
        let expected_query_names: std::collections::HashSet<String> = (0
            ..=query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY)
            .map(|index| format!("query_{index}"))
            .collect();
        assert!(
            capture.registered().iter().all(|metric| {
                metric
                    .labels
                    .iter()
                    .all(|(key, value)| key != "query_name" || expected_query_names.contains(value))
            }),
            "every query_name label must be one of query_0..=query_1000"
        );
    }

    #[test]
    fn named_transaction_registers_series_only_for_recorded_operations() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);
        let transaction_metrics = || {
            capture
                .registered()
                .into_iter()
                .filter(|metric| {
                    metric
                        .labels
                        .iter()
                        .any(|(key, value)| key == "transaction_name" && value == "transfer")
                })
                .collect::<Vec<_>>()
        };

        recorder.query_transaction(
            Some("transfer"),
            QueryTransactionResult::Commit,
            Duration::from_millis(1),
        );
        assert_eq!(
            transaction_metrics().len(),
            4,
            "a transaction name must register only its three outcomes and duration"
        );

        recorder.query_operation(
            Some("transfer"),
            QueryOperation::Exec,
            true,
            Duration::from_millis(1),
        );
        let registered = transaction_metrics();
        assert_eq!(
            registered.len(),
            9,
            "the first exec must add exactly two outcome counters and three histograms"
        );
        let operation_metrics = registered
            .iter()
            .filter(|metric| {
                metric
                    .labels
                    .iter()
                    .any(|(key, _)| key == "query.operation")
            })
            .collect::<Vec<_>>();
        assert_eq!(operation_metrics.len(), 5);
        assert!(operation_metrics.iter().all(|metric| {
            metric.labels.iter().any(|(key, value)| {
                key == "query.operation"
                    && value == QueryOperation::LABELS[QueryOperation::Exec.index()]
            })
        }));

        recorder.query_operation_result(Some("transfer"), QueryOperation::Exec, 1, 1);
        assert_eq!(
            transaction_metrics().len(),
            9,
            "recording sizes must reuse the five existing operation series"
        );
        for operation in [
            QueryOperation::ExecuteScript,
            QueryOperation::FetchScriptResults,
            QueryOperation::Explain,
        ] {
            assert!(transaction_metrics().iter().all(|metric| {
                !metric.labels.iter().any(|(key, value)| {
                    key == "query.operation" && value == QueryOperation::LABELS[operation.index()]
                })
            }));
        }
    }

    #[test]
    fn evicted_transaction_name_reregisters_all_original_labels() {
        let capture = Arc::new(CaptureRecorder::default());
        let recorder =
            DefaultMetricsRecorder::with_backend(Arc::clone(&capture) as Arc<dyn MetricsBackend>);

        for index in 0..=query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            let name = format!("tx_{index}");
            recorder.query_transaction(
                Some(&name),
                QueryTransactionResult::Commit,
                Duration::from_millis(1),
            );
        }
        assert_eq!(
            recorder.names.dynamic.query_handles.len(),
            query_names::DEFAULT_QUERY_HANDLE_CACHE_CAPACITY
        );

        let transaction_durations = capture.count("ydb.client.retry.duration");
        recorder.query_transaction(
            Some("tx_0"),
            QueryTransactionResult::Commit,
            Duration::from_millis(1),
        );
        assert_eq!(
            capture.count("ydb.client.retry.duration"),
            transaction_durations + 1,
            "the evicted transaction must register its duration again"
        );
        assert_eq!(
            capture.label_of_last("ydb.client.retry.duration", "transaction_name"),
            Some("tx_0".to_string())
        );

        let operation_durations = capture.count("ydb.query.operation.duration");
        recorder.query_operation(
            Some("tx_0"),
            QueryOperation::Exec,
            true,
            Duration::from_millis(1),
        );
        assert_eq!(
            capture.count("ydb.query.operation.duration"),
            operation_durations + 1,
            "only the recorded operation must be restored with the transaction"
        );
        assert_eq!(
            capture.label_of_last("ydb.query.operation.duration", "transaction_name"),
            Some("tx_0".to_string())
        );

        let named_durations = capture.count("ydb.query.named.operation.duration");
        recorder.query_named_operation(Some("tx_0"), "step", true, Duration::from_millis(1));
        assert_eq!(
            capture.count("ydb.query.named.operation.duration"),
            named_durations + 1
        );
        assert_eq!(
            capture.label_of_last("ydb.query.named.operation.duration", "transaction_name"),
            Some("tx_0".to_string())
        );
        assert_eq!(
            capture.label_of_last("ydb.query.named.operation.duration", "query_name"),
            Some("step".to_string())
        );

        recorder.query_transaction_retry(Some("tx_0"), "ABORTED");
        assert_eq!(
            capture.label_of_last("ydb.query.transaction.retry.started", "transaction_name"),
            Some("tx_0".to_string()),
            "lazy status handles must retain the canonical transaction label"
        );
    }

    #[test]
    fn invalid_transaction_names_share_canonical_cache_entries() {
        let recorder = DefaultMetricsRecorder::with_backend(
            crate::client_metrics::backend::NoopMetricsBackend,
        );

        let first = recorder.query_transaction_handles("Bad-Transaction");
        let second = recorder.query_transaction_handles("Other-Bad-Transaction");
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.transaction_name.as_ref(), "__invalid__");

        let first_operations = recorder.query_transaction_handles("Bad-Transaction");
        let second_operations = recorder.query_transaction_handles("Other-Bad-Transaction");
        assert!(Arc::ptr_eq(&first_operations, &second_operations));
        assert_eq!(first_operations.transaction_name.as_ref(), "__invalid__");

        let first_named = recorder.query_named_handles(Some("Bad-Transaction"), "step");
        let second_named = recorder.query_named_handles(Some("Other-Bad-Transaction"), "step");
        assert!(Arc::ptr_eq(&first_named, &second_named));
        assert_eq!(first_named.transaction_name.as_ref(), "__invalid__");
        assert_eq!(first_named.query_name.as_ref(), "step");
    }

    #[test]
    fn invalid_query_name_maps_to_invalid_bucket() {
        let test = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn MetricsBackend>,
        ));

        recorder.query_named_operation(None, "Bad-Name", true, Duration::from_millis(1));

        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.named.operation.completed",
                "query_name",
                "Bad-Name"
            ),
            0,
            "a malformed name must never appear as its own series"
        );
        assert_eq!(
            test.counter_value_with_label(
                "ydb.query.named.operation.completed",
                "query_name",
                "__invalid__"
            ),
            1
        );
    }

    #[test]
    fn ydb_status_code_label_maps_errors_to_native_statuses() {
        use crate::errors::YdbStatusError;
        use ydb_grpc::ydb_proto::status_ids::StatusCode;

        let status = |code: StatusCode| {
            YdbError::YdbStatusError(YdbStatusError::new("test", code as i32, Vec::new()))
        };
        assert_eq!(
            ydb_status_code_label(&status(StatusCode::Aborted)),
            "ABORTED"
        );
        assert_eq!(
            ydb_status_code_label(&status(StatusCode::Overloaded)),
            "OVERLOADED"
        );
        assert_eq!(
            ydb_status_code_label(&YdbError::Transport("dial failed".to_string())),
            "UNAVAILABLE"
        );
        assert_eq!(
            ydb_status_code_label(&YdbError::TransportGRPCStatus(Arc::new(
                tonic::Status::unavailable("off")
            ))),
            "UNAVAILABLE"
        );
        assert_eq!(
            ydb_status_code_label(&YdbError::TransportGRPCStatus(Arc::new(
                tonic::Status::deadline_exceeded("late")
            ))),
            "TIMEOUT"
        );
        assert_eq!(
            ydb_status_code_label(&YdbError::TransportGRPCStatus(Arc::new(
                tonic::Status::resource_exhausted("busy")
            ))),
            "OVERLOADED"
        );
        assert_eq!(
            ydb_status_code_label(&YdbError::DeadlineExceeded),
            "TIMEOUT"
        );
        for error in [
            YdbError::Custom("client".to_string()),
            YdbError::Convert("conversion".to_string()),
            YdbError::NoRows,
        ] {
            assert_eq!(ydb_status_code_label(&error), "CLIENT_ERROR");
        }
        assert_eq!(
            ydb_status_code_label(&YdbError::YdbStatusError(YdbStatusError::new(
                "unknown",
                999_999_999,
                Vec::new(),
            ))),
            "STATUS_CODE_UNSPECIFIED"
        );
    }

    /// Test [`MetricsRecorder`] implementation: counts getter accesses, proving the
    /// trait is object safe and usable through `Arc<dyn MetricsRecorder>`.
    struct CountingRecorder {
        accesses: AtomicUsize,
        counter: CounterHandle,
        histogram: HistogramHandle,
        grpc: test_recorder::TestRecorder,
    }

    impl CountingRecorder {
        fn new() -> Self {
            Self {
                accesses: AtomicUsize::new(0),
                counter: backend::noop_counter(),
                histogram: backend::noop_histogram(),
                grpc: test_recorder::TestRecorder::new(),
            }
        }

        fn counter_getter(&self) -> &CounterHandle {
            self.accesses.fetch_add(1, Ordering::SeqCst);
            &self.counter
        }

        fn histogram_getter(&self) -> &HistogramHandle {
            self.accesses.fetch_add(1, Ordering::SeqCst);
            &self.histogram
        }
    }

    impl MetricsRecorder for CountingRecorder {
        fn grpc_endpoint(&self, endpoint: &Arc<str>) -> Arc<dyn GrpcEndpointMetrics> {
            self.grpc.grpc_endpoint(endpoint)
        }

        fn client_new_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_new_table_client_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_new_query_client_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_new_scheme_client_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_new_topic_client_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_query_row_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_transaction_query_row_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_transaction_exec_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_transaction_commit_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_transaction_rollback_counter(&self) -> &CounterHandle {
            self.counter_getter()
        }

        fn client_retry_duration(&self) -> &HistogramHandle {
            self.histogram_getter()
        }

        fn client_transaction_row_query_time_histogram(&self) -> &HistogramHandle {
            self.histogram_getter()
        }
    }

    #[test]
    fn custom_recorder_works_through_trait_object() {
        let counting = Arc::new(CountingRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = counting.clone();

        recorder.client_new_counter().increment(1);
        recorder.client_transaction_commit_counter().increment(1);
        recorder.client_retry_duration().record(1.0);

        assert_eq!(counting.accesses.load(Ordering::SeqCst), 3);
    }
}
