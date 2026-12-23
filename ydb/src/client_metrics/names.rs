use std::borrow::Cow;
use std::string::ToString;
use std::sync::Arc;

use crate::client_metrics::backend::{
    CounterHandle, GaugeHandle, HistogramHandle, MetricDescription, MetricLabel, MetricUnit,
    MetricsBackend,
};
use crate::client_metrics::dynamic::DynamicCaches;
use crate::client_metrics::{
    DRIVER_NAME_LABEL_KEY, QueryOperation, QueryTransactionResult, SessionPoolAcquireResult,
    SessionPoolAttachStreamCloseReason, SessionPoolCloseReason,
};

const DEFAULT_DRIVER_NAME: &str = "main";

/// HELP text for `ydb_query_operations_total`.
pub(crate) const QUERY_OPERATIONS_TOTAL_DESCRIPTION: &str =
    "ydb query operations by operation and result";
/// HELP text for `ydb_query_operation_duration_seconds`.
pub(crate) const QUERY_OPERATION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb query operation duration";
/// HELP text for `ydb_query_result_rows`.
pub(crate) const QUERY_RESULT_ROWS_DESCRIPTION: &str = "ydb query result rows";
/// HELP text for `ydb_query_result_bytes`.
pub(crate) const QUERY_RESULT_BYTES_DESCRIPTION: &str = "ydb query approximate result bytes";
/// HELP text for `ydb_query_transactions_total`.
pub(crate) const QUERY_TRANSACTIONS_TOTAL_DESCRIPTION: &str = "ydb retried transactions by result";
/// HELP text for `ydb_query_transaction_duration_seconds`.
pub(crate) const QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb retried transaction duration including all attempts";
/// HELP text for `ydb_query_errors_total`.
pub(crate) const QUERY_ERRORS_TOTAL_DESCRIPTION: &str = "ydb query errors by operation and status";
/// HELP text for `ydb_query_transaction_retries_total`.
pub(crate) const QUERY_TRANSACTION_RETRIES_TOTAL_DESCRIPTION: &str =
    "ydb query transaction retries started, by previous error status";
/// HELP text for `ydb_query_named_operations_total`.
pub(crate) const QUERY_NAMED_OPERATIONS_TOTAL_DESCRIPTION: &str =
    "ydb named query operations by result";
/// HELP text for `ydb_query_named_operation_duration_seconds`.
pub(crate) const QUERY_NAMED_OPERATION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb named query operation duration";
/// HELP text for `ydb_query_named_errors_total`.
pub(crate) const QUERY_NAMED_ERRORS_TOTAL_DESCRIPTION: &str = "ydb named query errors by status";
/// HELP text for `ydb_query_named_result_rows`.
pub(crate) const QUERY_NAMED_RESULT_ROWS_DESCRIPTION: &str = "ydb named query result rows";
/// HELP text for `ydb_query_named_result_bytes`.
pub(crate) const QUERY_NAMED_RESULT_BYTES_DESCRIPTION: &str =
    "ydb named query approximate result bytes";

/// HELP text shared by every state in `ydb_session_pool_sessions`.
const SESSION_POOL_SESSIONS_DESCRIPTION: &str =
    "ydb session pool entries by state (idle, active, creating)";

/// Number of `result` label values for `ydb_query_operations_total`; sizes its
/// per-operation handle arrays. Indexed by `usize::from(!ok)`.
pub(crate) const QUERY_RESULT_COUNT: usize = 2;

/// `result` label values for `ydb_query_operations_total`.
pub(crate) const QUERY_RESULT_LABELS: [&str; QUERY_RESULT_COUNT] = ["ok", "error"];

/// Static label prefix shared by every series of one recorder: the driver
/// name label first, extra static labels after (existing label order).
pub(crate) fn base_labels(
    driver_name: Option<String>,
    extra_labels: Vec<(String, String)>,
) -> Vec<MetricLabel> {
    let mut labels = vec![MetricLabel::new(
        DRIVER_NAME_LABEL_KEY,
        driver_name.unwrap_or_else(|| DEFAULT_DRIVER_NAME.to_string()),
    )];
    labels.extend(
        extra_labels
            .into_iter()
            .map(|(key, value)| MetricLabel::new(key, value)),
    );
    labels
}

/// Append `transaction_name` after the static and operation-specific labels.
pub(crate) fn with_transaction_name(
    mut labels: Vec<MetricLabel>,
    transaction_name: &str,
) -> Vec<MetricLabel> {
    labels.push(MetricLabel::new(
        "transaction_name",
        transaction_name.to_string(),
    ));
    labels
}

fn counter(
    backend: &dyn MetricsBackend,
    name: impl Into<Cow<'static, str>>,
    unit: MetricUnit,
    description: impl Into<Cow<'static, str>>,
    labels: &[MetricLabel],
) -> CounterHandle {
    backend.register_counter(&MetricDescription::new(name, unit, description), labels)
}

fn gauge(
    backend: &dyn MetricsBackend,
    name: impl Into<Cow<'static, str>>,
    unit: MetricUnit,
    description: impl Into<Cow<'static, str>>,
    labels: &[MetricLabel],
) -> GaugeHandle {
    backend.register_gauge(&MetricDescription::new(name, unit, description), labels)
}

fn histogram(
    backend: &dyn MetricsBackend,
    name: impl Into<Cow<'static, str>>,
    unit: MetricUnit,
    description: impl Into<Cow<'static, str>>,
    labels: &[MetricLabel],
) -> HistogramHandle {
    backend.register_histogram(&MetricDescription::new(name, unit, description), labels)
}

/// The full metric surface of one recorder: pre-registered handles for the
/// existing and session pool series, plus the handle caches for the dynamic gRPC
/// series.
pub(crate) struct MetricsNames {
    pub client_new_counter: CounterHandle,
    pub client_new_table_client_counter: CounterHandle,
    pub client_new_query_client_counter: CounterHandle,
    pub client_new_scheme_client_counter: CounterHandle,
    pub client_new_topic_client_counter: CounterHandle,
    pub client_query_row_counter: CounterHandle,
    pub client_transaction_query_row_counter: CounterHandle,
    pub client_transaction_exec_counter: CounterHandle,
    pub client_transaction_commit_counter: CounterHandle,
    pub client_transaction_rollback_counter: CounterHandle,
    pub client_row_query_time_histogram: HistogramHandle,
    pub client_transaction_row_query_time_histogram: HistogramHandle,
    // Session pool series (closed enum label sets): handles are pre-registered
    // per enum value and indexed by the enum on the hot path, without macros
    // or label construction.
    pub session_pool_sessions_idle: GaugeHandle,
    pub session_pool_sessions_active: GaugeHandle,
    pub session_pool_sessions_creating: GaugeHandle,
    pub session_pool_size_limit: GaugeHandle,
    pub session_pool_pending_requests: GaugeHandle,
    pub session_pool_acquire_total: [CounterHandle; SessionPoolAcquireResult::LABEL_COUNT],
    pub session_pool_acquire_seconds: [HistogramHandle; SessionPoolAcquireResult::LABEL_COUNT],
    pub session_pool_session_create_seconds: HistogramHandle,
    pub session_pool_sessions_created_total: CounterHandle,
    pub session_pool_sessions_closed_total: [CounterHandle; SessionPoolCloseReason::LABEL_COUNT],
    pub session_pool_session_use_seconds: HistogramHandle,
    pub session_pool_attach_stream_closed_total:
        [CounterHandle; SessionPoolAttachStreamCloseReason::LABEL_COUNT],
    // Query service series (closed enum label sets): handles are pre-registered
    // per operation and indexed by the enum on the hot path, without macros or
    // label construction.
    pub query_operations_total: [[CounterHandle; QUERY_RESULT_COUNT]; QueryOperation::LABEL_COUNT],
    pub query_operation_duration_seconds: [HistogramHandle; QueryOperation::LABEL_COUNT],
    pub query_result_rows: [HistogramHandle; QueryOperation::LABEL_COUNT],
    pub query_result_bytes: [HistogramHandle; QueryOperation::LABEL_COUNT],
    pub query_transactions_total: [CounterHandle; QueryTransactionResult::LABEL_COUNT],
    pub query_transaction_duration_seconds: HistogramHandle,
    /// Handle caches for the dynamic series (runtime string labels).
    pub dynamic: DynamicCaches,
    /// Static label prefix (driver name + extra labels), prepended to dynamic
    /// series labels when their handles are first registered.
    base_labels: Vec<MetricLabel>,
    backend: Arc<dyn MetricsBackend>,
}

impl MetricsNames {
    pub fn new(base: Vec<MetricLabel>, backend: Arc<dyn MetricsBackend>) -> Self {
        Self::from_base(&base, backend)
    }

    fn from_base(base: &[MetricLabel], backend: Arc<dyn MetricsBackend>) -> Self {
        let labeled = |name: &'static str, value: &'static str| {
            let mut labels = base.to_vec();
            labels.push(MetricLabel::new(name, value));
            labels
        };
        let labeled2 = |name1: &'static str,
                        value1: &'static str,
                        name2: &'static str,
                        value2: &'static str| {
            let mut labels = base.to_vec();
            labels.push(MetricLabel::new(name1, value1));
            labels.push(MetricLabel::new(name2, value2));
            labels
        };
        let backend_ref = backend.as_ref();
        Self {
            client_new_counter: counter(
                backend_ref,
                "ydb_new_client_counter",
                MetricUnit::Count,
                "ydb new client counter",
                base,
            ),
            client_new_table_client_counter: counter(
                backend_ref,
                "ydb_new_table_client_counter",
                MetricUnit::Count,
                "ydb new table client counter",
                base,
            ),
            client_new_query_client_counter: counter(
                backend_ref,
                "ydb_new_query_client_counter",
                MetricUnit::Count,
                "ydb new query client counter",
                base,
            ),
            client_new_scheme_client_counter: counter(
                backend_ref,
                "ydb_new_scheme_client_counter",
                MetricUnit::Count,
                "ydb new scheme client counter",
                base,
            ),
            client_new_topic_client_counter: counter(
                backend_ref,
                "ydb_new_topic_client_counter",
                MetricUnit::Count,
                "ydb new topic client counter",
                base,
            ),
            client_query_row_counter: counter(
                backend_ref,
                "ydb_client_query_row_counter",
                MetricUnit::Count,
                "ydb client query row counter",
                base,
            ),
            client_transaction_query_row_counter: counter(
                backend_ref,
                "ydb_client_transaction_query_row_counter",
                MetricUnit::Count,
                "ydb client transaction query row counter",
                base,
            ),
            client_transaction_exec_counter: counter(
                backend_ref,
                "ydb_client_transaction_exec_counter",
                MetricUnit::Count,
                "ydb client transaction exec counter",
                base,
            ),
            client_transaction_commit_counter: counter(
                backend_ref,
                "ydb_client_transaction_commit_counter",
                MetricUnit::Count,
                "ydb client transaction commit counter",
                base,
            ),
            client_transaction_rollback_counter: counter(
                backend_ref,
                "ydb_client_transaction_rollback_counter",
                MetricUnit::Count,
                "ydb client transaction rollback counter",
                base,
            ),
            client_row_query_time_histogram: histogram(
                backend_ref,
                "ydb_row_query_time_histogram",
                MetricUnit::Seconds,
                "ydb row query time histogram",
                base,
            ),
            client_transaction_row_query_time_histogram: histogram(
                backend_ref,
                "ydb_transaction_row_query_time_histogram",
                MetricUnit::Seconds,
                "ydb transaction row query time histogram",
                base,
            ),
            session_pool_sessions_idle: gauge(
                backend_ref,
                "ydb_session_pool_sessions",
                MetricUnit::Count,
                SESSION_POOL_SESSIONS_DESCRIPTION,
                &labeled("state", "idle"),
            ),
            session_pool_sessions_active: gauge(
                backend_ref,
                "ydb_session_pool_sessions",
                MetricUnit::Count,
                SESSION_POOL_SESSIONS_DESCRIPTION,
                &labeled("state", "active"),
            ),
            session_pool_sessions_creating: gauge(
                backend_ref,
                "ydb_session_pool_sessions",
                MetricUnit::Count,
                SESSION_POOL_SESSIONS_DESCRIPTION,
                &labeled("state", "creating"),
            ),
            session_pool_size_limit: gauge(
                backend_ref,
                "ydb_session_pool_size_limit",
                MetricUnit::Count,
                "ydb session pool size limit",
                base,
            ),
            session_pool_pending_requests: gauge(
                backend_ref,
                "ydb_session_pool_pending_requests",
                MetricUnit::Count,
                "ydb session pool callers waiting for a session",
                base,
            ),
            session_pool_acquire_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    "ydb_session_pool_acquire_total",
                    MetricUnit::Count,
                    "ydb session pool acquire attempts by result",
                    &labeled("result", SessionPoolAcquireResult::LABELS[i]),
                )
            }),
            session_pool_acquire_seconds: std::array::from_fn(|i| {
                histogram(
                    backend_ref,
                    "ydb_session_pool_acquire_seconds",
                    MetricUnit::Seconds,
                    "ydb session pool acquire duration by result",
                    &labeled("result", SessionPoolAcquireResult::LABELS[i]),
                )
            }),
            session_pool_session_create_seconds: histogram(
                backend_ref,
                "ydb_session_pool_session_create_seconds",
                MetricUnit::Seconds,
                "ydb session pool session creation duration",
                base,
            ),
            session_pool_sessions_created_total: counter(
                backend_ref,
                "ydb_session_pool_sessions_created_total",
                MetricUnit::Count,
                "ydb session pool sessions created",
                base,
            ),
            session_pool_sessions_closed_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    "ydb_session_pool_sessions_closed_total",
                    MetricUnit::Count,
                    "ydb session pool sessions closed by reason",
                    &labeled("reason", SessionPoolCloseReason::LABELS[i]),
                )
            }),
            session_pool_session_use_seconds: histogram(
                backend_ref,
                "ydb_session_pool_session_use_seconds",
                MetricUnit::Seconds,
                "ydb session pool session lease duration",
                base,
            ),
            session_pool_attach_stream_closed_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    "ydb_session_pool_attach_stream_closed_total",
                    MetricUnit::Count,
                    "ydb session pool AttachSession stream closures by reason",
                    &labeled("reason", SessionPoolAttachStreamCloseReason::LABELS[i]),
                )
            }),
            query_operations_total: std::array::from_fn(|op| {
                std::array::from_fn(|result| {
                    counter(
                        backend_ref,
                        "ydb_query_operations_total",
                        MetricUnit::Count,
                        QUERY_OPERATIONS_TOTAL_DESCRIPTION,
                        &with_transaction_name(
                            labeled2(
                                "operation",
                                QueryOperation::LABELS[op],
                                "result",
                                QUERY_RESULT_LABELS[result],
                            ),
                            "",
                        ),
                    )
                })
            }),
            query_operation_duration_seconds: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb_query_operation_duration_seconds",
                    MetricUnit::Seconds,
                    QUERY_OPERATION_DURATION_SECONDS_DESCRIPTION,
                    &with_transaction_name(labeled("operation", QueryOperation::LABELS[op]), ""),
                )
            }),
            query_result_rows: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb_query_result_rows",
                    MetricUnit::Count,
                    QUERY_RESULT_ROWS_DESCRIPTION,
                    &with_transaction_name(labeled("operation", QueryOperation::LABELS[op]), ""),
                )
            }),
            query_result_bytes: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb_query_result_bytes",
                    MetricUnit::Bytes,
                    QUERY_RESULT_BYTES_DESCRIPTION,
                    &with_transaction_name(labeled("operation", QueryOperation::LABELS[op]), ""),
                )
            }),
            query_transactions_total: std::array::from_fn(|result| {
                counter(
                    backend_ref,
                    "ydb_query_transactions_total",
                    MetricUnit::Count,
                    QUERY_TRANSACTIONS_TOTAL_DESCRIPTION,
                    &with_transaction_name(
                        labeled("result", QueryTransactionResult::LABELS[result]),
                        "",
                    ),
                )
            }),
            query_transaction_duration_seconds: histogram(
                backend_ref,
                "ydb_query_transaction_duration_seconds",
                MetricUnit::Seconds,
                QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION,
                &with_transaction_name(base.to_vec(), ""),
            ),
            dynamic: DynamicCaches::default(),
            base_labels: base.to_vec(),
            backend,
        }
    }

    /// Full label set for a first dynamic-series registration: the recorder's
    /// static labels first, then the series' dynamic labels.
    pub(crate) fn dynamic_labels(&self, dynamic: Vec<MetricLabel>) -> Vec<MetricLabel> {
        let mut labels = self.base_labels.clone();
        labels.extend(dynamic);
        labels
    }

    pub(crate) fn counter(
        &self,
        name: impl Into<Cow<'static, str>>,
        unit: MetricUnit,
        description: impl Into<Cow<'static, str>>,
        labels: &[MetricLabel],
    ) -> CounterHandle {
        counter(self.backend.as_ref(), name, unit, description, labels)
    }

    pub(crate) fn gauge(
        &self,
        name: impl Into<Cow<'static, str>>,
        unit: MetricUnit,
        description: impl Into<Cow<'static, str>>,
        labels: &[MetricLabel],
    ) -> GaugeHandle {
        gauge(self.backend.as_ref(), name, unit, description, labels)
    }

    pub(crate) fn histogram(
        &self,
        name: impl Into<Cow<'static, str>>,
        unit: MetricUnit,
        description: impl Into<Cow<'static, str>>,
        labels: &[MetricLabel],
    ) -> HistogramHandle {
        histogram(self.backend.as_ref(), name, unit, description, labels)
    }
}
