use std::borrow::Cow;
use std::string::ToString;
use std::sync::Arc;

use crate::client_metrics::backend::{
    CounterHandle, GaugeHandle, HistogramHandle, MetricDescription, MetricLabel, MetricUnit,
    MetricsBackend,
};
use crate::client_metrics::dynamic::DynamicCaches;
use crate::client_metrics::{
    CLIENT_OPERATION_DURATION_METRIC, CLIENT_RETRY_DURATION_METRIC, DRIVER_NAME_LABEL_KEY,
    OPERATION_NAME_EXECUTE_QUERY, OPERATION_NAME_LABEL_KEY, OPERATION_NAME_RETRY_TRANSACTION,
    QueryOperation, QueryTransactionResult, SESSION_POOL_COUNT_METRIC, SessionPoolAcquireResult,
    SessionPoolAttachStreamCloseReason, SessionPoolCloseReason,
};

const DEFAULT_DRIVER_NAME: &str = "main";

/// HELP text for `ydb.query.operation.completed`.
pub(crate) const QUERY_OPERATIONS_TOTAL_DESCRIPTION: &str =
    "ydb query operations by operation and result";
/// HELP text for `ydb.query.operation.duration`.
pub(crate) const QUERY_OPERATION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb query operation duration";
/// HELP text for `ydb.query.operation.result.rows`.
pub(crate) const QUERY_RESULT_ROWS_DESCRIPTION: &str = "ydb query result rows";
/// HELP text for `ydb.query.operation.result.bytes`.
pub(crate) const QUERY_RESULT_BYTES_DESCRIPTION: &str = "ydb query approximate result bytes";
/// HELP text for `ydb.query.transaction.completed`.
pub(crate) const QUERY_TRANSACTIONS_TOTAL_DESCRIPTION: &str = "ydb retried transactions by result";
/// HELP text for `ydb.client.retry.duration` (both non-transaction and transaction retries).
pub(crate) const QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb retry duration including all attempts";
/// HELP text for `ydb.query.operation.failed`.
pub(crate) const QUERY_ERRORS_TOTAL_DESCRIPTION: &str = "ydb query errors by operation and status";
/// HELP text for `ydb.query.transaction.retry.started`.
pub(crate) const QUERY_TRANSACTION_RETRIES_TOTAL_DESCRIPTION: &str =
    "ydb query transaction retries started, by previous error status";
/// HELP text for `ydb.query.named.operation.completed`.
pub(crate) const QUERY_NAMED_OPERATIONS_TOTAL_DESCRIPTION: &str =
    "ydb named query operations by result";
/// HELP text for `ydb.query.named.operation.duration`.
pub(crate) const QUERY_NAMED_OPERATION_DURATION_SECONDS_DESCRIPTION: &str =
    "ydb named query operation duration";
/// HELP text for `ydb.query.named.operation.failed`.
pub(crate) const QUERY_NAMED_ERRORS_TOTAL_DESCRIPTION: &str = "ydb named query errors by status";
/// HELP text for `ydb.query.named.result.rows`.
pub(crate) const QUERY_NAMED_RESULT_ROWS_DESCRIPTION: &str = "ydb named query result rows";
/// HELP text for `ydb.query.named.result.bytes`.
pub(crate) const QUERY_NAMED_RESULT_BYTES_DESCRIPTION: &str =
    "ydb named query approximate result bytes";

/// HELP text shared by every state in `ydb.query.session.count`.
const SESSION_POOL_SESSIONS_DESCRIPTION: &str = "ydb session pool entries by state (idle, used)";

/// Number of `result` label values for `ydb.query.operation.completed`; sizes its
/// per-operation handle arrays. Indexed by `usize::from(!ok)`.
pub(crate) const QUERY_RESULT_COUNT: usize = 2;

/// `result` label values for `ydb.query.operation.completed`.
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

/// Target identity required by canonical YDB client and session-pool metrics.
#[derive(Clone, Debug, Default)]
pub(crate) struct MetricsTarget {
    endpoint: String,
    database: String,
}

impl MetricsTarget {
    pub(crate) fn new(endpoint: String, database: String) -> Self {
        Self { endpoint, database }
    }

    fn pool_name(&self) -> String {
        format!(
            "{}/{}",
            self.endpoint.trim_end_matches('/'),
            self.database.trim_start_matches('/')
        )
    }
}

fn client_operation_labels_for(
    base: &[MetricLabel],
    target: &MetricsTarget,
    operation_name: &'static str,
    dynamic: Vec<MetricLabel>,
) -> Vec<MetricLabel> {
    let mut labels = base.to_vec();
    labels.push(MetricLabel::new("database", target.database.clone()));
    labels.push(MetricLabel::new("endpoint", target.endpoint.clone()));
    labels.push(MetricLabel::new(OPERATION_NAME_LABEL_KEY, operation_name));
    labels.extend(dynamic);
    labels
}

fn query_operation_labels_for(
    base: &[MetricLabel],
    operation: QueryOperation,
    dynamic: Vec<MetricLabel>,
) -> Vec<MetricLabel> {
    let mut labels = base.to_vec();
    labels.push(MetricLabel::new(
        OPERATION_NAME_LABEL_KEY,
        operation.operation_name(),
    ));
    labels.push(MetricLabel::new(
        "query.operation",
        QueryOperation::LABELS[operation.index()],
    ));
    labels.extend(dynamic);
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
    pub client_retry_duration: HistogramHandle,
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
    pub query_transaction_retry_duration: HistogramHandle,
    /// Handle caches for the dynamic series (runtime string labels).
    pub dynamic: DynamicCaches,
    /// Static label prefix (driver name + extra labels), prepended to dynamic
    /// series labels when their handles are first registered.
    base_labels: Vec<MetricLabel>,
    target: MetricsTarget,
    backend: Arc<dyn MetricsBackend>,
}

impl MetricsNames {
    pub(crate) fn new_with_target(
        base: Vec<MetricLabel>,
        target: MetricsTarget,
        backend: Arc<dyn MetricsBackend>,
    ) -> Self {
        Self::from_base(&base, target, backend)
    }

    fn from_base(
        base: &[MetricLabel],
        target: MetricsTarget,
        backend: Arc<dyn MetricsBackend>,
    ) -> Self {
        let labeled = |name: &'static str, value: &'static str| {
            let mut labels = base.to_vec();
            labels.push(MetricLabel::new(name, value));
            labels
        };
        let session_labels = |dynamic: Vec<MetricLabel>| {
            let mut labels = base.to_vec();
            labels.push(MetricLabel::new(
                "ydb.query.session.pool.name",
                target.pool_name(),
            ));
            labels.extend(dynamic);
            labels
        };
        let session_labeled = |name: &'static str, value: &'static str| {
            session_labels(vec![MetricLabel::new(name, value)])
        };
        let client_labels = |operation_name: &'static str, dynamic: Vec<MetricLabel>| {
            client_operation_labels_for(base, &target, operation_name, dynamic)
        };
        let query_labels = |operation: QueryOperation, dynamic: Vec<MetricLabel>| {
            query_operation_labels_for(base, operation, dynamic)
        };
        let backend_ref = backend.as_ref();
        Self {
            client_new_counter: counter(
                backend_ref,
                "ydb.client.driver.created",
                MetricUnit::Count,
                "ydb new client counter",
                base,
            ),
            client_new_table_client_counter: counter(
                backend_ref,
                "ydb.client.table.created",
                MetricUnit::Count,
                "ydb new table client counter",
                base,
            ),
            client_new_query_client_counter: counter(
                backend_ref,
                "ydb.client.query.created",
                MetricUnit::Count,
                "ydb new query client counter",
                base,
            ),
            client_new_scheme_client_counter: counter(
                backend_ref,
                "ydb.client.scheme.created",
                MetricUnit::Count,
                "ydb new scheme client counter",
                base,
            ),
            client_new_topic_client_counter: counter(
                backend_ref,
                "ydb.client.topic.created",
                MetricUnit::Count,
                "ydb new topic client counter",
                base,
            ),
            client_query_row_counter: counter(
                backend_ref,
                "ydb.client.query.row.calls",
                MetricUnit::Count,
                "ydb client query row counter",
                base,
            ),
            client_transaction_query_row_counter: counter(
                backend_ref,
                "ydb.client.transaction.query.row.calls",
                MetricUnit::Count,
                "ydb client transaction query row counter",
                base,
            ),
            client_transaction_exec_counter: counter(
                backend_ref,
                "ydb.client.transaction.exec.calls",
                MetricUnit::Count,
                "ydb client transaction exec counter",
                base,
            ),
            client_transaction_commit_counter: counter(
                backend_ref,
                "ydb.client.transaction.commit.calls",
                MetricUnit::Count,
                "ydb client transaction commit counter",
                base,
            ),
            client_transaction_rollback_counter: counter(
                backend_ref,
                "ydb.client.transaction.rollback.calls",
                MetricUnit::Count,
                "ydb client transaction rollback counter",
                base,
            ),
            client_retry_duration: histogram(
                backend_ref,
                CLIENT_RETRY_DURATION_METRIC,
                MetricUnit::Seconds,
                QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION,
                &client_labels(OPERATION_NAME_EXECUTE_QUERY, Vec::new()),
            ),
            client_transaction_row_query_time_histogram: histogram(
                backend_ref,
                CLIENT_OPERATION_DURATION_METRIC,
                MetricUnit::Seconds,
                "ydb interactive transaction row query attempt duration",
                &client_labels(OPERATION_NAME_EXECUTE_QUERY, Vec::new()),
            ),
            session_pool_sessions_idle: gauge(
                backend_ref,
                SESSION_POOL_COUNT_METRIC,
                MetricUnit::Count,
                SESSION_POOL_SESSIONS_DESCRIPTION,
                &session_labeled("ydb.query.session.state", "idle"),
            ),
            session_pool_sessions_active: gauge(
                backend_ref,
                SESSION_POOL_COUNT_METRIC,
                MetricUnit::Count,
                SESSION_POOL_SESSIONS_DESCRIPTION,
                &session_labeled("ydb.query.session.state", "used"),
            ),
            session_pool_sessions_creating: gauge(
                backend_ref,
                "ydb.query.session.creating",
                MetricUnit::Count,
                "ydb session pool session creations in flight",
                &session_labels(Vec::new()),
            ),
            session_pool_size_limit: gauge(
                backend_ref,
                "ydb.query.session.max",
                MetricUnit::Count,
                "ydb session pool size limit",
                &session_labels(Vec::new()),
            ),
            session_pool_pending_requests: gauge(
                backend_ref,
                "ydb.query.session.acquire.pending",
                MetricUnit::Count,
                "ydb session pool callers waiting for a session",
                &session_labels(Vec::new()),
            ),
            session_pool_acquire_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    "ydb.query.session.acquire.completed",
                    MetricUnit::Count,
                    "ydb session pool acquire attempts by result",
                    &session_labeled("result", SessionPoolAcquireResult::LABELS[i]),
                )
            }),
            session_pool_acquire_seconds: std::array::from_fn(|i| {
                histogram(
                    backend_ref,
                    "ydb.query.session.acquire.duration",
                    MetricUnit::Seconds,
                    "ydb session pool acquire duration by result",
                    &session_labeled("result", SessionPoolAcquireResult::LABELS[i]),
                )
            }),
            session_pool_session_create_seconds: histogram(
                backend_ref,
                "ydb.query.session.create_time",
                MetricUnit::Seconds,
                "ydb session pool session creation duration",
                &session_labels(Vec::new()),
            ),
            session_pool_sessions_created_total: counter(
                backend_ref,
                "ydb.query.session.created",
                MetricUnit::Count,
                "ydb session pool sessions created",
                &session_labels(Vec::new()),
            ),
            session_pool_sessions_closed_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    SessionPoolCloseReason::METRIC_NAMES[i],
                    MetricUnit::Count,
                    "ydb session pool sessions closed or retired by reason",
                    &session_labeled("reason", SessionPoolCloseReason::LABELS[i]),
                )
            }),
            session_pool_session_use_seconds: histogram(
                backend_ref,
                "ydb.query.session.use.duration",
                MetricUnit::Seconds,
                "ydb session pool session lease duration",
                &session_labels(Vec::new()),
            ),
            session_pool_attach_stream_closed_total: std::array::from_fn(|i| {
                counter(
                    backend_ref,
                    "ydb.query.session.attach_stream.closed",
                    MetricUnit::Count,
                    "ydb session pool AttachSession stream closures by reason",
                    &session_labeled("reason", SessionPoolAttachStreamCloseReason::LABELS[i]),
                )
            }),
            query_operations_total: std::array::from_fn(|op| {
                std::array::from_fn(|result| {
                    counter(
                        backend_ref,
                        "ydb.query.operation.completed",
                        MetricUnit::Count,
                        QUERY_OPERATIONS_TOTAL_DESCRIPTION,
                        &with_transaction_name(
                            query_labels(
                                QueryOperation::ALL[op],
                                vec![MetricLabel::new("result", QUERY_RESULT_LABELS[result])],
                            ),
                            "",
                        ),
                    )
                })
            }),
            query_operation_duration_seconds: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb.query.operation.duration",
                    MetricUnit::Seconds,
                    QUERY_OPERATION_DURATION_SECONDS_DESCRIPTION,
                    &with_transaction_name(query_labels(QueryOperation::ALL[op], Vec::new()), ""),
                )
            }),
            query_result_rows: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb.query.operation.result.rows",
                    MetricUnit::Count,
                    QUERY_RESULT_ROWS_DESCRIPTION,
                    &with_transaction_name(query_labels(QueryOperation::ALL[op], Vec::new()), ""),
                )
            }),
            query_result_bytes: std::array::from_fn(|op| {
                histogram(
                    backend_ref,
                    "ydb.query.operation.result.bytes",
                    MetricUnit::Bytes,
                    QUERY_RESULT_BYTES_DESCRIPTION,
                    &with_transaction_name(query_labels(QueryOperation::ALL[op], Vec::new()), ""),
                )
            }),
            query_transactions_total: std::array::from_fn(|result| {
                counter(
                    backend_ref,
                    "ydb.query.transaction.completed",
                    MetricUnit::Count,
                    QUERY_TRANSACTIONS_TOTAL_DESCRIPTION,
                    &with_transaction_name(
                        labeled("result", QueryTransactionResult::LABELS[result]),
                        "",
                    ),
                )
            }),
            query_transaction_retry_duration: histogram(
                backend_ref,
                CLIENT_RETRY_DURATION_METRIC,
                MetricUnit::Seconds,
                QUERY_TRANSACTION_DURATION_SECONDS_DESCRIPTION,
                &with_transaction_name(
                    client_labels(OPERATION_NAME_RETRY_TRANSACTION, Vec::new()),
                    "",
                ),
            ),
            dynamic: DynamicCaches::default(),
            base_labels: base.to_vec(),
            target,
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

    pub(crate) fn client_operation_labels(
        &self,
        operation_name: &'static str,
        dynamic: Vec<MetricLabel>,
    ) -> Vec<MetricLabel> {
        client_operation_labels_for(&self.base_labels, &self.target, operation_name, dynamic)
    }

    pub(crate) fn query_operation_labels(
        &self,
        operation: QueryOperation,
        dynamic: Vec<MetricLabel>,
    ) -> Vec<MetricLabel> {
        query_operation_labels_for(&self.base_labels, operation, dynamic)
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

#[cfg(all(test, feature = "metrics"))]
mod prometheus_tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};

    use super::{MetricsNames, MetricsTarget, base_labels};
    use crate::client_metrics::backend::{MetricDescription, MetricsBackend};
    use crate::client_metrics::metrics_facade::MetricsFacadeBackend;
    use crate::client_metrics::tests::{CapturedMetricKind, full_catalog_expectations};
    use crate::client_metrics::{QueryOperation, QueryTransactionResult};

    #[track_caller]
    fn assert_exposition_line(rendered: &str, expected: &str) {
        assert_eq!(
            rendered.lines().filter(|line| *line == expected).count(),
            1,
            "expected exactly one {expected:?} in Prometheus exposition:\n{rendered}"
        );
    }

    #[test]
    fn prometheus_exposition_uses_translated_otel_names_and_labels() {
        let recorder = Arc::new(
            PrometheusBuilder::new()
                .set_buckets_for_metric(Matcher::Suffix(".duration".to_string()), &[0.1, 0.5, 1.0])
                .expect("duration bucket matcher")
                .build_recorder(),
        );
        let handle = recorder.handle();
        let backend: Arc<dyn MetricsBackend> = Arc::new(MetricsFacadeBackend::local(recorder));
        let metrics = MetricsNames::new_with_target(
            base_labels(Some("exporter-test".to_string()), Vec::new()),
            MetricsTarget::new("localhost:2136".to_string(), "/local".to_string()),
            backend,
        );

        metrics.client_new_counter.increment(1);
        metrics.session_pool_sessions_active.set(2.0);
        metrics.query_operations_total[QueryOperation::Exec.index()][0].increment(1);
        metrics.client_retry_duration.record(0.1);
        metrics.query_transaction_retry_duration.record(0.25);
        metrics.query_transactions_total[QueryTransactionResult::Commit.index()].increment(1);

        let rendered = handle.render();
        for expected in [
            "# TYPE ydb_client_driver_created counter",
            "ydb_client_driver_created{driver_name=\"exporter-test\"} 1",
            "# TYPE ydb_query_session_count gauge",
            "ydb_query_session_pool_name=\"localhost:2136/local\"",
            "ydb_query_session_state=\"used\"",
            "database=\"/local\"",
            "endpoint=\"localhost:2136\"",
            "# TYPE ydb_query_operation_completed counter",
            "operation_name=\"ExecuteQuery\"",
            "query_operation=\"exec\"",
            "# TYPE ydb_client_retry_duration histogram",
            "ydb_client_retry_duration_bucket",
            "operation_name=\"RetryTransaction\"",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in Prometheus exposition:\n{rendered}"
            );
        }
        for expected in [
            "# HELP ydb_client_driver_created ydb new client counter",
            "# HELP ydb_query_session_count ydb session pool entries by state (idle, used)",
            "# HELP ydb_query_operation_completed ydb query operations by operation and result",
            "# HELP ydb_query_transaction_completed ydb retried transactions by result",
            "# HELP ydb_client_retry_duration ydb retry duration including all attempts",
            "ydb_client_driver_created{driver_name=\"exporter-test\"} 1",
            "ydb_query_session_count{driver_name=\"exporter-test\",ydb_query_session_pool_name=\"localhost:2136/local\",ydb_query_session_state=\"used\"} 2",
            "ydb_query_operation_completed{driver_name=\"exporter-test\",operation_name=\"ExecuteQuery\",query_operation=\"exec\",result=\"ok\",transaction_name=\"\"} 1",
            "ydb_query_transaction_completed{driver_name=\"exporter-test\",result=\"commit\",transaction_name=\"\"} 1",
        ] {
            assert_exposition_line(&rendered, expected);
        }

        let non_transaction_labels = "driver_name=\"exporter-test\",database=\"/local\",endpoint=\"localhost:2136\",operation_name=\"ExecuteQuery\"";
        let transaction_labels = "driver_name=\"exporter-test\",database=\"/local\",endpoint=\"localhost:2136\",operation_name=\"RetryTransaction\",transaction_name=\"\"";
        for (le, non_transaction_count, transaction_count) in
            [("0.1", 1, 0), ("0.5", 1, 1), ("1", 1, 1), ("+Inf", 1, 1)]
        {
            for (labels, count) in [
                (non_transaction_labels, non_transaction_count),
                (transaction_labels, transaction_count),
            ] {
                assert_exposition_line(
                    &rendered,
                    &format!("ydb_client_retry_duration_bucket{{{labels},le=\"{le}\"}} {count}"),
                );
            }
        }
        for (labels, sum) in [
            (non_transaction_labels, "0.1"),
            (transaction_labels, "0.25"),
        ] {
            assert_exposition_line(
                &rendered,
                &format!("ydb_client_retry_duration_sum{{{labels}}} {sum}"),
            );
            assert_exposition_line(
                &rendered,
                &format!("ydb_client_retry_duration_count{{{labels}}} 1"),
            );
        }

        for unexpected in [
            "ydb_client_driver_created_total",
            "ydb_client_retry_duration_seconds",
            "ydb_query_operation_result_bytes_bytes",
            "ydb_new_client_counter",
        ] {
            assert!(
                !rendered.contains(unexpected),
                "unexpected {unexpected:?} in Prometheus exposition:\n{rendered}"
            );
        }
    }

    #[test]
    fn prometheus_catalog_has_no_name_collisions_or_suffix_rewriting() {
        let mut builder = PrometheusBuilder::new();
        for matcher in [
            Matcher::Suffix(".duration".to_string()),
            Matcher::Suffix(".create_time".to_string()),
        ] {
            builder = builder
                .set_buckets_for_metric(matcher, &[0.1, 1.0])
                .expect("duration bucket matcher");
        }
        for name in [
            "ydb.query.operation.result.rows",
            "ydb.query.operation.result.bytes",
            "ydb.query.named.result.rows",
            "ydb.query.named.result.bytes",
        ] {
            builder = builder
                .set_buckets_for_metric(Matcher::Full(name.to_string()), &[1.0, 10.0])
                .expect("result size bucket matcher");
        }
        let recorder = Arc::new(builder.build_recorder());
        let handle = recorder.handle();
        let backend: Arc<dyn MetricsBackend> = Arc::new(MetricsFacadeBackend::local(recorder));
        let catalog = full_catalog_expectations();
        let translated = catalog
            .iter()
            .map(|(name, _, _)| name.replace('.', "_"))
            .collect::<BTreeSet<_>>();
        assert_eq!(translated.len(), 42);

        for (name, kind, unit) in &catalog {
            let description = MetricDescription::new(*name, *unit, "catalog test metric");
            match kind {
                CapturedMetricKind::Counter => {
                    backend.register_counter(&description, &[]).increment(1);
                }
                CapturedMetricKind::Gauge => {
                    backend.register_gauge(&description, &[]).set(1.0);
                }
                CapturedMetricKind::Histogram => {
                    backend.register_histogram(&description, &[]).record(0.5);
                }
            }
        }

        let rendered = handle.render();
        for (name, kind, _) in catalog {
            let translated_name = name.replace('.', "_");
            let metric_type = match kind {
                CapturedMetricKind::Counter => "counter",
                CapturedMetricKind::Gauge => "gauge",
                CapturedMetricKind::Histogram => "histogram",
            };
            assert_exposition_line(
                &rendered,
                &format!("# HELP {translated_name} catalog test metric"),
            );
            assert_exposition_line(
                &rendered,
                &format!("# TYPE {translated_name} {metric_type}"),
            );
            match kind {
                CapturedMetricKind::Counter | CapturedMetricKind::Gauge => {
                    assert_exposition_line(&rendered, &format!("{translated_name} 1"));
                }
                CapturedMetricKind::Histogram => {
                    assert_exposition_line(&rendered, &format!("{translated_name}_sum 0.5"));
                    assert_exposition_line(&rendered, &format!("{translated_name}_count 1"));
                    let finite_buckets: &[(&str, u64)] = if matches!(
                        name,
                        "ydb.query.operation.result.rows"
                            | "ydb.query.operation.result.bytes"
                            | "ydb.query.named.result.rows"
                            | "ydb.query.named.result.bytes"
                    ) {
                        &[("1", 1), ("10", 1)]
                    } else {
                        &[("0.1", 0), ("1", 1)]
                    };
                    for (le, count) in finite_buckets
                        .iter()
                        .copied()
                        .chain(std::iter::once(("+Inf", 1)))
                    {
                        assert_exposition_line(
                            &rendered,
                            &format!("{translated_name}_bucket{{le=\"{le}\"}} {count}"),
                        );
                    }
                }
            }
        }
        for prefix in ["# HELP ", "# TYPE "] {
            assert_eq!(
                rendered
                    .lines()
                    .filter(|line| line.starts_with(prefix))
                    .count(),
                42
            );
        }
        for unexpected in ["_duration_seconds", "_result_bytes_bytes", "_created_total"] {
            assert!(
                !rendered.contains(unexpected),
                "unexpected suffix {unexpected:?} in Prometheus catalog:\n{rendered}"
            );
        }
    }
}
