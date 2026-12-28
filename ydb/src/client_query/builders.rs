use std::borrow::Cow;
use std::collections::HashMap;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::TxMode;
use crate::client_metrics::{MetricsRecorder, QueryLabels, QueryOperation, ydb_status_code_label};
use crate::errors::{YdbError, YdbResult};
use crate::result::{ResultSet, Row};
use crate::types::Value;

use super::FromYdbRow;
use super::exec::{
    CallOptions, ClientExecContext, ExecTarget, TxExecContext, client_begin_stream,
    resolve_commit_tx, tx_begin_stream,
};
use super::stream_facade::{QueryStream, materialize_query};

use futures_util::future::BoxFuture;

pub enum ExecCall {}
pub struct OneRow<T>(PhantomData<T>);
pub struct OptionalRow<T>(PhantomData<T>);
pub enum OneResultSet {}
pub enum Streamed {}

/// One-shot [`QueryClient`] calls (`exec`, `query_row`, …).
pub struct ClientOneShot;
/// Calls inside [`Transaction`] (`retry_tx` callback).
pub struct Interactive;

pub type ExecBuilder<'a, S = ClientOneShot> = CallBuilder<'a, ExecCall, S>;
pub type QueryRowBuilder<'a, T = Row, S = ClientOneShot> = CallBuilder<'a, OneRow<T>, S>;
pub type OptionalRowBuilder<'a, T = Row, S = ClientOneShot> = CallBuilder<'a, OptionalRow<T>, S>;
pub type ResultSetBuilder<'a, S = ClientOneShot> = CallBuilder<'a, OneResultSet, S>;
pub type QueryStreamBuilder<'a, S = ClientOneShot> = CallBuilder<'a, Streamed, S>;

pub struct CallBuilder<'a, K, S = ClientOneShot> {
    core: ExecTarget<'a>,
    text: String,
    params: HashMap<String, Value>,
    opts: CallOptions,
    _kind: PhantomData<fn() -> K>,
    _scope: PhantomData<S>,
}

impl<'a, K> CallBuilder<'a, K, ClientOneShot> {
    pub(crate) fn new_client(ctx: &'a mut ClientExecContext, text: String) -> Self {
        Self {
            text: super::prepend_table_path_prefix(ctx.table_path_prefix_pragma.as_deref(), text),
            core: ExecTarget::Client(ctx),
            params: HashMap::new(),
            opts: CallOptions::default(),
            _kind: PhantomData,
            _scope: PhantomData,
        }
    }

    /// Execute with an empty `session_id` (server-side implicit session) instead of
    /// leasing from the driver pool.
    pub fn with_implicit_session(mut self) -> Self {
        self.opts.implicit_session = true;
        self
    }
}

impl<'a, K> CallBuilder<'a, K, Interactive> {
    pub(crate) fn new_tx(ctx: &'a mut TxExecContext, text: String) -> Self {
        Self {
            text: super::prepend_table_path_prefix(ctx.table_path_prefix_pragma.as_deref(), text),
            core: ExecTarget::Tx(ctx),
            params: HashMap::new(),
            opts: CallOptions::default(),
            _kind: PhantomData,
            _scope: PhantomData,
        }
    }
}

impl<'a, K, S> CallBuilder<'a, K, S> {
    fn into_kind<K2>(self) -> CallBuilder<'a, K2, S> {
        CallBuilder {
            core: self.core,
            text: self.text,
            params: self.params,
            opts: self.opts,
            _kind: PhantomData,
            _scope: PhantomData,
        }
    }

    pub fn param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(name.into(), value.into());
        self
    }

    pub fn params(mut self, params: HashMap<String, Value>) -> Self {
        self.params.extend(params);
        self
    }

    /// Wall-clock limit for the call.
    ///
    /// On [`QueryClient`], this sets the deadline for the retry loop (all attempts and
    /// backoff). Without `.timeout()`, retries continue until a non-retryable error.
    /// Materializing builders (`exec`, `query_result_set`, `query_row`) retry the full
    /// open+drain+close cycle; streaming [`Self::query`] retries only stream open.
    ///
    /// Inside an interactive transaction this bounds a single attempt and is capped by the
    /// remaining [`QueryClient::retry_tx`] `.timeout()` when set. There is no in-place
    /// query retry; the outer `retry_tx` loop owns tx-scoped retries.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.opts.timeout = Some(timeout);
        self
    }

    /// When `true`, also retry errors that are safe only for idempotent operations.
    ///
    /// Default is `false`: only always-retryable errors (for example `ABORTED`,
    /// `RESOURCE_EXHAUSTED`) are retried. Has no effect inside an interactive
    /// transaction — use [`QueryClient::retry_tx`] `.idempotent(true)` instead.
    pub fn idempotent(mut self, idempotent: bool) -> Self {
        self.opts.idempotent = Some(idempotent);
        self
    }

    pub fn collect_stats(mut self) -> Self {
        self.opts.collect_stats = true;
        self
    }

    /// Override auto-commit (`commit_tx` in Query Service `TxControl`).
    ///
    /// One-shot defaults depend on [`Self::with_tx_mode`]: implicit mode relies on the server;
    /// explicit modes default to `commit_tx: true`. Interactive transactions default to
    /// `commit_tx: false` unless [`Self::with_commit(true)`] is set on the last query.
    ///
    /// When using [`Self::query`] with `with_commit(true)` inside a transaction, you must
    /// fully drain the stream and call [`QueryStream::close`] — dropping the stream early
    /// cancels the gRPC call and does not commit.
    pub fn with_commit(mut self, commit: bool) -> Self {
        self.opts.commit_tx = Some(commit);
        self
    }

    /// Set transaction isolation for this call.
    ///
    /// Default on [`QueryClient`] is [`TxMode::Implicit`] (no `tx_control`; the server
    /// infers isolation from the SQL). Interactive transactions use the mode from
    /// [`TransactionOptions`] unless overridden here.
    ///
    /// [`TxMode::Implicit`] inside [`Transaction`] returns a runtime error — DDL and
    /// other non-transactional statements must run on [`QueryClient`], not inside a transaction.
    pub fn with_tx_mode(mut self, mode: TxMode) -> Self {
        self.opts.tx_mode = Some(mode);
        self
    }

    /// Shorthand for [`Self::with_tx_mode`](TxMode::Implicit) (ImplicitTx / NoTx).
    ///
    /// [`TxMode::Implicit`] inside [`Transaction`] returns a runtime error — DDL and
    /// other non-transactional statements must run on [`QueryClient`], not inside a transaction.
    pub fn implicit_tx(self) -> Self {
        self.with_tx_mode(TxMode::Implicit)
    }

    /// Give the call an application-chosen name for the named query metric
    /// rows: in addition to the common `ydb.query.operation.completed`,
    /// `ydb.query.operation.duration`, `ydb.query.operation.failed`,
    /// `ydb.query.operation.result.rows`, and `ydb.query.operation.result.bytes`
    /// series the operation is recorded into
    /// `ydb.query.named.operation.completed{transaction_name,query_name,result}`,
    /// `ydb.query.named.operation.duration{transaction_name,query_name}`,
    /// `ydb.query.named.operation.failed{transaction_name,query_name,status_code}` (on failure), and
    /// `ydb.query.named.result.rows` / `ydb.query.named.result.bytes{transaction_name,query_name}`
    /// (on success). Calls outside a named transaction use `transaction_name=""`.
    ///
    /// Use a constant or a small, bounded set of generated names (for example,
    /// one per request handler), matching `[a-z0-9_]{1,64}`. Never use query
    /// text, parameters, identifiers, or other unbounded runtime data. Static
    /// strings are borrowed without allocation; owned `String` values are also
    /// supported. The default metrics adapter records malformed names under
    /// `query_name="__invalid__"` and shares one bounded-cache entry for all of
    /// them. A process-wide limiter emits at most one warning per second for
    /// malformed query names; the next warning includes the number suppressed.
    /// Validation never interrupts the query. The name is also recorded as the
    /// `ydb.query.name` span field, so traces correlate with the metric rows.
    /// Calls without a name write only the common series.
    pub fn with_name(mut self, query_name: impl Into<Cow<'static, str>>) -> Self {
        self.opts.query_name = Some(query_name.into());
        self
    }
}

impl<'a, T, S> CallBuilder<'a, OneRow<T>, S> {
    pub fn typed<U: FromYdbRow>(self) -> CallBuilder<'a, OneRow<U>, S> {
        self.into_kind()
    }

    pub fn optional(self) -> CallBuilder<'a, OptionalRow<T>, S> {
        self.into_kind()
    }
}

pub(crate) fn exactly_one_set(mut sets: Vec<ResultSet>) -> YdbResult<ResultSet> {
    match sets.len() {
        0 => Err(YdbError::Custom("expected 1 result set, got 0".to_string())),
        1 => Ok(sets.pop().expect("len checked")),
        count => Err(YdbError::Custom(format!(
            "expected 1 result set, got {count}"
        ))),
    }
}

pub(crate) fn take_single_row(result_set: ResultSet) -> YdbResult<Option<Row>> {
    let mut rows = result_set.into_iter();
    let row = rows.next();
    if rows.next().is_some() {
        return Err(YdbError::Custom(
            "expected at most 1 row in result set, got more".to_string(),
        ));
    }
    Ok(row)
}

impl<'a, S> IntoFuture for CallBuilder<'a, ExecCall, S> {
    type Output = YdbResult<()>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let recorder = target_recorder(&self.core);
            let start = Instant::now();
            let query_name = self.opts.query_name.clone();
            let result = materialize_query(&mut self.core, self.text, self.params, self.opts).await;
            let sizes = result.as_ref().ok().map(|query| (query.rows, query.bytes));
            record_query_operation(
                &recorder,
                QueryOperation::Exec,
                query_labels(&self.core, query_name.as_deref()),
                start,
                &result,
                sizes,
            );
            result.map(|_| ())
        })
    }
}

impl<'a, T: FromYdbRow + 'a, S> IntoFuture for CallBuilder<'a, OneRow<T>, S> {
    type Output = YdbResult<T>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let recorder = target_recorder(&self.core);
            let start = Instant::now();
            let query_name = self.opts.query_name.clone();
            let mut sizes = None;
            let result = async {
                let materialized =
                    materialize_query(&mut self.core, self.text, self.params, self.opts).await?;
                sizes = Some((materialized.rows, materialized.bytes));
                let set = exactly_one_set(materialized.sets)?;
                let row = take_single_row(set)?.ok_or(YdbError::NoRows)?;
                let delta = start.elapsed();
                record_row_query_time(&self.core, delta);
                T::from_row(row)
            }
            .await;
            record_query_operation(
                &recorder,
                QueryOperation::QueryRow,
                query_labels(&self.core, query_name.as_deref()),
                start,
                &result,
                sizes,
            );
            result
        })
    }
}

impl<'a, T: FromYdbRow + 'a, S> IntoFuture for CallBuilder<'a, OptionalRow<T>, S> {
    type Output = YdbResult<Option<T>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let recorder = target_recorder(&self.core);
            let start = Instant::now();
            let query_name = self.opts.query_name.clone();
            let mut sizes = None;
            let result = async {
                let materialized =
                    materialize_query(&mut self.core, self.text, self.params, self.opts).await?;
                sizes = Some((materialized.rows, materialized.bytes));
                let set = exactly_one_set(materialized.sets)?;
                let row = take_single_row(set)?.map(T::from_row).transpose();
                let delta = start.elapsed();
                record_row_query_time(&self.core, delta);
                row
            }
            .await;
            record_query_operation(
                &recorder,
                QueryOperation::QueryRow,
                query_labels(&self.core, query_name.as_deref()),
                start,
                &result,
                sizes,
            );
            result
        })
    }
}

impl<'a, S> IntoFuture for CallBuilder<'a, OneResultSet, S> {
    type Output = YdbResult<ResultSet>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let recorder = target_recorder(&self.core);
            let start = Instant::now();
            let query_name = self.opts.query_name.clone();
            let mut sizes = None;
            let result = materialize_query(&mut self.core, self.text, self.params, self.opts).await;
            let result = result.and_then(|materialized| {
                sizes = Some((materialized.rows, materialized.bytes));
                exactly_one_set(materialized.sets)
            });
            record_query_operation(
                &recorder,
                QueryOperation::QueryResultSet,
                query_labels(&self.core, query_name.as_deref()),
                start,
                &result,
                sizes,
            );
            result
        })
    }
}

impl<'a, S> IntoFuture for CallBuilder<'a, Streamed, S> {
    type Output = YdbResult<QueryStream<'a>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let recorder = target_recorder(&self.core);
            let start = Instant::now();
            let query_name = self.opts.query_name.clone();
            let commit_at_end = resolve_commit_tx(&self.core, &self.opts);
            match self.core {
                ExecTarget::Client(context) => {
                    let opened =
                        client_begin_stream(context, self.text, self.params, self.opts, false)
                            .await;
                    match opened {
                        Ok(opened) => Ok(QueryStream::from_client(
                            opened, recorder, query_name, start,
                        )),
                        Err(error) => {
                            let result: YdbResult<QueryStream<'a>> = Err(error);
                            record_query_operation(
                                &recorder,
                                QueryOperation::Query,
                                QueryLabels::new(None, query_name.as_deref()),
                                start,
                                &result,
                                None,
                            );
                            result
                        }
                    }
                }
                ExecTarget::Tx(context) => {
                    let transaction_name = context.transaction_name.clone();
                    let stream =
                        tx_begin_stream(context, self.text, self.params, self.opts, false).await;
                    match stream {
                        Ok(stream) => Ok(QueryStream::from_tx(
                            stream,
                            context,
                            commit_at_end,
                            recorder,
                            query_name,
                            start,
                        )),
                        Err(error) => {
                            let result: YdbResult<QueryStream<'a>> = Err(error);
                            record_query_operation(
                                &recorder,
                                QueryOperation::Query,
                                QueryLabels::new(
                                    transaction_name.as_deref(),
                                    query_name.as_deref(),
                                ),
                                start,
                                &result,
                                None,
                            );
                            result
                        }
                    }
                }
            }
        })
    }
}

fn target_recorder(core: &ExecTarget<'_>) -> Arc<dyn MetricsRecorder> {
    match core {
        ExecTarget::Client(ctx) => Arc::clone(&ctx.metrics_recorder),
        ExecTarget::Tx(ctx) => Arc::clone(&ctx.metrics_recorder),
    }
}

fn query_labels<'a>(core: &'a ExecTarget<'_>, query_name: Option<&'a str>) -> QueryLabels<'a> {
    let transaction_name = match core {
        ExecTarget::Client(_) => None,
        ExecTarget::Tx(context) => context.transaction_name.as_deref(),
    };
    QueryLabels::new(transaction_name, query_name)
}

/// Record one query service operation from the outcome the caller observes:
/// the `{operation.name,query.operation,result}` counter and duration histogram on any outcome,
/// the error status on failure, and the result sizes on success. With a query
/// name set, the same outcome is mirrored into the named series.
pub(crate) fn record_query_operation<T>(
    recorder: &Arc<dyn MetricsRecorder>,
    operation: QueryOperation,
    labels: QueryLabels<'_>,
    start: Instant,
    result: &YdbResult<T>,
    sizes: Option<(u64, u64)>,
) {
    let transaction_name = labels.transaction_name;
    match result {
        Ok(_) => {
            recorder.query_operation(transaction_name, operation, true, start.elapsed());
            if let Some((rows, bytes)) = sizes {
                recorder.query_operation_result(transaction_name, operation, rows, bytes);
            }
        }
        Err(error) => {
            recorder.query_operation(transaction_name, operation, false, start.elapsed());
            recorder.query_operation_error(
                transaction_name,
                operation,
                ydb_status_code_label(error),
            );
        }
    }
    if let Some(name) = labels.query_name {
        match result {
            Ok(_) => {
                recorder.query_named_operation(transaction_name, name, true, start.elapsed());
                if let Some((rows, bytes)) = sizes {
                    recorder.query_named_operation_result(transaction_name, name, rows, bytes);
                }
            }
            Err(error) => {
                recorder.query_named_operation(transaction_name, name, false, start.elapsed());
                recorder.query_named_operation_error(
                    transaction_name,
                    name,
                    ydb_status_code_label(error),
                );
            }
        }
    }
}

/// Record the existing row-query-time histogram (client or transaction variant).
fn record_row_query_time(core: &ExecTarget<'_>, delta: Duration) {
    match core {
        ExecTarget::Client(core) => core
            .metrics_recorder
            .client_row_query_time_histogram()
            .record(delta.as_secs_f64()),
        ExecTarget::Tx(core) => core
            .metrics_recorder
            .client_transaction_row_query_time_histogram()
            .record(delta.as_secs_f64()),
    }
}

/// Query execution entry points for [`QueryClient`](crate::QueryClient) and
/// [`Transaction`](crate::Transaction).
///
/// One-shot helpers are layered on [`Self::query`]:
///
/// - [`Self::query`] — streaming response (lazy via [`QueryStream`])
/// - [`Self::query_result_set`] — `query` + drain + exactly one result set
/// - [`Self::query_row`] — `query_result_set` + at most one row
/// - [`Self::exec`] — `query` + drain and discard (success = no error)
pub trait QueryExecutor {
    type Scope;
    fn exec(&mut self, text: impl Into<String>) -> ExecBuilder<'_, Self::Scope>;
    fn query(&mut self, text: impl Into<String>) -> QueryStreamBuilder<'_, Self::Scope>;
    fn query_result_set(&mut self, text: impl Into<String>) -> ResultSetBuilder<'_, Self::Scope>;
    fn query_row(&mut self, text: impl Into<String>) -> QueryRowBuilder<'_, Row, Self::Scope>;
}

macro_rules! impl_client_query_methods {
    () => {
        pub fn exec(&mut self, text: impl Into<String>) -> ExecBuilder<'_, ClientOneShot> {
            CallBuilder::new_client(&mut self.ctx, text.into())
        }

        pub fn query(&mut self, text: impl Into<String>) -> QueryStreamBuilder<'_, ClientOneShot> {
            CallBuilder::new_client(&mut self.ctx, text.into())
        }

        pub fn query_result_set(
            &mut self,
            text: impl Into<String>,
        ) -> ResultSetBuilder<'_, ClientOneShot> {
            CallBuilder::new_client(&mut self.ctx, text.into())
        }

        pub fn query_row(
            &mut self,
            text: impl Into<String>,
        ) -> QueryRowBuilder<'_, Row, ClientOneShot> {
            self.ctx
                .metrics_recorder
                .client_query_row_counter()
                .increment(1);
            CallBuilder::new_client(&mut self.ctx, text.into())
        }
    };
}

macro_rules! impl_tx_query_methods {
    () => {
        pub fn exec(&mut self, text: impl Into<String>) -> ExecBuilder<'_, Interactive> {
            self.ctx
                .metrics_recorder
                .client_transaction_exec_counter()
                .increment(1);
            CallBuilder::new_tx(&mut self.ctx, text.into())
        }

        pub fn query(&mut self, text: impl Into<String>) -> QueryStreamBuilder<'_, Interactive> {
            CallBuilder::new_tx(&mut self.ctx, text.into())
        }

        pub fn query_result_set(
            &mut self,
            text: impl Into<String>,
        ) -> ResultSetBuilder<'_, Interactive> {
            CallBuilder::new_tx(&mut self.ctx, text.into())
        }

        pub fn query_row(
            &mut self,
            text: impl Into<String>,
        ) -> QueryRowBuilder<'_, Row, Interactive> {
            self.ctx
                .metrics_recorder
                .client_transaction_query_row_counter()
                .increment(1);
            CallBuilder::new_tx(&mut self.ctx, text.into())
        }
    };
}

pub(crate) use impl_client_query_methods;
pub(crate) use impl_tx_query_methods;

#[cfg(test)]
mod table_path_prefix_tests {
    use super::*;
    use crate::client_metrics::DefaultMetricsRecorder;
    use crate::grpc_connection_manager::GrpcConnectionManager;
    use crate::grpc_wrapper::runtime_interceptors::MultiInterceptor;
    use crate::load_balancer::{SharedLoadBalancer, StaticLoadBalancer};
    use crate::retry_settings::RetrySettings;
    use crate::session_pool::{SessionPool, SessionPoolSettings};
    use crate::{GrpcOptions, QueryClient};
    use http::Uri;
    use std::sync::Arc;

    fn client() -> QueryClient {
        QueryClient::new(
            GrpcConnectionManager::new(
                SharedLoadBalancer::new_with_balancer(Box::new(StaticLoadBalancer::new(
                    Uri::from_static("http://127.0.0.1:1"),
                ))),
                "test".into(),
                MultiInterceptor::new(),
                GrpcOptions::default(),
                Arc::new(DefaultMetricsRecorder::new()),
            ),
            SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1)),
            RetrySettings::with_default_backoff(),
            Arc::new(DefaultMetricsRecorder::new()),
        )
    }

    #[test]
    fn table_path_prefix_all_query_builders_preserve_sql_and_params() {
        let sql = "DECLARE $id AS Int64;\nPRAGMA TablePathPrefix = '/explicit'; SELECT $id;";
        let mut plain = client();
        assert_eq!(plain.query_row(sql).text, sql);
        let mut scoped = plain
            .with_table_path_prefix("/local/a\\\"\n\r\t\u{1}кириллица")
            .unwrap();
        let expected = format!(
            "PRAGMA TablePathPrefix = \"/local/a\\\\\\\"\\x0a\\x0d\\x09\\x01кириллица\";\n{sql}"
        );
        assert_eq!(scoped.exec(sql).text, expected);
        assert_eq!(scoped.query(sql).text, expected);
        assert_eq!(scoped.query_result_set(sql).text, expected);
        assert_eq!(scoped.query_row(sql).text, expected);
        assert_eq!(scoped.query_row(sql).optional().text, expected);
        let typed = scoped.query_row(sql).typed::<Row>().param("$id", 42_i64);
        assert_eq!(typed.text, expected);
        assert_eq!(typed.params.get("$id"), Some(&Value::from(42_i64)));
        let mut tx = TxExecContext {
            tx_mode: TxMode::SerializableReadWrite,
            begin: false,
            state: super::super::exec::TxState::Committed,
            retry_deadline: None,
            metrics_recorder: Arc::new(DefaultMetricsRecorder::new()),
            transaction_name: None,
            table_path_prefix_pragma: scoped.ctx.table_path_prefix_pragma.clone(),
        };
        assert_eq!(
            CallBuilder::<ExecCall, Interactive>::new_tx(&mut tx, sql.into()).text,
            expected
        );
    }
}
