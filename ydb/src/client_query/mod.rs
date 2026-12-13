//! Query Service public facade (<https://github.com/ydb-platform/ydb-rs-sdk/issues/207>).
//!
//! Requires Rust 1.85+ (`AsyncFnMut` in [`QueryClient::retry_tx`]).

mod builders;
mod exec;
mod explain_query;
pub(crate) mod hooks;
mod retry_tx;
mod script;
mod stream_facade;

#[cfg(test)]
mod integration_test;

#[cfg(test)]
mod query_hooks_integration_test;

#[cfg(test)]
mod session_pool_integration_test;

#[cfg(test)]
mod session_pool_bench;

#[cfg(test)]
mod tx_modes_integration_test;

#[cfg(test)]
mod concurrent_result_sets_test;

use std::borrow::Cow;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::Uri;
use tracing::instrument;

use crate::client_metrics::{MetricsRecorder, QueryTransactionResult, ydb_status_code_label};
use crate::client_query::exec::TxState;
use crate::closure;
use crate::errors::{
    Idempotency, YdbError, YdbOrCustomerError, YdbResult, YdbResultWithCustomerErr,
};
use crate::grpc_connection_manager::GrpcConnectionManager;
use crate::grpc_wrapper::raw_query_service::client::RawQueryClient;
use crate::result::Row;

use crate::retry_settings::{RetrySettings, RetryState};
use crate::session_pool::SessionPool;
use builders::{impl_client_query_methods, impl_tx_query_methods};
use exec::{
    ClientExecContext, TxExecContext, ensure_interactive_tx_mode, tx_commit, tx_ensure_begin,
    tx_exec_context, tx_identity, tx_rollback,
};
use hooks::QueryTxHook;

/// Row-to-struct mapping (the sqlx `FromRow` analogue).
pub trait FromYdbRow: Sized {
    fn from_row(row: Row) -> YdbResult<Self>;
}

impl FromYdbRow for Row {
    fn from_row(row: Row) -> YdbResult<Self> {
        Ok(row)
    }
}

/// Query Service transaction isolation mode.
///
/// | Mode | One-shot [`QueryClient`] | Interactive [`Transaction`] |
/// |------|--------------------------|----------------------------------|
/// | [`Implicit`](Self::Implicit) | yes (default) | no |
/// | [`SerializableReadWrite`](Self::SerializableReadWrite) | yes | yes (default) |
/// | [`SnapshotReadOnly`](Self::SnapshotReadOnly) | yes | yes |
/// | [`SnapshotReadWrite`](Self::SnapshotReadWrite) | yes | yes |
/// | [`StaleReadOnly`](Self::StaleReadOnly) | yes | no |
/// | [`OnlineReadOnly`](Self::OnlineReadOnly) | yes | no |
/// | [`OnlineReadOnlyInconsistent`](Self::OnlineReadOnlyInconsistent) | yes | no |
///
/// Default for one-shot calls is [`Implicit`](Self::Implicit) (`tx_control: None`): the server
/// picks isolation from the SQL kind (DDL — non-transactional, `SELECT` — snapshot read-only,
/// DML — serializable read-write). Override per call with [`CallBuilder::with_tx_mode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TxMode {
    /// Server-side inference (ImplicitTx / NoTx). One-shot only.
    #[default]
    Implicit,
    SerializableReadWrite,
    SnapshotReadOnly,
    SnapshotReadWrite,
    StaleReadOnly,
    /// Online read-only with `allow_inconsistent_reads: false` (consistent reads).
    OnlineReadOnly,
    /// Online read-only with `allow_inconsistent_reads: true` (inconsistent reads).
    OnlineReadOnlyInconsistent,
}

impl TxMode {
    pub(crate) fn supported_in_interactive(self) -> bool {
        matches!(
            self,
            Self::SerializableReadWrite | Self::SnapshotReadOnly | Self::SnapshotReadWrite
        )
    }
}

#[derive(Clone, Debug)]
pub struct TransactionOptions {
    mode: TxMode,
    /// Call `BeginTransaction` RPC before the first `ExecuteQuery` instead of lazy `BeginTx`.
    begin: bool,
}

impl Default for TransactionOptions {
    fn default() -> Self {
        Self {
            mode: TxMode::SerializableReadWrite,
            begin: false,
        }
    }
}

impl TransactionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_mode(mut self, mode: TxMode) -> Self {
        self.mode = mode;
        self
    }

    /// Explicit transaction start: the first operation in [`Transaction`] calls
    /// `BeginTransaction` RPC and obtains `tx_id` before any `ExecuteQuery`.
    ///
    /// Default (lazy tx): the first `ExecuteQuery` carries `BeginTx` in `tx_control` without a
    /// separate RPC — see [`Transaction::begin`] for the same behavior inside the callback.
    pub fn with_begin(mut self) -> Self {
        self.begin = true;
        self
    }

    pub(crate) fn mode(&self) -> TxMode {
        self.mode
    }

    pub(crate) fn begin(&self) -> bool {
        self.begin
    }
}

fn prepend_table_path_prefix(pragma: Option<&str>, text: String) -> String {
    match pragma {
        Some(pragma) => format!("{pragma}{text}"),
        None => text,
    }
}

pub struct QueryClient {
    ctx: ClientExecContext,
}

impl Clone for QueryClient {
    fn clone(&self) -> Self {
        Self {
            ctx: self.ctx.clone(),
        }
    }
}

/// Terminal attempt outcome carries the transaction metric classification even
/// when the caller receives a business error instead of a returned value.
enum TxAttemptTerminal<T> {
    Success(T, QueryTransactionResult),
    Error {
        error: YdbOrCustomerError,
        outcome: QueryTransactionResult,
    },
}

impl<T> TxAttemptTerminal<T> {
    fn error(error: YdbOrCustomerError) -> Self {
        Self::Error {
            error,
            outcome: QueryTransactionResult::Error,
        }
    }
}

/// `retry_flow` uses `Result<T, E>` as its break payload, but every terminal
/// retry outcome must be an error. Preserve that invariant without panicking.
fn retry_terminal_error<T>(result: YdbResultWithCustomerErr<T>) -> YdbOrCustomerError {
    match result {
        Err(error) => error,
        Ok(_) => YdbError::InternalError(
            "retry flow produced a successful value for a terminal error outcome".to_string(),
        )
        .into(),
    }
}

impl QueryClient {
    impl_client_query_methods!();

    pub(crate) fn new(
        connection_manager: GrpcConnectionManager,
        session_pool: SessionPool,
        retry_settings: RetrySettings,
        metrics_recorder: Arc<dyn MetricsRecorder>,
    ) -> Self {
        Self {
            ctx: ClientExecContext {
                connection_manager,
                session_pool,
                retry_settings,
                metrics_recorder,
                table_path_prefix_pragma: None,
            },
        }
    }

    /// Resolve relative SQL table paths under a full absolute YDB directory path.
    ///
    /// The prefix must start with `/` and contain no NUL characters. It is local to this
    /// handle: clones copy it, another call replaces it, and `retry_tx` attempts inherit it.
    /// It applies to all queries, explain calls and scripts, but not Table or Scheme RPCs.
    /// No directory is created and the database path is not added automatically.
    /// Absolute table names starting with `/` bypass the prefix. A prefix of `/` is accepted
    /// and resolves relative table names from the cluster root.
    ///
    /// This simply prepends `PRAGMA TablePathPrefix` to the original SQL. Leading syntax
    /// directives such as `--!ansi_lexer` are therefore unsupported. Existing SQL and pragmas
    /// are preserved; later explicit pragmas retain their server-defined behavior.
    ///
    /// ```no_run
    /// # async fn example(client: ydb::Client) -> ydb::YdbResult<()> {
    /// let mut queries = client.query_client()
    ///     .with_table_path_prefix(format!("{}/application", client.database()))?;
    /// queries.exec("CREATE TABLE items (id Int64, PRIMARY KEY (id))").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_table_path_prefix(mut self, prefix: impl Into<String>) -> YdbResult<Self> {
        let prefix = prefix.into();
        if !prefix.starts_with('/') || prefix.contains('\0') {
            return Err(YdbError::Custom(format!(
                "table path prefix must be an absolute path without NUL characters: {prefix:?}"
            )));
        }
        let mut pragma = String::from("PRAGMA TablePathPrefix = \"");
        for ch in prefix.chars() {
            match ch {
                '\\' => pragma.push_str("\\\\"),
                '"' => pragma.push_str("\\\""),
                ch if ch.is_ascii_control() => pragma.push_str(&format!("\\x{:02x}", ch as u8)),
                ch => pragma.push(ch),
            }
        }
        pragma.push_str("\";\n");
        self.ctx.table_path_prefix_pragma = Some(pragma);
        Ok(self)
    }

    /// Run a callback inside a retried interactive transaction.
    ///
    /// The callback must implement [`RetryTxAttempt`] trait.
    /// Currently it's only implemented for output of [`closure`](crate::closure)
    /// macro. In future it can be implemented for plain asynchronous
    /// closures when their traits are expressible enough to do it.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use ydb::{AccessTokenCredentials, ClientBuilder, TxMode, YdbResultWithCustomerErr, closure};
    /// #
    /// # #[tokio::main]
    /// # async fn main() -> YdbResultWithCustomerErr<()> {
    /// # let client = ClientBuilder::new_from_connection_string("grpc://localhost:2136/local")?
    /// #     .with_credentials(AccessTokenCredentials::from("token"))
    /// #     .build()
    /// #     .await?;
    /// client.query_client()
    ///     .retry_tx(closure!(async |_tx| Ok(())))
    ///     .isolation(TxMode::SerializableReadWrite)
    ///     .timeout(Duration::from_secs(30))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn retry_tx<F, T>(&self, callback: F) -> RetryTxBuilder<'_, F, T>
    where
        F: RetryTxAttempt<T>,
    {
        RetryTxBuilder::new(self, callback)
    }

    async fn run_tx_attempt<F, T>(
        &self,
        callback: &mut F,
        mut tx: Transaction,
        idempotency: Idempotency,
    ) -> ControlFlow<TxAttemptTerminal<T>, YdbOrCustomerError>
    where
        F: RetryTxAttempt<T>,
        T: Send,
    {
        #[instrument(name = "ydb.Try.Attempt", skip_all, fields(db.system.name = "ydb"))]
        async fn try_attempt<F, T>(
            callback: &mut F,
            tx: &mut Transaction,
        ) -> Result<T, YdbOrCustomerError>
        where
            F: RetryTxAttempt<T>,
        {
            callback.attempt(tx).await
        }

        let callback_result = try_attempt(callback, &mut tx).await;
        if let Err(error) = tx.ctx.resolve_unobserved_operation() {
            return ControlFlow::Break(TxAttemptTerminal::error(error.into()));
        }

        let value = match callback_result {
            Ok(value) => value,
            Err(err) => {
                if matches!(&tx.ctx.state, TxState::Committed) {
                    return ControlFlow::Break(TxAttemptTerminal::error(err));
                }
                let business_error = matches!(&err, YdbOrCustomerError::Customer(_));
                let mut retry_error = retry_error_before_cleanup(&tx.ctx.state, err);
                let rollback_succeeded = match tx_rollback(&mut tx.ctx).await {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "rollback after transaction callback failure did not complete"
                        );
                        if !matches!(
                            &retry_error,
                            RetryError::AccordingToError(YdbOrCustomerError::Customer(_))
                        ) {
                            retry_error = retry_error_for_operation(&tx.ctx.state, error);
                        }
                        false
                    }
                };
                return match retry_error.retry_flow::<()>(idempotency) {
                    ControlFlow::Continue(error) => ControlFlow::Continue(error),
                    ControlFlow::Break(result) => {
                        let outcome = if business_error && rollback_succeeded {
                            QueryTransactionResult::Rollback
                        } else {
                            QueryTransactionResult::Error
                        };
                        ControlFlow::Break(TxAttemptTerminal::Error {
                            error: retry_terminal_error(result),
                            outcome,
                        })
                    }
                };
            }
        };

        let retry_error = match &tx.ctx.state {
            TxState::Committed => {
                return ControlFlow::Break(TxAttemptTerminal::Success(
                    value,
                    QueryTransactionResult::Commit,
                ));
            }
            TxState::RolledBack => {
                return ControlFlow::Break(TxAttemptTerminal::Success(
                    value,
                    QueryTransactionResult::Rollback,
                ));
            }
            TxState::AttemptFailed(error) => RetryError::AccordingToError(error.clone().into()),
            TxState::Undetermined(error) => RetryError::UndeterminedTx(error.clone()),
            TxState::Active(_) => match tx_commit(&mut tx.ctx).await {
                Ok(()) => {
                    return ControlFlow::Break(TxAttemptTerminal::Success(
                        value,
                        QueryTransactionResult::Commit,
                    ));
                }
                Err(error) => {
                    if matches!(&tx.ctx.state, TxState::Committed) {
                        return ControlFlow::Break(TxAttemptTerminal::error(error.into()));
                    }
                    retry_error_for_operation(&tx.ctx.state, error)
                }
            },
        };

        match retry_error.retry_flow::<()>(idempotency) {
            ControlFlow::Continue(error) => ControlFlow::Continue(error),
            ControlFlow::Break(result) => {
                ControlFlow::Break(TxAttemptTerminal::error(retry_terminal_error(result)))
            }
        }
    }

    #[instrument(name = "ydb.RunWithRetry", skip_all, fields(db.system.name = "ydb", ydb.Query.idempotent = idempotency.is_idempotent()), err)]
    pub(crate) async fn run_retry_tx<F, T>(
        &self,
        callback: F,
        options: TransactionOptions,
        wall_timeout: Option<Duration>,
        idempotency: Idempotency,
        transaction_name: Option<Cow<'static, str>>,
    ) -> YdbResultWithCustomerErr<T>
    where
        F: RetryTxAttempt<T>,
        T: Send,
    {
        ensure_interactive_tx_mode(options.mode())?;
        let start = Instant::now();
        let mut previous_retry_error: Option<YdbError> = None;
        let result = self
            .ctx
            .retry_settings
            .clone()
            .with_deadline(wall_timeout)
            .retry(closure!(
                [
                    &client = self,
                    callback,
                    &options,
                    &transaction_name,
                    &mut previous_retry_error
                ],
                async |retry: &RetryState| {
                    if retry.attempt > 0
                        && let Some(error) = previous_retry_error.as_ref()
                    {
                        client.ctx.metrics_recorder.query_transaction_retry(
                            transaction_name.as_deref(),
                            ydb_status_code_label(error),
                        );
                    }

                    let flow = match client
                        .create_tx_attempt(
                            options.clone(),
                            wall_timeout.map(|duration| retry.start_time + duration),
                            transaction_name.clone(),
                        )
                        .await
                    {
                        Ok(tx) => client.run_tx_attempt(callback, tx, idempotency).await,
                        Err(err) => match YdbOrCustomerError::from(err)
                            .retry_flow::<()>(Idempotency::Idempotent)
                        {
                            ControlFlow::Continue(error) => ControlFlow::Continue(error),
                            ControlFlow::Break(result) => ControlFlow::Break(
                                TxAttemptTerminal::error(retry_terminal_error(result)),
                            ),
                        },
                    };
                    *previous_retry_error = match &flow {
                        ControlFlow::Continue(YdbOrCustomerError::YDB(error)) => {
                            Some(error.clone())
                        }
                        ControlFlow::Continue(YdbOrCustomerError::Customer(_))
                        | ControlFlow::Break(_) => None,
                    };
                    flow
                }
            ))
            .await;

        // The whole retry_tx call is one `ydb_query_transactions_total` observation:
        // wall time across all attempts, outcome classification from the final state.
        let elapsed = start.elapsed();
        match result {
            ControlFlow::Continue(err) => {
                self.ctx.metrics_recorder.query_transaction(
                    transaction_name.as_deref(),
                    QueryTransactionResult::Error,
                    elapsed,
                );
                Err(err.unwrap_or(YdbError::DeadlineExceeded.into()))
            }
            ControlFlow::Break(TxAttemptTerminal::Error { error, outcome }) => {
                self.ctx.metrics_recorder.query_transaction(
                    transaction_name.as_deref(),
                    outcome,
                    elapsed,
                );
                Err(error)
            }
            ControlFlow::Break(TxAttemptTerminal::Success(value, outcome)) => {
                self.ctx.metrics_recorder.query_transaction(
                    transaction_name.as_deref(),
                    outcome,
                    elapsed,
                );
                Ok(value)
            }
        }
    }

    async fn create_tx_attempt(
        &self,
        options: TransactionOptions,
        retry_deadline: Option<Instant>,
        transaction_name: Option<Cow<'static, str>>,
    ) -> YdbResult<Transaction> {
        let lease = self.ctx.session_pool.acquire_explicit().await?;
        let query_client = match self
            .ctx
            .connection_manager
            .get_auth_service_to_node(RawQueryClient::new, lease.node_uri())
            .await
        {
            Ok(query_client) => query_client,
            Err(error) => return lease.finish(Err(error)),
        };

        let mut transaction = Transaction::new(
            query_client,
            lease,
            options,
            retry_deadline,
            Arc::clone(&self.ctx.metrics_recorder),
            self.ctx.table_path_prefix_pragma.clone(),
        );
        transaction.ctx.transaction_name = transaction_name;
        Ok(transaction)
    }

    /// Analyze a query's execution plan without running it (`EXEC_MODE_EXPLAIN`).
    ///
    /// The server compiles the query — resolving types and schema, so a syntax error or a missing
    /// table fails here — and returns the plan and MiniKQL AST as [`ExplainResult`]. Nothing is
    /// executed and no data is touched.
    ///
    /// Statements with nothing to plan (DDL, for instance) come back without statistics and
    /// produce an error rather than an empty [`ExplainResult`].
    ///
    /// One-shot only (implicit session, no transaction control, no parameters); not available
    /// inside [`Transaction`]. Retried as idempotent; bound it with
    /// [`.timeout()`](ExplainQueryBuilder::timeout).
    ///
    /// ```no_run
    /// # use ydb::{ClientBuilder, YdbResult};
    /// # #[tokio::main]
    /// # async fn main() -> YdbResult<()> {
    /// # let client = ClientBuilder::new_from_connection_string("grpc://localhost:2136/local")?
    /// #     .build()
    /// #     .await?;
    /// let plan = client.query_client().explain("SELECT 1").await?;
    /// println!("{}", plan.query_plan);
    /// # Ok(())
    /// # }
    /// ```
    pub fn explain(&self, text: impl Into<String>) -> ExplainQueryBuilder<'_> {
        ExplainQueryBuilder::new(&self.ctx, text.into())
    }

    /// Start a long-running script operation. Poll completion via
    /// [`crate::OperationClient::get_operation`], then read rows with
    /// [`Self::fetch_script_results`].
    pub fn execute_script(&self, text: impl Into<String>) -> script::ExecuteScriptBuilder<'_> {
        script::ExecuteScriptBuilder::new(&self.ctx, text.into())
    }

    /// Fetch a page of script results for a completed operation.
    pub fn fetch_script_results(
        &self,
        operation_id: impl Into<String>,
    ) -> script::FetchScriptResultsBuilder<'_> {
        script::FetchScriptResultsBuilder::new(&self.ctx, operation_id.into())
    }
}

enum RetryError {
    /// The error's own retry classification is sufficient.
    AccordingToError(YdbOrCustomerError),
    /// Repeating an unknown transaction outcome additionally requires an idempotent callback.
    UndeterminedTx(YdbError),
}

impl RetryError {
    fn retry_flow<T>(
        self,
        idempotency: Idempotency,
    ) -> ControlFlow<YdbResultWithCustomerErr<T>, YdbOrCustomerError> {
        match self {
            Self::AccordingToError(error) => error.retry_flow(idempotency),
            Self::UndeterminedTx(error) if idempotency.is_idempotent() => {
                YdbOrCustomerError::from(error).retry_flow(idempotency)
            }
            Self::UndeterminedTx(error) => ControlFlow::Break(Err(error.into())),
        }
    }
}

/// Keep the operation error as the retry cause; undetermined state only adds the requirement that
/// repeating the whole callback must be safe.
fn retry_error_for_operation(state: &TxState, error: YdbError) -> RetryError {
    match state {
        TxState::Undetermined(_) => RetryError::UndeterminedTx(error),
        TxState::Active(_)
        | TxState::Committed
        | TxState::RolledBack
        | TxState::AttemptFailed(_) => RetryError::AccordingToError(error.into()),
    }
}

/// Select the retry cause before cleanup, whose rollback attempt may replace the transaction state.
fn retry_error_before_cleanup(state: &TxState, callback_error: YdbOrCustomerError) -> RetryError {
    match state {
        TxState::AttemptFailed(error) => RetryError::AccordingToError(error.clone().into()),
        TxState::Undetermined(error) => RetryError::UndeterminedTx(error.clone()),
        TxState::Active(_) | TxState::Committed | TxState::RolledBack => {
            RetryError::AccordingToError(callback_error)
        }
    }
}

impl QueryExecutor for QueryClient {
    type Scope = builders::ClientOneShot;

    fn exec(&mut self, text: impl Into<String>) -> ExecBuilder<'_, Self::Scope> {
        QueryClient::exec(self, text)
    }

    fn query(&mut self, text: impl Into<String>) -> QueryStreamBuilder<'_, Self::Scope> {
        QueryClient::query(self, text)
    }

    fn query_result_set(&mut self, text: impl Into<String>) -> ResultSetBuilder<'_, Self::Scope> {
        QueryClient::query_result_set(self, text)
    }

    fn query_row(&mut self, text: impl Into<String>) -> QueryRowBuilder<'_, Row, Self::Scope> {
        self.ctx
            .metrics_recorder
            .client_query_row_counter()
            .increment(1);
        QueryClient::query_row(self, text)
    }
}

pub struct Transaction {
    ctx: TxExecContext,
}

impl Transaction {
    impl_tx_query_methods!();

    fn new(
        query_client: RawQueryClient,
        lease: crate::session_pool::SessionPoolLease,
        options: TransactionOptions,
        retry_deadline: Option<Instant>,
        metrics_recorder: Arc<dyn MetricsRecorder>,
        table_path_prefix_pragma: Option<String>,
    ) -> Self {
        Self {
            ctx: tx_exec_context(
                query_client,
                lease,
                options,
                retry_deadline,
                metrics_recorder,
                table_path_prefix_pragma,
            ),
        }
    }

    pub fn mode(&self) -> TxMode {
        self.ctx.tx_mode
    }

    pub(crate) fn register_hook(&mut self, hook: impl QueryTxHook) -> YdbResult<()> {
        self.ctx.register_hook(Box::new(hook))
    }

    /// Explicitly open the transaction via `BeginTransaction` RPC.
    ///
    /// By default (lazy tx) the transaction materializes on the first query. Call this when you
    /// need `tx_id` before any YQL, or configure [`TransactionOptions::with_begin`]
    /// on the client so the first operation does this automatically.
    pub async fn begin(&mut self) -> YdbResult<()> {
        tx_ensure_begin(&mut self.ctx).await
    }

    /// Materialize the transaction and return its session-scoped identity for topic offset updates.
    ///
    /// The returned identifiers belong together and the transaction continues to own the session.
    pub(crate) async fn identity(&mut self) -> YdbResult<(String, String)> {
        tx_identity(&mut self.ctx).await
    }

    pub async fn rollback(&mut self) -> YdbResult<()> {
        tx_rollback(&mut self.ctx).await
    }

    /// Materialize the transaction and return its session-scoped identity.
    ///
    /// The returned identifiers belong together and the transaction continues to own the session.
    pub(crate) async fn tx_identity(&mut self) -> YdbResult<QueryTxIdentity> {
        let (session_id, transaction_id) = tx_identity(&mut self.ctx).await?;
        Ok(QueryTxIdentity {
            transaction_id,
            session_id,
        })
    }

    pub(crate) async fn uri(&mut self) -> YdbResult<&Uri> {
        tx_ensure_begin(&mut self.ctx).await?;
        Ok(self.ctx.session_lease()?.node_uri())
    }

    #[cfg(test)]
    pub(crate) fn tx_id_for_test(&self) -> Option<&str> {
        self.ctx.transaction_id()
    }
}

pub(crate) struct QueryTxIdentity {
    /// Transaction identifier issued within `session_id`.
    pub(crate) transaction_id: String,
    /// Session that owns `transaction_id` and remains leased by the transaction.
    pub(crate) session_id: String,
}

impl QueryExecutor for Transaction {
    type Scope = builders::Interactive;

    fn exec(&mut self, text: impl Into<String>) -> ExecBuilder<'_, Self::Scope> {
        self.ctx
            .metrics_recorder
            .client_transaction_exec_counter()
            .increment(1);
        Transaction::exec(self, text)
    }

    fn query(&mut self, text: impl Into<String>) -> QueryStreamBuilder<'_, Self::Scope> {
        Transaction::query(self, text)
    }

    fn query_result_set(&mut self, text: impl Into<String>) -> ResultSetBuilder<'_, Self::Scope> {
        Transaction::query_result_set(self, text)
    }

    fn query_row(&mut self, text: impl Into<String>) -> QueryRowBuilder<'_, Row, Self::Scope> {
        self.ctx
            .metrics_recorder
            .client_transaction_query_row_counter()
            .increment(1);
        Transaction::query_row(self, text)
    }
}

pub use builders::{
    CallBuilder, ClientOneShot, ExecBuilder, ExecCall, Interactive, OneResultSet, OneRow,
    OptionalRow, OptionalRowBuilder, QueryExecutor, QueryRowBuilder, QueryStreamBuilder,
    ResultSetBuilder, Streamed,
};
pub use explain_query::{ExplainQueryBuilder, ExplainResult};
pub use retry_tx::{RetryTxAttempt, RetryTxBuilder};
pub use script::{ExecuteScriptBuilder, FetchScriptResultsBuilder};
pub use script::{ExecuteScriptOperation, FetchScriptResult};
pub use stream_facade::{QueryStats, QueryStream};

#[cfg(test)]
mod unit_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use crate::GrpcOptions;
    use crate::client_metrics::DefaultMetricsRecorder;
    use crate::client_metrics::MetricsRecorder;
    use crate::client_metrics::test_recorder::TestRecorder;
    use crate::errors::YdbStatusError;
    use crate::grpc_wrapper::raw_query_service::stream::ExecuteQueryStream;
    use crate::grpc_wrapper::raw_table_service::value::r#type::RawType;
    use crate::grpc_wrapper::raw_table_service::value::{RawColumn, RawResultSet, RawValue};
    use crate::grpc_wrapper::runtime_interceptors::MultiInterceptor;
    use crate::load_balancer::{SharedLoadBalancer, StaticLoadBalancer};
    use crate::result::ResultSet;
    use crate::session_pool::SessionPoolSettings;
    use http::Uri;
    use ydb_grpc::ydb_proto::status_ids::StatusCode;

    use builders::{exactly_one_set, take_single_row};

    #[test]
    fn table_path_prefix_validation_and_clone_isolation() {
        let client = || {
            QueryClient::new(
                test_connection_manager(),
                SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1)),
                RetrySettings::with_default_backoff(),
                Arc::new(DefaultMetricsRecorder::new()),
            )
        };
        for prefix in ["", "relative/path", "/nul\0path"] {
            assert!(matches!(
                client().with_table_path_prefix(prefix),
                Err(YdbError::Custom(_))
            ));
        }
        let original = client();
        let scoped = original
            .clone()
            .with_table_path_prefix("/local/first")
            .unwrap();
        let cloned = scoped.clone();
        let replaced = scoped.with_table_path_prefix("/local/second").unwrap();
        assert_eq!(original.ctx.table_path_prefix_pragma, None);
        assert_eq!(
            cloned.ctx.table_path_prefix_pragma.as_deref(),
            Some("PRAGMA TablePathPrefix = \"/local/first\";\n")
        );
        assert_eq!(
            replaced.ctx.table_path_prefix_pragma.as_deref(),
            Some("PRAGMA TablePathPrefix = \"/local/second\";\n")
        );
        assert!(client().with_table_path_prefix("/").is_ok());
    }

    struct AbortCounterHook(Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl QueryTxHook for AbortCounterHook {
        fn after_commit(&mut self, status: hooks::QueryTxCommitStatus) {
            if status == hooks::QueryTxCommitStatus::Aborted {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn int64_set(values: Vec<i64>) -> ResultSet {
        RawResultSet {
            columns: vec![RawColumn {
                name: "id".to_string(),
                column_type: RawType::Int64,
            }],
            rows: values
                .into_iter()
                .map(|v| vec![RawValue::Int64(v)])
                .collect(),
            truncated: false,
        }
        .try_into()
        .expect("valid result set")
    }

    fn test_connection_manager() -> GrpcConnectionManager {
        GrpcConnectionManager::new(
            SharedLoadBalancer::new_with_balancer(Box::new(StaticLoadBalancer::new(
                Uri::from_static("http://127.0.0.1/bench"),
            ))),
            "bench".to_string(),
            MultiInterceptor::new(),
            GrpcOptions::default(),
            Arc::new(DefaultMetricsRecorder::new()),
        )
    }

    async fn test_transaction(lease: crate::session_pool::SessionPoolLease) -> Transaction {
        let manager = test_connection_manager();
        let query_client = manager
            .get_auth_service_to_node(RawQueryClient::new, lease.node_uri())
            .await
            .expect("create test query client");
        Transaction::new(
            query_client,
            lease,
            TransactionOptions::default(),
            None,
            Arc::new(DefaultMetricsRecorder::new()),
            None,
        )
    }

    async fn failed_transaction(pool: &SessionPool, status: StatusCode) -> (Transaction, String) {
        let lease = pool.acquire_explicit().await.expect("acquire test session");
        let session_id = lease.session_id().to_string();
        let mut tx = test_transaction(lease).await;
        tx.ctx.mark_query_in_flight_for_test("tx-1");
        exec::tx_handle_query_error(
            &mut tx.ctx,
            &YdbError::YdbStatusError(YdbStatusError::new(
                "transaction failed",
                status as i32,
                Vec::new(),
            )),
        )
        .expect("in-flight query error must end the transaction attempt");
        assert!(matches!(tx.ctx.state, TxState::AttemptFailed(_)));
        (tx, session_id)
    }

    #[test]
    fn exactly_one_set_and_take_single_row() {
        assert!(exactly_one_set(vec![]).is_err());
        assert!(exactly_one_set(vec![int64_set(vec![1])]).is_ok());
        assert!(exactly_one_set(vec![int64_set(vec![1]), int64_set(vec![2])]).is_err());

        assert!(
            take_single_row(int64_set(vec![]))
                .expect("empty rows")
                .is_none()
        );
        assert!(take_single_row(int64_set(vec![1, 2])).is_err());
    }

    #[tokio::test]
    async fn retry_transaction_owns_a_session_before_the_callback() {
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let client = QueryClient::new(
            test_connection_manager(),
            pool.clone(),
            RetrySettings::dont_retry(),
            Arc::new(DefaultMetricsRecorder::new()),
        );
        let observed_pool = pool.clone();

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([&observed_pool], async |_tx| {
                assert_eq!(observed_pool.stats().in_use, 1);
                Ok(())
            }))
            .await;

        result.expect("transaction without queries must commit locally");
        assert_eq!(pool.stats().in_use, 0);
    }

    #[tokio::test]
    async fn retry_transaction_does_not_call_user_code_without_a_session() {
        let pool = SessionPool::new_explicit_bench_with_create_failures(
            SessionPoolSettings::new().with_limit(1),
            1,
        );
        let client = QueryClient::new(
            test_connection_manager(),
            pool,
            RetrySettings::dont_retry(),
            Arc::new(DefaultMetricsRecorder::new()),
        );
        let callback_called = Arc::new(AtomicBool::new(false));
        let observed_called = callback_called.clone();

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([observed_called], async |_tx| {
                observed_called.store(true, Ordering::Relaxed);
                Ok(())
            }))
            .await;

        assert!(result.is_err());
        assert!(!callback_called.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn retry_transaction_validates_mode_before_acquiring_session() {
        let pool = SessionPool::new_explicit_bench_with_create_failures(
            SessionPoolSettings::new().with_limit(1),
            1,
        );
        let client = QueryClient::new(
            test_connection_manager(),
            pool,
            RetrySettings::dont_retry(),
            Arc::new(DefaultMetricsRecorder::new()),
        );
        let callback_called = Arc::new(AtomicBool::new(false));

        let observed_called = callback_called.clone();
        let invalid_mode: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([observed_called], async |_tx| {
                observed_called.store(true, Ordering::Relaxed);
                Ok(())
            }))
            .isolation(TxMode::Implicit)
            .await;
        assert!(invalid_mode.is_err());
        assert!(!callback_called.load(Ordering::Relaxed));

        let observed_called = callback_called.clone();
        let valid_mode: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([observed_called], async |_tx| {
                observed_called.store(true, Ordering::Relaxed);
                Ok(())
            }))
            .await;
        assert!(valid_mode.is_err());
        assert!(
            !callback_called.load(Ordering::Relaxed),
            "invalid options must not consume the injected session failure"
        );
    }

    #[tokio::test]
    async fn retry_transaction_retries_session_acquisition_before_callback() {
        let pool = SessionPool::new_explicit_bench_with_create_failures(
            SessionPoolSettings::new().with_limit(1),
            1,
        );
        let client = QueryClient::new(
            test_connection_manager(),
            pool,
            RetrySettings::with_default_backoff(),
            Arc::new(DefaultMetricsRecorder::new()),
        );
        let callback_calls = Arc::new(AtomicUsize::new(0));
        let observed_calls = callback_calls.clone();

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([observed_calls], async |_tx| {
                observed_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }))
            .timeout(Duration::from_secs(1))
            .await;

        result.expect("session acquisition must retry before running user code");
        assert_eq!(callback_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn failed_transaction_immediately_discards_broken_session() {
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let (_tx, session_id) = failed_transaction(&pool, StatusCode::BadSession).await;

        let lease = pool
            .acquire_explicit()
            .await
            .expect("acquire replacement session");
        assert_ne!(lease.session_id(), session_id);
        lease.return_to_pool();
    }

    #[tokio::test]
    async fn cancelled_query_notifies_hooks_once_before_transaction_drop() {
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let lease = pool.acquire_explicit().await.expect("acquire test session");
        let mut tx = test_transaction(lease).await;
        let aborted = Arc::new(AtomicUsize::new(0));
        tx.register_hook(AbortCounterHook(Arc::clone(&aborted)))
            .expect("active transaction must accept a hook");
        tx.ctx.mark_query_in_flight_for_test("tx-1");

        exec::tx_cancel_query(&mut tx.ctx);
        assert_eq!(aborted.load(Ordering::Relaxed), 1);

        drop(tx);
        assert_eq!(aborted.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn dropping_drained_unclosed_stream_marks_transaction_undetermined() {
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let lease = pool.acquire_explicit().await.expect("acquire test session");
        let mut tx = test_transaction(lease).await;
        tx.ctx.mark_query_in_flight_for_test("tx-1");

        {
            let recorder = tx.ctx.metrics_recorder.clone();
            let mut stream = QueryStream::from_tx(
                ExecuteQueryStream::from_test_parts(Vec::new()),
                &mut tx.ctx,
                false,
                recorder,
                None,
                Instant::now(),
            );
            assert!(
                stream
                    .next_result_set()
                    .await
                    .expect("drain test stream")
                    .is_none()
            );
        }

        assert!(matches!(tx.ctx.state, TxState::Undetermined(_)));
    }

    /// A client recording query metrics into an observable in-memory backend.
    fn query_client_with_metrics(
        pool: &SessionPool,
        recorder: Arc<dyn MetricsRecorder>,
    ) -> QueryClient {
        QueryClient::new(
            test_connection_manager(),
            pool.clone(),
            RetrySettings::dont_retry(),
            recorder,
        )
    }

    fn recorder_with_test_backend() -> (Arc<dyn MetricsRecorder>, Arc<TestRecorder>) {
        let test = Arc::new(TestRecorder::new());
        let recorder: Arc<dyn MetricsRecorder> = Arc::new(DefaultMetricsRecorder::with_backend(
            Arc::clone(&test) as Arc<dyn crate::client_metrics::MetricsBackend>,
        ));
        (recorder, test)
    }

    #[tokio::test]
    async fn retry_tx_records_transaction_commit_outcome_metric() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let client = query_client_with_metrics(&pool, recorder);

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!(async |tx: &mut Transaction| {
                // No server: finish the transaction locally, as a successful
                // final query with commit_tx would.
                tx.ctx.state = TxState::Committed;
                Ok(())
            }))
            .await;
        result.expect("transaction must commit");

        assert_eq!(
            test.counter_value_with_label("ydb_query_transactions_total", "result", "commit"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb_query_transaction_duration_seconds"),
            1
        );
    }

    #[tokio::test]
    async fn retry_tx_records_transaction_rollback_outcome_metric() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let client = query_client_with_metrics(&pool, recorder);

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!(async |tx: &mut Transaction| {
                // No server: finish the transaction locally, as
                // `Transaction::rollback` would.
                tx.ctx.state = TxState::RolledBack;
                Ok(())
            }))
            .await;
        result.expect("transaction must roll back");

        assert_eq!(
            test.counter_value_with_label("ydb_query_transactions_total", "result", "rollback"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb_query_transaction_duration_seconds"),
            1
        );
    }

    #[tokio::test]
    async fn retry_tx_records_error_without_retry_when_no_next_attempt_starts() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let client = query_client_with_metrics(&pool, recorder);
        let error = YdbError::YdbStatusError(YdbStatusError::new(
            "aborted",
            StatusCode::Aborted as i32,
            Vec::new(),
        ));

        let result: YdbResultWithCustomerErr<()> = client
            .retry_tx(closure!([error], async |tx: &mut Transaction| {
                // Pre-set the failure so the cleanup rollback skips its RPC.
                tx.ctx.state = TxState::AttemptFailed(error.clone());
                Err(error.clone().into())
            }))
            .await;

        assert!(result.is_err());
        assert_eq!(
            test.counter_value_with_label("ydb_query_transactions_total", "result", "error"),
            1
        );
        assert_eq!(
            test.counter_value_with_label(
                "ydb_query_transaction_retries_total",
                "status_code",
                "ABORTED"
            ),
            0,
            "a retryable error without a following attempt is not a retry"
        );
        assert_eq!(
            test.histogram_count("ydb_query_transaction_duration_seconds"),
            1
        );
    }

    #[tokio::test]
    async fn exec_operation_records_operation_series() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let mut client = query_client_with_metrics(&pool, recorder);

        let result: YdbResult<()> = client.exec("SELECT 1").await;

        // The bench endpoint may or may not have a live server behind it; either
        // way exactly one exec operation must be recorded with matching labels.
        // (The transport-to-UNAVAILABLE mapping itself is unit-tested in
        // client_metrics.)
        assert_eq!(
            test.counter_value_with_label("ydb_query_operations_total", "operation", "exec"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb_query_operation_duration_seconds"),
            1
        );
        if result.is_ok() {
            assert_eq!(
                test.counter_value_with_label("ydb_query_operations_total", "result", "ok"),
                1
            );
        } else {
            assert_eq!(
                test.counter_value_with_label("ydb_query_operations_total", "result", "error"),
                1
            );
            assert_eq!(test.counter_value("ydb_query_errors_total"), 1);
        }
    }

    #[tokio::test]
    async fn dropped_query_stream_records_result_sizes_once() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let lease = pool.acquire_explicit().await.expect("acquire test session");
        let mut tx = test_transaction(lease).await;
        tx.ctx.mark_query_in_flight_for_test("tx-1");

        {
            let stream = QueryStream::from_tx(
                ExecuteQueryStream::from_test_parts(Vec::new()),
                &mut tx.ctx,
                false,
                recorder,
                None,
                Instant::now(),
            );
            drop(stream);
        }

        // Dropping the stream aborts it and must flush the accumulated sizes
        // exactly once (zero here: no result sets were drained).
        assert_eq!(
            test.histogram_observations("ydb_query_result_rows"),
            vec![0.0]
        );
        assert_eq!(
            test.histogram_observations("ydb_query_result_bytes"),
            vec![0.0]
        );
        assert_eq!(
            test.counter_value_with_label("ydb_query_operations_total", "operation", "query"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb_query_operations_total", "result", "error"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb_query_errors_total", "status_code", "CANCELLED"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb_query_operation_duration_seconds"),
            1
        );
    }

    #[tokio::test]
    async fn query_stream_close_error_records_terminal_outcome_once() {
        let (recorder, test) = recorder_with_test_backend();
        let pool = SessionPool::new_explicit_bench(SessionPoolSettings::new().with_limit(1));
        let lease = pool.acquire_explicit().await.expect("acquire test session");
        let mut tx = test_transaction(lease).await;
        tx.ctx.mark_query_in_flight_for_test("tx-1");

        let raw_stream = ExecuteQueryStream::from_test_parts(Vec::new()).with_test_close_error(
            crate::grpc_wrapper::raw_errors::RawError::YdbStatus(YdbStatusError::new(
                "close failed",
                StatusCode::Aborted as i32,
                Vec::new(),
            )),
        );
        let stream = QueryStream::from_tx(
            raw_stream,
            &mut tx.ctx,
            false,
            recorder,
            None,
            Instant::now(),
        );

        let error = stream.close().await.expect_err("injected close error");
        assert!(matches!(error, YdbError::YdbStatusError(_)));

        // `close` consumes the stream, so its Drop runs here as well. The terminal
        // guard must prevent a second operation/error/duration/size observation.
        assert_eq!(
            test.counter_value_with_label("ydb_query_operations_total", "operation", "query"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb_query_operations_total", "result", "error"),
            1
        );
        assert_eq!(
            test.counter_value_with_label("ydb_query_errors_total", "status_code", "ABORTED"),
            1
        );
        assert_eq!(
            test.histogram_count("ydb_query_operation_duration_seconds"),
            1
        );
        assert_eq!(
            test.histogram_observations("ydb_query_result_rows"),
            vec![0.0]
        );
        assert_eq!(
            test.histogram_observations("ydb_query_result_bytes"),
            vec![0.0]
        );
    }
}
