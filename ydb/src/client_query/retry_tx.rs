use std::borrow::Cow;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::time::Duration;

use futures_util::future::BoxFuture;

use crate::Transaction;
use crate::TransactionOptions;
use crate::TxMode;
use crate::async_closure::AsyncFnMut;
use crate::async_closure::DynAsyncFnMut;
use crate::async_closure::with_lifetime::MutWithLifetime;
use crate::errors::YdbResultWithCustomerErr;

use super::QueryClient;

/// Builder for [`QueryClient::retry_tx`].
pub struct RetryTxBuilder<'a, F, T> {
    client: &'a QueryClient,
    callback: F,
    options: TransactionOptions,
    timeout: Option<Duration>,
    idempotent: bool,
    transaction_name: Option<Cow<'static, str>>,
    _phantom: PhantomData<fn() -> T>,
}

/// Auxiliary trait for closures that can be passed into [`QueryClient::retry_tx`].
pub trait RetryTxAttempt<T>: Send {
    fn attempt<'a>(
        &'a mut self,
        tx: &'a mut Transaction,
    ) -> BoxFuture<'a, YdbResultWithCustomerErr<T>>;
}

impl<'c, T> RetryTxAttempt<T>
    for DynAsyncFnMut<'c, MutWithLifetime<Transaction>, YdbResultWithCustomerErr<T>>
{
    fn attempt<'a>(
        &'a mut self,
        tx: &'a mut Transaction,
    ) -> BoxFuture<'a, YdbResultWithCustomerErr<T>> {
        self.call(tx)
    }
}

impl<'a, F, T> RetryTxBuilder<'a, F, T> {
    pub(crate) fn new(client: &'a QueryClient, callback: F) -> Self {
        Self {
            client,
            callback,
            options: TransactionOptions::default(),
            timeout: None,
            idempotent: false,
            transaction_name: None,
            _phantom: PhantomData,
        }
    }

    /// Transaction isolation mode (default: [`TxMode::SerializableReadWrite`]).
    pub fn with_mode(mut self, mode: TxMode) -> Self {
        self.options = self.options.with_mode(mode);
        self
    }

    /// Alias for [`Self::with_mode`].
    pub fn isolation(self, mode: TxMode) -> Self {
        self.with_mode(mode)
    }

    /// Call `BeginTransaction` RPC before the first `ExecuteQuery`.
    pub fn with_begin(mut self) -> Self {
        self.options = self.options.with_begin();
        self
    }

    /// Set whether the entire transaction callback is safe to repeat.
    ///
    /// This enables errors that require idempotency and is also required before retrying any
    /// transaction attempt whose server outcome is unknown.
    pub fn idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }

    /// Wall-clock limit for the whole `retry_tx` call (all attempts, backoff, and in-callback RPCs).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set a constant application-chosen name for the whole retried transaction.
    ///
    /// The name is recorded as `transaction_name` on transaction metrics and is inherited by
    /// nested query metrics. It is independent of a nested query's own `query_name`. Use constants
    /// or a small bounded set of generated names matching `[a-z0-9_]{1,64}`; never use query text,
    /// parameters, identifiers, or other unbounded runtime data. Static strings are borrowed
    /// without allocation, and owned `String` values are supported.
    ///
    /// The default metrics adapter records malformed names as `transaction_name="__invalid__"`
    /// without interrupting the transaction. A process-wide limiter for malformed
    /// transaction names emits at most one warning per second; the next warning
    /// includes the number suppressed.
    /// Common operations inside a transaction register `ydb.query.operation.completed`
    /// (two `result` series: `ok` and `error`), `ydb.query.operation.duration`,
    /// `ydb.query.operation.result.rows`, and `ydb.query.operation.result.bytes`
    /// together when an operation outcome or result size is first recorded, and
    /// `ydb.query.operation.failed` registers one counter per status code when an
    /// error with that code is first recorded. The four terminal series (three
    /// `ydb.query.transaction.completed` counters: `commit`, `rollback`, and `error`,
    /// plus one `ydb.client.retry.duration` histogram) are registered together only
    /// when a transaction outcome or retry is first recorded, and
    /// `ydb.query.transaction.retry.started` registers one counter per status code
    /// when a retry with that code is first recorded. Named-query series are
    /// registered separately for each `(transaction_name, query_name)` pair.
    /// Calls without a name use `transaction_name=""`, so named and unnamed series remain
    /// compatible with Prometheus recorders.
    pub fn with_name(mut self, transaction_name: impl Into<Cow<'static, str>>) -> Self {
        self.transaction_name = Some(transaction_name.into());
        self
    }
}

impl<'a, F, T> IntoFuture for RetryTxBuilder<'a, F, T>
where
    F: RetryTxAttempt<T>,
    F: 'a,
    T: Send + 'a,
{
    type Output = YdbResultWithCustomerErr<T>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.client.run_retry_tx(
            self.callback,
            self.options,
            self.timeout,
            self.idempotent.into(),
            self.transaction_name,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::closure;

    const fn assert_send<T: Send>(value: T) -> T {
        value
    }

    // This compile-time test asserts that `retry_tx` future is `Send`.
    #[allow(unused)]
    fn compile_time_test_retry_tx_is_send(qc: &QueryClient) {
        assert_send(qc.retry_tx(closure!(async |tx: &mut Transaction| {
            tx.exec("SELECT 1").await?;
            Ok(())
        })));
    }
}
