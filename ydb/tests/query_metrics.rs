//! Mock-server tests for the query service metrics (cycle 4a).
//!
//! Covers the operation/error/duration/size series for all six operations,
//! the transaction outcome series (commit/rollback/error), and the retry
//! series, all driven end-to-end through the mock query service.

mod mock_server;

use std::time::Duration;

use ydb::{
    Client, QueryExecutor, RetrySettings, Transaction, YdbResult, YdbResultWithCustomerErr, closure,
};
use ydb_grpc::ydb_proto::status_ids::StatusCode;

use crate::mock_server::handler::{FromHandlerToService, Handler, Incoming, Reply};
use crate::mock_server::metrics::*;
use crate::mock_server::query::parts::status_part;
use crate::mock_server::query::{
    ExecCountingHandler, QueryIncoming, QueryReply, QueryRowHandler, TxQueryRowHandler,
};
use crate::mock_server::server::MockServer;

const ALL_OPERATIONS: [&str; 6] = [
    "exec",
    "query_row",
    "query_result_set",
    "query",
    "execute_script",
    "fetch_script_results",
];

#[tokio::test]
#[tracing_test::traced_test]
async fn operations_recorded_with_result_and_duration() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();

    qc.exec("SELECT 42 AS val").await?;
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val").await?;
    let _set = QueryExecutor::query_result_set(&mut qc, "SELECT 42 AS val").await?;

    // Streaming query: sizes are recorded when the stream is drained and closed.
    let mut stream = QueryExecutor::query(&mut qc, "SELECT 42 AS val").await?;
    while stream.next_result_set().await?.is_some() {}
    stream.close().await?;

    // Script operations go over the unary mock endpoints with default replies.
    let operation = qc
        .execute_script("SELECT 1 AS val")
        .results_ttl(Duration::from_secs(3600))
        .await?;
    let _fetched = qc.fetch_script_results(operation.id).await?;

    for operation in ALL_OPERATIONS {
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_operation_completed",
                "query_operation",
                operation
            ),
            1,
            "one successful {operation} call must be counted"
        );
        assert_eq!(
            histogram_sample_count_with_label(
                &registry,
                "ydb_query_operation_duration",
                "query_operation",
                operation
            ),
            1,
            "one {operation} duration must be recorded"
        );
    }
    assert!(
        histogram_sum(&registry, "ydb_query_operation_duration") > 0.0,
        "ydb_query_operation_duration sum must be positive"
    );

    // Result sizes: every row-carrying operation except execute_script (it
    // returns an operation handle, not rows).
    for operation in ALL_OPERATIONS
        .into_iter()
        .filter(|op| *op != "execute_script")
    {
        assert_eq!(
            histogram_sample_count_with_label(
                &registry,
                "ydb_query_operation_result_rows",
                "query_operation",
                operation
            ),
            1,
            "one {operation} result-rows sample must be recorded"
        );
    }
    assert!(
        histogram_sum(&registry, "ydb_query_operation_result_rows") > 0.0,
        "ydb_query_operation_result_rows sum must be positive"
    );
    assert!(
        histogram_sum(&registry, "ydb_query_operation_result_bytes") > 0.0,
        "ydb_query_operation_result_bytes sum must be positive"
    );

    Ok(())
}

/// Replies to `ExecuteQuery` with an ABORTED part.
struct AbortedHandler {
    replies: FromHandlerToService,
}

impl Handler for AbortedHandler {
    fn set_channel(&mut self, tx: FromHandlerToService) {
        self.replies = tx;
    }

    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        let Incoming::Query(QueryIncoming::ExecuteQuery(_, stream_id)) = incoming else {
            return Some(incoming);
        };
        self.replies
            .send(Reply::Query(QueryReply::ExecuteQuery {
                stream_id,
                part: status_part(StatusCode::Aborted),
            }))
            .expect("mock response channel must remain open");
        self.replies
            .send(Reply::Query(QueryReply::ExecuteQueryClose { stream_id }))
            .expect("mock response channel must remain open");
        None
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn failed_query_row_records_error_and_status_code() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    // ABORTED is always retryable; the wall timeout bounds the attempts.
    let mut qc = client.query_client();
    let result = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .timeout(Duration::from_millis(500))
        .await;
    assert!(result.is_err(), "query_row must fail on ABORTED responses");

    assert!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query_row",
        ) >= 1,
        "failed query_row attempts must be counted"
    );
    assert!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_failed",
            "query_operation",
            "query_row"
        ) >= 1,
        "failed query_row attempts must count ydb_query_operation_failed"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_failed",
            "status_code",
            "ABORTED"
        ),
        counter_value_with_label(
            &registry,
            "ydb_query_operation_failed",
            "query_operation",
            "query_row"
        ),
        "every failed query_row attempt must record the ABORTED status code"
    );

    Ok(())
}

async fn tx_with_client(client: &Client, rollback: bool) -> YdbResultWithCustomerErr<()> {
    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            if rollback {
                tx.rollback().await?;
            }
            Ok(())
        }))
        .await
}

async fn named_tx_with_client(
    client: &Client,
    name: &str,
    rollback: bool,
) -> YdbResultWithCustomerErr<()> {
    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            if rollback {
                tx.rollback().await?;
            }
            Ok(())
        }))
        .with_name(String::from(name))
        .await
}

fn assert_no_unnamed_sizes(registry: &prometheus::Registry, operation: &str) {
    for name in [
        "ydb_query_operation_result_rows",
        "ydb_query_operation_result_bytes",
    ] {
        assert_eq!(
            histogram_sample_count_with_labels(
                registry,
                name,
                &[("transaction_name", ""), ("query_operation", operation)],
            ),
            0,
            "named sizes must not duplicate into unnamed {name}"
        );
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transactions_record_commit_and_rollback_outcomes() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    tx_with_client(&client, false).await?;
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "commit"
        ),
        1,
        "a completed retry_tx must be counted as a commit"
    );

    tx_with_client(&client, true).await?;
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "rollback"
        ),
        1,
        "an explicit rollback must be counted"
    );

    assert_eq!(
        histogram_sample_count(&registry, "ydb_client_retry_duration"),
        2,
        "each retry_tx outcome must record a transaction duration"
    );
    assert!(
        histogram_sum(&registry, "ydb_client_retry_duration") > 0.0,
        "ydb_client_retry_duration sum must be positive"
    );

    for name in [
        "ydb_query_transaction_completed",
        "ydb_client_retry_duration",
    ] {
        assert!(
            metric_series_present(&registry, name, "transaction_name", ""),
            "unnamed {name} must use an empty transaction_name label"
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_transaction_records_commit_rollback_and_duration() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    named_tx_with_client(&client, "transfer", false).await?;
    named_tx_with_client(&client, "transfer", true).await?;

    for result in ["commit", "rollback"] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_transaction_completed",
                &[("result", result), ("transaction_name", "transfer")],
            ),
            1,
            "one named transaction must be counted as {result}"
        );
    }
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_client_retry_duration",
            &[("transaction_name", "transfer")],
        ),
        2,
        "each named transaction must record one duration"
    );
    assert_eq!(
        counter_value(&registry, "ydb_query_transaction_completed"),
        2,
        "named emission must not duplicate unnamed terminal records"
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_client_retry_duration"),
        2,
        "named emission must not duplicate unnamed duration records"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_query_records_common_and_named_series() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    // The transaction-id success part keeps both one-shot and interactive-tx
    // ExecuteQuery calls working (see `TxQueryRowHandler`).
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();

    // Named one-shot call: both the common and the named series move.
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name("named_get")
        .await?;
    // Named streaming query: sizes accumulate into the named histograms too.
    let mut stream = QueryExecutor::query(&mut qc, "SELECT 42 AS val")
        .with_name("named_stream")
        .await?;
    while stream.next_result_set().await?.is_some() {}
    stream.close().await?;
    // Both script builders accept owned names.
    let operation = qc
        .execute_script("SELECT 1 AS val")
        .with_name(String::from("named_script"))
        .results_ttl(Duration::from_secs(3600))
        .await?;
    let _fetched = qc
        .fetch_script_results(operation.id)
        .with_name(String::from("named_fetch"))
        .await?;
    // Named call inside an interactive transaction.
    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)")
                .with_name("named_tx_upsert")
                .await?;
            Ok(())
        }))
        .await?;

    for (name, operations) in [
        ("named_get", 1_u64),
        ("named_stream", 1),
        ("named_script", 1),
        ("named_fetch", 1),
        ("named_tx_upsert", 1),
    ] {
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_named_operation_completed",
                "query_name",
                name
            ),
            operations,
            "one successful {name} call must be counted in the named series"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_named_operation_completed",
                "result",
                "ok"
            ),
            5,
            "every named call must also keep the common operations series moving"
        );
    }
    assert_eq!(
        histogram_sample_count_with_label(
            &registry,
            "ydb_query_named_operation_duration",
            "query_name",
            "named_get"
        ),
        1,
        "one named_get duration must be recorded"
    );
    assert!(
        histogram_sum(&registry, "ydb_query_named_operation_duration") > 0.0,
        "ydb_query_named_operation_duration sum must be positive"
    );
    // Result sizes land in the named histograms (execute_script returns a
    // handle, so named_script has no sizes — the other four do).
    assert_eq!(
        histogram_sample_count_with_label(
            &registry,
            "ydb_query_named_result_rows",
            "query_name",
            "named_get"
        ),
        1
    );
    assert_eq!(
        histogram_sample_count_with_label(
            &registry,
            "ydb_query_named_result_bytes",
            "query_name",
            "named_stream"
        ),
        1
    );
    assert!(
        histogram_sum(&registry, "ydb_query_named_result_bytes") > 0.0,
        "ydb_query_named_result_bytes sum must be positive"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_name_propagates_to_nested_named_and_unnamed_queries() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            let _row = QueryExecutor::query_row(&mut *tx, "SELECT 42 AS val")
                .with_name("debit_account")
                .await?;
            Ok(())
        }))
        .with_name("transfer")
        .await?;

    for operation in ["exec", "query_row"] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_operation_completed",
                &[
                    ("transaction_name", "transfer"),
                    ("query_operation", operation),
                    ("result", "ok"),
                ],
            ),
            1,
            "nested {operation} must inherit transaction_name exactly once"
        );
    }
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_named_operation_completed",
            &[
                ("transaction_name", "transfer"),
                ("query_name", "debit_account"),
                ("result", "ok"),
            ],
        ),
        1
    );
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_query_named_operation_duration",
            &[
                ("transaction_name", "transfer"),
                ("query_name", "debit_account")
            ],
        ),
        1
    );
    for name in [
        "ydb_query_named_result_rows",
        "ydb_query_named_result_bytes",
    ] {
        assert_eq!(
            histogram_sample_count_with_labels(
                &registry,
                name,
                &[
                    ("transaction_name", "transfer"),
                    ("query_name", "debit_account")
                ],
            ),
            1,
            "named nested sizes must carry both labels"
        );
    }
    assert_no_unnamed_sizes(&registry, "query_row");
    assert_eq!(
        counter_value(&registry, "ydb_query_operation_completed"),
        2,
        "transaction labels must not duplicate common operations"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn unnamed_query_writes_only_common_series() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val").await?;

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query_row"
        ),
        1,
        "the common series must record the unnamed call"
    );
    assert!(
        !metric_present(&registry, "ydb_query_named_operation_completed"),
        "unnamed calls must not create named series"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn failed_named_query_records_named_error_series() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();
    let result = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name("named_failing")
        .timeout(Duration::from_millis(500))
        .await;
    assert!(result.is_err(), "query_row must fail on ABORTED responses");

    assert!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_completed",
            "query_name",
            "named_failing"
        ) >= 1,
        "failed named attempts must be counted"
    );
    assert!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_failed",
            "query_name",
            "named_failing"
        ) >= 1,
        "failed named attempts must count ydb_query_named_operation_failed"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_failed",
            "status_code",
            "ABORTED"
        ),
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_failed",
            "query_name",
            "named_failing"
        ),
        "every failed named attempt must record the ABORTED status code"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn static_and_owned_query_names_share_series() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name("shared_named")
        .await?;
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name(String::from("shared_named"))
        .await?;

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_completed",
            "query_name",
            "shared_named"
        ),
        2,
        "static and owned forms of one name must share their named series"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query_row"
        ),
        2
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn invalid_query_name_does_not_interrupt_query() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name(String::from("Invalid-Name"))
        .await?;

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_completed",
            "query_name",
            "__invalid__"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query_row"
        ),
        1
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn aborted_transaction_without_new_attempt_records_no_retry() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let client = client.clone_with_retry_settings(RetrySettings::dont_retry());

    let result = tx_with_client(&client, false).await;
    assert!(
        result.is_err(),
        "retry_tx must fail when exec always aborts"
    );

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "error"
        ),
        1,
        "the failed retry_tx must be counted as an error outcome"
    );
    assert_eq!(
        counter_value(&registry, "ydb_query_transaction_retry_started"),
        0,
        "a retryable error without a following attempt must not count as a retry"
    );

    Ok(())
}

/// Aborts the configured number of ExecuteQuery calls, then succeeds.
struct AbortThenSucceedHandler {
    replies: FromHandlerToService,
    attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    aborts: usize,
}

impl Handler for AbortThenSucceedHandler {
    fn set_channel(&mut self, tx: FromHandlerToService) {
        self.replies = tx;
    }

    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        let Incoming::Query(QueryIncoming::ExecuteQuery(_, stream_id)) = incoming else {
            return Some(incoming);
        };
        let attempt = self
            .attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let part = if attempt < self.aborts {
            status_part(StatusCode::Aborted)
        } else {
            crate::mock_server::query::parts::success_part(Some(
                crate::mock_server::query::QUERY_TX_ID,
            ))
        };
        self.replies
            .send(Reply::Query(QueryReply::ExecuteQuery { stream_id, part }))
            .expect("mock response channel must remain open");
        self.replies
            .send(Reply::Query(QueryReply::ExecuteQueryClose { stream_id }))
            .expect("mock response channel must remain open");
        None
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_retries_are_recorded_when_next_attempts_start() -> YdbResult<()> {
    for aborts in [1, 3] {
        let (registry, recorder) = test_recorder();
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let handler = AbortThenSucceedHandler {
            replies: tokio::sync::mpsc::unbounded_channel().0,
            attempts: attempts.clone(),
            aborts,
        };
        let (server, _reply_tx) = MockServer::start(handler).await;
        let client = make_client(&server, recorder).await?;

        tx_with_client(&client, false).await?;

        assert!(
            attempts.load(std::sync::atomic::Ordering::SeqCst) > aborts,
            "the transaction must execute every configured retry"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_transaction_retry_started",
                "status_code",
                "ABORTED"
            ),
            aborts as u64,
            "each started attempt after ABORTED must record exactly one retry"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_transaction_completed",
                "result",
                "commit"
            ),
            1
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_transaction_records_actual_retries_with_status() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handler = AbortThenSucceedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
        attempts: attempts.clone(),
        aborts: 3,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    named_tx_with_client(&client, "transfer", false).await?;

    assert!(attempts.load(std::sync::atomic::Ordering::SeqCst) > 3);
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_retry_started",
            &[("status_code", "ABORTED"), ("transaction_name", "transfer")],
        ),
        3,
        "each actually started named retry must be counted exactly once"
    );
    assert_eq!(
        counter_value(&registry, "ydb_query_transaction_retry_started"),
        3,
        "named retries must not be duplicated in an unnamed series"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn business_error_after_successful_rollback_records_rollback() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let result: YdbResultWithCustomerErr<()> = client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            Err(ydb::YdbOrCustomerError::from_err(std::io::Error::other(
                "business validation failed",
            )))
        }))
        .await;

    assert!(matches!(result, Err(ydb::YdbOrCustomerError::Customer(_))));
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "rollback"
        ),
        1,
        "a business error followed by successful rollback is a rollback outcome"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "error"
        ),
        0
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_client_retry_duration"),
        1
    );

    Ok(())
}

struct RollbackFailureHandler {
    query: ExecCountingHandler,
}

impl Handler for RollbackFailureHandler {
    fn set_channel(&mut self, tx: FromHandlerToService) {
        self.query.set_channel(tx);
    }

    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        if let Incoming::Query(QueryIncoming::RollbackTransaction(_, reply_tx)) = incoming {
            let _ = reply_tx.send(Ok(tonic::Response::new(
                ydb_grpc::ydb_proto::query::RollbackTransactionResponse {
                    status: StatusCode::BadSession as i32,
                    issues: Vec::new(),
                },
            )));
            return None;
        }
        self.query.handle(incoming)
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn business_error_after_failed_rollback_records_error() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = RollbackFailureHandler {
        query: ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0),
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let result: YdbResultWithCustomerErr<()> = client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            Err(ydb::YdbOrCustomerError::from_err(std::io::Error::other(
                "business validation failed",
            )))
        }))
        .await;

    assert!(matches!(result, Err(ydb::YdbOrCustomerError::Customer(_))));
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "error"
        ),
        1,
        "rollback infrastructure failure must remain an error outcome"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_transaction_completed",
            "result",
            "rollback"
        ),
        0
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn streamed_query_records_only_terminal_outcome_once() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let mut qc = client.query_client();

    let mut stream = QueryExecutor::query(&mut qc, "SELECT 42 AS val").await?;
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query"
        ),
        0,
        "opening a stream must not record a successful operation"
    );
    while stream.next_result_set().await?.is_some() {}
    stream.close().await?;

    assert_eq!(
        counter_value_with_label(&registry, "ydb_query_operation_completed", "result", "ok"),
        1
    );
    assert_eq!(
        histogram_sample_count_with_label(
            &registry,
            "ydb_query_operation_duration",
            "query_operation",
            "query"
        ),
        1
    );

    let stream = QueryExecutor::query(&mut qc, "SELECT 42 AS val")
        .with_name("dropped_stream")
        .await?;
    drop(stream);

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query"
        ),
        2,
        "close and drop must each produce exactly one terminal observation"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "result",
            "error"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_failed",
            "status_code",
            "CANCELLED"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_completed",
            "query_name",
            "dropped_stream"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_failed",
            "status_code",
            "CANCELLED"
        ),
        1
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_query_operation_duration"),
        2
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_query_operation_result_rows"),
        2,
        "success and drop must each record their accumulated sizes once"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn streamed_query_read_error_records_terminal_error_once() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let mut qc = client.query_client();

    let mut stream = QueryExecutor::query(&mut qc, "SELECT 42 AS val")
        .with_name("failed_stream")
        .await?;
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query"
        ),
        0
    );
    let error = stream
        .next_result_set()
        .await
        .expect_err("the aborted response part must fail the read");
    assert!(matches!(error, ydb::YdbError::YdbStatusError(_)));
    drop(stream);

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_completed",
            "query_operation",
            "query"
        ),
        1,
        "the read error and subsequent drop must not double-count the operation"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_operation_failed",
            "status_code",
            "ABORTED"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_completed",
            "query_name",
            "failed_stream"
        ),
        1
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_named_operation_failed",
            "status_code",
            "ABORTED"
        ),
        1
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_query_operation_duration"),
        1
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_query_operation_result_rows"),
        1
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_transaction_records_business_error_rollback() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let result: YdbResultWithCustomerErr<()> = client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)").await?;
            Err(ydb::YdbOrCustomerError::from_err(std::io::Error::other(
                "business validation failed",
            )))
        }))
        .with_name("transfer")
        .await;

    assert!(matches!(result, Err(ydb::YdbOrCustomerError::Customer(_))));
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("result", "rollback"), ("transaction_name", "transfer")],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("result", "error"), ("transaction_name", "transfer")],
        ),
        0
    );
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_client_retry_duration",
            &[("transaction_name", "transfer")],
        ),
        1
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_transaction_records_infrastructure_error_without_retry() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let client = client.clone_with_retry_settings(RetrySettings::dont_retry());

    let result = named_tx_with_client(&client, "transfer", false).await;
    assert!(result.is_err());
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("result", "error"), ("transaction_name", "transfer")],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_retry_started",
            &[("status_code", "ABORTED"), ("transaction_name", "transfer")],
        ),
        0,
        "an error without a following attempt must not count as a retry"
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_operation_failed",
            &[
                ("transaction_name", "transfer"),
                ("query_operation", "exec"),
                ("status_code", "ABORTED"),
            ],
        ),
        1,
        "the failed exec must record its status in the named transaction"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn malformed_transaction_name_uses_invalid_bucket_without_interrupting() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)")
                .with_name("Invalid-Query")
                .await?;
            Ok(())
        }))
        .with_name("Invalid-Transaction")
        .await?;

    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("result", "commit"), ("transaction_name", "__invalid__")],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_operation_completed",
            &[
                ("transaction_name", "__invalid__"),
                ("query_operation", "exec"),
                ("result", "ok"),
            ],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_named_operation_completed",
            &[
                ("transaction_name", "__invalid__"),
                ("query_name", "__invalid__"),
                ("result", "ok"),
            ],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("transaction_name", "Invalid-Transaction")],
        ),
        0,
        "the malformed transaction name must not become a metric label"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_name_propagates_to_stream_close_and_drop_exactly_once() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let mut stream = QueryExecutor::query(&mut *tx, "SELECT 42 AS val")
                .with_name("stream_step")
                .await?;
            while stream.next_result_set().await?.is_some() {}
            stream.close().await?;
            Ok(())
        }))
        .with_name("transfer")
        .await?;

    let no_retry = client.clone_with_retry_settings(RetrySettings::dont_retry());
    let dropped = no_retry
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let stream = QueryExecutor::query(&mut *tx, "SELECT 42 AS val")
                .with_name("stream_step")
                .await?;
            drop(stream);
            Ok(())
        }))
        .with_name("transfer")
        .await;
    assert!(
        dropped.is_err(),
        "dropping a tx stream must fail its attempt"
    );

    for result in ["ok", "error"] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_operation_completed",
                &[
                    ("transaction_name", "transfer"),
                    ("query_operation", "query"),
                    ("result", result),
                ],
            ),
            1,
            "stream close/drop must record one common {result} outcome"
        );
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_named_operation_completed",
                &[
                    ("transaction_name", "transfer"),
                    ("query_name", "stream_step"),
                    ("result", result),
                ],
            ),
            1,
            "stream close/drop must record one named {result} outcome"
        );
    }
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_named_operation_failed",
            &[
                ("transaction_name", "transfer"),
                ("query_name", "stream_step"),
                ("status_code", "CANCELLED"),
            ],
        ),
        1
    );
    for name in [
        "ydb_query_operation_duration",
        "ydb_query_operation_result_rows",
        "ydb_query_operation_result_bytes",
    ] {
        assert_eq!(
            histogram_sample_count_with_labels(
                &registry,
                name,
                &[
                    ("transaction_name", "transfer"),
                    ("query_operation", "query")
                ],
            ),
            2,
            "close and drop must each record one {name} observation"
        );
    }
    for name in [
        "ydb_query_named_operation_duration",
        "ydb_query_named_result_rows",
        "ydb_query_named_result_bytes",
    ] {
        assert_eq!(
            histogram_sample_count_with_labels(
                &registry,
                name,
                &[
                    ("transaction_name", "transfer"),
                    ("query_name", "stream_step")
                ],
            ),
            2,
            "close and drop must each record one {name} observation"
        );
    }
    for result in ["commit", "error"] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_transaction_completed",
                &[("result", result), ("transaction_name", "transfer")],
            ),
            1
        );
    }
    assert_no_unnamed_sizes(&registry, "query");

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_name_reaches_failed_stream_start_in_transaction() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let client = client.clone_with_retry_settings(RetrySettings::dont_retry());

    let result: YdbResultWithCustomerErr<()> = client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let _stream = QueryExecutor::query(&mut *tx, "SELECT 42 AS val").await?;
            Ok(())
        }))
        .with_name("transfer")
        .await;
    assert!(
        result.is_err(),
        "the aborted stream start must fail retry_tx"
    );

    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_operation_completed",
            &[
                ("transaction_name", "transfer"),
                ("query_operation", "query"),
                ("result", "error"),
            ],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_operation_failed",
            &[
                ("transaction_name", "transfer"),
                ("query_operation", "query"),
                ("status_code", "ABORTED"),
            ],
        ),
        1
    );
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_transaction_completed",
            &[("transaction_name", "transfer"), ("result", "error")],
        ),
        1
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn named_and_unnamed_rows_coexist_in_one_registry() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handler = AbortThenSucceedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
        attempts: attempts.clone(),
        aborts: 3,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder.clone()).await?;

    tx_with_client(&client, false).await?;

    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (query_server, _query_reply_tx) = MockServer::start(handler).await;
    let query_client = make_client(&query_server, recorder.clone()).await?;
    let mut qc = query_client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val")
        .with_name("outside_tx")
        .await?;

    let handler = AbortedHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (error_server, _error_reply_tx) = MockServer::start(handler).await;
    let error_client = make_client(&error_server, recorder).await?;
    let mut error_qc = error_client.query_client();
    let mut stream = QueryExecutor::query(&mut error_qc, "SELECT 42 AS val")
        .with_name("outside_error")
        .await?;
    let result = stream.next_result_set().await;
    assert!(
        result.is_err(),
        "the failed named stream must register its error without a transaction retry"
    );
    drop(stream);

    let families = [
        "ydb_query_operation_completed",
        "ydb_query_operation_duration",
        "ydb_query_operation_result_rows",
        "ydb_query_operation_result_bytes",
        "ydb_query_transaction_completed",
        "ydb_client_retry_duration",
        "ydb_query_operation_failed",
        "ydb_query_transaction_retry_started",
        "ydb_query_named_operation_completed",
        "ydb_query_named_operation_duration",
        "ydb_query_named_operation_failed",
        "ydb_query_named_result_rows",
        "ydb_query_named_result_bytes",
    ];
    let help_before: Vec<String> = families
        .iter()
        .map(|name| metric_help(&registry, name))
        .collect();

    // The handler aborts its first `aborts` calls in total, not per transaction.
    attempts.store(0, std::sync::atomic::Ordering::SeqCst);
    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id) VALUES (1)")
                .with_name("debit_account")
                .await?;
            Ok(())
        }))
        .with_name("transfer")
        .await?;

    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "the named transaction must abort three attempts and then succeed"
    );
    for transaction_name in ["transfer", ""] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_transaction_retry_started",
                &[
                    ("status_code", "ABORTED"),
                    ("transaction_name", transaction_name),
                ],
            ),
            3,
            "transaction_name={transaction_name:?} must have three retries"
        );
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_operation_failed",
                &[
                    ("query_operation", "exec"),
                    ("status_code", "ABORTED"),
                    ("transaction_name", transaction_name),
                ],
            ),
            3,
            "transaction_name={transaction_name:?} must have three exec errors"
        );
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_transaction_completed",
                &[("result", "commit"), ("transaction_name", transaction_name)],
            ),
            1,
            "transaction_name={transaction_name:?} must have one commit"
        );
    }
    for (result, expected) in [("ok", 1), ("error", 3)] {
        assert_eq!(
            counter_value_with_labels(
                &registry,
                "ydb_query_named_operation_completed",
                &[
                    ("transaction_name", "transfer"),
                    ("query_name", "debit_account"),
                    ("result", result),
                ],
            ),
            expected,
            "named exec must record one success and three failures"
        );
    }
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_named_operation_failed",
            &[
                ("transaction_name", "transfer"),
                ("query_name", "debit_account"),
                ("status_code", "ABORTED"),
            ],
        ),
        3
    );
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_query_named_operation_duration",
            &[
                ("transaction_name", "transfer"),
                ("query_name", "debit_account"),
            ],
        ),
        4
    );
    for name in [
        "ydb_query_named_result_rows",
        "ydb_query_named_result_bytes",
    ] {
        assert_eq!(
            histogram_sample_count_with_labels(
                &registry,
                name,
                &[
                    ("transaction_name", "transfer"),
                    ("query_name", "debit_account"),
                ],
            ),
            1,
            "only the successful named exec must record result sizes"
        );
    }
    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_query_named_operation_completed",
            &[("transaction_name", ""), ("query_name", "outside_tx")],
        ),
        1,
        "a named query outside a transaction must use an empty transaction_name"
    );

    for (index, name) in families.iter().enumerate() {
        assert_uniform_label_keys(&registry, name);
        assert_eq!(
            metric_help(&registry, name),
            help_before[index],
            "named rows must not change HELP for {name}"
        );
    }

    Ok(())
}
