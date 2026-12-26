//! Mock-server tests for the existing client metrics: creation counters, static
//! labels, operation counters, and row-query-time histograms.
//!
//! Each test injects an isolated `metrics_prometheus::Recorder` backed by its own
//! private `prometheus::Registry` via `ClientBuilder::with_metrics_recorder`, so the
//! tests run in parallel and never touch the process-global recorder.
//! Custom static labels attached via `ClientBuilder::with_metrics_label(s)` are
//! covered here too, including the reserved-key and duplicate-key validation.
#![recursion_limit = "256"]

mod mock_server;

use ydb::{ClientBuilder, QueryExecutor, Transaction, YdbError, YdbResult, closure};

use crate::mock_server::metrics::*;
use crate::mock_server::query::{ExecCountingHandler, QueryRowHandler, TxQueryRowHandler};
use crate::mock_server::server::MockServer;

#[tokio::test]
#[tracing_test::traced_test]
async fn happy_path_collect_metrics() -> YdbResult<()> {
    struct DummyHandler;
    impl crate::mock_server::handler::Handler for DummyHandler {}

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(DummyHandler).await;
    let _ = make_client(&server, recorder).await?;

    let metrics_vec = registry.gather();
    assert!(!metrics_vec.is_empty());

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn client_creation_increments_counter_metric() -> YdbResult<()> {
    struct DummyHandler;
    impl crate::mock_server::handler::Handler for DummyHandler {}

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(DummyHandler).await;
    let client = make_client(&server, recorder).await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_driver_created"),
        1,
        "ClientBuilder::build must increment ydb_client_driver_created by exactly 1"
    );

    // The other four creation counters each fire on the matching accessor.
    for (accessor, metric) in [
        ("table", "ydb_client_table_created"),
        ("query", "ydb_client_query_created"),
        ("scheme", "ydb_client_scheme_created"),
        ("topic", "ydb_client_topic_created"),
    ] {
        let before = counter_value(&registry, metric);
        match accessor {
            "table" => {
                let _ = client.table_client();
            }
            "query" => {
                let _ = client.query_client();
            }
            "scheme" => {
                let _ = client.scheme_client();
            }
            _ => {
                let _ = client.topic_client();
            }
        }
        assert_eq!(
            counter_value(&registry, metric) - before,
            1,
            "client.{accessor}_client() must increment {metric} by exactly 1"
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn query_client_creation_with_driver_name_label() -> YdbResult<()> {
    struct DummyHandler;
    impl crate::mock_server::handler::Handler for DummyHandler {}

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(DummyHandler).await;

    let client = ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_driver_name("custom")
    .with_metrics_recorder(backend(recorder))
    .build()
    .await?;

    let _qc = client.query_client();

    let driver_name = counter_label_value(&registry, "ydb_client_query_created", "driver_name");
    assert_eq!(
        driver_name.as_deref(),
        Some("custom"),
        "query_client counter must carry the custom driver_name label"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn custom_metrics_labels_attached() -> YdbResult<()> {
    struct DummyHandler;
    impl crate::mock_server::handler::Handler for DummyHandler {}

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(DummyHandler).await;
    let _client =
        make_client_with_labels(&server, recorder, vec![("env", "prod"), ("app", "billing")])
            .await?;

    for (key, expected) in [("driver_name", "main"), ("env", "prod"), ("app", "billing")] {
        let value = counter_label_value(&registry, "ydb_client_driver_created", key);
        assert_eq!(
            value.as_deref(),
            Some(expected),
            "ydb_client_driver_created must carry {key}={expected} alongside SDK labels"
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn driver_name_with_custom_labels() -> YdbResult<()> {
    struct DummyHandler;
    impl crate::mock_server::handler::Handler for DummyHandler {}

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(DummyHandler).await;

    let _client = ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_driver_name("custom")
    .with_metrics_label("env", "prod")
    .with_metrics_recorder(backend(recorder))
    .build()
    .await?;

    for (key, expected) in [("driver_name", "custom"), ("env", "prod")] {
        let value = counter_label_value(&registry, "ydb_client_driver_created", key);
        assert_eq!(
            value.as_deref(),
            Some(expected),
            "ydb_client_driver_created must carry {key}={expected}"
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn reserved_metrics_label_keys_rejected_without_registrations() {
    let mut failures = Vec::new();
    for key in [
        "driver_name",
        "database",
        "endpoint",
        "service",
        "method",
        "grpc_code",
        "direction",
        "state",
        "result",
        "reason",
        "operation.name",
        "query.operation",
        "status_code",
        "query_name",
        "transaction_name",
        "ydb.query.session.pool.name",
        "ydb.query.session.state",
    ] {
        let (registry, recorder) = test_recorder();
        let result = ClientBuilder::new_from_connection_string(
            "grpc://localhost:2135/local?use_discovery=false",
        )
        .expect("valid connection string")
        .with_metrics_label(key, "blue")
        .with_metrics_recorder(backend(recorder))
        .build()
        .await;

        let message = match result {
            Err(YdbError::Custom(message)) => Some(message),
            Err(error) => {
                failures.push(format!(
                    "unexpected error for reserved key {key:?}: {error:?}"
                ));
                None
            }
            Ok(_) => {
                failures.push(format!("build() accepted the reserved {key:?} label key"));
                None
            }
        };
        if let Some(message) = message {
            let expected = format!("reserved metrics label key '{key}'");
            if !message.contains(&expected) {
                failures.push(format!(
                    "unexpected validation error for {key:?}: {message}"
                ));
            }
            if key == "driver_name" && !message.contains("with_driver_name") {
                failures.push(format!(
                    "the driver_name error must suggest the dedicated setter: {message}"
                ));
            }
        }
        if !registry.gather().is_empty() {
            failures.push(format!("failed validation registered metrics for {key:?}"));
        }
    }

    assert!(
        failures.is_empty(),
        "reserved-key validation failures:\n{}",
        failures.join("\n")
    );
}

#[tokio::test]
#[tracing_test::traced_test]
async fn duplicate_metrics_label_keys_rejected_without_registrations() {
    let (registry, recorder) = test_recorder();
    let result = ClientBuilder::new_from_connection_string(
        "grpc://localhost:2135/local?use_discovery=false",
    )
    .expect("valid connection string")
    .with_metrics_label("env", "prod")
    .with_metrics_label("env", "dev")
    .with_metrics_recorder(backend(recorder))
    .build()
    .await;

    let message = match result {
        Err(YdbError::Custom(message)) => message,
        Err(error) => panic!("unexpected error for a duplicate label key: {error:?}"),
        Ok(_) => panic!("build() accepted duplicate metrics label keys"),
    };
    assert!(
        message.contains("duplicate metrics label key 'env'"),
        "unexpected duplicate-key validation error: {message}"
    );
    assert!(
        registry.gather().is_empty(),
        "failed duplicate-key validation must not register metrics"
    );
}

#[tokio::test]
#[tracing_test::traced_test]
async fn query_row_increments_counter_metric() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = counter_value(&registry, "ydb_client_query_row_calls");

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val").await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_query_row_calls") - before,
        1,
        "query_row() must increment the query_row counter by exactly 1"
    );

    let _row2 = qc.query_row("SELECT 42 AS val").await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_query_row_calls") - before,
        2,
        "second query_row() call must increment the counter again by exactly 1"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn one_shot_query_row_records_time_histogram() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = histogram_sample_count(&registry, "ydb_client_retry_duration");

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val").await?;

    assert_eq!(
        histogram_sample_count(&registry, "ydb_client_retry_duration") - before,
        1,
        "query_row() must record one ydb_client_retry_duration sample"
    );
    assert!(
        histogram_sum(&registry, "ydb_client_retry_duration") > 0.0,
        "ydb_client_retry_duration sum must be positive"
    );
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_client_retry_duration",
            &[
                ("database", DATABASE),
                ("endpoint", endpoint_authority(&server)),
                ("operation_name", "ExecuteQuery"),
            ],
        ),
        1,
        "non-transaction retry duration must carry the canonical target attributes"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_exec_increments_counter_metric() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = counter_value(&registry, "ydb_client_transaction_exec_calls");

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id, val) VALUES (1, 'x')").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_exec_calls") - before,
        1,
        "transaction exec must increment the exec counter by exactly 1"
    );

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            tx.exec("UPSERT INTO t (id, val) VALUES (2, 'y')").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_exec_calls") - before,
        2,
        "second transaction exec call must increment the counter again by exactly 1"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_commit_increments_counter_metric() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = counter_value(&registry, "ydb_client_transaction_commit_calls");

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id, val) VALUES (1, 'x')").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_commit_calls") - before,
        1,
        "first retry_tx must trigger commit and increment the commit counter by exactly 1"
    );

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id, val) VALUES (2, 'y')").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_commit_calls") - before,
        2,
        "second retry_tx must trigger commit and increment the commit counter again by exactly 1"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_rollback_increments_counter_metric() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = counter_value(&registry, "ydb_client_transaction_rollback_calls");

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id, val) VALUES (1, 'x')").await?;
            tx.rollback().await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_rollback_calls") - before,
        1,
        "explicit rollback must increment the rollback counter by exactly 1"
    );

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(&mut *tx, "UPSERT INTO t (id, val) VALUES (2, 'y')").await?;
            tx.rollback().await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_rollback_calls") - before,
        2,
        "second explicit rollback must increment the counter again by exactly 1"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_query_row_increments_counter_metric() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = counter_value(&registry, "ydb_client_transaction_query_row_calls");

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let _row = QueryExecutor::query_row(&mut *tx, "SELECT 42 AS val").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_query_row_calls") - before,
        1,
        "transaction query_row must increment the transaction_query_row counter by exactly 1"
    );

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let _row = tx.query_row("SELECT 43 AS val").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value(&registry, "ydb_client_transaction_query_row_calls") - before,
        2,
        "second transaction query_row call must increment the counter again by exactly 1"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn transaction_query_row_records_time_histogram() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let before = histogram_sample_count(&registry, "ydb_client_operation_duration");

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let _row = QueryExecutor::query_row(&mut *tx, "SELECT 42 AS val").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        histogram_sample_count(&registry, "ydb_client_operation_duration") - before,
        1,
        "transaction query_row must record one ydb_client_operation_duration sample"
    );
    assert!(
        histogram_sum(&registry, "ydb_client_operation_duration") > 0.0,
        "ydb_client_operation_duration sum must be positive"
    );
    assert_eq!(
        histogram_sample_count_with_labels(
            &registry,
            "ydb_client_operation_duration",
            &[
                ("database", DATABASE),
                ("endpoint", endpoint_authority(&server)),
                ("operation_name", "ExecuteQuery"),
            ],
        ),
        1,
        "interactive query duration must carry the canonical target attributes"
    );

    Ok(())
}
