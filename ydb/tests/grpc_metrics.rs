//! Mock-server tests for the gRPC transport metrics emitted by
//! `MetricsInterceptor` and the connection pool (cycles 2 + 3.5).
//!
//! The transport metrics are recorded through the client's recorder (the
//! connection manager receives the same recorder at `ClientBuilder::build`
//! time, before any RPC), so injecting a private registry via
//! `with_metrics_recorder` captures them.

mod mock_server;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ydb::{
    AccessTokenCredentials, ClientBuilder, Credentials, QueryExecutor, TokenInfo,
    TopicReaderOptions, Transaction, YdbError, YdbResult, closure,
};
use ydb_grpc::ydb_proto::topic::stream_read_message::from_client::ClientMessage as ReadFromClient;

use crate::mock_server::handler::{Handler, Incoming};
use crate::mock_server::metrics::*;
use crate::mock_server::query::{QueryIncoming, QueryRowHandler, TxQueryRowHandler};
use crate::mock_server::server::MockServer;
use crate::mock_server::topic::{TopicIncoming, builders};

const CONSUMER: &str = "consumer";
const TOPIC_PATH: &str = "/local/topic";

struct FailingCredentials;

impl Credentials for FailingCredentials {
    fn create_token(&self) -> YdbResult<TokenInfo> {
        Err(YdbError::Custom("token acquisition failed".to_string()))
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn grpc_request_metrics_after_query() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let mut qc = client.query_client();
    let _row = QueryExecutor::query_row(&mut qc, "SELECT 42 AS val").await?;

    // One aggregated requests_total series per (service, method, grpc_code)
    // combination. Basic detail does not attach endpoint labels.
    for (key, value) in [
        ("service", "Ydb.Query.V1.QueryService"),
        ("method", "ExecuteQuery"),
        ("grpc_code", "ok"),
    ] {
        assert!(
            counter_value_with_label(&registry, "ydb_grpc_client_requests", key, value) >= 1,
            "ydb_grpc_client_requests must have a series with {key}={value}"
        );
    }
    assert_eq!(
        counter_label_value(&registry, "ydb_grpc_client_requests", "endpoint"),
        None
    );
    // The pooled one-shot also goes through CreateSession. AttachSession is a
    // long-lived stream and must not be completed merely on response headers.
    for method in ["CreateSession", "ExecuteQuery"] {
        assert!(
            counter_value_with_label(&registry, "ydb_grpc_client_requests", "method", method) >= 1,
            "ydb_grpc_client_requests must count completed {method} RPCs"
        );
    }

    // Duration histogram: no grpc_code label, one sample per completed RPC.
    assert!(
        histogram_sample_count(&registry, "ydb_grpc_client_request_duration") >= 1,
        "each completed RPC must record a duration sample"
    );
    assert!(
        histogram_sum(&registry, "ydb_grpc_client_request_duration") > 0.0,
        "ydb_grpc_client_request_duration sum must be positive"
    );

    // Connection pool gauges and the establishment histogram. The channel is
    // lazy: the gauges track pool entries, `state=active` must be present.
    wait_for(|| {
        gauge_value_with_label(&registry, "ydb_grpc_client_connections", "state", "active") == 1.0
    })
    .await;
    assert!(
        histogram_sample_count(&registry, "ydb_grpc_client_connection_establish_duration") >= 1,
        "channel establishment must record a duration sample"
    );
    assert!(
        histogram_sum(&registry, "ydb_grpc_client_connection_establish_duration") > 0.0,
        "ydb_grpc_client_connection_establish_duration sum must be positive"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn grpc_error_metrics_on_failed_rpc() -> YdbResult<()> {
    // CreateSession always fails with a transport-level status; the client
    // build itself performs no RPC, so the failure hits on the first acquire.
    struct CreateSessionUnavailableHandler;
    impl Handler for CreateSessionUnavailableHandler {
        fn handle(&self, incoming: Incoming) -> Option<Incoming> {
            let Incoming::Query(QueryIncoming::CreateSession(_, reply_tx)) = incoming else {
                return Some(incoming);
            };
            let _ = reply_tx.send(Err(tonic::Status::unavailable(
                "mock CreateSession is unavailable",
            )));
            None
        }
    }

    let (registry, recorder) = test_recorder();
    let (server, _reply_tx) = MockServer::start(CreateSessionUnavailableHandler).await;
    let client = make_client(&server, recorder).await?;

    let result = client
        .query_client()
        .exec("UPSERT INTO t (id) VALUES (1)")
        .timeout(Duration::from_secs(2))
        .await;
    assert!(result.is_err(), "exec must fail when CreateSession fails");

    wait_for(|| {
        counter_value_with_label(
            &registry,
            "ydb_grpc_client_requests",
            "grpc_code",
            "unavailable",
        ) >= 1
    })
    .await;
    assert!(
        counter_value_with_label(
            &registry,
            "ydb_grpc_client_requests",
            "method",
            "CreateSession"
        ) >= 1,
        "the failed RPC must be counted in ydb_grpc_client_requests"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_grpc_client_errors",
            "grpc_code",
            "unavailable"
        ),
        1,
        "one failed RPC must increment ydb_grpc_client_errors exactly once"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn auth_header_failure_does_not_record_transport_requests() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_credentials(AccessTokenCredentials::from("invalid\ntoken"))
    .with_metrics_recorder(backend(recorder))
    .build()
    .await?;

    let result = client
        .query_client()
        .exec("SELECT 42 AS val")
        .timeout(Duration::from_secs(2))
        .await;
    let error = match result {
        Err(YdbError::TransportGRPCStatus(status)) => status,
        Err(other) => panic!("query must fail with an auth transport status: {other:?}"),
        Ok(()) => panic!("invalid auth header must fail the query"),
    };
    assert_eq!(error.code(), tonic::Code::Unknown);
    // Tonic exposes the interceptor failure only as an Unknown status. The
    // auth diagnostic is SDK-owned text, so verify it after the variant and code.
    assert!(
        error.message().contains("received bad token"),
        "query must preserve the auth header error: {error:?}"
    );

    for name in ["ydb_grpc_client_requests", "ydb_grpc_client_errors"] {
        assert_eq!(
            counter_value(&registry, name),
            0,
            "credentials failure before the channel must not change {name}"
        );
    }
    assert_eq!(
        histogram_sample_count(&registry, "ydb_grpc_client_request_duration"),
        0,
        "credentials failure before the channel must not record RPC duration"
    );
    assert_eq!(
        counter_value(&registry, "ydb_grpc_client_stream_messages"),
        0,
        "credentials failure before the channel must not record stream messages"
    );
    // Channel-pool initialization happens before Auth runs and is not an RPC.
    assert_eq!(
        gauge_value_with_label(&registry, "ydb_grpc_client_connections", "state", "active"),
        1.0,
        "the failed RPC must retain its initialized lazy channel-pool entry"
    );
    assert_eq!(
        histogram_sample_count(&registry, "ydb_grpc_client_connection_establish_duration"),
        1,
        "channel initialization must remain separate from the rejected RPC"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn credentials_provider_failure_during_build_does_not_record_transport_requests()
-> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;

    // Client initialization waits for the first token, so a provider failure is
    // a build-time error here, not a query-time Auth interceptor failure.
    let result = ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .with_credentials(FailingCredentials)
    .with_metrics_recorder(backend(recorder))
    .build()
    .await;
    assert!(
        result.is_err(),
        "client build must fail when the credentials provider cannot create the initial token"
    );

    for name in ["ydb_grpc_client_requests", "ydb_grpc_client_errors"] {
        assert_eq!(
            counter_value(&registry, name),
            0,
            "build-time credentials provider failure must not change {name}"
        );
    }
    assert_eq!(
        histogram_sample_count(&registry, "ydb_grpc_client_request_duration"),
        0,
        "build-time credentials provider failure must not record RPC duration"
    );
    for name in [
        "ydb_grpc_client_requests",
        "ydb_grpc_client_errors",
        "ydb_grpc_client_request_duration",
    ] {
        assert!(
            !metric_present(&registry, name),
            "build-time credentials provider failure must not register {name} family"
        );
    }
    assert_eq!(
        counter_value(&registry, "ydb_client_driver_created"),
        1,
        "the recorder registry must be live and readable after the failed build"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn grpc_stream_messages_total_on_execute_query() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client_with_endpoint_metrics(&server, recorder).await?;
    let mut query_client = client.query_client();

    let _row = query_client.query_row("SELECT 42 AS val").await?;
    let mut stream = query_client.query("SELECT 42 AS val").await?;
    assert!(stream.next_result_set().await?.is_some());
    assert!(stream.next_result_set().await?.is_none());
    stream.close().await?;

    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_grpc_client_stream_messages",
            &[("method", "ExecuteQuery"), ("direction", "received")]
        ),
        2,
        "one-shot and streaming calls must each count one physical response part"
    );
    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn grpc_stream_messages_total_on_primed_execute_query() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = TxQueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client_with_endpoint_metrics(&server, recorder).await?;

    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let _row = tx.query_row("SELECT 42 AS val").await?;
            Ok(())
        }))
        .await?;

    assert_eq!(
        counter_value_with_labels(
            &registry,
            "ydb_grpc_client_stream_messages",
            &[("method", "ExecuteQuery"), ("direction", "received")]
        ),
        2,
        "the primed part and the materialized part must be counted once each"
    );
    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn grpc_stream_messages_total_on_topic_stream() -> YdbResult<()> {
    struct StreamIdCapture {
        stream_id: Arc<Mutex<Option<u64>>>,
    }
    impl Handler for StreamIdCapture {
        fn handle(&self, incoming: Incoming) -> Option<Incoming> {
            if let Incoming::Topic(TopicIncoming::StreamRead {
                stream_id,
                msg: ReadFromClient::InitRequest(_),
            }) = &incoming
            {
                *self.stream_id.lock().expect("stream id lock") = Some(*stream_id);
            }
            Some(incoming)
        }
    }

    let (registry, recorder) = test_recorder();
    let stream_id = Arc::new(Mutex::new(None));
    let (server, reply_tx) = MockServer::start(StreamIdCapture {
        stream_id: stream_id.clone(),
    })
    .await;
    let client = make_client_with_endpoint_metrics(&server, recorder).await?;

    let mut reader = client
        .topic_client()
        .create_reader_with_params(
            TopicReaderOptions::builder()
                .consumer(CONSUMER.to_string())
                .topic(TOPIC_PATH.to_string())
                .build(),
        )
        .await?;

    // The reader opens the StreamRead channel lazily: wait until its
    // InitRequest reaches the handler, then deliver one read response.
    wait_for(|| stream_id.lock().expect("stream id lock").is_some()).await;

    let stream_id = *stream_id.lock().expect("stream id lock");
    let stream_id = stream_id.expect("StreamRead InitRequest must have reached the handler");
    reply_tx
        .send(builders::read_response(stream_id, 1, 0, b"hello").into())
        .expect("mock server dropped");

    let batch = reader.read_batch().await?;
    assert_eq!(batch.messages.len(), 1);

    // Both directions are counted at the actual gRPC stream boundaries. The
    // sent series includes InitRequest and messages from cloned senders.
    for direction in ["sent", "received"] {
        assert!(
            counter_value_with_label(
                &registry,
                "ydb_grpc_client_stream_messages",
                "direction",
                direction
            ) >= 1,
            "ydb_grpc_client_stream_messages must count {direction} stream messages"
        );
    }
    for (key, value) in [
        ("service", "Ydb.Topic.V1.TopicService"),
        ("method", "StreamRead"),
        ("endpoint", endpoint_authority(&server)),
    ] {
        assert!(
            counter_value_with_label(&registry, "ydb_grpc_client_stream_messages", key, value) >= 1,
            "ydb_grpc_client_stream_messages must carry {key}={value}"
        );
    }

    // Closing the reader completes the long-lived request. Compare the actual
    // request and stream series directly so their URI labels cannot drift.
    drop(reader);
    wait_for(|| {
        counter_value_with_label(
            &registry,
            "ydb_grpc_client_requests",
            "method",
            "StreamRead",
        ) >= 1
    })
    .await;
    for key in ["service", "method"] {
        let stream_label = counter_label_value_for_series(
            &registry,
            "ydb_grpc_client_stream_messages",
            "method",
            "StreamRead",
            key,
        )
        .expect("StreamRead stream series must exist");
        let request_label = counter_label_value_for_series(
            &registry,
            "ydb_grpc_client_requests",
            "method",
            "StreamRead",
            key,
        )
        .expect("completed StreamRead request series must exist");
        assert_eq!(
            request_label, stream_label,
            "request and stream metrics must use the same {key} label"
        );
    }

    Ok(())
}
