//! Mock-server tests for the driver session pool metrics (cycle 3).
//!
//! The driver pool is exercised end-to-end through `query_client().retry_tx` /
//! one-shot `exec`, which acquire a pooled session (CreateSession + AttachSession
//! RPCs against the mock) and return it after the operation.

mod mock_server;

use std::sync::Mutex;
use std::time::Duration;

use ydb::{
    QueryExecutor, SessionPoolSettings, Transaction, YdbResult, YdbResultWithCustomerErr, closure,
};
use ydb_grpc::ydb_proto::query::{CreateSessionResponse, SessionState};
use ydb_grpc::ydb_proto::status_ids::StatusCode;

use crate::mock_server::handler::{FromHandlerToService, Handler, Incoming, Reply};
use crate::mock_server::metrics::*;
use crate::mock_server::query::parts::{status_part, success_part};
use crate::mock_server::query::{ExecCountingHandler, QUERY_TX_ID, QueryIncoming, QueryReply};
use crate::mock_server::server::MockServer;

/// Default driver pool limit; asserted as the `ydb_query_session_max` gauge.
const DEFAULT_POOL_LIMIT: f64 = 50.0;

async fn tx_upsert(client: &ydb::Client, val: i64) -> YdbResultWithCustomerErr<()> {
    client
        .query_client()
        .retry_tx(closure!(async |tx: &mut Transaction| {
            QueryExecutor::exec(
                &mut *tx,
                format!("UPSERT INTO t (id, val) VALUES ({val}, 'x')"),
            )
            .await?;
            Ok(())
        }))
        .await
}

type CreateSessionReply =
    tokio::sync::oneshot::Sender<Result<tonic::Response<CreateSessionResponse>, tonic::Status>>;

struct DelayedCreateSessionHandler {
    pending: Mutex<Option<CreateSessionReply>>,
    received: tokio::sync::mpsc::UnboundedSender<()>,
}

impl DelayedCreateSessionHandler {
    fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<()>) {
        let (received, rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Self {
                pending: Mutex::new(None),
                received,
            },
            rx,
        )
    }
}

impl Handler for DelayedCreateSessionHandler {
    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        let Incoming::Query(QueryIncoming::CreateSession(_, reply_tx)) = incoming else {
            return Some(incoming);
        };
        *self.pending.lock().expect("pending CreateSession lock") = Some(reply_tx);
        self.received
            .send(())
            .expect("CreateSession receiver must remain open");
        None
    }
}

#[tokio::test]
#[tracing_test::traced_test]
async fn cancelled_create_session_clears_gauges_and_records_one_cancellation() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let (handler, mut create_session_rx) = DelayedCreateSessionHandler::new();
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder)
        .await?
        .with_session_pool(SessionPoolSettings::new().with_limit(1))
        .await?;
    let cancelled_before = counter_value_with_label(
        &registry,
        "ydb_query_session_acquire_completed",
        "result",
        "cancelled",
    );

    let mut operation_client = client.query_client();
    let operation = tokio::spawn(async move { operation_client.exec("SELECT 1").await });
    tokio::time::timeout(WAIT_TIMEOUT, create_session_rx.recv())
        .await
        .expect("CreateSession must reach the mock before the deadline")
        .expect("CreateSession notification channel must remain open");
    assert_eq!(
        gauge_value(&registry, "ydb_query_session_creating"),
        1.0,
        "the test must cancel while CreateSession is in flight"
    );

    operation.abort();
    let error = operation
        .await
        .expect_err("operation task must be cancelled");
    assert!(error.is_cancelled());

    assert_eq!(
        gauge_value_with_label(
            &registry,
            "ydb_query_session_count",
            "ydb_query_session_state",
            "used",
        ),
        0.0,
        "used gauge must be zero immediately after cancellation"
    );
    assert_eq!(
        gauge_value(&registry, "ydb_query_session_creating"),
        0.0,
        "creating gauge must be zero immediately after cancellation"
    );
    assert_eq!(
        gauge_value(&registry, "ydb_query_session_acquire_pending"),
        0.0,
        "pending gauge must remain zero when the semaphore slot was already acquired"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_session_acquire_completed",
            "result",
            "cancelled",
        ),
        cancelled_before + 1,
        "cancelling session creation must record exactly one cancelled acquire"
    );

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn acquire_create_gauges_and_use_metrics() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    tx_upsert(&client, 1).await?;

    // Acquire: counter and duration by result.
    assert!(
        counter_value_with_label(
            &registry,
            "ydb_query_session_acquire_completed",
            "result",
            "ok"
        ) >= 1,
        "one successful acquire must be counted"
    );
    assert!(
        histogram_sample_count_with_label(
            &registry,
            "ydb_query_session_acquire_duration",
            "result",
            "ok"
        ) >= 1,
        "one acquire duration must be recorded"
    );
    assert!(
        histogram_sum(&registry, "ydb_query_session_acquire_duration") > 0.0,
        "ydb_query_session_acquire_duration sum must be positive"
    );

    // Session creation: counter and duration.
    assert!(
        counter_value(&registry, "ydb_query_session_created") >= 1,
        "the pooled call must create at least one session"
    );
    assert!(
        histogram_sample_count(&registry, "ydb_query_session_create_time") >= 1,
        "session creation duration must be recorded"
    );

    // Session lease duration.
    assert!(
        histogram_sample_count(&registry, "ydb_query_session_use_duration") >= 1,
        "returning the session must record a use duration"
    );

    // Gauges are re-emitted synchronously at pool mutations; the returned
    // session must show up as idle. Poll to also absorb background release.
    wait_for(|| {
        gauge_value_with_label(
            &registry,
            "ydb_query_session_count",
            "ydb_query_session_state",
            "idle",
        ) == 1.0
    })
    .await;
    assert!(metric_series_present(
        &registry,
        "ydb_query_session_count",
        "ydb_query_session_state",
        "used",
    ));
    assert!(metric_present(&registry, "ydb_query_session_creating"));
    let pool_name = format!("{}{}", endpoint_authority(&server), DATABASE);
    assert!(metric_series_present(
        &registry,
        "ydb_query_session_count",
        "ydb_query_session_pool_name",
        &pool_name,
    ));
    assert_eq!(
        gauge_value(&registry, "ydb_query_session_max"),
        DEFAULT_POOL_LIMIT,
        "ydb_query_session_max must mirror the driver pool limit"
    );
    assert!(
        metric_present(&registry, "ydb_query_session_acquire_pending"),
        "ydb_query_session_acquire_pending must be registered"
    );
    assert_eq!(
        metric_help(&registry, "ydb_query_session_count"),
        "ydb session pool entries by state (idle, used)",
        "one canonical metric family must describe idle and used states"
    );

    Ok(())
}

/// Replies to the first two `ExecuteQuery` calls with a non-discard YDB status,
/// then delegates to the default successful response.
struct SchemeErrorHandler {
    replies: FromHandlerToService,
    remaining_errors: Mutex<usize>,
}

impl Handler for SchemeErrorHandler {
    fn set_channel(&mut self, tx: FromHandlerToService) {
        self.replies = tx;
    }

    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        let Incoming::Query(QueryIncoming::ExecuteQuery(request, stream_id)) = incoming else {
            return Some(incoming);
        };
        let mut remaining = self.remaining_errors.lock().expect("error count lock");
        if *remaining == 0 {
            return Some(Incoming::Query(QueryIncoming::ExecuteQuery(
                request, stream_id,
            )));
        }
        *remaining -= 1;
        drop(remaining);
        self.replies
            .send(Reply::Query(QueryReply::ExecuteQuery {
                stream_id,
                part: status_part(StatusCode::SchemeError),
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
async fn scheme_errors_release_session_without_transport_cancellation() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = SchemeErrorHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
        remaining_errors: Mutex::new(2),
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let mut query_client = client.query_client();

    query_client
        .exec("SELECT missing_table")
        .await
        .expect_err("one-shot query must return SCHEME_ERROR");
    let mut stream = query_client.query("SELECT missing_table").await?;
    stream
        .next_result_set()
        .await
        .expect_err("streaming query must return SCHEME_ERROR");
    drop(stream);
    query_client.exec("SELECT 1").await?;

    wait_for(|| {
        gauge_value_with_label(
            &registry,
            "ydb_query_session_count",
            "ydb_query_session_state",
            "idle",
        ) == 1.0
    })
    .await;
    assert_eq!(
        counter_value(&registry, "ydb_query_session_created"),
        1,
        "both non-discard errors must return the same session to the pool"
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_session_closed",
            "reason",
            "bad_session"
        ),
        0
    );
    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_grpc_client_requests",
            "grpc_code",
            "cancelled"
        ),
        0,
        "a clean YDB status response must complete with gRPC OK, not local cancellation"
    );

    Ok(())
}

/// Replies to `ExecuteQuery` with a BAD_SESSION part, invalidating the pooled
/// session the one-shot call leased.
struct BadSessionHandler {
    replies: FromHandlerToService,
}

impl Handler for BadSessionHandler {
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
                part: status_part(StatusCode::BadSession),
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
async fn bad_session_operation_closes_session_with_reason() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = BadSessionHandler {
        replies: tokio::sync::mpsc::unbounded_channel().0,
    };
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    // BAD_SESSION is always retryable; the wall timeout bounds the attempts.
    let result = client
        .query_client()
        .exec("SELECT 1")
        .timeout(Duration::from_millis(500))
        .await;
    assert!(result.is_err(), "exec must fail on BAD_SESSION responses");

    wait_for(|| {
        counter_value_with_label(
            &registry,
            "ydb_query_session_closed",
            "reason",
            "bad_session",
        ) >= 1
    })
    .await;

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn idle_expired_session_closed_on_next_acquire() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let handler = ExecCountingHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;
    let client = client
        .with_session_pool(
            SessionPoolSettings::new()
                .with_limit(1)
                .with_idle_ttl(Duration::from_millis(30)),
        )
        .await?;

    tx_upsert(&client, 1).await?;

    // The idle timer runs on wall time; let the idle session expire before the
    // next acquire (mirrors the pool's own TTL unit test).
    tokio::time::sleep(Duration::from_millis(60)).await;

    tx_upsert(&client, 2).await?;

    assert_eq!(
        counter_value_with_label(
            &registry,
            "ydb_query_session_closed",
            "reason",
            "pool_idle_timeout"
        ),
        1,
        "the expired idle session must be closed with pool_idle_timeout on the next acquire"
    );

    Ok(())
}

#[derive(Clone, Copy)]
enum AttachStreamOutcome {
    CloseBeforeActive,
    Close,
    Fail,
    SessionShutdown,
    NodeShutdown,
    YdbStatus(StatusCode),
}

/// Drives the AttachSession stream through a selected lifecycle outcome and
/// holds ExecuteQuery until the test explicitly releases it.
struct AttachStreamHandler {
    replies: FromHandlerToService,
    outcome: AttachStreamOutcome,
    execute_requests: tokio::sync::mpsc::UnboundedSender<u64>,
}

impl AttachStreamHandler {
    fn new(outcome: AttachStreamOutcome) -> (Self, tokio::sync::mpsc::UnboundedReceiver<u64>) {
        let (execute_requests, execute_request_rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Self {
                replies: tokio::sync::mpsc::unbounded_channel().0,
                outcome,
                execute_requests,
            },
            execute_request_rx,
        )
    }
}

impl Handler for AttachStreamHandler {
    fn set_channel(&mut self, tx: FromHandlerToService) {
        self.replies = tx;
    }

    fn handle(&self, incoming: Incoming) -> Option<Incoming> {
        match incoming {
            Incoming::Query(QueryIncoming::AttachSession(_, stream_id)) => {
                if !matches!(self.outcome, AttachStreamOutcome::CloseBeforeActive) {
                    self.replies
                        .send(Reply::Query(QueryReply::AttachSession {
                            stream_id,
                            state: SessionState {
                                status: StatusCode::Success as i32,
                                issues: Vec::new(),
                                session_hint: None,
                            },
                        }))
                        .expect("mock response channel must remain open");
                }
                match self.outcome {
                    AttachStreamOutcome::CloseBeforeActive | AttachStreamOutcome::Close => {
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSessionClose { stream_id }))
                            .expect("mock response channel must remain open");
                    }
                    AttachStreamOutcome::Fail => {
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSessionFail {
                                stream_id,
                                status: tonic::Status::unavailable("mock attach stream failure"),
                            }))
                            .expect("mock response channel must remain open");
                    }
                    AttachStreamOutcome::SessionShutdown | AttachStreamOutcome::NodeShutdown => {
                        use ydb_grpc::ydb_proto::query::session_state::SessionHint;
                        use ydb_grpc::ydb_proto::query::{NodeShutdownHint, SessionShutdownHint};
                        let session_hint =
                            if matches!(self.outcome, AttachStreamOutcome::SessionShutdown) {
                                SessionHint::SessionShutdown(SessionShutdownHint {})
                            } else {
                                SessionHint::NodeShutdown(NodeShutdownHint {})
                            };
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSession {
                                stream_id,
                                state: SessionState {
                                    status: StatusCode::Success as i32,
                                    issues: Vec::new(),
                                    session_hint: Some(session_hint),
                                },
                            }))
                            .expect("mock response channel must remain open");
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSessionClose { stream_id }))
                            .expect("mock response channel must remain open");
                    }
                    AttachStreamOutcome::YdbStatus(status) => {
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSession {
                                stream_id,
                                state: SessionState {
                                    status: status as i32,
                                    issues: Vec::new(),
                                    session_hint: None,
                                },
                            }))
                            .expect("mock response channel must remain open");
                        self.replies
                            .send(Reply::Query(QueryReply::AttachSessionClose { stream_id }))
                            .expect("mock response channel must remain open");
                    }
                }
                None
            }
            Incoming::Query(QueryIncoming::ExecuteQuery(_, stream_id)) => {
                self.execute_requests
                    .send(stream_id)
                    .expect("ExecuteQuery request receiver must remain open");
                None
            }
            other => Some(other),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[tracing_test::traced_test]
async fn attach_stream_close_reasons_are_reported() -> YdbResult<()> {
    for (outcome, stream_reason, close_reason) in [
        (AttachStreamOutcome::Close, "attach_closed", "attach_closed"),
        (
            AttachStreamOutcome::Fail,
            "transport_error",
            "transport_error",
        ),
        (
            AttachStreamOutcome::SessionShutdown,
            "session_shutdown",
            "session_shutdown",
        ),
        (
            AttachStreamOutcome::NodeShutdown,
            "node_shutdown",
            "node_shutdown",
        ),
        (
            AttachStreamOutcome::YdbStatus(StatusCode::BadSession),
            "attach_closed",
            "bad_session",
        ),
        (
            AttachStreamOutcome::YdbStatus(StatusCode::SessionExpired),
            "attach_closed",
            "bad_session",
        ),
        (
            AttachStreamOutcome::YdbStatus(StatusCode::SessionBusy),
            "attach_closed",
            "attach_closed",
        ),
    ] {
        let (registry, recorder) = test_recorder();
        let (handler, mut execute_request_rx) = AttachStreamHandler::new(outcome);
        let (server, reply_tx) = MockServer::start(handler).await;
        let client = make_client(&server, recorder).await?;
        let operation = tokio::spawn(async move { tx_upsert(&client, 1).await });

        let stream_id = tokio::time::timeout(WAIT_TIMEOUT, execute_request_rx.recv())
            .await
            .expect("ExecuteQuery must reach the mock before the deadline")
            .expect("ExecuteQuery request channel must remain open");

        // Keep the lease inside ExecuteQuery until the listener records the terminal
        // event. On this current-thread runtime the listener then updates health without
        // an intervening await, so the lease cannot be returned before that update.
        wait_for(|| counter_value(&registry, "ydb_query_session_attach_stream_closed") >= 1).await;
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_attach_stream_closed",
                "reason",
                stream_reason,
            ),
            1,
            "the terminal attach-stream cause must use the approved reason"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_attach_stream_closed",
                "reason",
                "transport_error",
            ),
            u64::from(stream_reason == "transport_error"),
            "a terminal YDB session status must not become a transport error"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_attach_stream_closed",
                "reason",
                "bad_session",
            ),
            0,
            "an attach-stream terminal event must not emit bad_session"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_attach_stream_closed",
                "reason",
                "session_busy",
            ),
            0,
            "an attach-stream terminal event must not emit session_busy"
        );
        reply_tx
            .send(Reply::Query(QueryReply::ExecuteQuery {
                stream_id,
                part: success_part(Some(QUERY_TX_ID)),
            }))
            .expect("mock response channel must remain open");
        reply_tx
            .send(Reply::Query(QueryReply::ExecuteQueryClose { stream_id }))
            .expect("mock response channel must remain open");
        tokio::time::timeout(WAIT_TIMEOUT, operation)
            .await
            .expect("operation must finish before the deadline")
            .expect("operation task must not panic")
            .expect("operation must succeed");

        wait_for(|| counter_value(&registry, "ydb_query_session_closed") >= 1).await;
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_closed",
                "reason",
                close_reason,
            ),
            1,
            "the terminal session close must preserve its distinct cause"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_closed",
                "reason",
                "transport_error",
            ),
            u64::from(close_reason == "transport_error"),
            "non-transport session closes must not increment transport_error"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_closed",
                "reason",
                "bad_session",
            ),
            u64::from(close_reason == "bad_session"),
            "session close must emit bad_session only for BadSession or SessionExpired"
        );
        assert_eq!(
            counter_value_with_label(
                &registry,
                "ydb_query_session_closed",
                "reason",
                "session_busy",
            ),
            0,
            "session close must not emit the forbidden session_busy reason"
        );
    }

    Ok(())
}

#[tokio::test]
#[tracing_test::traced_test]
async fn attach_failure_before_active_emits_no_session_lifecycle_metrics() -> YdbResult<()> {
    let (registry, recorder) = test_recorder();
    let (handler, _execute_request_rx) =
        AttachStreamHandler::new(AttachStreamOutcome::CloseBeforeActive);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = make_client(&server, recorder).await?;

    let result = tx_upsert(&client, 1).await;
    assert!(result.is_err(), "attach failure must fail the operation");
    assert_eq!(counter_value(&registry, "ydb_query_session_created"), 0);
    assert_eq!(counter_value(&registry, "ydb_query_session_closed"), 0);
    assert_eq!(
        counter_value(&registry, "ydb_query_session_attach_stream_closed"),
        0,
        "a failed attach must not spawn a listener or emit its terminal event"
    );

    Ok(())
}
