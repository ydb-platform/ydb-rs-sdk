//! Ownership states for one server-side query session.
//!
//! `CreatedSession` becomes `AttachedSession` after the AttachSession handshake. The pool wraps
//! an attached session as idle or leased state. Explicit lease return makes it idle again;
//! dropping any owning state submits DeleteSession cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use http::Uri;
use tokio::task::JoinHandle;
use tracing::warn;

use crate::client_metrics::SessionPoolAttachStreamCloseReason;
use crate::errors::{YdbError, YdbResult, YdbStatusError};
use crate::grpc_connection_manager::GrpcConnectionManager;
use crate::grpc_wrapper::raw_query_service::client::RawQueryClient;
use crate::grpc_wrapper::raw_query_service::session_state::RawSessionState;
use ydb_grpc::ydb_proto::query::SessionState;
use ydb_grpc::ydb_proto::status_ids::StatusCode;

use super::pool::SessionPoolObserver;
use super::spawn_pool_release;

/// A server session returned by CreateSession but not attached yet.
pub(super) struct CreatedSession {
    resource: SessionResource,
}

impl CreatedSession {
    pub(super) fn new(
        session_id: String,
        node_uri: Uri,
        cleanup: SessionCleanup,
        pool: std::sync::Weak<super::pool::SessionPoolInner>,
    ) -> Self {
        Self {
            resource: SessionResource::new(cleanup, session_id, node_uri, pool),
        }
    }

    pub(super) async fn attach(
        self,
        client: &mut RawQueryClient,
        observer: SessionPoolObserver,
    ) -> YdbResult<AttachedSession> {
        let identity = self.resource.identity.clone();
        let mut stream = client.attach_session(&identity.session_id).await?;
        let first = stream
            .message()
            .await?
            .ok_or_else(|| YdbError::custom("attach session stream closed before initial state"))?;
        match RawSessionState::try_from(first)? {
            RawSessionState::Active => {}
            RawSessionState::SessionShutdown => {
                return Err(YdbError::custom("query session shutdown hint received"));
            }
            RawSessionState::NodeShutdown => {
                observer.node_shutdown(&identity.node_uri);
                return Err(YdbError::custom("query node shutdown hint received"));
            }
        }

        let health = Arc::new(SessionHealth::new());
        let listener_identity = identity.clone();
        let listener_health = health.clone();
        let listener = tokio::spawn(listen_attach_stream(
            stream,
            listener_identity,
            listener_health,
            observer,
        ));
        let mut resource = self.resource;
        resource.close_emission.arm(health.clone());
        Ok(AttachedSession {
            _attach_listener: AttachSessionListener::Task(listener),
            resource,
            health,
        })
    }
}

/// A session whose AttachSession handshake succeeded and which owns its stream listener.
pub(super) struct AttachedSession {
    // Fields drop in declaration order: request listener cancellation before `resource`
    // submits session cleanup.
    _attach_listener: AttachSessionListener,
    resource: SessionResource,
    health: Arc<SessionHealth>,
}

/// Why a session became unusable, distinguishing transport errors from other
/// breaks for the close-reason metric.
///
/// `TransportError` (label `transport_error`) covers `YdbError::TransportDial`,
/// `YdbError::Transport`, and `YdbError::TransportGRPCStatus` — including a server
/// gRPC `Code::DeadlineExceeded` status surfaced from the attach stream. Other
/// non-terminal causes (`AttachClosed`, `BadSession`, etc.) map to their own
/// non-transport labels; in particular, non-transport `YdbError` variants such as
/// client-side `DeadlineExceeded`, `InternalError`, and `Custom` from attach
/// classification fall into `AttachClosed` (`attach_closed`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SessionCloseCause {
    Healthy,
    Broken,
    TransportError,
    SessionShutdown,
    NodeShutdown,
    AttachClosed,
    BadSession,
}

impl SessionCloseCause {
    /// Storage discriminants for the atomic `state` cell in [`SessionHealth`];
    /// named so readers and writers never rely on raw numeric literals.
    const STORED_HEALTHY: u8 = Self::Healthy as u8;
    #[cfg(test)]
    const STORED_BROKEN: u8 = Self::Broken as u8;
    const STORED_TRANSPORT_ERROR: u8 = Self::TransportError as u8;
    const STORED_SESSION_SHUTDOWN: u8 = Self::SessionShutdown as u8;
    const STORED_NODE_SHUTDOWN: u8 = Self::NodeShutdown as u8;
    const STORED_ATTACH_CLOSED: u8 = Self::AttachClosed as u8;
    const STORED_BAD_SESSION: u8 = Self::BadSession as u8;

    fn from_stored(value: u8) -> Self {
        match value {
            Self::STORED_HEALTHY => Self::Healthy,
            Self::STORED_TRANSPORT_ERROR => Self::TransportError,
            Self::STORED_SESSION_SHUTDOWN => Self::SessionShutdown,
            Self::STORED_NODE_SHUTDOWN => Self::NodeShutdown,
            Self::STORED_ATTACH_CLOSED => Self::AttachClosed,
            Self::STORED_BAD_SESSION => Self::BadSession,
            _ => Self::Broken,
        }
    }
}

/// Terminal states accepted by [`SessionHealth::transition_from_healthy`].
#[derive(Clone, Copy)]
#[repr(u8)]
enum TerminalCloseCause {
    #[cfg(test)]
    Broken = SessionCloseCause::STORED_BROKEN,
    TransportError = SessionCloseCause::STORED_TRANSPORT_ERROR,
    SessionShutdown = SessionCloseCause::STORED_SESSION_SHUTDOWN,
    NodeShutdown = SessionCloseCause::STORED_NODE_SHUTDOWN,
    AttachClosed = SessionCloseCause::STORED_ATTACH_CLOSED,
    BadSession = SessionCloseCause::STORED_BAD_SESSION,
}

impl AttachedSession {
    pub(super) fn session_id(&self) -> &str {
        &self.resource.identity.session_id
    }

    pub(super) fn node_uri(&self) -> &Uri {
        &self.resource.identity.node_uri
    }

    pub(super) fn is_healthy(&self) -> bool {
        self.health.is_healthy()
    }

    pub(super) fn close_cause(&self) -> SessionCloseCause {
        self.health.close_cause()
    }

    #[cfg(test)]
    pub(super) fn invalidate(&self) {
        self.health.mark_broken();
    }

    #[cfg(test)]
    pub(super) fn invalidate_transport_error(&self) {
        self.health.mark_transport_error();
    }

    pub(super) fn ensure_healthy(&self) -> YdbResult<()> {
        if self.is_healthy() {
            Ok(())
        } else {
            Err(YdbError::YdbStatusError(YdbStatusError::new(
                format!(
                    "query session {} is not healthy",
                    self.resource.identity.session_id
                ),
                StatusCode::BadSession as i32,
                Vec::new(),
            )))
        }
    }

    #[cfg(test)]
    pub(super) fn new_bench_stub(
        session_id: String,
        node_uri: Uri,
        cleanup: SessionCleanup,
        pool: std::sync::Weak<super::pool::SessionPoolInner>,
    ) -> Self {
        let mut resource = SessionResource::new(cleanup, session_id, node_uri, pool);
        let health = Arc::new(SessionHealth::new());
        resource.close_emission.arm(health.clone());
        Self {
            _attach_listener: AttachSessionListener::Stub,
            health,
            resource,
        }
    }

    /// Disarm the abnormal-close emission before an explicit pool close emits its
    /// own, more specific close reason.
    pub(super) fn disarm_close_emission(&mut self) {
        self.resource.close_emission.disarm();
    }
}

/// Sole owner of the server-side session. Dropping it submits session cleanup.
struct SessionResource {
    cleanup: SessionCleanup,
    identity: Arc<SessionIdentity>,
    /// Emits the close metric when the session record is dropped while the close
    /// emission is still armed — the abnormal lease drop path. Explicit pool close
    /// sites disarm it first and emit their own, more specific reason.
    close_emission: SessionCloseEmission,
}

impl SessionResource {
    fn new(
        cleanup: SessionCleanup,
        session_id: String,
        node_uri: Uri,
        pool: std::sync::Weak<super::pool::SessionPoolInner>,
    ) -> Self {
        Self {
            cleanup,
            identity: Arc::new(SessionIdentity {
                session_id,
                node_uri,
            }),
            close_emission: SessionCloseEmission::new(pool),
        }
    }
}

/// RAII guard counting an abnormal session close (lease dropped without returning
/// the session to the pool). It stays disarmed until AttachSession succeeds and is
/// disarmed again by every explicit close site.
struct SessionCloseEmission {
    pool: std::sync::Weak<super::pool::SessionPoolInner>,
    health: Option<Arc<SessionHealth>>,
}

impl SessionCloseEmission {
    fn new(pool: std::sync::Weak<super::pool::SessionPoolInner>) -> Self {
        Self { pool, health: None }
    }

    fn arm(&mut self, health: Arc<SessionHealth>) {
        self.health = Some(health);
    }

    fn disarm(&mut self) {
        self.health = None;
    }
}

impl Drop for SessionCloseEmission {
    fn drop(&mut self) {
        let Some(health) = &self.health else {
            return;
        };
        if let Some(pool) = self.pool.upgrade() {
            pool.record_abnormal_session_close(health.close_cause());
        }
    }
}

impl Drop for SessionResource {
    fn drop(&mut self) {
        self.cleanup.submit_delete(self.identity.clone());
    }
}

/// Immutable identity shared by the AttachSession listener and cleanup path.
struct SessionIdentity {
    session_id: String,
    node_uri: Uri,
}

/// One-way health and close-cause state shared with the AttachSession listener.
///
/// The first terminal transition wins. A single atomic cell prevents readers from observing
/// unhealthy state before its close cause. No other data is published through this state, so
/// relaxed ordering is sufficient.
struct SessionHealth {
    state: AtomicU8,
}

impl SessionHealth {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(SessionCloseCause::STORED_HEALTHY),
        }
    }

    fn is_healthy(&self) -> bool {
        self.state.load(Ordering::Relaxed) == SessionCloseCause::STORED_HEALTHY
    }

    fn close_cause(&self) -> SessionCloseCause {
        SessionCloseCause::from_stored(self.state.load(Ordering::Relaxed))
    }

    #[cfg(test)]
    fn mark_broken(&self) {
        self.transition_from_healthy(TerminalCloseCause::Broken);
    }

    #[cfg(test)]
    fn mark_transport_error(&self) {
        self.transition_from_healthy(TerminalCloseCause::TransportError);
    }

    fn transition_from_healthy(&self, cause: TerminalCloseCause) {
        // A failed CAS only means another terminal transition already recorded its cause.
        let _ = self.state.compare_exchange(
            SessionCloseCause::STORED_HEALTHY,
            cause as u8,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }
}

/// Owns the task that monitors the AttachSession stream.
enum AttachSessionListener {
    Task(JoinHandle<()>),
    #[cfg(test)]
    Stub,
}

impl Drop for AttachSessionListener {
    fn drop(&mut self) {
        match self {
            Self::Task(task) => task.abort(),
            #[cfg(test)]
            Self::Stub => {}
        }
    }
}

/// Submits best-effort deletion for a server-side session resource.
#[derive(Clone)]
pub(super) struct SessionCleanup {
    connection_manager: GrpcConnectionManager,
    delete_timeout: Duration,
}

impl SessionCleanup {
    pub(super) fn new(connection_manager: GrpcConnectionManager, delete_timeout: Duration) -> Self {
        Self {
            connection_manager,
            delete_timeout,
        }
    }

    fn submit_delete(&self, identity: Arc<SessionIdentity>) {
        if cfg!(test) {
            // Cleanup submission remains suppressed in test binaries until it is routed through
            // the cleanup worker's testable command channel.
            return;
        }

        let connection_manager = self.connection_manager.clone();
        let delete_timeout = self.delete_timeout;
        spawn_pool_release(async move {
            let mut client = match connection_manager
                .get_auth_service_to_node(RawQueryClient::new, &identity.node_uri)
                .await
            {
                Ok(client) => client,
                Err(err) => {
                    warn!(session_id = %identity.session_id, error = %err, "failed to connect for DeleteSession");
                    return;
                }
            };

            match tokio::time::timeout(delete_timeout, client.delete_session(&identity.session_id))
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(session_id = %identity.session_id, error = %err, "DeleteSession failed")
                }
                Err(_) => {
                    warn!(session_id = %identity.session_id, ?delete_timeout, "DeleteSession timed out")
                }
            }
        });
    }
}

async fn listen_attach_stream(
    stream: tonic::Streaming<SessionState>,
    identity: Arc<SessionIdentity>,
    health: Arc<SessionHealth>,
    observer: SessionPoolObserver,
) {
    let mut events = stream.map(|message| {
        message
            .map_err(YdbError::from)
            .and_then(|message| RawSessionState::try_from(message).map_err(YdbError::from))
    });
    let (reason, cause) = loop {
        match events.next().await {
            Some(Ok(RawSessionState::Active)) => {}
            Some(Ok(RawSessionState::SessionShutdown)) => {
                warn!(
                    session_id = %identity.session_id,
                    hint = ?RawSessionState::SessionShutdown,
                    "query session attach listener received a shutdown hint"
                );
                break (
                    SessionPoolAttachStreamCloseReason::SessionShutdown,
                    TerminalCloseCause::SessionShutdown,
                );
            }
            Some(Ok(RawSessionState::NodeShutdown)) => {
                warn!(
                    session_id = %identity.session_id,
                    hint = ?RawSessionState::NodeShutdown,
                    "query session attach listener received a shutdown hint"
                );
                break (
                    SessionPoolAttachStreamCloseReason::NodeShutdown,
                    TerminalCloseCause::NodeShutdown,
                );
            }
            Some(Err(err)) => {
                warn!(
                    session_id = %identity.session_id,
                    error = %err,
                    "query session attach listener failed"
                );
                break classify_attach_error(&err);
            }
            None => {
                warn!(
                    session_id = %identity.session_id,
                    "query session attach stream closed"
                );
                break (
                    SessionPoolAttachStreamCloseReason::StreamClosed,
                    TerminalCloseCause::AttachClosed,
                );
            }
        }
    };

    finish_attach_stream_with_cause(&health, cause, || observer.attach_stream_closed(reason));
    if reason == SessionPoolAttachStreamCloseReason::NodeShutdown {
        observer.node_shutdown(&identity.node_uri);
    }
}

fn classify_attach_error(
    err: &YdbError,
) -> (SessionPoolAttachStreamCloseReason, TerminalCloseCause) {
    match err {
        YdbError::YdbStatusError(status) => {
            if matches!(
                StatusCode::try_from(status.operation_status),
                Ok(StatusCode::BadSession | StatusCode::SessionExpired)
            ) {
                (
                    SessionPoolAttachStreamCloseReason::StreamClosed,
                    TerminalCloseCause::BadSession,
                )
            } else {
                // A server status does not prove a transport failure or identify
                // the session itself as bad; only the attach closure is factual.
                (
                    SessionPoolAttachStreamCloseReason::StreamClosed,
                    TerminalCloseCause::AttachClosed,
                )
            }
        }
        YdbError::TransportDial(_) | YdbError::Transport(_) | YdbError::TransportGRPCStatus(_) => (
            SessionPoolAttachStreamCloseReason::Error,
            TerminalCloseCause::TransportError,
        ),
        // Client-side deadlines (defensive here: the stream yields tonic statuses
        // as TransportGRPCStatus) and other non-transport errors close the attach
        // stream without claiming a transport failure.
        _ => (
            SessionPoolAttachStreamCloseReason::StreamClosed,
            TerminalCloseCause::AttachClosed,
        ),
    }
}

#[cfg(test)]
fn finish_attach_stream(
    health: &SessionHealth,
    reason: SessionPoolAttachStreamCloseReason,
    notify: impl FnOnce(),
) {
    let cause = match reason {
        SessionPoolAttachStreamCloseReason::Error => TerminalCloseCause::TransportError,
        SessionPoolAttachStreamCloseReason::SessionShutdown => TerminalCloseCause::SessionShutdown,
        SessionPoolAttachStreamCloseReason::NodeShutdown => TerminalCloseCause::NodeShutdown,
        SessionPoolAttachStreamCloseReason::StreamClosed => TerminalCloseCause::AttachClosed,
    };
    finish_attach_stream_with_cause(health, cause, notify);
}

fn finish_attach_stream_with_cause(
    health: &SessionHealth,
    cause: TerminalCloseCause,
    notify: impl FnOnce(),
) {
    // Publish the factual terminal cause before notifying observers so a
    // concurrently returned lease cannot reuse the session or lose its reason.
    health.transition_from_healthy(cause);
    notify();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GrpcOptions;
    use crate::client_metrics::DefaultMetricsRecorder;
    use crate::grpc_wrapper::runtime_interceptors::MultiInterceptor;
    use crate::load_balancer::{SharedLoadBalancer, StaticLoadBalancer};

    fn connection_manager() -> GrpcConnectionManager {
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

    #[test]
    fn terminal_health_is_visible_before_attach_observer_runs() {
        let health = Arc::new(SessionHealth::new());
        let observer_health = health.clone();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let listener = std::thread::spawn(move || {
            finish_attach_stream(
                &health,
                SessionPoolAttachStreamCloseReason::Error,
                move || {
                    entered_tx
                        .send(observer_health.close_cause())
                        .expect("health observation must reach the test");
                    resume_rx
                        .recv()
                        .expect("the test must release the blocked observer");
                },
            );
        });

        let observed = entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the attach observer must be entered");
        resume_tx.send(()).expect("listener must still be blocked");
        listener.join().expect("listener thread must not panic");
        assert_eq!(
            observed,
            SessionCloseCause::TransportError,
            "a lease returned while the observer runs must already see terminal health"
        );
    }

    #[test]
    fn attach_stream_terminal_reason_is_preserved_for_session_close_metrics() {
        for (reason, expected_cause) in [
            (
                SessionPoolAttachStreamCloseReason::SessionShutdown,
                "SessionShutdown",
            ),
            (
                SessionPoolAttachStreamCloseReason::NodeShutdown,
                "NodeShutdown",
            ),
            (
                SessionPoolAttachStreamCloseReason::StreamClosed,
                "AttachClosed",
            ),
            (SessionPoolAttachStreamCloseReason::Error, "TransportError"),
        ] {
            let health = SessionHealth::new();
            finish_attach_stream(&health, reason, || {});
            assert_eq!(format!("{:?}", health.close_cause()), expected_cause);
        }

        for (err, expected_reason, expected_cause) in [
            (
                YdbError::DeadlineExceeded,
                SessionPoolAttachStreamCloseReason::StreamClosed,
                TerminalCloseCause::AttachClosed,
            ),
            (
                YdbError::Transport("connection reset".to_string()),
                SessionPoolAttachStreamCloseReason::Error,
                TerminalCloseCause::TransportError,
            ),
            (
                YdbError::TransportGRPCStatus(Arc::new(tonic::Status::unavailable("unavailable"))),
                SessionPoolAttachStreamCloseReason::Error,
                TerminalCloseCause::TransportError,
            ),
        ] {
            let (reason, cause) = classify_attach_error(&err);
            assert_eq!(reason, expected_reason, "attach reason for {err}");
            assert_eq!(cause as u8, expected_cause as u8, "close cause for {err}");
        }
    }

    #[test]
    fn broken_then_transport_error_preserves_broken() {
        let health = SessionHealth::new();

        health.mark_broken();
        health.mark_transport_error();

        assert!(!health.is_healthy());
        assert_eq!(health.close_cause(), SessionCloseCause::Broken);
    }

    #[test]
    fn transport_error_then_broken_preserves_transport_error() {
        let health = SessionHealth::new();

        health.mark_transport_error();
        health.mark_broken();

        assert!(!health.is_healthy());
        assert_eq!(health.close_cause(), SessionCloseCause::TransportError);
    }

    #[test]
    fn unknown_stored_state_is_broken() {
        let health = SessionHealth::new();
        health.state.store(u8::MAX, Ordering::Relaxed);

        assert!(!health.is_healthy());
        assert_eq!(health.close_cause(), SessionCloseCause::Broken);
    }

    #[test]
    fn session_health_uses_single_atomic_cell() {
        assert_eq!(
            std::mem::size_of::<SessionHealth>(),
            std::mem::size_of::<AtomicU8>(),
            "health and its close cause must share one atomic cell"
        );
    }

    #[test]
    fn concurrent_transport_error_never_exposes_broken() {
        const ITERATIONS: usize = 10_000;
        const THREADS: usize = 2;
        const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

        let healths: Vec<_> = (0..ITERATIONS).map(|_| SessionHealth::new()).collect();
        let start = std::sync::Barrier::new(THREADS);
        let finish = std::sync::Barrier::new(THREADS);
        let deadline = std::time::Instant::now() + WAIT_TIMEOUT;
        let (mismatch, timeout) = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                for health in &healths {
                    start.wait();
                    health.mark_transport_error();
                    finish.wait();
                }
            });
            let reader = scope.spawn(|| {
                let mut mismatch = None;
                let mut timeout = None;
                for (index, health) in healths.iter().enumerate() {
                    start.wait();
                    let terminal = loop {
                        if !health.is_healthy() {
                            break true;
                        }
                        if std::time::Instant::now() >= deadline {
                            break false;
                        }
                        std::hint::spin_loop();
                    };
                    if terminal {
                        let cause = health.close_cause();
                        if cause != SessionCloseCause::TransportError && mismatch.is_none() {
                            mismatch = Some((index, cause));
                        }
                    } else if timeout.is_none() {
                        timeout = Some(index);
                    }
                    finish.wait();
                }
                (mismatch, timeout)
            });
            writer.join().expect("transport error writer must finish");
            reader.join().expect("close-cause reader must finish")
        });

        assert_eq!(
            mismatch, None,
            "a terminal transport error must expose its actual cause"
        );
        assert_eq!(timeout, None, "close-cause reader timed out");
    }

    #[tokio::test]
    async fn attached_session_drop_aborts_its_listener() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let cleanup = SessionCleanup::new(connection_manager(), Duration::ZERO);
        let (ready_sender, ready_receiver) = tokio::sync::oneshot::channel();
        let (dropped_sender, dropped_receiver) = tokio::sync::oneshot::channel();
        let listener = tokio::spawn(async move {
            let _notify = NotifyOnDrop(Some(dropped_sender));
            let _ = ready_sender.send(());
            std::future::pending::<()>().await;
        });
        ready_receiver.await.expect("listener must start");
        let resource = SessionResource::new(
            cleanup,
            "attached".to_string(),
            Uri::from_static("http://127.0.0.1/bench"),
            std::sync::Weak::new(),
        );
        let session = AttachedSession {
            _attach_listener: AttachSessionListener::Task(listener),
            health: Arc::new(SessionHealth::new()),
            resource,
        };

        drop(session);

        tokio::time::timeout(Duration::from_secs(1), dropped_receiver)
            .await
            .expect("listener must be aborted")
            .expect("listener drop notification must arrive");
    }
}
