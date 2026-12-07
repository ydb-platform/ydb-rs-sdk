use crate::RetrySettings;
use crate::client_common::DBCredentials;
use crate::client_coordination::client::CoordinationClient;
use crate::client_operation::OperationClient;
use crate::client_query::QueryClient;
use crate::client_scheme::client::SchemeClient;
use crate::client_table::TableClient;
use crate::connection_pool::{ConnectionPool, Simple};
use crate::discovery::{Discovery, DiscoveryState};
use crate::errors::YdbResult;
use crate::load_balancer::SharedLoadBalancer;
use crate::session_pool::{SessionPool, default_session_pool_settings};
pub use crate::session_pool::{SessionPoolSettings, SessionPoolStats};
use crate::waiter::Waiter;

use std::sync::Arc;
use std::time::Duration;

use crate::client_metrics::MetricsRecorder;
use crate::client_topic::client::TopicClient;
use crate::client_topic::compression::{Executor, default_executor};
use crate::grpc_connection_manager::GrpcConnectionManager;
use crate::grpc_wrapper::raw_ydb_operation::RawOperationParams;
use tracing::instrument;
use tracing::trace;

/// YDB client.
///
/// The built-in session pool defaults to a limit of **50** concurrent sessions (shared by
/// table and query clients). The legacy table-only pool used **1000**; use
/// [`Self::with_session_pool`] with an explicit limit when migrating high-concurrency workloads.
pub struct Client {
    credentials: DBCredentials,
    load_balancer: SharedLoadBalancer,
    discovery: Arc<dyn Discovery>,
    connection_manager: GrpcConnectionManager,
    executor: Arc<dyn Executor>,
    session_pool: SessionPool,
    retry_settings: RetrySettings,
    metrics_recorder: Arc<dyn MetricsRecorder>,
}

impl Client {
    // Constructor plumbing mirrors the Client fields one-to-one; bundling would obscure that.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn init(
        credentials: DBCredentials,
        discovery: Arc<dyn Discovery>,
        connection_manager: GrpcConnectionManager,
        load_balancer: SharedLoadBalancer,
        executor: Option<Arc<dyn Executor>>,
        retry_settings: RetrySettings,
        metrics_recorder: Arc<dyn MetricsRecorder>,
    ) -> YdbResult<Self> {
        let executor = match executor {
            Some(e) => e,
            None => default_executor()?,
        };

        let session_pool = SessionPool::new_explicit_sync(
            connection_manager.clone(),
            discovery.clone(),
            default_session_pool_settings(),
            metrics_recorder.clone(),
        );

        let client = Client {
            credentials,
            load_balancer,
            discovery,
            connection_manager,
            executor,
            session_pool,
            retry_settings,
            metrics_recorder,
        };
        client.wait().await?;
        // Dropping the JoinHandle detaches the cleanup task; its Weak pool
        // reference and shutdown notification bound its lifetime.
        drop(spawn_discovery_cleanup(
            client.discovery.subscribe(),
            client.connection_manager.weak_pool(),
        ));

        Ok(client)
    }

    /// Return a child driver that shares sessions and connections but uses a different retry budget.
    ///
    /// All service clients created from the returned [`Client`] consult `budget` before each retry
    /// (table, query one-shot, [`crate::QueryClient::retry_tx`], operation service, and similar).
    pub fn clone_with_retry_settings(&self, retry_settings: RetrySettings) -> Self {
        Self {
            credentials: self.credentials.clone(),
            load_balancer: self.load_balancer.clone(),
            discovery: self.discovery.clone(),
            connection_manager: self.connection_manager.clone(),
            executor: self.executor.clone(),
            session_pool: self.session_pool.clone(),
            retry_settings,
            metrics_recorder: self.metrics_recorder.clone(),
        }
    }

    /// Replace the driver session pool (CreateSession + AttachSession) and optionally warm it up.
    ///
    /// Table and query clients created from this driver share the same pool.
    ///
    #[instrument(name = "ydb.Driver.WithSessionPool", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database), err)]
    pub async fn with_session_pool(self, settings: SessionPoolSettings) -> YdbResult<Self> {
        let session_pool = SessionPool::new_explicit(
            self.connection_manager.clone(),
            self.discovery.clone(),
            settings,
            self.metrics_recorder.clone(),
        )
        .await?;
        Ok(Self {
            session_pool,
            ..self
        })
    }

    /// Session pool counters for the driver (shared by table and query clients).
    pub fn session_pool_stats(&self) -> SessionPoolStats {
        self.session_pool.stats()
    }

    pub fn database(&self) -> String {
        self.credentials.database.clone()
    }

    /// Create instance of client for table service
    #[instrument(name = "ydb.Driver.TableClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn table_client(&self) -> TableClient {
        self.metrics_recorder
            .client_new_table_client_counter()
            .increment(1);
        TableClient::new(
            self.connection_manager.clone(),
            self.session_pool.clone(),
            self.retry_settings.clone(),
        )
    }

    /// Create instance of client for query service.
    #[instrument(name = "ydb.Driver.QueryClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn query_client(&self) -> QueryClient {
        self.metrics_recorder
            .client_new_query_client_counter()
            .increment(1);
        QueryClient::new(
            self.connection_manager.clone(),
            self.session_pool.clone(),
            self.retry_settings.clone(),
            self.metrics_recorder.clone(),
        )
    }

    /// Create instance of client for directory service
    #[instrument(name = "ydb.Driver.SchemeClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn scheme_client(&self) -> SchemeClient {
        self.metrics_recorder
            .client_new_scheme_client_counter()
            .increment(1);
        SchemeClient::new(self.connection_manager.clone())
    }

    /// Create instance of client for topic service
    #[instrument(name = "ydb.Driver.TopicClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn topic_client(&self) -> TopicClient {
        self.metrics_recorder
            .client_new_topic_client_counter()
            .increment(1);
        TopicClient::new(
            self.connection_manager.clone(),
            self.credentials.token_cache.clone(),
            self.executor.clone(),
        )
    }

    /// Create instance of client for coordination service
    #[instrument(name = "ydb.Driver.CoordinationClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn coordination_client(&self) -> CoordinationClient {
        CoordinationClient::new(self.connection_manager.clone())
    }

    /// Create instance of client for operation service (list/get/forget long-running operations).
    #[instrument(name = "ydb.Driver.OperationClient", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database))]
    pub fn operation_client(&self) -> OperationClient {
        OperationClient::new(self.connection_manager.clone(), self.retry_settings.clone())
    }

    /// Wait initialization completed
    ///
    /// Wait all background process get first successfully result and client fully
    /// available to work.
    #[instrument(name = "ydb.Driver.Initialize", skip_all, fields(db.system.name = "ydb", db.namespace = %self.credentials.database), err)]
    async fn wait(&self) -> YdbResult<()> {
        trace!("waiting_token");
        self.credentials.token_cache.wait().await?;
        trace!("wait discovery");
        self.discovery.wait().await?;

        trace!("wait balancer");
        self.load_balancer.wait().await?;
        Ok(())
    }
}

#[cfg(test)]
impl Client {
    pub(crate) fn connection_manager_for_test(&self) -> GrpcConnectionManager {
        self.connection_manager.clone()
    }
}

fn spawn_discovery_cleanup(
    mut updates: futures_util::stream::BoxStream<'static, Arc<DiscoveryState>>,
    pool: std::sync::Weak<ConnectionPool<Simple>>,
) -> tokio::task::JoinHandle<()> {
    use futures_util::StreamExt;

    tokio::spawn(async move {
        let Some(shutdown) = pool.upgrade().map(|pool| pool.shutdown_notifier()) else {
            return;
        };
        loop {
            tokio::select! {
                update = updates.next() => {
                    let Some(state) = update else {
                        break;
                    };
                    let Some(pool) = pool.upgrade() else {
                        break;
                    };
                    if let Err(error) = pool.remove_stale(&state.original_node_uris()) {
                        tracing::warn!(%error, "failed to remove stale connection pool entries");
                    }
                }
                () = shutdown.notified() => break,
            }
        }
    })
}

const DEFAULT_OPERATION_TIMEOUT: Option<Duration> = None;

#[derive(Copy, Clone, Debug)]
pub(crate) struct TimeoutSettings {
    pub operation_timeout: Option<Duration>,
}

impl TimeoutSettings {
    pub(crate) fn operation_params(&self) -> RawOperationParams {
        match self.operation_timeout {
            Some(timeout) => RawOperationParams::new_with_timeouts(timeout, timeout),
            None => RawOperationParams::sync_unlimited(),
        }
    }

    pub(crate) fn execute_script_operation_params(&self) -> RawOperationParams {
        match self.operation_timeout {
            Some(timeout) => RawOperationParams::for_execute_script(timeout, timeout),
            None => RawOperationParams::for_execute_script_unlimited(),
        }
    }
}

impl Default for TimeoutSettings {
    fn default() -> Self {
        TimeoutSettings {
            operation_timeout: DEFAULT_OPERATION_TIMEOUT,
        }
    }
}

#[cfg(test)]
mod discovery_cleanup_tests {
    use super::*;
    use crate::GrpcOptions;
    use crate::client_metrics::test_recorder::TestRecorder;
    use crate::connection_pool::{ConnectionPool, Simple};
    use crate::discovery::{DiscoveryState, NodeInfo};
    use futures_util::StreamExt;
    use http::Uri;
    use std::sync::Arc;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    fn uri(value: &str) -> Uri {
        value.parse().expect("valid test URI")
    }

    fn state(nodes: &[Uri]) -> Arc<DiscoveryState> {
        Arc::new(DiscoveryState::new(
            std::time::Instant::now(),
            nodes
                .iter()
                .cloned()
                .map(|uri| NodeInfo::new(uri, String::new()))
                .collect(),
        ))
    }

    fn active(recorder: &TestRecorder) -> f64 {
        recorder.gauge_value_with_label("ydb_grpc_connections", "state", "active")
    }

    async fn wait_active(recorder: &TestRecorder, expected: f64) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while active(recorder) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("discovery cleanup must update active gauge before the deadline");
    }

    #[tokio::test]
    async fn discovery_cleanup_removes_missing_pool_entries() -> YdbResult<()> {
        let recorder = Arc::new(TestRecorder::new());
        let pool = Arc::new(ConnectionPool::<Simple>::new(
            GrpcOptions::default(),
            recorder.clone(),
        ));
        let first = uri("grpc://first:2135");
        let second = uri("grpc://second:2135");
        pool.connection_with_endpoint(&first).await?;
        pool.connection_with_endpoint(&second).await?;
        assert_eq!(active(&recorder), 2.0);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = spawn_discovery_cleanup(
            UnboundedReceiverStream::new(rx).boxed(),
            Arc::downgrade(&pool),
        );

        tx.send(state(&[first]))
            .expect("cleanup task must be running");
        wait_active(&recorder, 1.0).await;
        drop(tx);
        task.await.expect("cleanup task must finish");
        drop(pool);
        assert_eq!(active(&recorder), 0.0);
        Ok(())
    }

    #[test]
    fn original_node_uris_keep_pessimized_nodes() {
        let first = uri("grpc://first:2135");
        let second = uri("grpc://second:2135");
        let mut state = DiscoveryState::new(
            std::time::Instant::now(),
            vec![
                NodeInfo::new(first.clone(), String::new()),
                NodeInfo::new(second.clone(), String::new()),
            ],
        );
        state.pessimize(&second);

        let discovered = state.original_node_uris();
        assert!(discovered.contains(&first));
        assert!(discovered.contains(&second));
    }

    #[tokio::test]
    async fn empty_discovery_stream_does_not_remove_pool_entries() -> YdbResult<()> {
        let recorder = Arc::new(TestRecorder::new());
        let pool = Arc::new(ConnectionPool::<Simple>::new(
            GrpcOptions::default(),
            recorder.clone(),
        ));
        pool.connection_with_endpoint(&uri("grpc://static:2135"))
            .await?;
        let task =
            spawn_discovery_cleanup(futures_util::stream::empty().boxed(), Arc::downgrade(&pool));

        task.await.expect("empty discovery stream must finish");
        assert_eq!(active(&recorder), 1.0);
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_task_does_not_keep_pool_alive() {
        let recorder = Arc::new(TestRecorder::new());
        let pool = Arc::new(ConnectionPool::<Simple>::new(
            GrpcOptions::default(),
            recorder,
        ));
        let (_tx, rx) = tokio::sync::mpsc::unbounded_channel::<Arc<DiscoveryState>>();
        let task = spawn_discovery_cleanup(
            UnboundedReceiverStream::new(rx).boxed(),
            Arc::downgrade(&pool),
        );

        drop(pool);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("cleanup task must stop after pool drop")
            .expect("cleanup task must not panic");
    }
}
