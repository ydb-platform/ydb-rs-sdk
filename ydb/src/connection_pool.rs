use crate::client_metrics::{GrpcConnectionState, GrpcEndpointMetrics, MetricsRecorder};
use crate::grpc_wrapper::runtime_interceptors::EndpointContext;
use crate::{GrpcOptions, YdbError, YdbResult};
use derivative::Derivative;
use futures_util::FutureExt;
use futures_util::stream::FuturesUnordered;
use http::Uri;
use http::uri::{Authority, Scheme};
use itertools::Either;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;
use tokio::sync::OnceCell;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tracing::instrument;
use tracing::trace;

#[derive(Debug, Default, PartialEq, Eq)]
enum EntryMetricState {
    #[default]
    Pending,
    Active,
    Removed,
}

#[derive(Derivative)]
#[derivative(Debug)]
struct ConnectionEntry<ConnectionT: Connection> {
    connection: OnceCell<ConnectionT>,
    #[derivative(Debug = "ignore")]
    endpoint_context: Arc<EndpointContext>,
    metric_state: std::sync::Mutex<EntryMetricState>,
}

impl<ConnectionT: Connection> ConnectionEntry<ConnectionT> {
    fn new(uri: &Uri, recorder: &Arc<dyn MetricsRecorder>) -> Self {
        let endpoint = Arc::from(endpoint_label(uri));
        let metrics = recorder.grpc_endpoint(&endpoint);
        Self {
            connection: OnceCell::new(),
            endpoint_context: Arc::new(EndpointContext { endpoint, metrics }),
            metric_state: std::sync::Mutex::new(EntryMetricState::default()),
        }
    }

    fn activate(&self) {
        let mut state = self
            .metric_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *state == EntryMetricState::Pending {
            self.endpoint_context
                .metrics
                .grpc_connections_add(GrpcConnectionState::Active, 1.0);
            *state = EntryMetricState::Active;
        }
    }

    fn mark_removed(&self, recorder: &Arc<dyn MetricsRecorder>) {
        let active = {
            let mut state = self
                .metric_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let active = match *state {
                EntryMetricState::Removed => return,
                EntryMetricState::Pending => false,
                EntryMetricState::Active => true,
            };
            *state = EntryMetricState::Removed;
            active
        };
        if active {
            self.endpoint_context
                .metrics
                .grpc_connections_add(GrpcConnectionState::Active, -1.0);
        }
        recorder.grpc_remove_endpoint(&self.endpoint_context.endpoint);
    }
}

pub(crate) struct ConnectionWithMetrics {
    pub(crate) channel: Channel,
    pub(crate) endpoint_context: Arc<EndpointContext>,
}

#[derive(Derivative)]
#[derivative(Debug)]
pub(crate) struct ConnectionPool<ConnectionT: Connection> {
    connections: std::sync::Mutex<HashMap<Uri, Arc<ConnectionEntry<ConnectionT>>>>,
    opts: GrpcOptions,
    #[derivative(Debug = "ignore")]
    metrics: Arc<dyn MetricsRecorder>,
    shutdown: Arc<tokio::sync::Notify>,
}

impl<ConnectionT: Connection> Default for ConnectionPool<ConnectionT> {
    fn default() -> Self {
        Self {
            connections: std::sync::Mutex::new(HashMap::new()),
            opts: GrpcOptions::default(),
            metrics: Arc::new(crate::client_metrics::DefaultMetricsRecorder::new()),
            shutdown: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

impl<ConnectionT: Connection> ConnectionPool<ConnectionT> {
    pub(crate) fn new(opts: GrpcOptions, metrics: Arc<dyn MetricsRecorder>) -> Self {
        Self {
            connections: HashMap::new().into(),
            opts,
            metrics,
            shutdown: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn shutdown_notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.shutdown)
    }

    /// Remove pool entries and SDK metric handles for endpoints absent from
    /// the latest successful discovery state.
    pub(crate) fn remove_stale(&self, discovered: &HashSet<Uri>) -> YdbResult<()> {
        let mut connections = self.connections.lock()?;
        let previous = std::mem::take(&mut *connections);
        let (retained, stale): (Vec<_>, Vec<_>) = previous
            .into_iter()
            .partition(|(uri, _)| discovered.contains(uri));
        *connections = retained.into_iter().collect();
        for (_, entry) in stale {
            // Keep the pool lock until the old endpoint caches are gone. A
            // same-address replacement must never have its partitions
            // removed by the preceding generation's cleanup.
            entry.mark_removed(&self.metrics);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn connection(&self, uri: &Uri) -> YdbResult<Channel> {
        Ok(self.connection_with_metrics(uri).await?.channel)
    }

    #[instrument(name = "ydb.ConnectionPool.GetConnection", skip_all, fields(network.peer.address = uri.host(), network.peer.port = uri.port_u16()), err)]
    pub(crate) async fn connection_with_metrics(
        &self,
        uri: &Uri,
    ) -> YdbResult<ConnectionWithMetrics> {
        let entry = self
            .connections
            .lock()?
            .entry(uri.to_owned())
            .or_insert_with(|| Arc::new(ConnectionEntry::new(uri, &self.metrics)))
            .clone();
        let endpoint_context = Arc::clone(&entry.endpoint_context);

        // Metrics only cover the task that actually initializes the pool entry.
        // Tasks waiting on the same OnceCell and reuse of an initialized entry
        // emit nothing. With lazy channels the gauge tracks pool entries, not
        // live sockets; `idle` cannot be observed and is not emitted.
        if let Some(conn) = entry.connection.get() {
            return Ok(ConnectionWithMetrics {
                channel: conn.channel().await?,
                endpoint_context,
            });
        }

        let conn = entry
            .connection
            .get_or_try_init(|| async {
                let start = Instant::now();
                let connecting = ConnectingMetricGuard::new(Arc::clone(&endpoint_context.metrics));

                match ConnectionT::init(uri.to_owned(), &self.opts).await {
                    Ok(conn) => {
                        endpoint_context
                            .metrics
                            .grpc_connection_establish(true, start.elapsed());
                        drop(connecting);
                        entry.activate();
                        Ok(conn)
                    }
                    Err(err) => {
                        endpoint_context
                            .metrics
                            .grpc_connection_establish(false, start.elapsed());
                        Err(err)
                    }
                }
            })
            .await?;

        Ok(ConnectionWithMetrics {
            channel: conn.channel().await?,
            endpoint_context,
        })
    }
}

impl<ConnectionT: Connection> Drop for ConnectionPool<ConnectionT> {
    fn drop(&mut self) {
        let connections = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for entry in connections.values() {
            entry.mark_removed(&self.metrics);
        }
        drop(connections);
        self.shutdown.notify_one();
    }
}

struct ConnectingMetricGuard {
    metrics: Arc<dyn GrpcEndpointMetrics>,
}

impl ConnectingMetricGuard {
    fn new(metrics: Arc<dyn GrpcEndpointMetrics>) -> Self {
        metrics.grpc_connections_add(GrpcConnectionState::Connecting, 1.0);
        Self { metrics }
    }
}

impl Drop for ConnectingMetricGuard {
    fn drop(&mut self) {
        self.metrics
            .grpc_connections_add(GrpcConnectionState::Connecting, -1.0);
    }
}

/// Endpoint label: the authority when present, the whole URI otherwise.
pub(crate) fn endpoint_label(uri: &Uri) -> String {
    uri.authority()
        .map(|authority| authority.as_str().to_string())
        .unwrap_or_else(|| uri.to_string())
}

pub(crate) trait Connection: Sized {
    async fn init(uri: Uri, opts: &GrpcOptions) -> YdbResult<Self>;
    async fn channel(&self) -> YdbResult<Channel>;
}

/// Connection state that is just a lazy channel.
#[derive(Debug)]
pub(crate) struct Simple {
    channel: Channel,
}

impl Connection for Simple {
    async fn init(uri: Uri, opts: &GrpcOptions) -> YdbResult<Self> {
        let uri = normalize_uri_scheme(uri)?;
        let channel = endpoint(uri, None, opts)?.connect_lazy();

        Ok(Self { channel })
    }

    async fn channel(&self) -> YdbResult<Channel> {
        Ok(self.channel.clone())
    }
}

/// Connection state that tries to
/// connect to all addresses for a given
/// URI and then does round-robin on
/// successful connections.
#[derive(Debug)]
pub(crate) struct RacyRoundRobin {
    uri: Uri,
    opts: GrpcOptions,

    state: tokio::sync::Mutex<RacyRoundRobinState>,
}

#[derive(Derivative)]
#[derivative(Debug)]
struct RacyRoundRobinState {
    addrs: HashSet<IpAddr>,

    #[derivative(Debug = "ignore")]
    connections: VecDeque<ConnectionTask>,
    first_connection: ReadyConnection,
    #[derivative(Debug = "ignore")]
    tried_connections: VecDeque<ConnectionTask>,
}

type ConnectionTask = Either<PendingConnection, ReadyConnection>;
type ReadyConnection = (Channel, IpAddr);

struct PendingConnection {
    task: JoinHandle<YdbResult<Channel>>,
    addr: IpAddr,
}

impl Future for PendingConnection {
    type Output = (YdbResult<Channel>, IpAddr);

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let result = futures_util::ready!(self.task.poll_unpin(cx))
            .map_err(YdbError::from)
            .unwrap_or_else(Err);

        Poll::Ready((result, self.addr))
    }
}

impl Connection for RacyRoundRobin {
    async fn init(uri: Uri, opts: &GrpcOptions) -> YdbResult<Self> {
        let uri = normalize_uri_scheme(uri)?;
        let addrs = Self::resolve(&uri).await?;

        let (connections, first_connection) =
            Self::init_connections(uri.clone(), opts, &addrs).await?;

        Ok(Self {
            uri,
            opts: opts.clone(),
            state: RacyRoundRobinState {
                addrs,
                connections,
                first_connection,
                tried_connections: VecDeque::new(),
            }
            .into(),
        })
    }

    async fn channel(&self) -> YdbResult<Channel> {
        let addrs = Self::resolve(&self.uri).await?;

        let mut state = self.state.lock().await;

        if state.addrs != addrs {
            let (connections, first_connection) =
                Self::init_connections(self.uri.clone(), &self.opts, &addrs).await?;
            let channel = first_connection.0.clone();

            *state = RacyRoundRobinState {
                addrs,
                connections,
                first_connection,
                tried_connections: VecDeque::new(),
            };

            Ok(channel)
        } else {
            Ok(self.connect_next(&mut state).await)
        }
    }
}

impl RacyRoundRobin {
    async fn resolve(uri: &Uri) -> YdbResult<HashSet<IpAddr>> {
        let host = uri
            .host()
            .ok_or_else(|| YdbError::EndpointHasNoHost(uri.clone()))?;

        let addrs = tokio::net::lookup_host(&(host, 0))
            .await?
            .map(|addr| addr.ip())
            .collect::<HashSet<_>>();

        Ok(addrs)
    }

    async fn init_connections(
        uri: Uri,
        opts: &GrpcOptions,
        addrs: &HashSet<IpAddr>,
    ) -> YdbResult<(VecDeque<ConnectionTask>, ReadyConnection)> {
        let mut first_err = None;

        let mut connections = addrs
            .iter()
            .map(|&addr| Self::try_connect(uri.clone(), opts.clone(), addr))
            .collect::<FuturesUnordered<_>>();

        let mut reconnections = VecDeque::new();

        loop {
            let Some((first_result, addr)) = connections.next().await else {
                return Err(first_err.unwrap_or_else(|| {
                    YdbError::from_str(format!("domain '{}' has no IP addresses", uri))
                }));
            };

            match first_result {
                // Remember failed connections, ignore errors, but save the first one
                Err(err) => {
                    trace!("connection to {addr} has failed");
                    reconnections.push_back(Self::try_connect(uri.clone(), opts.clone(), addr));
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Ok(channel) => {
                    trace!("connection to {addr} has succeeded");
                    return Ok((
                        connections
                            .into_iter()
                            .chain(reconnections)
                            .map(Either::Left)
                            .collect(),
                        (channel, addr),
                    ));
                }
            }
        }
    }

    fn try_connect(uri: Uri, opts: GrpcOptions, addr: IpAddr) -> PendingConnection {
        let task = tokio::spawn(async move {
            // Connect to URI with replaced origin
            // to specify address
            let mut uri_parts = uri.clone().into_parts();
            uri_parts.authority = Some(ip_addr_to_authority(addr, uri.port_u16())?);
            let resolved_uri = Uri::from_parts(uri_parts)?;

            endpoint(resolved_uri, Some(&uri), &opts)?
                .origin(uri)
                .connect()
                .await
                .map_err(YdbError::from)
        });

        PendingConnection { task, addr }
    }

    async fn connect_next(&self, state: &mut RacyRoundRobinState) -> Channel {
        while let Some(connection) = state.connections.pop_front() {
            let result = match connection {
                // Connection has been finished
                Either::Left(pending) if pending.task.is_finished() => pending.await,
                // Connecting is still pending
                Either::Left(_) => {
                    state.tried_connections.push_back(connection);
                    continue;
                }
                // Connection is ready
                Either::Right((channel, addr)) => (Ok(channel), addr),
            };

            match result {
                // Connection is ready
                (Ok(channel), addr) => {
                    trace!("choosing connection to {addr}");
                    state
                        .tried_connections
                        .push_back(Either::Right((channel.clone(), addr)));
                    return channel;
                }
                // Connection has failed
                (Err(err), addr) => {
                    trace!("failed to connect to {addr}: {err}, trying next");
                    state
                        .tried_connections
                        .push_back(Either::Left(Self::try_connect(
                            self.uri.clone(),
                            self.opts.clone(),
                            addr,
                        )));
                }
            }
        }

        state.connections = std::mem::take(&mut state.tried_connections);
        trace!(
            "choosing to connect to {}, round-robin cycle finished",
            state.first_connection.1
        );

        state.first_connection.0.clone()
    }
}

fn ip_addr_to_authority(addr: IpAddr, port: Option<u16>) -> YdbResult<Authority> {
    let authority = match (addr, port) {
        (IpAddr::V4(v4), None) => format!("{v4}"),
        (IpAddr::V4(v4), Some(port)) => format!("{v4}:{port}"),
        (IpAddr::V6(v6), None) => format!("[{v6}]"),
        (IpAddr::V6(v6), Some(port)) => format!("[{v6}]:{port}"),
    };

    Ok(authority.parse()?)
}

pub fn endpoint(uri: Uri, original_uri: Option<&Uri>, opts: &GrpcOptions) -> YdbResult<Endpoint> {
    let need_tls = uri.scheme() == Some(&Scheme::HTTPS);
    trace!("scheme is {:?}", uri.scheme());

    let mut endpoint = Endpoint::from(uri.clone());

    if let Some(interval) = opts.keepalive_interval {
        endpoint = endpoint.http2_keep_alive_interval(interval);
    }

    if need_tls {
        let domain = original_uri
            .unwrap_or(&uri)
            .host()
            .ok_or_else(|| YdbError::EndpointHasNoHost(uri.clone()))?;

        endpoint = configure_tls_endpoint(endpoint, domain, opts.tls_config.as_deref().cloned())?;
    }

    Ok(endpoint)
}

pub(crate) fn normalize_uri_scheme(uri: Uri) -> YdbResult<Uri> {
    let mut parts = uri.into_parts();
    let scheme = parts.scheme.as_ref().unwrap_or(&Scheme::HTTP);

    match scheme.as_str() {
        "grpc" => parts.scheme = Some(Scheme::HTTP),
        "grpcs" => parts.scheme = Some(Scheme::HTTPS),
        _ => {}
    }

    Ok(Uri::from_parts(parts)?)
}

pub fn configure_tls_endpoint(
    endpoint: Endpoint,
    domain: &str,
    tls_config: Option<ClientTlsConfig>,
) -> YdbResult<Endpoint> {
    // The server name must be applied to an explicitly provided config too.
    // `RacyRoundRobin` replaces the URI authority with a resolved IP while
    // keeping the original host in `domain`, so a config without a server
    // name makes rustls verify the certificate against that IP and fail.
    // Each node serves its own certificate, so a single name cannot be shared
    // and the name has to come from the per-endpoint `domain`.
    let tls_config = match tls_config {
        Some(config) => config.domain_name(domain.to_owned()),
        None => ClientTlsConfig::new()
            .domain_name(domain.to_owned())
            .with_native_roots(),
    };

    Ok(endpoint.tls_config(tls_config)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pool_entry_owns_one_endpoint_arc_across_connections() -> YdbResult<()> {
        let pool = ConnectionPool::<Simple>::default();
        let uri: Uri = "grpc://host:2135".parse().unwrap();

        let first = pool.connection_with_metrics(&uri).await?;
        let second = pool.connection_with_metrics(&uri).await?;

        assert!(Arc::ptr_eq(
            &first.endpoint_context,
            &second.endpoint_context
        ));
        assert!(Arc::ptr_eq(
            &first.endpoint_context.endpoint,
            &second.endpoint_context.endpoint
        ));
        assert_eq!(first.endpoint_context.endpoint.as_ref(), "host:2135");
        Ok(())
    }

    #[tokio::test]
    async fn removing_initialized_entry_balances_active_gauge_exactly_once() -> YdbResult<()> {
        let recorder = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let pool = ConnectionPool::<Simple>::new(GrpcOptions::default(), recorder.clone());
        let uri: Uri = "grpc://removed-host:2135".parse().unwrap();
        let _connection = pool.connection_with_metrics(&uri).await?;
        assert_eq!(recorder.active_grpc_connections(), 1.0);

        pool.remove_stale(&HashSet::new())?;
        assert_eq!(recorder.active_grpc_connections(), 0.0);
        pool.remove_stale(&HashSet::new())?;
        drop(pool);
        assert_eq!(
            recorder.active_grpc_connections(),
            0.0,
            "repeated remove and pool drop must not decrement active twice"
        );
        assert_eq!(
            recorder.removed_endpoints(),
            vec![Arc::<str>::from("removed-host:2135")],
            "only the first removal must purge the endpoint"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_cleanup_finishes_before_same_endpoint_can_be_recreated() -> YdbResult<()> {
        const PURGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

        let recorder = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let pool = Arc::new(ConnectionPool::<Simple>::new(
            GrpcOptions::default(),
            recorder.clone(),
        ));
        let uri: Uri = "grpc://rediscovered-host:2135".parse().unwrap();
        let _connection = pool.connection_with_metrics(&uri).await?;
        let gate = recorder.pause_next_remove();

        let removal = {
            let pool = Arc::clone(&pool);
            tokio::task::spawn_blocking(move || pool.remove_stale(&HashSet::new()))
        };
        let purge_reached = gate.wait_until_remove_paused(PURGE_TIMEOUT);
        let purge_holds_pool_lock = purge_reached && pool.connections.try_lock().is_err();
        gate.resume_remove();

        let replacement = {
            let pool = Arc::clone(&pool);
            let uri = uri.clone();
            tokio::spawn(async move { pool.connection_with_metrics(&uri).await })
        };

        removal.await.expect("removal thread must finish")?;
        replacement
            .await
            .expect("replacement connection task must finish")?;
        assert!(purge_reached, "stale cleanup must reach the endpoint purge");
        assert!(purge_holds_pool_lock, "purge must run under the pool lock");
        assert_eq!(
            recorder.active_grpc_connections(),
            1.0,
            "cleanup and recreation must leave exactly one active entry"
        );
        assert_eq!(
            recorder.removed_endpoints(),
            vec![Arc::<str>::from("rediscovered-host:2135")]
        );
        Ok(())
    }

    struct BlockingConnection(Simple);

    impl Connection for BlockingConnection {
        async fn init(uri: Uri, opts: &GrpcOptions) -> YdbResult<Self> {
            init_barriers().0.wait().await;
            init_barriers().1.wait().await;
            Simple::init(uri, opts).await.map(Self)
        }

        async fn channel(&self) -> YdbResult<Channel> {
            self.0.channel().await
        }
    }

    fn init_barriers() -> (&'static tokio::sync::Barrier, &'static tokio::sync::Barrier) {
        static STARTED: std::sync::OnceLock<tokio::sync::Barrier> = std::sync::OnceLock::new();
        static RELEASE: std::sync::OnceLock<tokio::sync::Barrier> = std::sync::OnceLock::new();
        (
            STARTED.get_or_init(|| tokio::sync::Barrier::new(2)),
            RELEASE.get_or_init(|| tokio::sync::Barrier::new(2)),
        )
    }

    #[tokio::test]
    async fn remove_during_initialization_does_not_leak_active_gauge() -> YdbResult<()> {
        let recorder = Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let pool = Arc::new(ConnectionPool::<BlockingConnection>::new(
            GrpcOptions::default(),
            recorder.clone(),
        ));
        let uri: Uri = "grpc://racing-host:2135".parse().unwrap();
        let task = {
            let pool = Arc::clone(&pool);
            let uri = uri.clone();
            tokio::spawn(async move { pool.connection_with_metrics(&uri).await })
        };

        init_barriers().0.wait().await;
        pool.remove_stale(&HashSet::new())?;
        init_barriers().1.wait().await;
        let _connection = task.await.expect("connection task must finish")?;
        assert_eq!(
            recorder.active_grpc_connections(),
            0.0,
            "initialization completing after removal must not add active"
        );

        drop(pool);
        assert_eq!(recorder.active_grpc_connections(), 0.0);
        Ok(())
    }

    #[test]
    fn test_ip_addr_to_authority_ipv4() -> YdbResult<()> {
        let addr: IpAddr = "192.0.2.1".parse().unwrap();

        assert_eq!(ip_addr_to_authority(addr, Some(2135))?, "192.0.2.1:2135");
        assert_eq!(ip_addr_to_authority(addr, None)?, "192.0.2.1");

        Ok(())
    }

    #[test]
    fn test_ip_addr_to_authority_ipv6() -> YdbResult<()> {
        let addr: IpAddr = "2001:db8::1".parse().unwrap();

        assert_eq!(
            ip_addr_to_authority(addr, Some(2135))?,
            "[2001:db8::1]:2135"
        );
        assert_eq!(ip_addr_to_authority(addr, None)?, "[2001:db8::1]");

        Ok(())
    }
}
