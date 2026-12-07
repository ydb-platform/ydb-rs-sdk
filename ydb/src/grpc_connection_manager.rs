use std::sync::Arc;

use crate::client_metrics::MetricsRecorder;
use crate::connection_pool::{Connection, ConnectionPool, RacyRoundRobin, Simple};
use crate::grpc_wrapper::grpc_limits::WithGrpcMaxMessageSize;
use crate::grpc_wrapper::grpc_stream_wrapper::GrpcStreamMetrics;
use crate::grpc_wrapper::raw_services::{GrpcServiceForDiscovery, Service};
use crate::grpc_wrapper::runtime_interceptors::{InterceptedChannel, MultiInterceptor};
use crate::load_balancer::{LoadBalancer, SharedLoadBalancer};
use crate::{GrpcOptions, YdbResult};
use derivative::Derivative;
use http::Uri;
use tracing::instrument;

pub(crate) type GrpcConnectionManager = GrpcConnectionManagerGeneric<SharedLoadBalancer, Simple>;
pub(crate) type DiscoveryConnectionManager =
    GrpcConnectionManagerGeneric<NoBalancer, RacyRoundRobin>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct NoBalancer;

#[derive(Derivative)]
#[derivative(Clone(bound = "BalancerT: Clone"), Debug)]
pub(crate) struct GrpcConnectionManagerGeneric<BalancerT, ConnectionT: Connection> {
    balancer: BalancerT,
    connections_pool: Arc<ConnectionPool<ConnectionT>>,
    #[derivative(Debug = "ignore")]
    interceptor: MultiInterceptor,
    database: String,
    opts: GrpcOptions,
}

impl<BalancerT, ConnectionT: Connection> GrpcConnectionManagerGeneric<BalancerT, ConnectionT> {
    pub(crate) fn new(
        balancer: BalancerT,
        database: String,
        interceptor: MultiInterceptor,
        opts: GrpcOptions,
        metrics: Arc<dyn MetricsRecorder>,
    ) -> Self {
        let cp = ConnectionPool::new(opts.clone(), metrics);

        Self {
            balancer,
            connections_pool: cp.into(),
            interceptor,
            database,
            opts,
        }
    }

    pub(crate) fn weak_pool(&self) -> std::sync::Weak<ConnectionPool<ConnectionT>> {
        Arc::downgrade(&self.connections_pool)
    }

    #[instrument(name = "ydb.ConnectionManager.GetAuthService", skip_all, fields(db.system.name = "ydb", ydb.service.name = ?T::get_grpc_discovery_service()))]
    pub(crate) async fn get_auth_service<
        T: GrpcServiceForDiscovery + WithGrpcMaxMessageSize,
        F: FnOnce(InterceptedChannel) -> T,
    >(
        &self,
        new: F,
    ) -> YdbResult<T>
    where
        BalancerT: LoadBalancer,
    {
        let uri = self.balancer.endpoint(T::get_grpc_discovery_service())?;
        self.get_auth_service_to_node(new, &uri).await
    }

    #[instrument(name = "ydb.ConnectionManager.GetAuthServiceToNode", skip_all)]
    pub(crate) async fn get_auth_service_to_node<
        T: GrpcServiceForDiscovery + WithGrpcMaxMessageSize,
        F: FnOnce(InterceptedChannel) -> T,
    >(
        &self,
        new: F,
        uri: &Uri,
    ) -> YdbResult<T> {
        let (channel, endpoint, metrics) =
            Box::pin(self.connections_pool.connection_with_metrics(uri)).await?;

        let intercepted_channel = InterceptedChannel::new(
            channel,
            self.interceptor.clone(),
            Arc::clone(&endpoint),
            Arc::clone(&metrics),
        );
        let client = new(intercepted_channel)
            .with_grpc_max_message_size(self.opts.max_message_size)
            .with_stream_metrics(GrpcStreamMetrics::new(metrics, endpoint));
        Ok(client)
    }

    #[instrument(name = "ydb.ConnectionManager.GetEndpoint", skip_all, fields(ydb.service.name = ?service))]
    pub(crate) fn endpoint(&self, service: Service) -> YdbResult<Uri>
    where
        BalancerT: LoadBalancer,
    {
        self.balancer.endpoint(service)
    }

    pub(crate) fn database(&self) -> &String {
        &self.database
    }

    pub(crate) fn max_message_size(&self) -> usize {
        self.opts.max_message_size
    }
}
