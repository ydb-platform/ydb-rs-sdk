use crate::grpc_wrapper::metrics_interceptor;
use itertools::enumerate;
use std::any::Any;
use std::fmt::{Debug, Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tonic::transport::Channel;

pub(crate) type InterceptorResult<T> = std::result::Result<T, InterceptorError>;
pub(crate) type InterceptorRequest = http::request::Request<tonic::body::Body>;

/// Endpoint context: the original address and bound metric handles of the channel an RPC travels through.
/// Tonic builds request URIs path-only (the authority lives in the channel), so
/// interceptors cannot recover the endpoint from `req.uri()`; the channel stamps it.
pub(crate) struct EndpointContext {
    pub(crate) endpoint: Arc<str>,
    pub(crate) metrics: Arc<dyn crate::client_metrics::GrpcEndpointMetrics>,
}

#[derive(Clone)]
pub(crate) struct InterceptedChannel {
    inner: Channel,
    interceptor: MultiInterceptor,
    endpoint_context: Arc<EndpointContext>,
    readiness_started: Option<Instant>,
}

impl InterceptedChannel {
    /// Stamps the pool-owned endpoint context into every request's extensions.
    pub fn new(
        channel: Channel,
        interceptor: MultiInterceptor,
        endpoint_context: Arc<EndpointContext>,
    ) -> Self {
        Self {
            inner: channel,
            interceptor,
            endpoint_context,
            readiness_started: None,
        }
    }

    fn track_poll_ready(
        &mut self,
        result: Poll<Result<(), InterceptorError>>,
    ) -> Poll<Result<(), InterceptorError>> {
        match result {
            Poll::Pending => {
                self.readiness_started.get_or_insert_with(Instant::now);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => {
                self.readiness_started = None;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                self.readiness_started.get_or_insert_with(Instant::now);
                if let Some(started) = self.readiness_started.take() {
                    // The generated client has not supplied the request path yet.
                    let (service, method) = metrics_interceptor::parse_grpc_path(
                        metrics_interceptor::UNKNOWN_GRPC_PATH,
                    );
                    self.endpoint_context.metrics.grpc_request(
                        &service,
                        &method,
                        metrics_interceptor::GrpcCode::Unavailable,
                        started.elapsed(),
                    );
                }
                Poll::Ready(Err(error))
            }
        }
    }
}

impl tower::Service<InterceptorRequest> for InterceptedChannel {
    type Response = ChannelResponse;
    type Error = InterceptorError;
    type Future = ChannelFuture;

    fn poll_ready(&mut self, cx: &mut Context) -> Poll<Result<(), Self::Error>> {
        let result = self
            .inner
            .poll_ready(cx)
            .map_err(InterceptorError::Transport);
        self.track_poll_ready(result)
    }

    fn call(&mut self, mut req: InterceptorRequest) -> Self::Future {
        req.extensions_mut()
            .insert(Arc::clone(&self.endpoint_context));
        let mut metadata: RequestMetadata = None;
        req = match self.interceptor.on_call(&mut metadata, req) {
            Ok(res) => res,
            Err(err) => return ChannelFuture::Error(Some(err)),
        };

        ChannelFuture::Future(ChannelFutureState {
            channel_future: self.inner.call(req),
            interceptor: self.interceptor.clone(),
            metadata,
        })
    }
}

impl Debug for InterceptedChannel {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "channel: {:?}, incerceptors count: {}",
            self.inner,
            self.interceptor.interceptors.len()
        )
    }
}

pub(crate) type ChannelResponse = <Channel as tower::Service<InterceptorRequest>>::Response;

pub(crate) enum ChannelFuture {
    Error(Option<InterceptorError>),
    Future(ChannelFutureState),
}

pub(crate) struct ChannelFutureState {
    channel_future: <Channel as tower::Service<InterceptorRequest>>::Future,
    interceptor: MultiInterceptor,
    metadata: RequestMetadata,
}

impl Future for ChannelFuture {
    type Output = std::result::Result<ChannelResponse, InterceptorError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let res: Poll<Self::Output> = match self.get_mut() {
            ChannelFuture::Error(None) => Poll::Ready(Err(InterceptorError::internal(
                "interceptor error is empty",
            ))),
            ChannelFuture::Error(err) => {
                let err_content = err.take().unwrap();
                *err = Some(InterceptorError::Internal(format!(
                    "interceptor err consumed already, prev err: '{err_content}'"
                )));
                Poll::Ready(Err(err_content))
            }
            ChannelFuture::Future(state) => {
                let poll_res = Future::poll(Pin::new(&mut state.channel_future), cx);

                match poll_res {
                    Poll::Ready(res) => {
                        let mut res = res.map_err(InterceptorError::Transport);
                        res = state
                            .interceptor
                            .on_feature_poll_ready(&mut state.metadata, res);
                        res.into()
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        };
        res
    }
}

pub(crate) trait GrpcInterceptor: Send + Sync {
    fn on_call(
        &self,
        _metadata: &mut RequestMetadata,
        req: InterceptorRequest,
    ) -> InterceptorResult<InterceptorRequest> {
        Ok(req)
    }

    fn on_feature_poll_ready(
        &self,
        _metadata: &mut RequestMetadata,
        res: Result<ChannelResponse, InterceptorError>,
    ) -> Result<ChannelResponse, InterceptorError> {
        res
    }
}

#[derive(Clone)]
pub(crate) struct MultiInterceptor {
    interceptors: Vec<Arc<dyn GrpcInterceptor>>,
}

impl MultiInterceptor {
    pub fn new() -> Self {
        Self {
            interceptors: Vec::new(),
        }
    }

    pub fn with_interceptor<T: GrpcInterceptor + 'static>(mut self, interceptor: T) -> Self {
        let boxed_interceptor: Box<dyn GrpcInterceptor> = Box::new(interceptor);
        let arc_interceptor = Arc::from(boxed_interceptor);
        self.interceptors.push(arc_interceptor);
        self
    }
}

impl GrpcInterceptor for MultiInterceptor {
    fn on_call(
        &self,
        metadata: &mut RequestMetadata,
        mut req: InterceptorRequest,
    ) -> InterceptorResult<InterceptorRequest> {
        let mut metadatas: Vec<RequestMetadata> = Vec::new();
        metadatas.resize_with(self.interceptors.len(), || None);
        for (index, interceptor) in enumerate(self.interceptors.iter()) {
            req = interceptor.on_call(&mut metadatas[index], req)?;
        }
        *metadata = Some(Box::new(metadatas));
        Ok(req)
    }

    fn on_feature_poll_ready(
        &self,
        metadata: &mut RequestMetadata,
        mut res: Result<ChannelResponse, InterceptorError>,
    ) -> Result<ChannelResponse, InterceptorError> {
        let metadata = metadata
            .as_mut()
            .unwrap()
            .downcast_mut::<Vec<RequestMetadata>>()
            .unwrap();

        for (index, interceptor) in enumerate(self.interceptors.iter()) {
            let item_meta = &mut metadata[index];
            res = interceptor.on_feature_poll_ready(item_meta, res)
        }
        res
    }
}

pub(crate) type RequestMetadata = Option<Box<dyn Any + Send>>;

pub(crate) enum InterceptorError {
    Custom(String),
    Internal(String),
    Transport(tonic::transport::Error),
}

impl InterceptorError {
    pub fn custom<S: Into<String>>(text: S) -> Self {
        InterceptorError::Custom(text.into())
    }

    pub fn internal<S: Into<String>>(text: S) -> Self {
        InterceptorError::Internal(text.into())
    }
}

impl Debug for InterceptorError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        use InterceptorError::*;

        match self {
            Custom(text) => write!(f, "interceptor custom error: '{text}'"),
            Internal(text) => write!(f, "interceptor internal error: '{text}'"),
            Transport(err) => write!(f, "interceptor transport error: {err:?}"),
        }
    }
}

impl Display for InterceptorError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        <Self as Debug>::fmt(self, f)
    }
}

impl std::error::Error for InterceptorError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_metrics::MetricsRecorder;
    use crate::client_metrics::test_recorder::TestRecorder;

    fn channel_with_recorder() -> (InterceptedChannel, Arc<TestRecorder>) {
        let recorder = Arc::new(TestRecorder::new());
        let endpoint: Arc<str> = Arc::from("host:2135");
        let endpoint_context = Arc::new(EndpointContext {
            metrics: recorder.grpc_endpoint(&endpoint),
            endpoint,
        });
        let channel = tonic::transport::Endpoint::from_static("http://host:2135").connect_lazy();
        (
            InterceptedChannel::new(channel, MultiInterceptor::new(), endpoint_context),
            recorder,
        )
    }

    #[tokio::test]
    async fn readiness_failure_records_unknown_rpc_exactly_once() {
        let (mut channel, recorder) = channel_with_recorder();
        assert!(channel.track_poll_ready(Poll::Pending).is_pending());

        let result = channel.track_poll_ready(Poll::Ready(Err(InterceptorError::internal(
            "test readiness failure",
        ))));
        assert!(matches!(result, Poll::Ready(Err(_))));

        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
        assert_eq!(
            recorder.counter_value_with_label(
                "ydb.grpc.client.requests",
                "grpc_code",
                "unavailable"
            ),
            1
        );
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
        for label in ["service", "method"] {
            assert_eq!(
                recorder
                    .label_of_last("ydb.grpc.client.requests", label)
                    .as_deref(),
                Some("unknown")
            );
        }
    }

    #[tokio::test]
    async fn successful_readiness_does_not_record_an_rpc() {
        let (mut channel, recorder) = channel_with_recorder();
        assert!(channel.track_poll_ready(Poll::Pending).is_pending());
        assert!(matches!(
            channel.track_poll_ready(Poll::Ready(Ok(()))),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 0);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            0
        );
    }
}
