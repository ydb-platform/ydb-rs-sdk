use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::client_metrics::{GrpcEndpointMetrics, StreamDirection};
use crate::grpc_wrapper::metrics_interceptor::parse_grpc_path;
use crate::grpc_wrapper::raw_errors::{RawError, RawResult};
use crate::grpc_wrapper::runtime_interceptors::EndpointContext;

/// Unbound stream-message metrics context for one pool entry. Stamped into raw
/// clients by the connection manager; bound to concrete `service`/`method`
/// labels at stream creation.
#[derive(Clone)]
pub(crate) struct GrpcStreamMetrics {
    endpoint_context: Arc<EndpointContext>,
}

impl GrpcStreamMetrics {
    pub(crate) fn new(endpoint_context: Arc<EndpointContext>) -> Self {
        Self { endpoint_context }
    }

    /// Bind the context to the same canonical gRPC path used by request metrics.
    pub(crate) fn bind(&self, path: &str) -> GrpcStreamMetricsBound {
        let (service, method) = parse_grpc_path(path);
        GrpcStreamMetricsBound {
            metrics: Arc::clone(&self.endpoint_context.metrics),
            service,
            method,
        }
    }
}

/// Stream-message metrics bound to one endpoint and one streaming RPC.
#[derive(Clone)]
pub(crate) struct GrpcStreamMetricsBound {
    metrics: Arc<dyn GrpcEndpointMetrics>,
    service: Arc<str>,
    method: Arc<str>,
}

impl GrpcStreamMetricsBound {
    pub(crate) fn message(&self, direction: StreamDirection) {
        self.metrics
            .grpc_stream_message(&self.service, &self.method, direction);
    }
}

/// Counts messages when tonic polls them from the gRPC request stream.
///
/// This boundary includes the init message and messages submitted through
/// cloned senders, without coupling the metric to any particular send helper.
pub(crate) struct MetricsRequestStream<T> {
    inner: UnboundedReceiverStream<T>,
    metrics: Option<GrpcStreamMetricsBound>,
}

impl<T> MetricsRequestStream<T> {
    pub(crate) fn new(
        receiver: mpsc::UnboundedReceiver<T>,
        metrics: Option<GrpcStreamMetricsBound>,
    ) -> Self {
        Self {
            inner: UnboundedReceiverStream::new(receiver),
            metrics,
        }
    }
}

impl<T> Stream for MetricsRequestStream<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let item = match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Ready(item) => item,
            Poll::Pending => return Poll::Pending,
        };
        if item.is_some()
            && let Some(metrics) = &this.metrics
        {
            metrics.message(StreamDirection::Sent);
        }
        Poll::Ready(item)
    }
}

pub(crate) struct AsyncGrpcStreamWrapper<RequestT, ResponseT> {
    from_client_grpc: mpsc::UnboundedSender<RequestT>,
    from_server_grpc: tonic::Streaming<ResponseT>,
    metrics: Option<GrpcStreamMetricsBound>,
}

impl<RequestT, ResponseT> AsyncGrpcStreamWrapper<RequestT, ResponseT> {
    pub(crate) fn new(
        request_stream: mpsc::UnboundedSender<RequestT>,
        response_stream: tonic::Streaming<ResponseT>,
    ) -> Self {
        Self {
            from_client_grpc: request_stream,
            from_server_grpc: response_stream,
            metrics: None,
        }
    }

    /// Like [`Self::new`], but counts messages received from the response stream.
    pub(crate) fn new_with_metrics(
        request_stream: mpsc::UnboundedSender<RequestT>,
        response_stream: tonic::Streaming<ResponseT>,
        metrics: GrpcStreamMetricsBound,
    ) -> Self {
        Self {
            from_client_grpc: request_stream,
            from_server_grpc: response_stream,
            metrics: Some(metrics),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn send<Message>(&self, message: Message) -> RawResult<()>
    where
        Message: Into<RequestT>,
    {
        self.send_nowait(message)
    }

    pub(crate) fn send_nowait<Message>(&self, message: Message) -> RawResult<()>
    where
        Message: Into<RequestT>,
    {
        Ok(self.from_client_grpc.send(message.into())?)
    }

    pub(crate) fn clone_sender(&self) -> mpsc::UnboundedSender<RequestT> {
        self.from_client_grpc.clone()
    }

    pub(crate) async fn receive<Message>(&mut self) -> RawResult<Message>
    where
        Message: TryFrom<ResponseT, Error = RawError>,
    {
        let message = self
            .from_server_grpc
            .message()
            .await
            .map_err(RawError::from)?;

        let Some(message) = message else {
            return Err(RawError::from(tonic::Status::unavailable(
                "Grpc stream was closed by sender",
            )));
        };

        if let Some(metrics) = &self.metrics {
            metrics.message(StreamDirection::Received);
        }
        message.try_into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_metrics::MetricsRecorder;
    use crate::client_metrics::test_recorder::TestRecorder;
    use ydb_grpc::ydb_proto::topic::stream_write_message;

    fn metrics_with_recorder() -> (GrpcStreamMetrics, Arc<TestRecorder>) {
        let recorder = Arc::new(TestRecorder::new());
        let endpoint: Arc<str> = Arc::from("host:2135");
        let endpoint_context = Arc::new(EndpointContext {
            metrics: recorder.grpc_endpoint(&endpoint),
            endpoint,
        });
        (GrpcStreamMetrics::new(endpoint_context), recorder)
    }

    #[tokio::test]
    async fn request_stream_counts_init_and_all_senders_exactly_once() {
        use futures_util::StreamExt;

        let (metrics, recorder) = metrics_with_recorder();
        let bound = metrics.bind(crate::grpc_wrapper::metrics_interceptor::TOPIC_STREAM_WRITE_PATH);
        let (tx, rx) = mpsc::unbounded_channel::<stream_write_message::FromClient>();
        tx.send(stream_write_message::FromClient::default())
            .expect("init send must succeed");
        let mut request_stream = MetricsRequestStream::new(rx, Some(bound.clone()));
        let wrapper: AsyncGrpcStreamWrapper<
            stream_write_message::FromClient,
            stream_write_message::FromServer,
        > = AsyncGrpcStreamWrapper::new_with_metrics(tx, empty_stream(), bound);

        wrapper
            .send_nowait(stream_write_message::FromClient::default())
            .expect("wrapper send must succeed");
        wrapper
            .clone_sender()
            .send(stream_write_message::FromClient::default())
            .expect("cloned sender send must succeed");
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.stream.messages"),
            0,
            "queueing a message must not count it before tonic polls the request stream"
        );

        for expected in 1..=3 {
            request_stream
                .next()
                .await
                .expect("three request messages must reach tonic");
            assert_eq!(
                recorder.counter_value("ydb.grpc.client.stream.messages"),
                expected,
                "init, wrapper, and cloned-sender messages must each count once"
            );
        }
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.stream.messages", "direction")
                .as_deref(),
            Some("sent")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.stream.messages", "service")
                .as_deref(),
            Some("Ydb.Topic.V1.TopicService")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.stream.messages", "method")
                .as_deref(),
            Some("StreamWrite")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.stream.messages", "endpoint")
                .as_deref(),
            Some("host:2135")
        );
    }

    /// Decoder yielding no messages: the receive path is covered by topic cycles.
    struct NullDecoder;

    impl tonic::codec::Decoder for NullDecoder {
        type Item = stream_write_message::FromServer;
        type Error = tonic::Status;

        fn decode(
            &mut self,
            _src: &mut tonic::codec::DecodeBuf<'_>,
        ) -> Result<Option<Self::Item>, Self::Error> {
            Ok(None)
        }
    }

    fn empty_stream() -> tonic::Streaming<stream_write_message::FromServer> {
        tonic::codec::Streaming::new_empty(NullDecoder, tonic::body::Body::default())
    }
}
