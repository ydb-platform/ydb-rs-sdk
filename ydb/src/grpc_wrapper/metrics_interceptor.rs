//! gRPC transport metrics interceptor.
//!
//! Sits in [`MultiInterceptor`](crate::grpc_wrapper::runtime_interceptors::MultiInterceptor):
//! `on_call` parses the RPC path and stores an exactly-once completion guard in
//! the free-form `RequestMetadata` channel; `on_feature_poll_ready` moves that
//! guard into the response body, whose terminal trailers record the request
//! counter, full-stream duration, and transport error views.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, RwLock};
use std::task::{Context, Poll};
use std::time::Instant;

use crate::grpc_wrapper::runtime_interceptors::{
    ChannelResponse, EndpointContext, GrpcInterceptor, InterceptorError, InterceptorRequest,
    InterceptorResult, RequestMetadata,
};

pub(crate) const QUERY_EXECUTE_PATH: &str = "/Ydb.Query.V1.QueryService/ExecuteQuery";
pub(crate) const TOPIC_STREAM_READ_PATH: &str = "/Ydb.Topic.V1.TopicService/StreamRead";
pub(crate) const TOPIC_STREAM_WRITE_PATH: &str = "/Ydb.Topic.V1.TopicService/StreamWrite";
pub(crate) const COORDINATION_SESSION_PATH: &str =
    "/Ydb.Coordination.V1.CoordinationService/Session";

/// Exactly-once completion state for one in-flight RPC.
///
/// The guard travels from the channel future into the response body. Dropping
/// either one before a terminal gRPC status records client-side cancellation.
struct CallMeta {
    endpoint_context: Arc<EndpointContext>,
    service: Arc<str>,
    method: Arc<str>,
    start: Instant,
    completed: bool,
}

impl CallMeta {
    fn new(endpoint_context: Arc<EndpointContext>, service: Arc<str>, method: Arc<str>) -> Self {
        Self {
            endpoint_context,
            service,
            method,
            start: Instant::now(),
            completed: false,
        }
    }

    fn complete(&mut self, code: GrpcCode) {
        if self.completed {
            return;
        }
        self.completed = true;
        self.endpoint_context.metrics.grpc_request(
            &self.service,
            &self.method,
            code,
            self.start.elapsed(),
        );
    }
}

impl Drop for CallMeta {
    fn drop(&mut self) {
        self.complete(GrpcCode::Cancelled);
    }
}

/// Response body that completes the RPC on its terminal trailers or clean EOS.
struct MetricsBody {
    inner: tonic::body::Body,
    call: CallMeta,
    http_status: http::StatusCode,
}

impl http_body::Body for MetricsBody {
    type Data = <tonic::body::Body as http_body::Body>::Data;
    type Error = <tonic::body::Body as http_body::Body>::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
                    let code = terminal_grpc_status(trailers, this.http_status);
                    this.call.complete(code);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.call.complete(error.code().into());
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.call
                    .complete(grpc_status_from_http_status(this.http_status));
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Records gRPC transport metrics for every RPC flowing through the channel.
pub(crate) struct MetricsInterceptor;

impl MetricsInterceptor {
    pub(crate) fn new() -> Self {
        Self
    }
}

impl GrpcInterceptor for MetricsInterceptor {
    fn on_call(
        &self,
        metadata: &mut RequestMetadata,
        mut req: InterceptorRequest,
    ) -> InterceptorResult<InterceptorRequest> {
        // Tonic request URIs are path-only. The channel must stamp the pool-owned
        // endpoint context; constructing an untracked context here would defeat
        // discovery cleanup.
        let endpoint_context = req
            .extensions_mut()
            .remove::<Arc<EndpointContext>>()
            .ok_or_else(|| {
                InterceptorError::internal(format!(
                    "metrics interceptor requires the channel endpoint context for '{}'",
                    req.uri().path()
                ))
            })?;
        let (service, method) = parse_grpc_path(req.uri().path());
        *metadata = Some(Box::new(CallMeta::new(endpoint_context, service, method)));
        Ok(req)
    }

    fn on_feature_poll_ready(
        &self,
        metadata: &mut RequestMetadata,
        res: Result<ChannelResponse, InterceptorError>,
    ) -> Result<ChannelResponse, InterceptorError> {
        let Some(mut meta) = take_call_meta(metadata) else {
            return res;
        };

        match res {
            Ok(response) => {
                if let Some(code) = grpc_status_from_headers(response.headers()) {
                    // Trailers-only responses carry their terminal status in the
                    // response headers and do not need a body wrapper.
                    meta.complete(code);
                    Ok(response)
                } else {
                    let http_status = response.status();
                    let (parts, body) = response.into_parts();
                    let body = tonic::body::Body::new(MetricsBody {
                        inner: body,
                        call: meta,
                        http_status,
                    });
                    Ok(http::Response::from_parts(parts, body))
                }
            }
            Err(error) => {
                let code = match &error {
                    InterceptorError::Transport(_) => GrpcCode::Unavailable,
                    InterceptorError::Custom(_) | InterceptorError::Internal(_) => {
                        GrpcCode::Internal
                    }
                };
                meta.complete(code);
                Err(error)
            }
        }
    }
}

fn take_call_meta(metadata: &mut RequestMetadata) -> Option<CallMeta> {
    let boxed = metadata.as_mut()?;
    // The metadata slot is shared between interceptors; only our own value type is
    // present when this interceptor served the call.
    if !boxed.is::<CallMeta>() {
        return None;
    }
    let slot = metadata.take()?;
    slot.downcast::<CallMeta>().ok().map(|meta| *meta)
}

macro_rules! define_grpc_codes {
    ($( $variant:ident => ($tonic:path, $label:literal) ),+ $(,)?) => {
        /// gRPC status codes with Prometheus-friendly snake-case label names.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub(crate) enum GrpcCode {
            $($variant),+
        }

        impl GrpcCode {
            #[cfg(test)]
            pub(crate) const ALL: [Self; [$(stringify!($variant)),+].len()] = [$(Self::$variant),+];

            pub(crate) fn as_label(self) -> &'static str {
                match self {
                    $(Self::$variant => $label),+
                }
            }

        }

        impl From<tonic::Code> for GrpcCode {
            fn from(code: tonic::Code) -> Self {
                match code {
                    $($tonic => Self::$variant),+
                }
            }
        }
    };
}

// One list drives the enum, labels, test coverage, and exhaustive tonic mapping.
define_grpc_codes! {
    Ok => (tonic::Code::Ok, "ok"),
    Cancelled => (tonic::Code::Cancelled, "cancelled"),
    Unknown => (tonic::Code::Unknown, "unknown"),
    InvalidArgument => (tonic::Code::InvalidArgument, "invalid_argument"),
    DeadlineExceeded => (tonic::Code::DeadlineExceeded, "deadline_exceeded"),
    NotFound => (tonic::Code::NotFound, "not_found"),
    AlreadyExists => (tonic::Code::AlreadyExists, "already_exists"),
    PermissionDenied => (tonic::Code::PermissionDenied, "permission_denied"),
    ResourceExhausted => (tonic::Code::ResourceExhausted, "resource_exhausted"),
    FailedPrecondition => (tonic::Code::FailedPrecondition, "failed_precondition"),
    Aborted => (tonic::Code::Aborted, "aborted"),
    OutOfRange => (tonic::Code::OutOfRange, "out_of_range"),
    Unimplemented => (tonic::Code::Unimplemented, "unimplemented"),
    Internal => (tonic::Code::Internal, "internal"),
    Unavailable => (tonic::Code::Unavailable, "unavailable"),
    DataLoss => (tonic::Code::DataLoss, "data_loss"),
    Unauthenticated => (tonic::Code::Unauthenticated, "unauthenticated"),
}

/// Read a terminal gRPC status from response headers or trailers.
///
/// An absent `grpc-status` returns `None`, allowing the HTTP fallback. A present
/// malformed or unrecognized status returns `Some(GrpcCode::Unknown)`, so the
/// HTTP fallback does not replace it. `None` must not imply a successful RPC.
fn grpc_status_from_headers(headers: &http::HeaderMap) -> Option<GrpcCode> {
    headers
        .get("grpc-status")
        .map(|value| tonic::Code::from_bytes(value.as_bytes()).into())
}

/// Resolve terminal status using tonic's HTTP error-status mapping when no
/// `grpc-status` was supplied. Statuses outside that mapping, including HTTP
/// 200, are recorded as `unknown` by the SDK. A present malformed status remains
/// `unknown` and does not trigger the HTTP mapping.
fn terminal_grpc_status(headers: &http::HeaderMap, http_status: http::StatusCode) -> GrpcCode {
    grpc_status_from_headers(headers).unwrap_or_else(|| grpc_status_from_http_status(http_status))
}

/// Map HTTP error statuses exactly as tonic does when `grpc-status` is absent.
/// Statuses outside this error mapping, including HTTP 200, become `unknown`.
fn grpc_status_from_http_status(status: http::StatusCode) -> GrpcCode {
    match status {
        http::StatusCode::BAD_REQUEST => GrpcCode::Internal,
        http::StatusCode::UNAUTHORIZED => GrpcCode::Unauthenticated,
        http::StatusCode::FORBIDDEN => GrpcCode::PermissionDenied,
        http::StatusCode::NOT_FOUND => GrpcCode::Unimplemented,
        http::StatusCode::TOO_MANY_REQUESTS
        | http::StatusCode::BAD_GATEWAY
        | http::StatusCode::SERVICE_UNAVAILABLE
        | http::StatusCode::GATEWAY_TIMEOUT => GrpcCode::Unavailable,
        _ => GrpcCode::Unknown,
    }
}

/// Maximum canonical path pairs retained process-wide (documented as 256 in
/// `examples/metrics/README.md`).
const GRPC_PATH_CACHE_CAPACITY: usize = 256;

type CanonicalGrpcPath = (Arc<str>, Arc<str>);

/// Bounded process-wide cache of canonical path label values.
struct PathCache {
    entries: RwLock<HashMap<String, CanonicalGrpcPath>>,
}

impl PathCache {
    fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

const UNKNOWN_GRPC_LABEL: &str = "unknown";
/// Fallback path used before the generated client supplies the request path.
pub(crate) const UNKNOWN_GRPC_PATH: &str = "/unknown/unknown";

fn parse_uncached_grpc_path(path: &str) -> (Arc<str>, Arc<str>) {
    let mut segments = path.trim_start_matches('/').split('/').rev();
    let method = segments.next().unwrap_or(UNKNOWN_GRPC_LABEL);
    let service = segments.next().unwrap_or(UNKNOWN_GRPC_LABEL);
    (Arc::from(service), Arc::from(method))
}

fn parse_grpc_path_with_cache(cache: &PathCache, path: &str) -> (Arc<str>, Arc<str>) {
    if let Some(hit) = cache
        .entries
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(path)
        .cloned()
    {
        return hit;
    }

    let mut entries = cache
        .entries
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // A racing caller may have installed this path while this thread waited.
    if let Some(hit) = entries.get(path) {
        return hit.clone();
    }
    // Parse only on a confirmed miss, after both the read hit and write-lock double-check.
    let parsed = parse_uncached_grpc_path(path);
    if entries.len() >= GRPC_PATH_CACHE_CAPACITY {
        // At capacity, return uncached labels instead of evicting cached hot paths:
        // cache cardinality stays bounded and previously cached paths keep hits.
        return parsed;
    }
    entries.insert(path.to_string(), parsed.clone());
    parsed
}

/// Canonical `(service, method)` pair for a gRPC path, shared by request and
/// stream-message metrics while the path remains in the bounded cache.
pub(crate) fn parse_grpc_path(path: &str) -> (Arc<str>, Arc<str>) {
    static CACHE: OnceLock<PathCache> = OnceLock::new();
    parse_grpc_path_with_cache(CACHE.get_or_init(PathCache::new), path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_metrics::MetricsRecorder;
    use crate::client_metrics::test_recorder::TestRecorder;
    use crate::grpc_wrapper::runtime_interceptors::{InterceptedChannel, MultiInterceptor};
    use bytes::Bytes;
    use futures_util::stream;
    use http_body_util::{BodyExt, StreamBody};
    use tower::Service;

    type TestFrame = http_body::Frame<Bytes>;
    type TestFrameResult = Result<TestFrame, tonic::Status>;

    fn interceptor_with_recorder() -> (MultiInterceptor, Arc<TestRecorder>, Arc<EndpointContext>) {
        let recorder = Arc::new(TestRecorder::new());
        let endpoint: Arc<str> = Arc::from("host:2135");
        let endpoint_context = Arc::new(EndpointContext {
            metrics: recorder.grpc_endpoint(&endpoint),
            endpoint,
        });
        let interceptor = MultiInterceptor::new().with_interceptor(MetricsInterceptor::new());
        (interceptor, recorder, endpoint_context)
    }

    fn fake_request(
        path: &str,
        authority: &str,
        endpoint: &Arc<EndpointContext>,
    ) -> InterceptorRequest {
        let mut request = http::Request::builder()
            .uri(
                http::Uri::builder()
                    .scheme("http")
                    .authority(authority)
                    .path_and_query(path)
                    .build()
                    .expect("valid test uri"),
            )
            .body(tonic::body::Body::default())
            .expect("valid test request");
        request.extensions_mut().insert(Arc::clone(endpoint));
        request
    }

    fn fake_response(headers: &[(&str, &str)]) -> ChannelResponse {
        response_with_frames(headers, Vec::new())
    }

    fn response_with_frames(
        headers: &[(&str, &str)],
        frames: Vec<TestFrameResult>,
    ) -> ChannelResponse {
        response_with_status_and_frames(http::StatusCode::OK, headers, frames)
    }

    fn response_with_status_and_frames(
        status: http::StatusCode,
        headers: &[(&str, &str)],
        frames: Vec<TestFrameResult>,
    ) -> ChannelResponse {
        let mut builder = http::Response::builder().status(status);
        for (key, value) in headers {
            builder = builder.header(*key, *value);
        }
        let body = tonic::body::Body::new(StreamBody::new(stream::iter(frames)));
        builder.body(body).expect("valid test response")
    }

    fn trailers(code: i32) -> TestFrameResult {
        trailers_with_value(&code.to_string())
    }

    fn trailers_with_value(value: &str) -> TestFrameResult {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "grpc-status",
            http::HeaderValue::from_str(value).expect("valid gRPC status header"),
        );
        Ok(http_body::Frame::trailers(headers))
    }

    fn data() -> TestFrameResult {
        Ok(http_body::Frame::data(Bytes::from_static(b"response")))
    }

    async fn consume_body(response: ChannelResponse) {
        response
            .into_body()
            .collect()
            .await
            .expect("test response body must succeed");
    }

    async fn consume_query_rpc(
        status: http::StatusCode,
        frames: Vec<TestFrameResult>,
    ) -> Arc<TestRecorder> {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(
                "/ydb.api.v1.QueryService/ExecuteQuery",
                "host:2135",
                &endpoint,
            ),
        );
        let response = interceptor
            .on_feature_poll_ready(
                &mut metadata,
                Ok(response_with_status_and_frames(status, &[], frames)),
            )
            .expect("response must pass through");
        consume_body(response).await;
        recorder
    }

    #[test]
    fn on_call_moves_pool_endpoint_arc_out_of_request_extensions() {
        let recorder = Arc::new(TestRecorder::new());
        let endpoint_label: Arc<str> = Arc::from("pool-host:2135");
        let metrics = recorder.grpc_endpoint(&endpoint_label);
        let expected_metrics = Arc::clone(&metrics);
        let endpoint_context = Arc::new(EndpointContext {
            endpoint: endpoint_label,
            metrics,
        });
        let interceptor = MetricsInterceptor::new();
        let request = fake_request(
            "/ydb.api.v1.QueryService/ExecuteQuery",
            "fallback:2135",
            &endpoint_context,
        );
        let mut metadata: RequestMetadata = None;

        let request = interceptor
            .on_call(&mut metadata, request)
            .expect("on_call must pass the request through");

        assert!(request.extensions().get::<Arc<EndpointContext>>().is_none());
        let call = metadata
            .as_ref()
            .and_then(|meta| meta.downcast_ref::<CallMeta>())
            .expect("metrics interceptor must store CallMeta");
        assert!(Arc::ptr_eq(&endpoint_context, &call.endpoint_context));
        assert!(Arc::ptr_eq(
            &expected_metrics,
            &call.endpoint_context.metrics
        ));
    }

    #[test]
    fn on_call_without_channel_endpoint_context_is_an_internal_error() {
        let interceptor = MetricsInterceptor::new();
        let request = http::Request::builder()
            .uri("/ydb.api.v1.QueryService/ExecuteQuery")
            .body(tonic::body::Body::default())
            .expect("valid test request");
        let mut metadata: RequestMetadata = None;

        let error = interceptor
            .on_call(&mut metadata, request)
            .expect_err("a request without the channel context must be rejected");

        match error {
            InterceptorError::Internal(message) => assert_eq!(
                message,
                "metrics interceptor requires the channel endpoint context for \
                 '/ydb.api.v1.QueryService/ExecuteQuery'"
            ),
            other => panic!("unexpected interceptor error: {other}"),
        }
        assert!(metadata.is_none());
    }

    #[derive(Clone, Default)]
    struct CaptureEndpoint {
        seen: Arc<std::sync::Mutex<Vec<Arc<EndpointContext>>>>,
    }

    impl GrpcInterceptor for CaptureEndpoint {
        fn on_call(
            &self,
            _metadata: &mut RequestMetadata,
            mut req: InterceptorRequest,
        ) -> InterceptorResult<InterceptorRequest> {
            let endpoint = req
                .extensions_mut()
                .remove::<Arc<EndpointContext>>()
                .expect("the channel must stamp its endpoint context");
            self.seen.lock().unwrap().push(endpoint);
            Ok(req)
        }
    }

    #[tokio::test]
    async fn intercepted_channel_stamps_the_same_endpoint_context_on_every_rpc() {
        let recorder = TestRecorder::new();
        let endpoint_label: Arc<str> = Arc::from("pool-host:2135");
        let metrics = recorder.grpc_endpoint(&endpoint_label);
        let endpoint_context = Arc::new(EndpointContext {
            endpoint: endpoint_label,
            metrics,
        });
        let capture = CaptureEndpoint::default();
        let inner = tonic::transport::Endpoint::from_static("http://pool-host:2135").connect_lazy();
        let mut channel = InterceptedChannel::new(
            inner,
            MultiInterceptor::new().with_interceptor(capture.clone()),
            Arc::clone(&endpoint_context),
        );

        for _ in 0..2 {
            std::future::poll_fn(|cx| channel.poll_ready(cx))
                .await
                .expect("test channel must become ready");
            let request = http::Request::builder()
                .uri("/ydb.api.v1.QueryService/ExecuteQuery")
                .body(tonic::body::Body::default())
                .expect("valid test request");
            drop(channel.call(request));
        }

        let seen = capture.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(|seen| Arc::ptr_eq(&endpoint_context, seen)));
    }

    #[tokio::test]
    async fn transport_failure_records_one_unavailable_request() {
        use ydb_grpc::ydb_proto::query::CreateSessionRequest;
        use ydb_grpc::ydb_proto::query::v1::query_service_client::QueryServiceClient;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let address = listener.local_addr().expect("read the local port");
        drop(listener);
        let endpoint = format!("http://{address}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .expect("valid local endpoint")
            .connect_lazy();
        let (interceptor, recorder, endpoint_context) = interceptor_with_recorder();
        let channel = InterceptedChannel::new(channel, interceptor, endpoint_context);
        let mut client = QueryServiceClient::new(channel);

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.create_session(CreateSessionRequest::default()),
        )
        .await
        .expect("readiness failure must complete before the test deadline");
        assert!(result.is_err(), "a closed local port must reject the RPC");

        assert_eq!(
            recorder.counter_value_with_label(
                "ydb.grpc.client.requests",
                "grpc_code",
                "unavailable"
            ),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
        for (label, expected) in [
            ("service", "Ydb.Query.V1.QueryService"),
            ("method", "CreateSession"),
        ] {
            assert_eq!(
                recorder
                    .label_of_last("ydb.grpc.client.requests", label)
                    .as_deref(),
                Some(expected)
            );
        }
    }

    #[tokio::test]
    async fn request_path_and_labels_are_recorded_on_success() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();

        let mut metadata: RequestMetadata = None;
        let req = interceptor
            .on_call(
                &mut metadata,
                fake_request(
                    "/ydb.api.v1.TableService/ExecuteQuery",
                    "host:2135",
                    &endpoint,
                ),
            )
            .expect("on_call must pass the request through");
        assert!(
            metadata.is_some(),
            "on_call must store call metadata for poll_ready"
        );
        let _ = req;

        let response = interceptor
            .on_feature_poll_ready(
                &mut metadata,
                Ok(response_with_frames(&[], vec![data(), trailers(0)])),
            )
            .expect("response must pass through");
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.requests"),
            0,
            "response headers must not complete the RPC before its trailers"
        );
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            0
        );

        consume_body(response).await;
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.requests"),
            1,
            "each completed RPC must increment ydb.grpc.client.requests exactly once"
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "service")
                .as_deref(),
            Some("ydb.api.v1.TableService")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "method")
                .as_deref(),
            Some("ExecuteQuery")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "endpoint")
                .as_deref(),
            Some("host:2135")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "grpc_code")
                .as_deref(),
            Some("ok")
        );

        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1,
            "duration must be recorded once per RPC"
        );
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.errors"),
            0,
            "successful RPC must not count as transport error"
        );
    }

    #[tokio::test]
    async fn trailers_after_headers_determine_final_error_status() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(TOPIC_STREAM_READ_PATH, "host:2135", &endpoint),
        );

        let response = interceptor
            .on_feature_poll_ready(
                &mut metadata,
                Ok(response_with_frames(&[], vec![data(), trailers(13)])),
            )
            .expect("response must pass through");
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 0);

        consume_body(response).await;
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "internal"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
    }

    #[tokio::test]
    async fn body_frame_error_uses_tonic_status_code() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(TOPIC_STREAM_READ_PATH, "host:2135", &endpoint),
        );
        let response = interceptor
            .on_feature_poll_ready(
                &mut metadata,
                Ok(response_with_frames(
                    &[],
                    vec![data(), Err(tonic::Status::unavailable("body failed"))],
                )),
            )
            .expect("response must pass through");
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 0);

        let error = response
            .into_body()
            .collect()
            .await
            .expect_err("the body frame error must propagate unchanged");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(error.message(), "body failed");
        assert_eq!(
            recorder.counter_value_with_label(
                "ydb.grpc.client.requests",
                "grpc_code",
                "unavailable"
            ),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
    }

    #[tokio::test]
    async fn events_after_terminal_trailers_do_not_record_again() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(TOPIC_STREAM_READ_PATH, "host:2135", &endpoint),
        );
        let response = interceptor
            .on_feature_poll_ready(
                &mut metadata,
                Ok(response_with_frames(
                    &[],
                    vec![
                        trailers(0),
                        trailers(14),
                        Err(tonic::Status::unavailable("after terminal")),
                    ],
                )),
            )
            .expect("response must pass through");

        let error = response
            .into_body()
            .collect()
            .await
            .expect_err("the post-terminal body error must propagate unchanged");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(error.message(), "after terminal");
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "ok"),
            1,
            "the first terminal trailers must determine the recorded status"
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 0);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
    }

    #[tokio::test]
    async fn http_200_without_grpc_status_is_recorded_as_unknown() {
        let recorder = consume_query_rpc(http::StatusCode::OK, Vec::new()).await;
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "unknown"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
    }

    #[tokio::test]
    async fn terminal_grpc_status_takes_priority_over_http_status() {
        let recorder =
            consume_query_rpc(http::StatusCode::SERVICE_UNAVAILABLE, vec![trailers(13)]).await;
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "internal"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
    }

    #[tokio::test]
    async fn http_error_status_fallback_matches_tonic_mapping() {
        let mut failures = Vec::new();
        for (status, expected) in [
            (http::StatusCode::BAD_REQUEST, "internal"),
            (http::StatusCode::UNAUTHORIZED, "unauthenticated"),
            (http::StatusCode::FORBIDDEN, "permission_denied"),
            (http::StatusCode::NOT_FOUND, "unimplemented"),
            (http::StatusCode::TOO_MANY_REQUESTS, "unavailable"),
            (http::StatusCode::INTERNAL_SERVER_ERROR, "unknown"),
            (http::StatusCode::BAD_GATEWAY, "unavailable"),
            (http::StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            (http::StatusCode::GATEWAY_TIMEOUT, "unavailable"),
        ] {
            let recorder = consume_query_rpc(status, Vec::new()).await;
            let mapped = recorder.counter_value_with_label(
                "ydb.grpc.client.requests",
                "grpc_code",
                expected,
            );
            let requests = recorder.counter_value("ydb.grpc.client.requests");
            if mapped != 1 || requests != 1 {
                failures.push(format!(
                    "HTTP {status}: expected grpc_code={expected} and one request; \
                     mapped={mapped}, requests={requests}"
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "HTTP status fallback failures:\n{}",
            failures.join("\n")
        );
    }

    #[tokio::test]
    async fn malformed_or_unknown_grpc_status_remains_unknown_without_http_fallback() {
        let mut failures = Vec::new();
        for value in ["not-a-number", "+0", "014", "+14", "99"] {
            let recorder = consume_query_rpc(
                http::StatusCode::SERVICE_UNAVAILABLE,
                vec![trailers_with_value(value)],
            )
            .await;
            let unknown = recorder.counter_value_with_label(
                "ydb.grpc.client.requests",
                "grpc_code",
                "unknown",
            );
            let requests = recorder.counter_value("ydb.grpc.client.requests");
            let errors = recorder.counter_value("ydb.grpc.client.errors");
            if unknown != 1 || requests != 1 || errors != 1 {
                failures.push(format!(
                    "grpc-status {value:?}: expected unknown/requests/errors = 1/1/1; \
                     got {unknown}/{requests}/{errors}"
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "malformed or unrecognized grpc-status failures:\n{}",
            failures.join("\n")
        );
    }

    #[test]
    fn dropping_call_before_response_records_cancelled_once() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(
                "/ydb.api.v1.QueryService/ExecuteQuery",
                "host:2135",
                &endpoint,
            ),
        );

        drop(metadata);
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "cancelled"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
    }

    #[test]
    fn dropping_response_body_records_cancelled_once() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();
        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(
                "/ydb.api.v1.QueryService/ExecuteQuery",
                "host:2135",
                &endpoint,
            ),
        );
        let response = interceptor
            .on_feature_poll_ready(&mut metadata, Ok(fake_response(&[])))
            .expect("response must pass through");
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 0);

        drop(response);
        assert_eq!(
            recorder.counter_value_with_label("ydb.grpc.client.requests", "grpc_code", "cancelled"),
            1
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            1
        );
    }

    #[test]
    fn trailers_only_response_records_grpc_status() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();

        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(
                "/ydb.api.v1.TopicService/StreamRead",
                "host:2135",
                &endpoint,
            ),
        );
        let response = Ok(fake_response(&[("grpc-status", "14")]));
        let _ = interceptor.on_feature_poll_ready(&mut metadata, response);

        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "grpc_code")
                .as_deref(),
            Some("unavailable"),
            "grpc-status header must map to the gRPC code label"
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.errors", "grpc_code")
                .as_deref(),
            Some("unavailable")
        );
    }

    #[tokio::test]
    async fn transport_error_records_unavailable_and_error_counter() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();

        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request(
                "/ydb.api.v1.DiscoveryService/ListEndpoints",
                "host:2135",
                &endpoint,
            ),
        );

        // A real transport error: connecting to a closed local port always fails fast.
        let error = tonic::transport::Endpoint::from_static("http://127.0.0.1:1")
            .connect()
            .await
            .expect_err("connecting to a closed port must fail");
        let _ = interceptor
            .on_feature_poll_ready(&mut metadata, Err(InterceptorError::Transport(error)));

        assert_eq!(recorder.counter_value("ydb.grpc.client.requests"), 1);
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "grpc_code")
                .as_deref(),
            Some("unavailable"),
            "transport failure must map to the unavailable code"
        );
        assert_eq!(recorder.counter_value("ydb.grpc.client.errors"), 1);
    }

    #[test]
    fn unknown_paths_fall_back_to_unknown_labels() {
        let (interceptor, recorder, endpoint) = interceptor_with_recorder();

        let mut metadata: RequestMetadata = None;
        let _ = interceptor.on_call(
            &mut metadata,
            fake_request("/weird.service/path", "host:1", &endpoint),
        );
        let _ = interceptor
            .on_feature_poll_ready(&mut metadata, Ok(fake_response(&[("grpc-status", "0")])));

        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "service")
                .as_deref(),
            Some("weird.service")
        );
        assert_eq!(
            recorder
                .label_of_last("ydb.grpc.client.requests", "method")
                .as_deref(),
            Some("path")
        );
    }

    fn run_concurrent<T, F>(parse: F) -> Vec<T>
    where
        T: Send,
        F: Fn() -> T + Sync,
    {
        const THREADS: usize = 16;
        let barrier = std::sync::Barrier::new(THREADS);
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|_| {
                    let barrier = &barrier;
                    let parse = &parse;
                    scope.spawn(move || {
                        barrier.wait();
                        parse()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("path parsing thread must not panic"))
                .collect()
        })
    }

    #[test]
    fn concurrent_path_cache_returns_one_canonical_arc_pair() {
        let cache = PathCache::new();
        let paths =
            run_concurrent(|| parse_grpc_path_with_cache(&cache, "/concurrent.Service/Execute"));
        for (service, method) in &paths[1..] {
            assert!(Arc::ptr_eq(&paths[0].0, service));
            assert!(Arc::ptr_eq(&paths[0].1, method));
        }
    }

    #[test]
    fn path_parsing_uses_canonical_arc_pair_on_hit() {
        let cache = PathCache::new();
        let path = "/ydb.api.v1.QueryService/ExecuteQuery";
        let (service, method) = parse_grpc_path_with_cache(&cache, path);
        assert_eq!(&*service, "ydb.api.v1.QueryService");
        assert_eq!(&*method, "ExecuteQuery");

        let (service2, method2) = parse_grpc_path_with_cache(&cache, path);
        assert!(Arc::ptr_eq(&service, &service2));
        assert!(Arc::ptr_eq(&method, &method2));
    }

    #[test]
    fn path_cache_bounds_unique_paths_and_preserves_uncached_parsing() {
        let cache = PathCache::new();
        for index in 0..GRPC_PATH_CACHE_CAPACITY + 32 {
            let path = format!("/overflow.Service{index}/Execute{index}");
            let (service, method) = parse_grpc_path_with_cache(&cache, &path);
            assert_eq!(service.as_ref(), format!("overflow.Service{index}"));
            assert_eq!(method.as_ref(), format!("Execute{index}"));
        }
        assert_eq!(cache.len(), GRPC_PATH_CACHE_CAPACITY);

        let overflow = format!(
            "/overflow.Service{}/Execute{}",
            GRPC_PATH_CACHE_CAPACITY, GRPC_PATH_CACHE_CAPACITY
        );
        let first = parse_grpc_path_with_cache(&cache, &overflow);
        let second = parse_grpc_path_with_cache(&cache, &overflow);
        assert_eq!(first, second);
        assert!(!Arc::ptr_eq(&first.0, &second.0));
        assert!(!Arc::ptr_eq(&first.1, &second.1));

        let cached_path = "/overflow.Service0/Execute0";
        let cached = parse_grpc_path_with_cache(&cache, cached_path);
        let cached_again = parse_grpc_path_with_cache(&cache, cached_path);
        assert!(Arc::ptr_eq(&cached.0, &cached_again.0));
        assert!(Arc::ptr_eq(&cached.1, &cached_again.1));
    }

    #[test]
    fn concurrent_path_cache_never_exceeds_capacity() {
        const THREADS: usize = 16;
        const PATHS_PER_THREAD: usize = 32;
        let cache = PathCache::new();
        let barrier = std::sync::Barrier::new(THREADS);

        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let cache = &cache;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for index in 0..PATHS_PER_THREAD {
                        let unique = thread * PATHS_PER_THREAD + index;
                        let path = format!("/concurrent.Service{unique}/Execute{unique}");
                        let (service, method) = parse_grpc_path_with_cache(cache, &path);
                        assert_eq!(service.as_ref(), format!("concurrent.Service{unique}"));
                        assert_eq!(method.as_ref(), format!("Execute{unique}"));
                    }
                });
            }
        });

        assert_eq!(cache.len(), GRPC_PATH_CACHE_CAPACITY);
    }

    #[test]
    fn grpc_code_mapping_covers_known_codes() {
        for (tonic_code, expected) in [
            (tonic::Code::Ok, GrpcCode::Ok),
            (tonic::Code::Cancelled, GrpcCode::Cancelled),
            (tonic::Code::Unknown, GrpcCode::Unknown),
            (tonic::Code::InvalidArgument, GrpcCode::InvalidArgument),
            (tonic::Code::DeadlineExceeded, GrpcCode::DeadlineExceeded),
            (tonic::Code::NotFound, GrpcCode::NotFound),
            (tonic::Code::AlreadyExists, GrpcCode::AlreadyExists),
            (tonic::Code::PermissionDenied, GrpcCode::PermissionDenied),
            (tonic::Code::ResourceExhausted, GrpcCode::ResourceExhausted),
            (
                tonic::Code::FailedPrecondition,
                GrpcCode::FailedPrecondition,
            ),
            (tonic::Code::Aborted, GrpcCode::Aborted),
            (tonic::Code::OutOfRange, GrpcCode::OutOfRange),
            (tonic::Code::Unimplemented, GrpcCode::Unimplemented),
            (tonic::Code::Internal, GrpcCode::Internal),
            (tonic::Code::Unavailable, GrpcCode::Unavailable),
            (tonic::Code::DataLoss, GrpcCode::DataLoss),
            (tonic::Code::Unauthenticated, GrpcCode::Unauthenticated),
        ] {
            assert_eq!(GrpcCode::from(tonic_code), expected, "code {tonic_code:?}");
        }
        assert_eq!(
            GrpcCode::from(tonic::Code::from_bytes(b"99")),
            GrpcCode::Unknown
        );
    }

    #[test]
    fn grpc_code_as_label_matches_all_canonical_labels() {
        let expected_labels = [
            "ok",
            "cancelled",
            "unknown",
            "invalid_argument",
            "deadline_exceeded",
            "not_found",
            "already_exists",
            "permission_denied",
            "resource_exhausted",
            "failed_precondition",
            "aborted",
            "out_of_range",
            "unimplemented",
            "internal",
            "unavailable",
            "data_loss",
            "unauthenticated",
        ];
        assert_eq!(GrpcCode::ALL.len(), expected_labels.len());
        let actual_labels: Vec<&str> = GrpcCode::ALL.into_iter().map(GrpcCode::as_label).collect();
        assert_eq!(actual_labels, expected_labels);
        for label in actual_labels {
            assert!(
                !label.is_empty()
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
                "grpc_code label {label:?} must be snake_case"
            );
        }
    }
}
