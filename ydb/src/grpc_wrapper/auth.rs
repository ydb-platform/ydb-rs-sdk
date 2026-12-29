use crate::client_common::{DBCredentials, TokenCache};
use crate::grpc_wrapper::raw_errors::{RawError, RawResult};
use crate::grpc_wrapper::runtime_interceptors::{
    GrpcInterceptor, InterceptorError, InterceptorRequest, InterceptorResult, RequestMetadata,
};
use http::HeaderValue;
use secrecy::ExposeSecret;

pub(crate) struct AuthGrpcInterceptor {
    db_name: HeaderValue,
    token_cache: TokenCache,
}
const VERSION_LABEL: &str = concat!("ydb-rust-sdk/", env!("CARGO_PKG_VERSION"));

impl AuthGrpcInterceptor {
    pub fn new(cred: DBCredentials) -> RawResult<AuthGrpcInterceptor> {
        let db_name = HeaderValue::from_str(cred.database.as_str()).map_err(|err| {
            RawError::custom(format!(
                "bad db name for set in headers '{}': {}",
                cred.database.as_str(),
                err
            ))
        })?;

        Ok(AuthGrpcInterceptor {
            db_name,
            token_cache: cred.token_cache,
        })
    }
}

impl GrpcInterceptor for AuthGrpcInterceptor {
    fn on_call(
        &self,
        _metadata: &mut RequestMetadata,
        mut req: InterceptorRequest,
    ) -> InterceptorResult<InterceptorRequest> {
        let token_secret = self.token_cache.token().map_err(|err| {
            InterceptorError::custom(format!("failed to acquire access token: {err}"))
        })?;
        let token_string = token_secret.expose_secret();
        let token = HeaderValue::from_str(token_string.as_str()).map_err(|err| {
            InterceptorError::custom(format!(
                "received bad token (len={}): {}",
                token_string.len(),
                err
            ))
        })?;

        req.headers_mut()
            .insert("x-ydb-database", self.db_name.clone());
        req.headers_mut().insert(
            "x-ydb-sdk-build-info",
            HeaderValue::from_static(VERSION_LABEL),
        );
        req.headers_mut().insert("x-ydb-auth-ticket", token);
        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::credentials_ref;
    use crate::grpc_wrapper::metrics_interceptor::MetricsInterceptor;
    use crate::grpc_wrapper::runtime_interceptors::MultiInterceptor;
    use crate::pub_traits::{Credentials, TokenInfo};
    use crate::waiter::Waiter;
    use crate::{YdbError, YdbResult};

    struct FailingCredentials;

    impl Credentials for FailingCredentials {
        fn create_token(&self) -> YdbResult<TokenInfo> {
            Err(YdbError::Custom("token acquisition failed".to_string()))
        }
    }

    #[tokio::test]
    async fn token_acquisition_failure_precedes_metrics() {
        let token_cache = TokenCache::new(credentials_ref(FailingCredentials));
        token_cache
            .wait()
            .await
            .expect_err("failing credentials must reject the initial token wait");

        let auth = AuthGrpcInterceptor::new(DBCredentials {
            database: "/local".to_string(),
            token_cache,
        })
        .expect("valid test database");
        let interceptor = MultiInterceptor::new()
            .with_interceptor(auth)
            .with_interceptor(MetricsInterceptor::new());
        use crate::client_metrics::MetricsRecorder as _;
        let recorder =
            std::sync::Arc::new(crate::client_metrics::test_recorder::TestRecorder::new());
        let endpoint: std::sync::Arc<str> = std::sync::Arc::from("host:2135");
        let endpoint_context =
            std::sync::Arc::new(crate::grpc_wrapper::runtime_interceptors::EndpointContext {
                metrics: recorder.grpc_endpoint(&endpoint),
                endpoint,
            });
        let mut request = http::Request::builder()
            .uri("/Ydb.Query.V1.QueryService/ExecuteQuery")
            .body(tonic::body::Body::default())
            .expect("valid test request");
        request.extensions_mut().insert(endpoint_context);
        let mut metadata = None;

        let error = match interceptor.on_call(&mut metadata, request) {
            Err(error) => error,
            Ok(_) => panic!("token acquisition failure must reject the request"),
        };
        match error {
            InterceptorError::Custom(message) => {
                assert!(
                    message.contains("failed to acquire access token"),
                    "unexpected auth error: {message}"
                );
                assert!(
                    message.contains("token acquisition failed"),
                    "auth error must preserve the credentials failure: {message}"
                );
            }
            other => panic!("unexpected interceptor error: {other}"),
        }
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.requests"),
            0,
            "Auth runs before MetricsInterceptor, so a token failure must not record RPCs"
        );
        assert_eq!(
            recorder.counter_value("ydb.grpc.client.errors"),
            0,
            "rejected token acquisition must not record transport errors"
        );
        assert_eq!(
            recorder.histogram_count("ydb.grpc.client.request.duration"),
            0,
            "rejected token acquisition must not record RPC duration"
        );
    }
}
