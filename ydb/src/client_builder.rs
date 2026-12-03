use crate::client_common::{DBCredentials, TokenCache};
use crate::client_metrics::{
    DRIVER_NAME_LABEL_KEY, DefaultMetricsRecorder, MetricsBackend, MetricsDetail, MetricsRecorder,
    RESERVED_METRIC_LABEL_KEYS,
};
use crate::client_topic::compression::Executor;
use crate::credentials::{
    AccessTokenCredentials, CredentialsRef, GCEMetadata, ServiceAccountCredentials,
    StaticCredentials, credentials_ref,
};
use crate::discovery::{Discovery, StaticDiscovery, TimerDiscovery};
use crate::discovery_pessimization_interceptor::DiscoveryPessimizationInterceptor;
use crate::errors::{YdbError, YdbResult};
use crate::grpc_connection_manager::{
    DiscoveryConnectionManager, GrpcConnectionManager, NoBalancer,
};
use crate::grpc_wrapper::auth::AuthGrpcInterceptor;
use crate::grpc_wrapper::metrics_interceptor::MetricsInterceptor;
use crate::grpc_wrapper::runtime_interceptors::MultiInterceptor;
use crate::load_balancer::SharedLoadBalancer;
use crate::{Client, Credentials, GrpcOptions, HasGrpcOptions, RetrySettings};
use http::Uri;
use once_cell::sync::Lazy;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type ParamHandler = fn(&str, ClientBuilder) -> YdbResult<ClientBuilder>;

static PARAM_HANDLERS: Lazy<Mutex<HashMap<String, ParamHandler>>> = Lazy::new(|| {
    Mutex::new({
        let mut m: HashMap<String, ParamHandler> = HashMap::new();

        m.insert("database".to_string(), database);
        m.insert("token".to_string(), token);
        m.insert("token_cmd".to_string(), token_cmd);
        m.insert("token_metadata".to_string(), token_metadata);
        m.insert("token_static_password".to_string(), token_static_password);
        m.insert("ca_certificate".to_string(), ca_certificate);
        m.insert("sa_key_file".to_string(), sa_key_file);
        m.insert("token_file".to_string(), token_file);
        m.insert("use_discovery".to_string(), use_discovery);
        m
    })
});

// TODO: ParamHandler to Fn trait
#[allow(dead_code)]
pub(crate) fn register(param_name: &str, handler: ParamHandler) -> YdbResult<()> {
    let mut lock = PARAM_HANDLERS.lock()?;
    if lock.contains_key(param_name) {
        return Err(YdbError::Custom(format!(
            "param handler already exist for '{param_name}'"
        )));
    };

    lock.insert(param_name.to_string(), handler);
    Ok(())
}

fn database(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "database" {
            continue;
        };

        client_builder.database = value.to_string();
    }
    Ok(client_builder)
}

fn token(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "token" {
            continue;
        };

        client_builder.credentials = credentials_ref(
            crate::credentials::AccessTokenCredentials::from(value.as_ref()),
        );
    }
    Ok(client_builder)
}

fn token_cmd(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "token_cmd" {
            continue;
        };

        client_builder.credentials = credentials_ref(
            crate::credentials::CommandLineCredentials::from_cmd(value.as_ref())?,
        );
    }
    Ok(client_builder)
}

fn token_metadata(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "token_metadata" {
            continue;
        };

        match value.as_ref() {
            "google" | "yandex-cloud" => {
                client_builder.credentials = credentials_ref(GCEMetadata::new())
            }
            _ => {
                return Err(YdbError::Custom(format!(
                    "unknown metadata format: '{value}'"
                )));
            }
        }
    }
    Ok(client_builder)
}

fn token_static_password(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    let mut username = Option::<String>::default();
    let mut password = Option::<String>::default();

    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        match key.as_ref() {
            "token_static_password" => {
                password = Some(value.as_ref().to_string());
            }
            "token_static_username" => {
                username = Some(value.as_ref().to_string());
            }
            _ => {
                continue;
            }
        }
    }
    if username.is_none() {
        return Err(YdbError::Custom(
            "username was not provided for password authentication".to_string(),
        ));
    }
    if password.is_none() {
        return Err(YdbError::Custom(
            "password was not provided for password authentication".to_string(),
        ));
    }

    if client_builder.grpc_opts.tls_config.is_none() {
        client_builder = ca_certificate(uri, client_builder)?;
    }

    let username = username.unwrap();
    let password = password.unwrap();

    if client_builder.database.is_empty() {
        client_builder = database(uri, client_builder)?;
    }

    let endpoint: Uri = Uri::from_str(client_builder.endpoint.as_str())?;

    let creds = StaticCredentials::new(
        username,
        password,
        endpoint,
        client_builder.database.clone(),
    )
    .with_grpc_opts(client_builder.grpc_opts.clone());

    client_builder.credentials = credentials_ref(creds);

    Ok(client_builder)
}

fn ca_certificate(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "ca_certificate" {
            continue;
        };
        client_builder = client_builder.load_certificate(&*value)?;
        break;
    }

    Ok(client_builder)
}

fn token_file(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "token_file" {
            continue;
        };
        let token = std::fs::read_to_string(value.as_ref()).map_err(|err| {
            YdbError::Custom(format!(
                "failed to read token file '{}': {err}",
                value.as_ref()
            ))
        })?;
        client_builder.credentials = credentials_ref(AccessTokenCredentials::from(token.trim()));
        break;
    }
    Ok(client_builder)
}

fn sa_key_file(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "sa_key_file" {
            continue;
        };
        client_builder.credentials =
            credentials_ref(ServiceAccountCredentials::from_file(value.as_ref())?);
        break;
    }
    Ok(client_builder)
}

fn use_discovery(uri: &str, mut client_builder: ClientBuilder) -> YdbResult<ClientBuilder> {
    for (key, value) in url::Url::parse(uri)?.query_pairs() {
        if key != "use_discovery" {
            continue;
        };
        match value.as_ref() {
            "true" | "1" | "" => client_builder.discovery_enabled = true,
            "false" | "0" => client_builder.discovery_enabled = false,
            other => {
                return Err(YdbError::Custom(format!(
                    "unknown value for use_discovery: '{other}', expected true/false"
                )));
            }
        }
        break;
    }
    Ok(client_builder)
}

pub struct ClientBuilder {
    pub(crate) credentials: CredentialsRef,
    pub(crate) database: String,
    discovery_interval: Duration,
    pub(crate) endpoint: String,
    discovery: Option<Box<dyn Discovery>>,
    discovery_enabled: bool,
    grpc_opts: GrpcOptions,
    executor: Option<Arc<dyn Executor>>,
    retry_settings: Option<RetrySettings>,
    driver_name: Option<String>,
    metrics_backend: Option<Arc<dyn MetricsBackend>>,
    metrics_labels: Vec<(String, String)>,
    metrics_detail: MetricsDetail,
    metrics_max_endpoints: Option<usize>,
}

impl ClientBuilder {
    pub fn new_from_connection_string<T: Into<String>>(s: T) -> Result<Self, YdbError> {
        let connection_string = s.into();
        let url = url::Url::parse(&connection_string)?;
        match url.scheme() {
            "grpc" | "grpcs" => {}
            scheme => {
                return Err(YdbError::custom(format!(
                    "unsupported connection string scheme '{scheme}'; expected 'grpc' or 'grpcs'"
                )));
            }
        }
        let host = url.host().ok_or_else(|| {
            YdbError::custom("connection string has no host; expected '<scheme>://<host>:<port>'")
        })?;
        let port = url.port().ok_or_else(|| {
            YdbError::custom("connection string has no port; expected '<scheme>://<host>:<port>'")
        })?;

        let mut client_builder = ClientBuilder::new();
        client_builder.endpoint = format!("{}://{}:{}", url.scheme(), host, port);
        client_builder.database = url.path().to_string();

        let handlers = PARAM_HANDLERS.lock()?;

        for (key, _) in url.query_pairs() {
            if let Some(handler) = handlers.get(key.as_ref()) {
                client_builder = handler(url.as_str(), client_builder)?;
            }
        }
        Ok(client_builder)
    }

    pub async fn build(mut self) -> YdbResult<Client> {
        validate_metrics_labels(&self.metrics_labels)?;

        let metrics_backend = DefaultMetricsRecorder::from_parts(
            self.driver_name.take(),
            std::mem::take(&mut self.metrics_labels),
            self.metrics_backend.take(),
        )
        .with_metrics_detail(self.metrics_detail);
        let metrics_backend = match self.metrics_max_endpoints.take() {
            Some(max_endpoints) => metrics_backend.with_max_endpoints(max_endpoints),
            None => metrics_backend,
        };
        let metrics_backend: Arc<dyn MetricsRecorder> = Arc::new(metrics_backend);
        metrics_backend.client_new_counter().increment(1);

        let retry_settings = self
            .retry_settings
            .unwrap_or_else(RetrySettings::with_default_backoff);

        let db_cred = DBCredentials {
            token_cache: TokenCache::new(self.credentials.clone()),
            database: self.database.clone(),
        };

        let interceptor = MultiInterceptor::new()
            .with_interceptor(AuthGrpcInterceptor::new(db_cred.clone())?)
            .with_interceptor(MetricsInterceptor::new(Arc::clone(&metrics_backend)));

        let discovery_connection_manager = DiscoveryConnectionManager::new(
            NoBalancer,
            db_cred.database.clone(),
            interceptor.clone(),
            self.grpc_opts.clone(),
            Arc::clone(&metrics_backend),
        );

        let discovery: Box<dyn Discovery> = match self.discovery {
            Some(discovery_box) => discovery_box,
            None if !self.discovery_enabled => {
                Box::new(StaticDiscovery::new_from_str(self.endpoint.as_str())?)
            }
            None => Box::new(TimerDiscovery::new(
                discovery_connection_manager,
                self.endpoint.as_str(),
                self.discovery_interval,
                db_cred.token_cache.clone(),
            )?),
        };

        let discovery = Arc::<dyn Discovery>::from(discovery);

        let interceptor =
            interceptor.with_interceptor(DiscoveryPessimizationInterceptor::new(discovery.clone()));

        let load_balancer = SharedLoadBalancer::new(discovery.as_ref());
        let connection_manager = GrpcConnectionManager::new(
            load_balancer.clone(),
            db_cred.database.clone(),
            interceptor,
            self.grpc_opts.clone(),
            metrics_backend.clone(),
        );

        Client::init(
            db_cred,
            discovery,
            connection_manager,
            load_balancer,
            self.executor,
            retry_settings,
            metrics_backend,
        )
        .await
    }

    pub fn with_credentials<T: Credentials + 'static>(mut self, cred: T) -> Self {
        self.credentials = credentials_ref(cred);
        self
    }

    pub fn with_database<T: Into<String>>(mut self, database: T) -> Self {
        self.database = database.into();
        self
    }

    pub fn with_endpoint<T: Into<String>>(mut self, endpoint: T) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// Set discovery implementation
    ///
    /// Example:
    /// ```no_run
    /// # use ydb::{ClientBuilder, StaticDiscovery, YdbResult};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> YdbResult<()> {
    /// let discovery = StaticDiscovery::new_from_str("grpc://localhost:2136")?;
    /// let client = ClientBuilder::new_from_connection_string("grpc://localhost:2136/local")?
    ///     .with_discovery(discovery)
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_discovery<T: 'static + Discovery>(mut self, discovery: T) -> Self {
        self.discovery = Some(Box::new(discovery));
        self
    }

    /// Set the executor used for topic compression / decompression work.
    /// If unset, `default_executor()` is used.
    pub fn with_executor(mut self, executor: Arc<dyn Executor>) -> Self {
        self.executor = Some(executor);
        self
    }

    /// Set the driver-wide retry budget consulted by all SDK retriers.
    pub fn with_retry_settings(mut self, budget: RetrySettings) -> Self {
        self.retry_settings = Some(budget);
        self
    }

    /// Set metrics driver name
    /// If unset, `main` is used.
    pub fn with_driver_name(mut self, driver_name: &str) -> Self {
        self.driver_name = Some(driver_name.to_string());
        self
    }

    /// Register SDK metrics into a caller-provided [`MetricsBackend`].
    ///
    /// The backend receives all SDK metric handles with this builder's driver
    /// name and static metrics labels, regardless of whether the `metrics`
    /// feature is enabled. With no explicit backend, the `metrics` feature
    /// (enabled by default) selects the ambient `metrics` recorder. Without the
    /// `metrics` feature, the default recorder is a no-op.
    pub fn with_metrics_recorder<B>(mut self, backend: B) -> Self
    where
        B: MetricsBackend + 'static,
    {
        self.metrics_backend = Some(Arc::new(backend));
        self
    }

    /// Set the level of detail for gRPC transport metrics.
    ///
    /// [`MetricsDetail::Basic`] is the default: series are aggregated across
    /// endpoints without an `endpoint` label. [`MetricsDetail::Endpoints`]
    /// splits the same series by endpoint; it does not emit both variants.
    pub fn with_metrics_detail(mut self, detail: MetricsDetail) -> Self {
        self.metrics_detail = detail;
        self
    }

    /// Cap distinct `endpoint` label values per client (default 64).
    ///
    /// This setting applies only with [`MetricsDetail::Endpoints`]. New
    /// endpoints beyond the cap share `endpoint="__other__"` and are not
    /// retained in SDK caches or the string interner. The cap bounds SDK memory
    /// and newly created series; a backend may retain series already created.
    pub fn with_metrics_max_endpoints(mut self, max_endpoints: usize) -> Self {
        self.metrics_max_endpoints = Some(max_endpoints);
        self
    }

    /// Add one static label attached to all SDK metrics.
    /// Labels accumulate across calls and are emitted in insertion order after
    /// the SDK-owned `driver_name` label. Values are fixed per client at
    /// `build()` time, so keep them static and low-cardinality (e.g. `env`,
    /// `app`); high-cardinality values inflate the metrics backend.
    ///
    /// Reserved SDK-owned keys are `driver_name`, `endpoint`, `service`, `method`,
    /// `grpc_code`, `direction`, `state`, `result`, `reason`, `operation`,
    /// `status_code`, and `query_name`. Use [`ClientBuilder::with_driver_name`]
    /// instead of adding `driver_name` here. Duplicate or reserved keys make
    /// `build()` fail before metric registration.
    pub fn with_metrics_label<K: Into<String>, V: Into<String>>(
        mut self,
        key: K,
        value: V,
    ) -> Self {
        self.metrics_labels.push((key.into(), value.into()));
        self
    }

    /// Add a set of static labels attached to all SDK metrics, in iteration order.
    ///
    /// Same semantics as [`ClientBuilder::with_metrics_label`], including
    /// duplicate and reserved-key validation before metric registration.
    pub fn with_metrics_labels<I, K, V>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.metrics_labels
            .extend(labels.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    fn new() -> Self {
        Self {
            credentials: credentials_ref(AccessTokenCredentials::from("")),
            database: "/local".to_string(),
            discovery_interval: Duration::from_secs(60),
            endpoint: "grpc://localhost:2135".to_string(),
            discovery: None,
            discovery_enabled: true,
            grpc_opts: GrpcOptions::default(),
            executor: None,
            retry_settings: None,
            driver_name: None,
            metrics_backend: None,
            metrics_labels: Vec::new(),
            metrics_detail: MetricsDetail::Basic,
            metrics_max_endpoints: None,
        }
    }
}

/// Check user-supplied static metric labels before any work is done in `build()`:
/// SDK-owned keys and duplicate keys would produce ambiguous metric series.
fn validate_metrics_labels(labels: &[(String, String)]) -> YdbResult<()> {
    let mut seen = HashSet::new();
    for (key, _) in labels {
        if RESERVED_METRIC_LABEL_KEYS.contains(&key.as_str()) {
            let message = if key == DRIVER_NAME_LABEL_KEY {
                format!(
                    "reserved metrics label key '{key}' (SDK-owned); \
                     use ClientBuilder::with_driver_name instead"
                )
            } else {
                format!("reserved metrics label key '{key}' (SDK-owned)")
            };
            return Err(YdbError::Custom(message));
        }
        if !seen.insert(key.as_str()) {
            return Err(YdbError::Custom(format!(
                "duplicate metrics label key '{key}'"
            )));
        }
    }
    Ok(())
}

impl HasGrpcOptions for ClientBuilder {
    fn grpc_opts_mut(&mut self) -> &mut GrpcOptions {
        &mut self.grpc_opts
    }
}

// allow "asd".parse() for create builder
impl FromStr for ClientBuilder {
    type Err = YdbError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        ClientBuilder::new_from_connection_string(s)
    }
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use super::validate_metrics_labels;
    use crate::client_metrics::RESERVED_METRIC_LABEL_KEYS;
    use crate::{ClientBuilder, HasGrpcOptions, YdbError, YdbResult};

    #[test]
    fn every_reserved_metrics_label_key_is_rejected() {
        let failures: Vec<String> = RESERVED_METRIC_LABEL_KEYS
            .iter()
            .filter_map(|key| {
                let labels = [((*key).to_string(), "blue".to_string())];
                let expected = format!("reserved metrics label key '{key}'");
                match validate_metrics_labels(&labels) {
                    Err(YdbError::Custom(message)) if message.contains(&expected) => None,
                    Err(YdbError::Custom(message)) => Some(format!(
                        "unexpected validation error for {key:?}: {message}"
                    )),
                    Err(error) => Some(format!("unexpected error for {key:?}: {error:?}")),
                    Ok(()) => Some(format!("reserved key {key:?} was not rejected")),
                }
            })
            .collect();

        assert!(
            failures.is_empty(),
            "reserved-key validation failures:\n{}",
            failures.join("\n")
        );
    }

    #[test]
    fn database_from_path() -> YdbResult<()> {
        let builder = ClientBuilder::new_from_connection_string("grpc://asd:222/qwe1")?;
        assert_eq!(builder.database, "/qwe1".to_string());
        Ok(())
    }

    #[test]
    fn database_from_arg() -> YdbResult<()> {
        let builder = ClientBuilder::new_from_connection_string("grpcs://asd:222/qwe2")?;
        assert_eq!(builder.database, "/qwe2".to_string());
        Ok(())
    }

    #[test]
    fn connection_string_without_scheme_returns_error() {
        let result =
            ClientBuilder::new_from_connection_string("localhost:2136?database=/Root/test");

        assert!(result.is_err());
    }

    #[test]
    fn connection_string_without_port_returns_error() {
        let result =
            ClientBuilder::new_from_connection_string("grpc://localhost?database=/Root/test");

        assert!(result.is_err());
    }

    #[test]
    fn connection_string_with_unsupported_scheme_returns_error() {
        for scheme in ["http", "https", "foo"] {
            let result = ClientBuilder::new_from_connection_string(format!(
                "{scheme}://localhost:2136?database=/Root/test"
            ));
            assert!(result.is_err());
        }
    }

    #[test]
    fn use_discovery_default_true() -> YdbResult<()> {
        let builder = ClientBuilder::new_from_connection_string("grpc://asd:222/qwe")?;
        assert!(builder.discovery_enabled);
        Ok(())
    }

    #[test]
    fn use_discovery_false_disables() -> YdbResult<()> {
        let builder =
            ClientBuilder::new_from_connection_string("grpc://asd:222/qwe?use_discovery=false")?;
        assert!(!builder.discovery_enabled);
        Ok(())
    }

    #[test]
    fn use_discovery_true_keeps_default() -> YdbResult<()> {
        let builder =
            ClientBuilder::new_from_connection_string("grpc://asd:222/qwe?use_discovery=true")?;
        assert!(builder.discovery_enabled);
        Ok(())
    }

    #[test]
    fn use_discovery_invalid() {
        let res =
            ClientBuilder::new_from_connection_string("grpc://asd:222/qwe?use_discovery=maybe");
        assert!(matches!(res, Err(YdbError::Custom(_))));
    }

    #[test]
    fn sa_key_file_missing() {
        let res = ClientBuilder::new_from_connection_string(
            "grpc://asd:222/qwe?sa_key_file=/nonexistent/path/sa.json",
        );
        assert!(res.is_err());
    }

    #[test]
    fn token_file_reads_and_trims() -> YdbResult<()> {
        use std::io::Write;
        let mut path = std::env::temp_dir();
        path.push(format!("ydb_rs_token_test_{}.txt", std::process::id()));
        let mut f = std::fs::File::create(&path)
            .map_err(|e| YdbError::Custom(format!("create tempfile: {e}")))?;
        f.write_all(b"  my-secret-token\n")
            .map_err(|e| YdbError::Custom(format!("write tempfile: {e}")))?;
        drop(f);

        let conn = format!("grpc://asd:222/qwe?token_file={}", path.to_str().unwrap());
        let builder = ClientBuilder::new_from_connection_string(&conn)?;
        let token = builder.credentials.create_token()?;
        let _ = std::fs::remove_file(&path);

        use secrecy::ExposeSecret;
        assert_eq!(token.token.expose_secret(), "my-secret-token");
        Ok(())
    }

    #[test]
    fn token_file_missing() {
        let res = ClientBuilder::new_from_connection_string(
            "grpc://asd:222/qwe?token_file=/nonexistent/path/token.txt",
        );
        assert!(matches!(res, Err(YdbError::Custom(_))));
    }

    #[test]
    fn password_without_username() -> YdbResult<()> {
        let builder = ClientBuilder::new_from_connection_string(
            "grpc://asd:222/qwe1?token_static_password=hello",
        );

        match builder {
            Err(YdbError::Custom(_)) => Ok(()),
            _ => Err(YdbError::Custom(
                "expected connection string parsing failure".to_string(),
            )),
        }
    }

    #[test]
    fn grpc_opts_can_be_set() {
        let path = std::env::temp_dir().join(format!("ydb-test-cert-{}.pem", std::process::id()));

        std::fs::write(
            &path,
            "whatever, nobody validate the certificate at this stage",
        )
        .unwrap();

        ClientBuilder::new_from_connection_string("grpc://ydb.local:123/database")
            .unwrap()
            .with_grpc_keepalive_interval(Duration::from_secs(5))
            .with_grpc_max_message_size(10)
            .load_certificate(&path)
            .unwrap();

        let _ = std::fs::remove_file(path);
    }
}
