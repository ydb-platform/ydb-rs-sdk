//! Metrics demo: drives SDK metric series with selectable randomized scenarios
//! and exports them in Prometheus format on `http://0.0.0.0:9090/metrics` (port
//! overridden by `METRICS_PORT`).
//!
//! The example covers client, gRPC, session pool, and query service metrics.
//! See `README.md` for the series list, scenario-to-metric map, and known
//! limitations. In particular, `ydb_grpc_client_connections{state="idle"}` is never
//! emitted because channels are lazy and an idle live-socket state cannot be
//! observed.

mod exporter;
mod scenarios;

#[cfg(test)]
use std::ffi::OsString;
use std::sync::Arc;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use tokio::signal;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use ydb::{Client, ClientBuilder, MetricsDetail, YdbError, YdbResult};

use scenarios::query::QuerySubscenario;

const CLI_AFTER_HELP: &str = "Scenarios:\n  1  Query service operations\n  2  Session pool burst\n  3  Topic produce and consume\n  4  Reconnect the shared driver\n\nQuery subscenarios (use as SCENARIO=1 plus QUERY_SUBSCENARIO):\n  1   Parameterized query row\n  2   Expected failing query\n  3   Retry transaction with commit\n  4   Retry transaction with rollback\n  5   Materialized result set and streaming\n  6   DDL create and drop\n  7   Script, polling, and result fetching\n  8   Explain\n  9   Named query row\n  10  Named failing query\n\nEnvironment:\n  YDB_CONNECTION_STRING  YDB endpoint [default: grpc://localhost:2136/local]\n  METRICS_PORT          Prometheus listener port [default: 9090]\n\nExamples:\n  cargo run --example metrics\n  cargo run --example metrics -- 2\n  cargo run --example metrics -- 1 7\n\nStop with Ctrl+C or SIGTERM. Scenarios share a 5 s shutdown grace period.";

#[derive(Debug, Parser)]
#[command(
    name = "metrics",
    about = "Drive YDB SDK metrics with randomized scenarios",
    long_about = "Drive YDB SDK client, gRPC, session pool, and query metrics with randomized scenarios. Without SCENARIO, all four scenarios run concurrently.",
    after_help = CLI_AFTER_HELP
)]
struct Cli {
    /// Scenario number: 1=query, 2=session pool, 3=topic, 4=reconnect
    #[arg(
        value_name = "SCENARIO",
        value_parser = clap::value_parser!(u8).range(1..=4),
        long_help = "Run only this scenario: 1=query service, 2=session pool burst, 3=topic produce/consume, 4=reconnect. Omit to run all scenarios."
    )]
    scenario: Option<u8>,

    /// Query subscenario number 1-10; requires SCENARIO=1
    #[arg(
        value_name = "QUERY_SUBSCENARIO",
        value_parser = scenarios::query::parse_query_subscenario,
        long_help = "Run only this query subscenario on every tick. Requires SCENARIO=1. Omit to pick a random query subscenario on every tick. See the numbered list below."
    )]
    query_subscenario: Option<QuerySubscenario>,
}

impl Cli {
    fn parse_args() -> Self {
        <Self as Parser>::try_parse()
            .and_then(Self::validate)
            .unwrap_or_else(|err| err.exit())
    }

    #[cfg(test)]
    fn try_parse_args<I, T>(args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        <Self as Parser>::try_parse_from(args).and_then(Self::validate)
    }

    fn validate(self) -> Result<Self, clap::Error> {
        if self.query_subscenario.is_some() && self.scenario != Some(1) {
            return Err(Self::command().error(
                ErrorKind::ArgumentConflict,
                "QUERY_SUBSCENARIO requires SCENARIO=1 (for example: metrics 1 7)",
            ));
        }
        Ok(self)
    }
}

const CLIENT_CLEANUP_GRACE: std::time::Duration = std::time::Duration::from_millis(250);

/// The client shared by scenario tasks. `RwLock` allows the reconnect scenario
/// to swap in a freshly built client; scenarios clone the inner `Arc` and drop
/// the read guard immediately, so locks are never held across RPC awaits.
pub(crate) type SharedClient = Arc<RwLock<Arc<Client>>>;

/// Build a driver with static metric labels. The SDK binds its metric handles
/// at `build()` time; the global recorder must already be installed (see
/// `exporter::install` — called exactly once before the first `build()`).
pub(crate) async fn build_client(connection_string: &str, driver_name: &str) -> YdbResult<Client> {
    ClientBuilder::new_from_connection_string(connection_string)?
        .with_driver_name(driver_name)
        .with_metrics_label("app", "metrics-example")
        .with_metrics_detail(MetricsDetail::Endpoints)
        .build()
        .await
}

#[tokio::main]
async fn main() -> YdbResult<()> {
    let cli = Cli::parse_args();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    // Must run before any `build_client()` call.
    let metrics_address = exporter::install()
        .map_err(|err| YdbError::Custom(format!("failed to install metrics exporter: {err}")))?;

    let connection_string = std::env::var("YDB_CONNECTION_STRING")
        .unwrap_or_else(|_| "grpc://localhost:2136/local".to_string());

    let client: SharedClient = Arc::new(RwLock::new(Arc::new(
        build_client(&connection_string, "metrics-example").await?,
    )));

    let cancel = CancellationToken::new();
    let mut tasks = Vec::new();
    if cli.scenario.is_none_or(|scenario| scenario == 1) {
        tasks.push(tokio::spawn(scenarios::query::run(
            Arc::clone(&client),
            cancel.clone(),
            cli.query_subscenario,
        )));
    }
    if cli.scenario.is_none_or(|scenario| scenario == 2) {
        tasks.push(tokio::spawn(scenarios::session_pool::run(
            connection_string.clone(),
            cancel.clone(),
        )));
    }
    if cli.scenario.is_none_or(|scenario| scenario == 3) {
        tasks.push(tokio::spawn(scenarios::topic::run(
            Arc::clone(&client),
            cancel.clone(),
        )));
    }
    if cli.scenario.is_none_or(|scenario| scenario == 4) {
        tasks.push(tokio::spawn(scenarios::reconnect::run(
            connection_string,
            Arc::clone(&client),
            cancel.clone(),
        )));
    }

    tracing::info!(
        "metrics endpoint: http://localhost:{}/metrics",
        metrics_address.port()
    );
    shutdown_signal().await;
    tracing::info!("shutdown signal received, stopping scenarios");

    cancel.cancel();
    join_scenarios(tasks, std::time::Duration::from_secs(5)).await;

    // Dropping the last client handle shuts the session pool down and emits
    // `ydb_query_session_closed{reason="pool_graceful_shutdown"}`. Keep the
    // Tokio runtime alive briefly so detached DeleteSession calls can finish.
    drop(client);
    wait_for_detached_cleanup(CLIENT_CLEANUP_GRACE).await;
    Ok(())
}

async fn wait_for_detached_cleanup(grace: std::time::Duration) {
    tokio::time::sleep(grace).await;
}

async fn join_scenarios(mut tasks: Vec<tokio::task::JoinHandle<()>>, grace: std::time::Duration) {
    let deadline = tokio::time::Instant::now() + grace;
    while let Some(mut task) = tasks.pop() {
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::warn!(?err, "scenario task failed to complete cleanly");
            }
            Err(_) => {
                tracing::warn!(?grace, "scenario shutdown grace expired; aborting tasks");
                task.abort();
                tasks.push(task);
                for task in tasks.drain(..) {
                    task.abort();
                    if let Err(err) = task.await
                        && !err.is_cancelled()
                    {
                        tracing::warn!(?err, "aborted scenario task failed");
                    }
                }
                break;
            }
        }
    }
}

/// Wait for Ctrl+C (SIGINT) or SIGTERM.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(sigterm) => sigterm,
            Err(err) => {
                tracing::warn!(?err, "failed to install SIGTERM handler; Ctrl+C only");
                let _ = signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            result = signal::ctrl_c() => {
                if let Err(err) = result {
                    tracing::warn!(?err, "failed to listen for Ctrl+C");
                }
            }
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn cli_defaults_to_all_scenarios() {
        let cli = Cli::try_parse_args(["metrics"]).expect("no scenario is valid");
        assert_eq!(cli.scenario, None);
        assert_eq!(cli.query_subscenario, None);
    }

    #[test]
    fn cli_accepts_every_scenario_number() {
        for scenario in 1..=4 {
            let cli = Cli::try_parse_args(["metrics", &scenario.to_string()])
                .expect("declared scenario must parse");
            assert_eq!(cli.scenario, Some(scenario));
        }
    }

    #[test]
    fn cli_accepts_every_query_subscenario() {
        for subscenario in 1..=10 {
            let cli = Cli::try_parse_args(["metrics", "1", &subscenario.to_string()])
                .expect("declared query subscenario must parse");
            assert_eq!(
                cli.query_subscenario.map(|subscenario| subscenario as u8),
                Some(subscenario)
            );
        }
    }

    #[test]
    fn cli_rejects_invalid_scenarios_and_extra_arguments() {
        for args in [
            &["metrics", "0"][..],
            &["metrics", "5"][..],
            &["metrics", "query"][..],
            &["metrics", "1", "0"][..],
            &["metrics", "1", "11"][..],
            &["metrics", "1", "query"][..],
            &["metrics", "2", "1"][..],
            &["metrics", "1", "2", "3"][..],
        ] {
            assert!(
                Cli::try_parse_args(args).is_err(),
                "args must fail: {args:?}"
            );
        }
    }

    #[test]
    fn cli_help_documents_all_scenarios_and_environment() {
        let help = Cli::command().render_long_help().to_string();
        for expected in [
            "SCENARIO",
            "QUERY_SUBSCENARIO",
            "Query subscenarios",
            "Query service",
            "Session pool",
            "Topic",
            "Reconnect",
            "Script",
            "Named failing query",
            "YDB_CONNECTION_STRING",
            "METRICS_PORT",
            "Ctrl+C",
        ] {
            assert!(
                help.contains(expected),
                "help must contain {expected:?}:\n{help}"
            );
        }
        Cli::command().debug_assert();
    }

    struct DropGuard(Arc<AtomicBool>);

    impl Drop for DropGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn shutdown_cleanup_waits_for_bounded_grace() {
        let grace = std::time::Duration::from_millis(10);
        let started = tokio::time::Instant::now();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let _guard = DropGuard(Arc::new(AtomicBool::new(false)));
            drop(_guard);
            wait_for_detached_cleanup(grace).await;
        })
        .await
        .expect("detached cleanup grace must remain bounded");
        assert!(
            started.elapsed() >= grace,
            "cleanup must keep the runtime alive for the configured grace"
        );
    }

    #[tokio::test]
    async fn scenario_join_aborts_unresponsive_task_after_shared_grace() {
        let dropped = Arc::new(AtomicBool::new(false));
        let task_dropped = dropped.clone();
        let task = tokio::spawn(async move {
            let _guard = DropGuard(task_dropped);
            std::future::pending::<()>().await;
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            join_scenarios(vec![task], std::time::Duration::from_millis(10)),
        )
        .await
        .expect("an unresponsive scenario must not block shutdown indefinitely");
        assert!(
            dropped.load(Ordering::SeqCst),
            "the aborted task must be awaited so its resources are dropped"
        );
    }
}
