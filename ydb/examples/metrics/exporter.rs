//! Prometheus exporter setup: global recorder, HTTP listener, histogram buckets.
//!
//! The SDK registers all metric handles at `Client::build()` time, so the global
//! recorder must be installed **before** the first client is built, or every
//! handle binds to the no-op recorder. `install()` returns an error if a global
//! recorder is already installed — call it exactly once at startup, outside any
//! reconnect loop (the recorder is global and survives client rebuilds).

use std::net::{Ipv4Addr, SocketAddr};

use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};

/// Default port of the `/metrics` HTTP endpoint (`METRICS_PORT` overrides).
const DEFAULT_METRICS_PORT: u16 = 9090;

/// Buckets for all SDK duration histograms, which record seconds with
/// `Duration::as_secs_f64`.
const DURATION_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Buckets for query result size histograms (`ydb_query_result_rows` counts
/// rows, `ydb_query_result_bytes` counts approximate bytes; both are u64).
const RESULT_SIZE_BUCKETS: &[f64] = &[
    1.0,
    5.0,
    10.0,
    50.0,
    100.0,
    500.0,
    1000.0,
    5000.0,
    10000.0,
    100000.0,
    1_000_000.0,
];

/// Install the global Prometheus recorder with the built-in `/metrics` listener.
///
/// Binds `0.0.0.0` (not `127.0.0.1`) so the VictoriaMetrics container can
/// scrape the endpoint via `host.docker.internal`.
pub(crate) fn install() -> Result<SocketAddr, Box<dyn std::error::Error>> {
    let port = std::env::var("METRICS_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(DEFAULT_METRICS_PORT);

    let address = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), port);
    PrometheusBuilder::new()
        .with_http_listener(address)
        // New duration series end in `_seconds`; the two existing histograms
        // predate that convention and are matched by their exact names.
        .set_buckets_for_metric(Matcher::Suffix("_seconds".to_string()), DURATION_BUCKETS)?
        .set_buckets_for_metric(
            Matcher::Full("ydb_row_query_time_histogram".to_string()),
            DURATION_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("ydb_transaction_row_query_time_histogram".to_string()),
            DURATION_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("ydb_query_result_rows".to_string()),
            RESULT_SIZE_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("ydb_query_result_bytes".to_string()),
            RESULT_SIZE_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("ydb_query_named_result_rows".to_string()),
            RESULT_SIZE_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("ydb_query_named_result_bytes".to_string()),
            RESULT_SIZE_BUCKETS,
        )?
        .install()?;

    Ok(address)
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    fn dashboard() -> Value {
        serde_json::from_str(include_str!("grafana/dashboards/ydb-sdk-metrics.json"))
            .expect("the provisioned dashboard must be valid JSON")
    }

    #[test]
    fn duration_histogram_panels_use_seconds() {
        let dashboard = dashboard();
        for panel in dashboard["panels"].as_array().expect("panels array") {
            let has_duration_target = panel["targets"].as_array().is_some_and(|targets| {
                targets.iter().any(|target| {
                    target["expr"]
                        .as_str()
                        .is_some_and(|expr| expr.contains("_seconds_bucket"))
                })
            });
            if has_duration_target {
                assert_eq!(
                    panel["fieldConfig"]["defaults"]["unit"].as_str(),
                    Some("s"),
                    "duration panel {} must display seconds",
                    panel["id"]
                );
            }
        }
    }

    #[test]
    fn dashboard_driver_variable_selects_both_scenarios() {
        let dashboard = dashboard();
        let variables = dashboard["templating"]["list"]
            .as_array()
            .expect("dashboard variables");
        let driver = variables
            .iter()
            .find(|variable| variable["name"] == "driver")
            .expect("driver dashboard variable");
        assert_eq!(driver["type"], "query");
        assert_eq!(driver["datasource"]["uid"], "victoria");
        assert!(
            driver["query"]["query"]
                .as_str()
                .is_some_and(|query| query.contains("label_values"))
        );
        assert_eq!(driver["current"]["value"], "metrics-example");

        for panel in dashboard["panels"].as_array().expect("panels array") {
            let Some(targets) = panel["targets"].as_array() else {
                continue;
            };
            for target in targets {
                let expr = target["expr"].as_str().expect("PromQL expression");
                assert!(
                    expr.contains("driver_name=~\"$driver\""),
                    "panel {} must select the dashboard driver: {expr}",
                    panel["id"]
                );
                assert!(!expr.contains("driver_name=\"metrics-example\""));
            }
        }
    }
}
