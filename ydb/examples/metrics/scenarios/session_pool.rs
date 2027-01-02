//! Session pool burst scenario: many parallel one-shot queries against a
//! deliberately small pool.
//!
//! A dedicated short-lived driver is built with `Client::with_session_pool`
//! (the shared driver keeps its default pool so other scenarios stay
//! unaffected). Ten streaming queries first hold five session leases while five
//! callers wait, making `used` and pending acquires observable. Ten concurrent
//! `query_row` calls then exercise the one-shot acquire path before the
//! populated pool remains idle for several scrapes:
//! - `ydb_query_session_count{ydb_query_session_state="idle"|"used"}`,
//!   `ydb_query_session_creating`, `ydb_query_session_max`, and
//!   `ydb_query_session_acquire_pending`;
//! - `ydb_query_session_acquire_completed{result}` +
//!   `ydb_query_session_acquire_duration{result}`;
//! - `ydb_query_session_created`, `ydb_query_session_create_time`, and
//!   `ydb_query_session_use_duration`;
//! - canonical closes use `pool_idle_timeout`, `bad_session`,
//!   `pool_graceful_shutdown`, `transport_error`, `session_shutdown`,
//!   `node_shutdown`, or `attach_closed`; disjoint local retirements use
//!   `ydb_query_session_retired{reason="usage_limit"|"max_age"|"pool_full"}`;
//! - attach listener termination is reported by
//!   `ydb_query_session_attach_stream_closed{reason}`;
//! - dropping the burst driver at the end of the tick emits
//!   `ydb_query_session_closed{reason="pool_graceful_shutdown"}` and subtracts
//!   this pool's contribution from the shared gauges.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::warn;
use ydb::{Client, SessionPoolSettings, YdbError, YdbResult};

use crate::build_client;
use crate::scenarios::{sleep_jittered, sleep_observable};

const BURST_SIZE: usize = 10;
const POOL_LIMIT: usize = 5;
const OBSERVATION_WINDOW: Duration = Duration::from_secs(20);
const STREAM_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const MIN_INTERVAL: Duration = Duration::from_secs(30);
const MAX_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) async fn run(connection_string: String, cancel: CancellationToken) {
    loop {
        if !sleep_jittered(&cancel, MIN_INTERVAL, MAX_INTERVAL).await {
            return;
        }
        if let Err(err) = burst(&connection_string, &cancel).await {
            warn!(?err, "session pool burst failed");
        }
    }
}

async fn burst(connection_string: &str, cancel: &CancellationToken) -> YdbResult<()> {
    let client = build_client(connection_string, "metrics-example-burst")
        .await?
        .with_session_pool(SessionPoolSettings {
            limit: POOL_LIMIT,
            warm_up: 2,
            item_usage_limit: 10,
            idle_ttl: Duration::from_secs(30),
            ..Default::default()
        })
        .await?;
    let client = Arc::new(client);

    hold_leases_for_scrape(&client, cancel).await?;
    query_row_burst(&client).await?;

    // Leave the populated pool idle long enough for several scrapes.
    sleep_observable(cancel, OBSERVATION_WINDOW).await;

    // Dropping the driver shuts its pool down (reason="pool_graceful_shutdown").
    drop(client);
    Ok(())
}

/// Hold five drained-but-open streams while five more callers wait for a lease.
/// This makes `used=5` and five pending acquires visible to Prometheus instead
/// of completing the whole burst between two scrapes.
async fn hold_leases_for_scrape(client: &Arc<Client>, cancel: &CancellationToken) -> YdbResult<()> {
    let (ready_tx, mut ready_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = watch::channel(false);
    let mut tasks = Vec::with_capacity(BURST_SIZE);
    for _ in 0..BURST_SIZE {
        let client = Arc::clone(client);
        let ready_tx = ready_tx.clone();
        let release_rx = release_rx.clone();
        tasks.push(tokio::spawn(async move {
            let mut query_client = client.query_client();
            let mut stream = query_client.query("SELECT 1 AS one").await?;
            while stream.next_result_set().await?.is_some() {}
            ready_tx.send(()).map_err(|err| {
                YdbError::Custom(format!("burst readiness notification failed: {err}"))
            })?;
            wait_for_release(release_rx).await?;
            stream.close().await
        }));
    }
    drop(ready_tx);

    let hold_result: YdbResult<()> = async {
        for _ in 0..POOL_LIMIT {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                ready = tokio::time::timeout(STREAM_OPEN_TIMEOUT, ready_rx.recv()) => {
                    match ready {
                        Ok(Some(())) => {}
                        Ok(None) => {
                            return Err(YdbError::Custom(
                                "burst stream workers stopped before filling the pool".to_string(),
                            ));
                        }
                        Err(_) => {
                            return Err(YdbError::Custom(
                                "timed out waiting for burst streams to fill the pool".to_string(),
                            ));
                        }
                    }
                }
            }
        }
        sleep_observable(cancel, OBSERVATION_WINDOW).await;
        Ok(())
    }
    .await;

    // The watch value is persistent, so even callers that acquire a lease only
    // after the first five are released observe the same release signal.
    let _ = release_tx.send(true);
    let join_result = join_tasks(tasks).await;
    hold_result?;
    join_result
}

async fn wait_for_release(mut release: watch::Receiver<bool>) -> YdbResult<()> {
    loop {
        if *release.borrow_and_update() {
            return Ok(());
        }
        release.changed().await.map_err(|err| {
            YdbError::Custom(format!("burst release channel closed unexpectedly: {err}"))
        })?;
    }
}

async fn query_row_burst(client: &Arc<Client>) -> YdbResult<()> {
    let mut tasks = Vec::with_capacity(BURST_SIZE);
    for _ in 0..BURST_SIZE {
        let client = Arc::clone(client);
        tasks.push(tokio::spawn(async move {
            let mut query_client = client.query_client();
            query_client.query_row("SELECT 1 AS one").await
        }));
    }
    join_tasks(tasks).await
}

async fn join_tasks<T>(tasks: Vec<tokio::task::JoinHandle<YdbResult<T>>>) -> YdbResult<()> {
    for task in tasks {
        task.await
            .map_err(|err| YdbError::Custom(format!("burst task join failed: {err}")))??;
    }
    Ok(())
}
