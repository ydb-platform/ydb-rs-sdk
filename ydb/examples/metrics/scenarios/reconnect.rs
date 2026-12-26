//! Full reconnect scenario: build a fresh driver and swap it into the shared
//! slot, dropping the old one.
//!
//! There is no public `stop()`/`restart()` on `ydb::Client`, so a full
//! reconnect is drop + `ClientBuilder::build()`. The new driver is built
//! first and swapped in only on success, so a failed reconnect never leaves
//! the example without a client.
//!
//! Moves:
//! - `ydb_client_driver_created` on every rebuild;
//! - `ydb_grpc_client_connections{state="connecting"|"active"}` and
//!   `ydb_grpc_client_connection_establish_duration{result="ok"}` for the new
//!   driver's pool entries;
//! - discovery RPCs in `ydb_grpc_client_requests{service="...DiscoveryService"}`;
//! - dropping the old driver shuts its session pool down:
//!   `ydb_query_session_closed{reason="pool_graceful_shutdown"}`.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::SharedClient;
use crate::build_client;
use crate::scenarios::{sleep_jittered, sleep_observable};

const CLEANUP_OBSERVATION_WINDOW: Duration = Duration::from_secs(20);
const MIN_INTERVAL: Duration = Duration::from_secs(60);
const MAX_INTERVAL: Duration = Duration::from_secs(120);

pub(crate) async fn run(
    connection_string: String,
    client: SharedClient,
    cancel: CancellationToken,
) {
    loop {
        if !sleep_jittered(&cancel, MIN_INTERVAL, MAX_INTERVAL).await {
            return;
        }

        // Populate the old pool before the swap so session shutdown is visible.
        let old_client = client.read().await.clone();
        let mut query_client = old_client.query_client();
        if let Err(err) = query_client.query_row("SELECT 1 AS reconnect_warmup").await {
            warn!(?err, "reconnect warmup query failed; reconnecting anyway");
        }
        drop(query_client);
        drop(old_client);

        match build_client(&connection_string, "metrics-example").await {
            Ok(new_client) => {
                let mut guard = client.write().await;
                let old = std::mem::replace(&mut *guard, Arc::new(new_client));
                drop(guard);
                // Dropping the old driver shuts its session pool down.
                drop(old);
                tracing::debug!("client reconnected");

                // Keep the exporter alive while detached cleanup completes and
                // several scrapes observe the old pool's shutdown contribution.
                if !sleep_observable(&cancel, CLEANUP_OBSERVATION_WINDOW).await {
                    return;
                }
            }
            Err(err) => {
                warn!(?err, "reconnect failed; keeping the current client");
            }
        }
    }
}
