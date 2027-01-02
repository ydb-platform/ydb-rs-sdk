//! Independent scenario loops, each driving a subset of the SDK metric series.

pub(crate) mod query;
pub(crate) mod reconnect;
pub(crate) mod session_pool;
pub(crate) mod topic;

use std::time::Duration;

use rand::Rng;
use tokio_util::sync::CancellationToken;

/// Sleep for a randomized interval in `[min, max]`. Returns `false` if the
/// cancellation token fired while sleeping — the caller should exit its loop.
pub(crate) async fn sleep_jittered(
    cancel: &CancellationToken,
    min: Duration,
    max: Duration,
) -> bool {
    let secs = rand::thread_rng().gen_range(min.as_secs()..=max.as_secs());
    sleep_observable(cancel, Duration::from_secs(secs)).await
}

/// Keep a metric state observable until the duration elapses or shutdown starts.
pub(crate) async fn sleep_observable(cancel: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        _ = cancel.cancelled() => false,
        _ = tokio::time::sleep(duration) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observation_sleep_completes_or_stops_on_cancellation() {
        let cancel = CancellationToken::new();
        assert!(
            sleep_observable(&cancel, Duration::from_millis(1)).await,
            "an uninterrupted observation window must complete"
        );

        cancel.cancel();
        assert!(
            !sleep_observable(&cancel, Duration::from_secs(60)).await,
            "cancellation must interrupt an observation window immediately"
        );
    }
}
