use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace};
use ydb_grpc::ydb_proto::coordination::session_response::DescribeSemaphoreChanged;

use super::describe_options::WatchMode;

/// How a semaphore watch ended.
///
/// See [`CoordinationSession::watch_semaphore`](crate::CoordinationSession::watch_semaphore).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchEvent {
    /// A watched part of the semaphore changed.
    ///
    /// At least one flag is set, and only for a part the watch asked for.
    Changed {
        data_changed: bool,
        owners_changed: bool,
    },
    /// The watch ended without reporting a change.
    ///
    /// The server may have dropped it: a newer watch on the same semaphore in this
    /// session replaced it, or the server could not guarantee that no change was
    /// missed. Or the session ended. Describe the semaphore again to learn
    /// its current state, which may differ from the last one seen.
    Lost,
}

impl WatchEvent {
    fn from_change(mode: WatchMode, change: &DescribeSemaphoreChanged) -> Self {
        let (watch_data, watch_owners) = mode.flags();
        let data_changed = watch_data && change.data_changed;
        let owners_changed = watch_owners && change.owners_changed;
        if data_changed || owners_changed {
            WatchEvent::Changed {
                data_changed,
                owners_changed,
            }
        } else {
            WatchEvent::Lost
        }
    }
}

/// A one-shot watch on a semaphore, made by
/// [`CoordinationSession::watch_semaphore`](crate::CoordinationSession::watch_semaphore).
///
/// It owns what it needs, so it can be moved to another task and can outlive the
/// session handle: it then ends with [`WatchEvent::Lost`] once the session ends.
/// Dropping it gives up the watch on the client side; the server still fires it
/// once, and that notification is discarded.
pub struct SemaphoreWatch {
    state: WatchState,
}

enum WatchState {
    Armed {
        change: oneshot::Receiver<DescribeSemaphoreChanged>,
        // Kept so that dropping the watch unregisters it.
        _registration: WatchRegistration,
        mode: WatchMode,
        session_alive: CancellationToken,
    },
    /// The server did not add the watch.
    NotAdded,
}

impl SemaphoreWatch {
    pub(crate) fn armed(
        pending: PendingWatch,
        mode: WatchMode,
        session_alive: CancellationToken,
    ) -> Self {
        Self {
            state: WatchState::Armed {
                change: pending.change,
                _registration: pending.registration,
                mode,
                session_alive,
            },
        }
    }

    pub(crate) fn not_added() -> Self {
        Self {
            state: WatchState::NotAdded,
        }
    }

    /// Waits until the watch fires or the session ends.
    ///
    /// A watch fires once. To keep watching, call
    /// [`watch_semaphore`](crate::CoordinationSession::watch_semaphore) again.
    pub async fn changed(self) -> WatchEvent {
        match self.state {
            WatchState::Armed {
                change,
                _registration,
                mode,
                session_alive,
            } => {
                tokio::select! {
                    // A notification that lands as the session ends is still delivered.
                    biased;
                    change = change => match change {
                        Ok(change) => WatchEvent::from_change(mode, &change),
                        // Only the registry holds the sender, and it drops it
                        // only on delivery, so this is not expected; a watch
                        // that cannot fire is lost.
                        Err(_) => WatchEvent::Lost,
                    },
                    () = session_alive.cancelled() => WatchEvent::Lost,
                }
            }
            WatchState::NotAdded => WatchEvent::Lost,
        }
    }
}

impl fmt::Debug for SemaphoreWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &self.state {
            WatchState::Armed { mode, .. } => format!("armed({mode:?})"),
            WatchState::NotAdded => "not added".to_string(),
        };
        f.debug_struct("SemaphoreWatch")
            .field("state", &state)
            .finish()
    }
}

/// Routes `DescribeSemaphoreChanged` notifications to their watches by the id of
/// the describe request that set them.
#[derive(Default)]
pub(crate) struct WatchRegistry {
    watches: Mutex<HashMap<u64, oneshot::Sender<DescribeSemaphoreChanged>>>,
}

impl WatchRegistry {
    /// Registers a watch for the describe request `req_id`.
    pub(crate) fn register(self: &Arc<Self>, req_id: u64) -> PendingWatch {
        let (tx, rx) = oneshot::channel();
        self.lock().insert(req_id, tx);
        PendingWatch {
            change: rx,
            registration: WatchRegistration {
                registry: self.clone(),
                req_id,
            },
        }
    }

    /// Delivers a notification to its watch.
    ///
    /// One for an unknown id, or for a watch the caller dropped, is discarded:
    /// neither is a session failure.
    pub(crate) fn notify(&self, change: DescribeSemaphoreChanged) {
        let req_id = change.req_id;
        let watch = self.lock().remove(&req_id);
        match watch {
            Some(sender) => {
                if sender.send(change).is_err() {
                    debug!("dropped semaphore change for abandoned watch id: {req_id}");
                }
            }
            None => trace!("got semaphore change for unknown watch id: {req_id}"),
        }
    }

    fn unregister(&self, req_id: u64) {
        self.lock().remove(&req_id);
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<u64, oneshot::Sender<DescribeSemaphoreChanged>>> {
        // Every critical section is a single map operation that cannot leave the
        // map half-updated, so a poisoned lock still guards a consistent map.
        self.watches.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A registered watch whose describe has not been answered yet.
pub(crate) struct PendingWatch {
    change: oneshot::Receiver<DescribeSemaphoreChanged>,
    registration: WatchRegistration,
}

/// Removes its watch from the registry when dropped.
struct WatchRegistration {
    registry: Arc<WatchRegistry>,
    req_id: u64,
}

impl Drop for WatchRegistration {
    fn drop(&mut self) {
        self.registry.unregister(self.req_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(req_id: u64, data_changed: bool, owners_changed: bool) -> DescribeSemaphoreChanged {
        DescribeSemaphoreChanged {
            req_id,
            data_changed,
            owners_changed,
        }
    }

    fn armed(registry: &Arc<WatchRegistry>, req_id: u64, mode: WatchMode) -> SemaphoreWatch {
        SemaphoreWatch::armed(registry.register(req_id), mode, CancellationToken::new())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn change_reaches_its_watch() {
        let registry = Arc::new(WatchRegistry::default());
        let watch = armed(&registry, 7, WatchMode::All);

        registry.notify(change(7, true, false));

        assert_eq!(
            watch.changed().await,
            WatchEvent::Changed {
                data_changed: true,
                owners_changed: false
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn change_outside_the_watch_mode_reads_as_lost() {
        let registry = Arc::new(WatchRegistry::default());
        let watch = armed(&registry, 1, WatchMode::Data);

        registry.notify(change(1, false, true));

        assert_eq!(watch.changed().await, WatchEvent::Lost);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn change_with_no_flags_reads_as_lost() {
        let registry = Arc::new(WatchRegistry::default());
        let watch = armed(&registry, 1, WatchMode::All);

        registry.notify(change(1, false, false));

        assert_eq!(watch.changed().await, WatchEvent::Lost);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ended_session_reads_as_lost() {
        let registry = Arc::new(WatchRegistry::default());
        let session_alive = CancellationToken::new();
        let watch =
            SemaphoreWatch::armed(registry.register(1), WatchMode::All, session_alive.clone());

        session_alive.cancel();

        assert_eq!(watch.changed().await, WatchEvent::Lost);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_sender_reads_as_lost() {
        let registry = Arc::new(WatchRegistry::default());
        let pending = registry.register(1);
        let watch = SemaphoreWatch::armed(pending, WatchMode::All, CancellationToken::new());

        registry.lock().clear();

        assert_eq!(watch.changed().await, WatchEvent::Lost);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn change_that_arrived_wins_over_an_ended_session() {
        let registry = Arc::new(WatchRegistry::default());
        let session_alive = CancellationToken::new();
        let watch = SemaphoreWatch::armed(
            registry.register(1),
            WatchMode::Owners,
            session_alive.clone(),
        );

        registry.notify(change(1, false, true));
        session_alive.cancel();

        assert_eq!(
            watch.changed().await,
            WatchEvent::Changed {
                data_changed: false,
                owners_changed: true
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn watch_not_added_reads_as_lost() {
        assert_eq!(
            SemaphoreWatch::not_added().changed().await,
            WatchEvent::Lost
        );
    }

    #[test]
    fn dropped_watch_unregisters_and_its_change_is_discarded() {
        let registry = Arc::new(WatchRegistry::default());
        drop(armed(&registry, 3, WatchMode::Data));

        assert!(registry.lock().is_empty());
        registry.notify(change(3, true, false));
    }

    #[test]
    fn delivered_change_unregisters_the_watch() {
        let registry = Arc::new(WatchRegistry::default());
        let _watch = armed(&registry, 3, WatchMode::Data);

        registry.notify(change(3, true, false));

        assert!(registry.lock().is_empty());
    }
}
