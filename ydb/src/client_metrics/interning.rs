//! Process-global string interner for dynamic metric label values.
//!
//! The gRPC service, method, and fallback status labels use stable `usize` ids
//! as per-recorder handle-cache keys. The hot path is a read lock plus a hash
//! lookup without allocation; strings are materialized again only when a handle
//! is first registered. Endpoint values use their original strings; query-name
//! keys and labels use the canonical name. Neither enters this interner.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

/// Interned string table shared by all [`DefaultMetricsRecorder`] instances.
///
/// Lock order: `map` is always acquired before `values` when both are needed,
/// so the two locks cannot deadlock. Entries are never removed. The table holds
/// gRPC service, method, and fallback status label values. Endpoint strings
/// are owned by connection pool entries; query names use their bounded cache.
struct Interner {
    map: RwLock<HashMap<Box<str>, usize>>,
    values: RwLock<Vec<Arc<str>>>,
}

static INTERNER: OnceLock<Interner> = OnceLock::new();

fn interner() -> &'static Interner {
    INTERNER.get_or_init(|| Interner {
        map: RwLock::new(HashMap::new()),
        values: RwLock::new(Vec::new()),
    })
}

/// Return the existing id for `value` without interning or allocating it.
#[cfg(test)]
pub(crate) fn lookup(value: &str) -> Option<usize> {
    interner()
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(value)
        .copied()
}

/// Map `value` to a stable id, interning it on first use.
///
/// The hit path takes a single read lock; interning happens once per distinct
/// string for the lifetime of the process.
pub(crate) fn intern(value: &str) -> usize {
    let table = interner();
    if let Some(&id) = table
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(value)
    {
        return id;
    }

    let mut map = table
        .map
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Double-check under the write lock: another thread may have interned the
    // same value while this thread was waiting for the lock.
    if let Some(&id) = map.get(value) {
        return id;
    }

    let mut values = table
        .values
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let id = values.len();
    values.push(Arc::from(value));
    map.insert(Box::from(value), id);
    id
}

/// Materialize an owned copy of the string interned for `id`.
///
/// Returns `None` if the id violates the internal invariant that only [`intern`]
/// produces ids. Callers must not substitute a plausible-looking label value.
pub(crate) fn resolve(id: usize) -> Option<String> {
    interner()
        .values
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(id)
        .map(|value| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intern_is_idempotent_for_equal_strings() {
        let first = intern("interner-test://equal");
        let second = intern("interner-test://equal");
        assert_eq!(first, second, "equal strings must intern to one id");
    }

    #[test]
    fn intern_assigns_distinct_ids_to_distinct_strings() {
        let first = intern("interner-test://distinct-a");
        let second = intern("interner-test://distinct-b");
        assert_ne!(first, second);
    }

    #[test]
    fn resolve_round_trips_interned_values() {
        let id = intern("interner-test://round-trip");
        assert_eq!(resolve(id).as_deref(), Some("interner-test://round-trip"));
    }

    #[test]
    fn resolve_rejects_an_id_that_was_never_interned() {
        assert_eq!(resolve(usize::MAX), None);
    }

    #[test]
    fn concurrent_interning_is_idempotent() {
        let value = "interner-test://concurrent";
        let ids = std::thread::scope(|scope| {
            (0..8)
                .map(|_| {
                    scope
                        .spawn(|| intern(value))
                        .join()
                        .expect("test thread must not panic")
                })
                .collect::<Vec<usize>>()
        });
        assert!(
            ids.iter().all(|id| *id == ids[0]),
            "all threads must observe the same id, got {ids:?}"
        );
    }
}
