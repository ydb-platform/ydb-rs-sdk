//! Caller-supplied query names and their bounded per-recorder handle cache.
//!
//! Names outside `[a-z0-9_]{1,64}` are recorded under `__invalid__`; every
//! valid name keeps its own series. Cache eviction removes only SDK-owned
//! handles: a later operation registers the name again with its original label.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use super::dynamic;

/// Fallback `query_name` label value for names outside `[a-z0-9_]{1,64}`.
const INVALID_QUERY_NAME: &str = "__invalid__";
/// Maximum valid name length and the logging truncation threshold, in bytes.
const MAX_QUERY_NAME_BYTES: usize = 64;

/// Internal handle-cache capacity, not a limit on accepted query names.
pub(crate) const DEFAULT_QUERY_NAME_CACHE_CAPACITY: usize = 1000;

struct QueryNameCacheEntry<H> {
    sequence: usize,
    handles: Arc<H>,
}

struct QueryNameCacheInner<H> {
    entries: HashMap<Arc<str>, QueryNameCacheEntry<H>>,
    next_sequence: usize,
}

/// Bounded per-recorder cache keyed by the canonical query name.
///
/// Read hits need only a read lock and do not refresh FIFO order. At capacity,
/// insertion evicts the oldest entry with an O(capacity) scan. A later operation
/// builds an evicted valid name again with its original label value; no name is
/// remapped to an overflow bucket.
pub(crate) struct QueryNameCache<H> {
    inner: RwLock<QueryNameCacheInner<H>>,
    capacity: usize,
}

impl<H> Default for QueryNameCache<H> {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_QUERY_NAME_CACHE_CAPACITY)
    }
}

impl<H> QueryNameCache<H> {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(QueryNameCacheInner {
                entries: HashMap::new(),
                next_sequence: 0,
            }),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn get_or_insert(&self, name: &str, build: impl FnOnce() -> Arc<H>) -> Arc<H> {
        dynamic::cached_in(
            &self.inner,
            name,
            |cache, name| {
                cache
                    .entries
                    .get(*name)
                    .map(|entry| Arc::clone(&entry.handles))
            },
            |cache, name, handles| {
                if cache.entries.len() >= self.capacity {
                    // `capacity.max(1)` guarantees a non-empty map at capacity,
                    // so this fold needs no defensive fallback branch.
                    let oldest_sequence = cache
                        .entries
                        .values()
                        .fold(usize::MAX, |oldest, entry| oldest.min(entry.sequence));
                    cache
                        .entries
                        .retain(|_, entry| entry.sequence != oldest_sequence);
                }

                let sequence = cache.next_sequence;
                cache.next_sequence = cache.next_sequence.wrapping_add(1);
                cache
                    .entries
                    .insert(Arc::from(name), QueryNameCacheEntry { sequence, handles });
            },
            build,
        )
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    #[cfg(test)]
    fn contains(&self, name: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .contains_key(name)
    }
}

/// Canonical borrowed label for `name`, warning when a malformed value is collapsed.
pub(crate) fn canonical_query_name(name: &str) -> &str {
    if is_valid_query_name(name) {
        return name;
    }
    tracing::warn!(
        query_name = %query_name_for_log(name),
        "invalid query name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`"
    );
    INVALID_QUERY_NAME
}

/// Canonical borrowed label for a transaction name, warning when malformed.
pub(crate) fn canonical_transaction_name(name: &str) -> &str {
    if is_valid_query_name(name) {
        return name;
    }
    tracing::warn!(
        transaction_name = %query_name_for_log(name),
        "invalid transaction name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`"
    );
    INVALID_QUERY_NAME
}

/// Borrows names at the limit and truncates longer names at a UTF-8 boundary.
fn query_name_for_log(name: &str) -> Cow<'_, str> {
    if name.len() <= MAX_QUERY_NAME_BYTES {
        return Cow::Borrowed(name);
    }
    let mut boundary = MAX_QUERY_NAME_BYTES;
    while !name.is_char_boundary(boundary) {
        boundary -= 1;
    }
    Cow::Owned(format!("{}…", &name[..boundary]))
}

/// Whether `name` is a valid `query_name` label value: `[a-z0-9_]{1,64}`.
fn is_valid_query_name(name: &str) -> bool {
    let len = name.len();
    (1..=MAX_QUERY_NAME_BYTES).contains(&len)
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_metrics::backend::NoopMetricsBackend;
    use crate::client_metrics::{
        DefaultMetricsRecorder, MetricsRecorder, QueryOperation, QueryTransactionResult,
    };
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    #[test]
    fn query_name_cache_evicts_oldest_inserted_entry() {
        let cache = QueryNameCache::<usize>::with_capacity(2);
        let builds = AtomicUsize::new(0);
        let get = |name| {
            cache.get_or_insert(name, || Arc::new(builds.fetch_add(1, Ordering::SeqCst) + 1))
        };

        assert_eq!(*get("first"), 1);
        assert_eq!(*get("second"), 2);
        assert_eq!(*get("first"), 1, "read hit must reuse the entry");
        assert_eq!(*get("third"), 3, "first must be evicted despite the hit");
        assert!(!cache.contains("first"));
        assert!(cache.contains("second"));
        assert_eq!(*get("first"), 4, "evicted name must be built again");
        assert!(
            !cache.contains("second"),
            "read hits must not refresh FIFO order"
        );
        assert_eq!(cache.len(), 2);
        assert_eq!(builds.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn query_name_cache_concurrent_miss_builds_once() {
        const THREADS: usize = 8;
        let cache = Arc::new(QueryNameCache::<usize>::default());
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        let builds = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..THREADS {
            let cache = Arc::clone(&cache);
            let barrier = Arc::clone(&barrier);
            let builds = Arc::clone(&builds);
            tasks.push(std::thread::spawn(move || {
                barrier.wait();
                cache.get_or_insert("shared", || {
                    builds.fetch_add(1, Ordering::SeqCst);
                    Arc::new(42)
                })
            }));
        }
        let handles: Vec<_> = tasks
            .into_iter()
            .map(|task| task.join().expect("cache thread must finish"))
            .collect();
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        assert!(
            handles
                .iter()
                .all(|handle| Arc::ptr_eq(handle, &handles[0]))
        );
    }

    #[test]
    fn validation_accepts_spec_format() {
        assert!(is_valid_query_name("a"));
        assert!(is_valid_query_name("get_account_balance"));
        assert!(is_valid_query_name("upsert_remains_2"));
        assert!(is_valid_query_name(&"x".repeat(MAX_QUERY_NAME_BYTES)));
        assert!(!is_valid_query_name(""));
        assert!(!is_valid_query_name(&"x".repeat(MAX_QUERY_NAME_BYTES + 1)));
        assert!(!is_valid_query_name("Get-Account"));
        assert!(!is_valid_query_name("with space"));
        assert!(!is_valid_query_name("юникод"));
    }

    #[test]
    fn canonical_query_name_keeps_valid_name() {
        let owned = String::from("valid_name");
        assert!(
            std::ptr::eq(canonical_query_name(&owned), owned.as_str()),
            "valid-name canonicalization must return the same string slice"
        );
    }

    #[derive(Clone, Default)]
    struct WarningQueryNames(Arc<Mutex<Vec<String>>>);

    #[derive(Default)]
    struct QueryNameVisitor(Option<String>);

    impl Visit for QueryNameVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            if matches!(field.name(), "query_name" | "transaction_name") {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    impl<S> Layer<S> for WarningQueryNames
    where
        S: tracing::Subscriber,
    {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            if event.metadata().level() != &tracing::Level::WARN {
                return;
            }
            let mut visitor = QueryNameVisitor::default();
            event.record(&mut visitor);
            if let Some(query_name) = visitor.0 {
                self.0.lock().unwrap().push(query_name);
            }
        }
    }

    fn warning_query_names(record: impl FnOnce()) -> Vec<String> {
        let query_names = WarningQueryNames::default();
        let subscriber = tracing_subscriber::registry().with(query_names.clone());

        // tracing-core 0.1.36's JustOne fast path may use another test thread's
        // empty default dispatcher and cache this callsite as uninteresting.
        // Tracking: https://github.com/tokio-rs/tracing/issues/2874.
        // A second registered dispatcher selects the registry path; a live
        // dispatcher that rejects the callsite can still affect its interest.
        // Remove this anchor when tracing-core no longer has that fast path.
        let _cache_anchor = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(std::io::sink)
                .finish(),
        );

        tracing::subscriber::with_default(subscriber, record);
        query_names.0.lock().unwrap().clone()
    }

    #[test]
    fn invalid_names_share_one_canonical_cache_entry() {
        let recorder = DefaultMetricsRecorder::with_backend(NoopMetricsBackend);
        for index in 0..DEFAULT_QUERY_NAME_CACHE_CAPACITY {
            recorder.query_named_handles(None, &format!("query_{index}"));
        }
        let survivor = recorder.query_named_handles(None, "query_1");
        assert_eq!(
            recorder.names.dynamic.query_named.len(),
            DEFAULT_QUERY_NAME_CACHE_CAPACITY
        );

        let first_invalid = recorder.query_named_handles(None, "Bad-Name");
        let second_invalid = recorder.query_named_handles(None, "Other-Bad-Name");
        assert!(
            Arc::ptr_eq(&first_invalid, &second_invalid),
            "all malformed names must share the canonical invalid entry"
        );
        assert_eq!(
            recorder.names.dynamic.query_named.len(),
            DEFAULT_QUERY_NAME_CACHE_CAPACITY,
            "malformed names must not grow the cache beyond its capacity"
        );
        assert!(
            Arc::ptr_eq(&survivor, &recorder.query_named_handles(None, "query_1")),
            "repeated malformed names must not keep evicting valid entries"
        );
    }

    #[test]
    fn invalid_name_warns_on_every_recorder_call() {
        let recorder = DefaultMetricsRecorder::with_backend(NoopMetricsBackend);
        let query_names = warning_query_names(|| {
            recorder.query_named_operation(None, "Bad-Name", true, Duration::from_millis(1));
            recorder.query_named_operation(None, "Bad-Name", true, Duration::from_millis(1));
            recorder.query_named_operation(None, "Other-Bad-Name", true, Duration::from_millis(1));
            recorder.query_named_operation(None, "Other-Bad-Name", true, Duration::from_millis(1));
        });

        assert_eq!(
            query_names,
            vec!["Bad-Name", "Bad-Name", "Other-Bad-Name", "Other-Bad-Name"],
            "every malformed named-metric record must warn, including cache hits"
        );
    }

    #[test]
    fn invalid_transaction_name_warns_on_every_recorder_call() {
        let recorder = DefaultMetricsRecorder::with_backend(NoopMetricsBackend);
        let transaction_names = warning_query_names(|| {
            recorder.query_transaction(
                Some("Bad-Transaction"),
                QueryTransactionResult::Commit,
                Duration::from_millis(1),
            );
            recorder.query_transaction(
                Some("Bad-Transaction"),
                QueryTransactionResult::Commit,
                Duration::from_millis(1),
            );
            recorder.query_operation(
                Some("Other-Bad-Transaction"),
                QueryOperation::Exec,
                true,
                Duration::from_millis(1),
            );
        });

        assert_eq!(
            transaction_names,
            vec![
                "Bad-Transaction",
                "Bad-Transaction",
                "Other-Bad-Transaction"
            ],
            "every malformed transaction-metric record must warn, including cache hits"
        );
    }

    #[test]
    fn invalid_name_warning_truncates_query_name_at_a_utf8_boundary() {
        let recorder = DefaultMetricsRecorder::with_backend(NoopMetricsBackend);
        let name = format!("a{}", "é".repeat(100));
        assert_eq!(name.len(), 201);
        assert!(
            !name.is_char_boundary(MAX_QUERY_NAME_BYTES),
            "the cut must fall inside a multi-byte character"
        );

        let query_names = warning_query_names(|| {
            recorder.query_named_operation(None, &name, true, Duration::from_millis(1));
        });

        assert_eq!(query_names, vec![format!("a{}…", "é".repeat(31))]);
    }

    #[test]
    fn query_name_for_log_truncates_only_above_the_limit() {
        let at_limit = "x".repeat(MAX_QUERY_NAME_BYTES);
        assert_eq!(
            query_name_for_log(&at_limit),
            Cow::Borrowed(at_limit.as_str())
        );

        let over_limit = "x".repeat(MAX_QUERY_NAME_BYTES + 1);
        assert_eq!(
            query_name_for_log(&over_limit),
            Cow::<str>::Owned(format!("{}…", at_limit))
        );
    }
}
