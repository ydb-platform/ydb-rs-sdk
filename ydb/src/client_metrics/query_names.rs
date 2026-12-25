//! Caller-supplied query names and their bounded per-recorder handle cache.
//!
//! Names outside `[a-z0-9_]{1,64}` are recorded under `__invalid__`; every
//! valid name keeps its own series. Cache eviction removes only SDK-owned
//! handles: a later operation registers the name again with its original label.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Instant;

use super::dynamic;

/// Fallback `query_name` label value for names outside `[a-z0-9_]{1,64}`.
const INVALID_QUERY_NAME: &str = "__invalid__";
/// Maximum valid name length and the logging truncation threshold, in bytes.
const MAX_QUERY_NAME_BYTES: usize = 64;
const WARN_INTERVAL_MS: u64 = 1_000;
const NEVER_WARNED: u64 = u64::MAX;

static WARN_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);
static QUERY_NAME_WARN_LIMITER: WarnLimiter = WarnLimiter::new();
static TRANSACTION_NAME_WARN_LIMITER: WarnLimiter = WarnLimiter::new();

#[derive(Clone, Copy)]
enum MetricNameKind {
    Query,
    Transaction,
}

fn warn_limiter_for(kind: MetricNameKind) -> &'static WarnLimiter {
    match kind {
        MetricNameKind::Query => &QUERY_NAME_WARN_LIMITER,
        MetricNameKind::Transaction => &TRANSACTION_NAME_WARN_LIMITER,
    }
}

struct WarnLimiter {
    last_warn_ms: AtomicU64,
    suppressed: AtomicU64,
    #[cfg(test)]
    before_suppressed_cas: Option<fn(&WarnLimiter)>,
}

impl WarnLimiter {
    const fn new() -> Self {
        Self {
            last_warn_ms: AtomicU64::new(NEVER_WARNED),
            suppressed: AtomicU64::new(0),
            #[cfg(test)]
            before_suppressed_cas: None,
        }
    }

    fn record_suppressed(&self) {
        let mut value = self.suppressed.load(Ordering::Relaxed);
        loop {
            // Always CAS, including MAX -> MAX. If an emitter resets the counter
            // after our load, the failed CAS retries and records the new event at 1.
            #[cfg(test)]
            if let Some(hook) = self.before_suppressed_cas {
                hook(self);
            }
            match self.suppressed.compare_exchange_weak(
                value,
                value.saturating_add(1),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => value = actual,
            }
        }
    }

    fn should_warn(&self, now_ms: u64) -> Option<u64> {
        // These atomics publish no other data. Relaxed ordering is sufficient for
        // the CAS to select one emitter and for the counter's modification order.
        let mut last_warn_ms = self.last_warn_ms.load(Ordering::Relaxed);
        loop {
            if last_warn_ms != NEVER_WARNED
                && now_ms.saturating_sub(last_warn_ms) < WARN_INTERVAL_MS
            {
                // Keep the diagnostic count saturated instead of wrapping to zero.
                self.record_suppressed();
                return None;
            }

            match self.last_warn_ms.compare_exchange_weak(
                last_warn_ms,
                now_ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(self.suppressed.swap(0, Ordering::Relaxed)),
                Err(actual) => last_warn_ms = actual,
            }
        }
    }
}

fn warn_now_ms() -> u64 {
    u64::try_from(WARN_EPOCH.elapsed().as_millis()).unwrap_or(NEVER_WARNED - 1)
}

/// Internal per-client capacity for logical transaction/query-name pairs, not
/// a limit on accepted names.
pub(crate) const DEFAULT_QUERY_HANDLE_CACHE_CAPACITY: usize = 1000;
const TRANSACTION_HANDLES_QUERY_NAME: &str = "";

#[derive(Default)]
struct QueryHandleCacheEntry {
    transaction: Option<Arc<dynamic::QueryTransactionHandles>>,
    named: Option<Arc<dynamic::QueryNamedHandles>>,
    referenced: AtomicBool,
}

#[derive(Default)]
struct QueryHandleCacheInner {
    entries: HashMap<Arc<str>, HashMap<Arc<str>, QueryHandleCacheEntry>>,
    order: VecDeque<(Arc<str>, Arc<str>)>,
}

/// Bounded per-client cache for all transaction/query-name combinations.
///
/// Transaction terminal and common-operation handles share the `(name, "")`
/// entry. Named queries use their canonical pair, with an empty transaction name
/// outside named transactions. Eviction removes named children before their
/// transaction root, so a cached child never outlives that root. A later operation
/// builds an evicted valid name again with its original label value; no name is
/// remapped to an overflow bucket.
pub(crate) struct QueryHandleCache {
    inner: RwLock<QueryHandleCacheInner>,
    capacity: usize,
}

impl Default for QueryHandleCache {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_QUERY_HANDLE_CACHE_CAPACITY)
    }
}

impl QueryHandleCache {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(QueryHandleCacheInner::default()),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn transaction(
        &self,
        transaction_name: &str,
        build: impl FnOnce() -> Arc<dynamic::QueryTransactionHandles>,
    ) -> Arc<dynamic::QueryTransactionHandles> {
        self.get_or_insert(
            transaction_name,
            TRANSACTION_HANDLES_QUERY_NAME,
            |entry| entry.transaction.as_ref().map(Arc::clone),
            |entry, handles| entry.transaction = Some(handles),
            build,
        )
    }

    pub(crate) fn named(
        &self,
        transaction_name: &str,
        query_name: &str,
        build: impl FnOnce() -> Arc<dynamic::QueryNamedHandles>,
    ) -> Arc<dynamic::QueryNamedHandles> {
        self.get_or_insert(
            transaction_name,
            query_name,
            |entry| entry.named.as_ref().map(Arc::clone),
            |entry, handles| entry.named = Some(handles),
            build,
        )
    }

    fn get_or_insert<H>(
        &self,
        transaction_name: &str,
        query_name: &str,
        get: impl Fn(&QueryHandleCacheEntry) -> Option<Arc<H>>,
        set: impl FnOnce(&mut QueryHandleCacheEntry, Arc<H>),
        build: impl FnOnce() -> Arc<H>,
    ) -> Arc<H> {
        if let Some(entry) = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .get(transaction_name)
            .and_then(|queries| queries.get(query_name))
            && let Some(handles) = get(entry)
        {
            if !entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(true, Ordering::Relaxed);
            }
            return handles;
        }

        let mut cache = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = cache
            .entries
            .get(transaction_name)
            .and_then(|queries| queries.get(query_name))
            && let Some(handles) = get(entry)
        {
            if !entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(true, Ordering::Relaxed);
            }
            return handles;
        }

        let new_pair = cache
            .entries
            .get(transaction_name)
            .and_then(|queries| queries.get(query_name))
            .is_none();
        if new_pair
            && cache.order.len() >= self.capacity
            && !cache.evict_one(
                (query_name != TRANSACTION_HANDLES_QUERY_NAME).then_some(transaction_name),
            )
        {
            // A capacity-one cache can contain only the root needed by this named
            // query. Return an uncached child rather than evicting its root or
            // exceeding the pair budget.
            return build();
        }

        let transaction_key = Arc::<str>::from(transaction_name);
        let query_key = Arc::<str>::from(query_name);
        let handles = build();
        set(
            cache
                .entries
                .entry(Arc::clone(&transaction_key))
                .or_default()
                .entry(Arc::clone(&query_key))
                .or_default(),
            Arc::clone(&handles),
        );
        if new_pair {
            cache.order.push_back((transaction_key, query_key));
        }
        handles
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.assert_invariants()
    }

    #[cfg(test)]
    fn assert_invariants(&self) -> usize {
        let cache = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut ordered_pairs = std::collections::HashSet::with_capacity(cache.order.len());
        for (transaction_name, query_name) in &cache.order {
            let pair = (transaction_name.as_ref(), query_name.as_ref());
            assert!(
                ordered_pairs.insert(pair),
                "CLOCK order contains duplicate pair {pair:?}"
            );
            assert!(
                cache
                    .entries
                    .get(transaction_name.as_ref())
                    .is_some_and(|queries| queries.contains_key(query_name.as_ref())),
                "CLOCK order contains dangling pair {pair:?}"
            );
        }

        let mut entries_len = 0;
        for (transaction_name, queries) in &cache.entries {
            assert!(
                !queries.is_empty(),
                "cache contains empty transaction entry {transaction_name:?}"
            );
            for query_name in queries.keys() {
                entries_len += 1;
                let pair = (transaction_name.as_ref(), query_name.as_ref());
                assert!(
                    ordered_pairs.contains(&pair),
                    "cache map pair {pair:?} is missing from CLOCK order"
                );
            }
        }
        assert_eq!(
            entries_len,
            cache.order.len(),
            "cache map and CLOCK order must contain the same key pairs"
        );
        entries_len
    }

    #[cfg(test)]
    fn contains(&self, transaction_name: &str, query_name: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .get(transaction_name)
            .is_some_and(|queries| queries.contains_key(query_name))
    }

    #[cfg(test)]
    fn contains_transaction(&self, transaction_name: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .contains_key(transaction_name)
    }
}

impl QueryHandleCacheInner {
    fn evict_one(&mut self, protected_transaction: Option<&str>) -> bool {
        // CLOCK instead of LRU keeps hits under a read lock: they only set an
        // atomic flag and never reorder the queue. One eviction grants at most
        // one full round of second chances, then removes the next unreferenced pair.
        // A root with named children is protected, as is the root of a named pair
        // being inserted. Protected roots rotate without losing their reference bit.
        let candidates = self.order.len();
        for _ in 0..=candidates.saturating_mul(2) {
            let Some((transaction_name, query_name)) = self.order.pop_front() else {
                return false;
            };
            let is_protected_root = query_name.as_ref() == TRANSACTION_HANDLES_QUERY_NAME
                && (protected_transaction == Some(transaction_name.as_ref())
                    || self
                        .entries
                        .get(transaction_name.as_ref())
                        .is_some_and(|queries| queries.len() > 1));
            if is_protected_root {
                self.order.push_back((transaction_name, query_name));
                continue;
            }
            let Some(entry) = self
                .entries
                .get_mut(transaction_name.as_ref())
                .and_then(|queries| queries.get_mut(query_name.as_ref()))
            else {
                continue;
            };
            if entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(false, Ordering::Relaxed);
                self.order.push_back((transaction_name, query_name));
                continue;
            }

            let remove_transaction =
                if let Some(queries) = self.entries.get_mut(transaction_name.as_ref()) {
                    queries.remove(query_name.as_ref());
                    queries.is_empty()
                } else {
                    false
                };
            if remove_transaction {
                self.entries.remove(transaction_name.as_ref());
            }
            return true;
        }
        false
    }
}

/// Canonical borrowed label for `name`, with process-wide rate-limited warnings.
pub(crate) fn canonical_query_name(name: &str) -> &str {
    if is_valid_query_name(name) {
        return name;
    }
    canonical_query_name_at(name, warn_limiter_for(MetricNameKind::Query), warn_now_ms())
}

fn canonical_query_name_at<'a>(name: &'a str, limiter: &WarnLimiter, now_ms: u64) -> &'a str {
    if is_valid_query_name(name) {
        return name;
    }
    if let Some(suppressed) = limiter.should_warn(now_ms) {
        tracing::warn!(
            query_name = %query_name_for_log(name),
            suppressed,
            "invalid query name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`; {suppressed} warning(s) suppressed"
        );
    }
    INVALID_QUERY_NAME
}

/// Canonical borrowed label for a transaction name, with process-wide rate-limited warnings.
pub(crate) fn canonical_transaction_name(name: &str) -> &str {
    if is_valid_query_name(name) {
        return name;
    }
    canonical_transaction_name_at(
        name,
        warn_limiter_for(MetricNameKind::Transaction),
        warn_now_ms(),
    )
}

fn canonical_transaction_name_at<'a>(name: &'a str, limiter: &WarnLimiter, now_ms: u64) -> &'a str {
    if is_valid_query_name(name) {
        return name;
    }
    if let Some(suppressed) = limiter.should_warn(now_ms) {
        tracing::warn!(
            transaction_name = %query_name_for_log(name),
            suppressed,
            "invalid transaction name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`; {suppressed} warning(s) suppressed"
        );
    }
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
    use crate::client_metrics::DefaultMetricsRecorder;
    use crate::client_metrics::backend::NoopMetricsBackend;
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    fn transaction_handles(name: &str) -> Arc<dynamic::QueryTransactionHandles> {
        Arc::new(dynamic::QueryTransactionHandles {
            transaction_name: Arc::from(name),
            terminal: Default::default(),
            before_terminal_registration: None,
            operations: Default::default(),
            errors: Default::default(),
        })
    }

    fn named_handles(transaction_name: &str, query_name: &str) -> Arc<dynamic::QueryNamedHandles> {
        Arc::new(dynamic::QueryNamedHandles {
            transaction_name: Arc::from(transaction_name),
            query_name: Arc::from(query_name),
            operations: Default::default(),
            duration: crate::client_metrics::backend::noop_histogram(),
            errors: Default::default(),
            result_rows: crate::client_metrics::backend::noop_histogram(),
            result_bytes: crate::client_metrics::backend::noop_histogram(),
        })
    }

    #[test]
    fn query_handle_cache_gives_referenced_entry_a_second_chance() {
        let cache = QueryHandleCache::with_capacity(2);
        let first = cache.transaction("first", || transaction_handles("first"));
        cache.transaction("second", || transaction_handles("second"));

        assert!(Arc::ptr_eq(
            &first,
            &cache.transaction("first", || transaction_handles("first"))
        ));
        cache.transaction("third", || transaction_handles("third"));

        assert!(cache.contains("first", ""));
        assert!(!cache.contains("second", ""));
        assert!(cache.contains("third", ""));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn query_handle_cache_evicts_after_one_full_second_chance_round() {
        let cache = QueryHandleCache::with_capacity(2);
        cache.transaction("first", || transaction_handles("first"));
        cache.transaction("second", || transaction_handles("second"));
        cache.transaction("first", || transaction_handles("first"));
        cache.transaction("second", || transaction_handles("second"));

        cache.transaction("third", || transaction_handles("third"));

        assert!(!cache.contains("first", ""));
        assert!(cache.contains("second", ""));
        assert!(cache.contains("third", ""));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn query_handle_cache_evicts_named_child_before_transaction_root() {
        let cache = QueryHandleCache::with_capacity(2);
        let root = cache.transaction("transfer", || transaction_handles("transfer"));
        cache.named("transfer", "query", || named_handles("transfer", "query"));

        cache.transaction("other", || transaction_handles("other"));

        assert!(cache.contains("transfer", ""));
        assert!(!cache.contains("transfer", "query"));
        assert!(cache.contains("other", ""));
        assert!(Arc::ptr_eq(
            &root,
            &cache.transaction("transfer", || transaction_handles("transfer"))
        ));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn query_handle_cache_capacity_one_returns_uncached_named_child() {
        let cache = QueryHandleCache::with_capacity(1);
        let root = cache.transaction("transfer", || transaction_handles("transfer"));
        cache.transaction("transfer", || transaction_handles("transfer"));

        let first = cache.named("transfer", "query", || named_handles("transfer", "query"));
        let second = cache.named("transfer", "query", || named_handles("transfer", "query"));

        assert!(!Arc::ptr_eq(&first, &second));
        assert!(!cache.contains("transfer", "query"));
        assert!(Arc::ptr_eq(
            &root,
            &cache.transaction("transfer", || transaction_handles("transfer"))
        ));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn query_handle_cache_fully_referenced_ring_evicts_only_named_leaf() {
        let cache = QueryHandleCache::with_capacity(2);
        let root = cache.transaction("transfer", || transaction_handles("transfer"));
        cache.named("transfer", "query", || named_handles("transfer", "query"));
        cache.transaction("transfer", || transaction_handles("transfer"));
        cache.named("transfer", "query", || named_handles("transfer", "query"));

        cache.transaction("other", || transaction_handles("other"));

        assert!(Arc::ptr_eq(
            &root,
            &cache.transaction("transfer", || transaction_handles("transfer"))
        ));
        assert!(!cache.contains("transfer", "query"));
        assert!(cache.contains("other", ""));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn query_handle_cache_removes_empty_transaction_entries() {
        let cache = QueryHandleCache::with_capacity(1);
        cache.named("first", "query", || named_handles("first", "query"));
        assert!(cache.contains_transaction("first"));

        cache.named("second", "query", || named_handles("second", "query"));

        assert!(!cache.contains_transaction("first"));
        assert!(cache.contains_transaction("second"));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn query_handle_cache_concurrent_miss_builds_once() {
        const THREADS: usize = 8;
        let cache = Arc::new(QueryHandleCache::default());
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        let builds = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..THREADS {
            let cache = Arc::clone(&cache);
            let barrier = Arc::clone(&barrier);
            let builds = Arc::clone(&builds);
            tasks.push(std::thread::spawn(move || {
                barrier.wait();
                cache.transaction("shared", || {
                    builds.fetch_add(1, Ordering::SeqCst);
                    transaction_handles("shared")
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
        assert_eq!(cache.len(), 1);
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

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct RecordedWarning {
        name_field: String,
        name: String,
        suppressed: Option<u64>,
        message: String,
    }

    #[derive(Clone, Default)]
    struct WarningQueryNames(Arc<Mutex<Vec<RecordedWarning>>>);

    #[derive(Default)]
    struct QueryNameVisitor {
        name_field: Option<String>,
        name: Option<String>,
        suppressed: Option<u64>,
        message: Option<String>,
    }

    impl Visit for QueryNameVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            match field.name() {
                "query_name" | "transaction_name" => {
                    self.name_field = Some(field.name().to_owned());
                    self.name = Some(format!("{value:?}"));
                }
                "message" => self.message = Some(format!("{value:?}")),
                _ => {}
            }
        }

        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "suppressed" {
                self.suppressed = Some(value);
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
            if let (Some(name_field), Some(name)) = (visitor.name_field, visitor.name) {
                self.0.lock().unwrap().push(RecordedWarning {
                    name_field,
                    name,
                    suppressed: visitor.suppressed,
                    message: visitor.message.unwrap_or_default(),
                });
            }
        }
    }

    fn warning_events(record: impl FnOnce()) -> Vec<RecordedWarning> {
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

    fn warning_query_names(record: impl FnOnce()) -> Vec<String> {
        warning_events(record)
            .into_iter()
            .map(|warning| warning.name)
            .collect()
    }

    #[test]
    fn invalid_names_share_one_canonical_cache_entry() {
        let recorder = DefaultMetricsRecorder::with_backend(NoopMetricsBackend);
        for index in 0..DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            recorder.query_named_handles(None, &format!("query_{index}"));
        }
        let survivor = recorder.query_named_handles(None, "query_1");
        assert_eq!(
            recorder.names.dynamic.query_handles.len(),
            DEFAULT_QUERY_HANDLE_CACHE_CAPACITY
        );

        let first_invalid = recorder.query_named_handles(None, "Bad-Name");
        let second_invalid = recorder.query_named_handles(None, "Other-Bad-Name");
        assert!(
            Arc::ptr_eq(&first_invalid, &second_invalid),
            "all malformed names must share the canonical invalid entry"
        );
        assert_eq!(
            recorder.names.dynamic.query_handles.len(),
            DEFAULT_QUERY_HANDLE_CACHE_CAPACITY,
            "malformed names must not grow the cache beyond its capacity"
        );
        assert!(
            Arc::ptr_eq(&survivor, &recorder.query_named_handles(None, "query_1")),
            "repeated malformed names must not keep evicting valid entries"
        );
    }

    #[test]
    fn invalid_name_warning_truncates_query_name_at_a_utf8_boundary() {
        let limiter = WarnLimiter::new();
        let name = format!("a{}", "é".repeat(100));
        assert_eq!(name.len(), 201);
        assert!(
            !name.is_char_boundary(MAX_QUERY_NAME_BYTES),
            "the cut must fall inside a multi-byte character"
        );

        let query_names = warning_query_names(|| {
            canonical_query_name_at(&name, &limiter, 0);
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

    #[test]
    fn warn_limiter_emits_first_warning_immediately() {
        let limiter = WarnLimiter::new();

        assert_eq!(limiter.should_warn(0), Some(0));
    }

    #[test]
    fn warn_limiter_suppresses_within_window_and_reports_exact_count() {
        let limiter = WarnLimiter::new();
        assert_eq!(limiter.should_warn(0), Some(0));
        assert_eq!(limiter.should_warn(1), None);
        assert_eq!(limiter.should_warn(999), None);

        assert_eq!(limiter.should_warn(1_000), Some(2));
        assert_eq!(limiter.should_warn(1_000), None);
        assert_eq!(limiter.should_warn(2_000), Some(1));
    }

    #[test]
    fn warn_limiter_backward_clock_suppresses_without_underflow() {
        let limiter = WarnLimiter::new();
        assert_eq!(limiter.should_warn(1_000), Some(0));

        assert_eq!(limiter.should_warn(999), None);
        assert_eq!(limiter.should_warn(2_000), Some(1));
    }

    #[test]
    fn invalid_query_name_warning_reports_suppressed_count() {
        let limiter = WarnLimiter::new();
        let warnings = warning_events(|| {
            canonical_query_name_at("Bad-Name", &limiter, 0);
            canonical_query_name_at("Other-Bad-Name", &limiter, 1);
            canonical_query_name_at("Third-Bad-Name", &limiter, 999);
            canonical_query_name_at("After-Window", &limiter, 1_000);
        });

        assert_eq!(warnings.len(), 2, "only the window boundaries must warn");
        assert_eq!(warnings[0].name, "Bad-Name");
        assert_eq!(warnings[0].suppressed, Some(0));
        assert_eq!(warnings[1].name, "After-Window");
        assert_eq!(warnings[1].suppressed, Some(2));
        assert!(
            warnings[1].message.contains("2 warning(s) suppressed"),
            "the warning message must contain the exact suppressed count"
        );
    }

    #[test]
    fn production_warn_limiters_are_selected_by_metric_name_kind() {
        let query_limiter = warn_limiter_for(MetricNameKind::Query);
        let transaction_limiter = warn_limiter_for(MetricNameKind::Transaction);

        assert!(std::ptr::eq(query_limiter, &QUERY_NAME_WARN_LIMITER));
        assert!(std::ptr::eq(
            transaction_limiter,
            &TRANSACTION_NAME_WARN_LIMITER
        ));
        assert!(!std::ptr::eq(query_limiter, transaction_limiter));
    }

    #[test]
    fn query_and_transaction_warning_events_have_independent_counts() {
        let query_limiter = WarnLimiter::new();
        let transaction_limiter = WarnLimiter::new();
        let warnings = warning_events(|| {
            canonical_query_name_at("Bad-Query", &query_limiter, 0);
            canonical_transaction_name_at("Bad-Transaction", &transaction_limiter, 0);
            canonical_query_name_at("Suppressed-Query", &query_limiter, 1);
            canonical_transaction_name_at("Suppressed-Transaction-1", &transaction_limiter, 1);
            canonical_transaction_name_at("Suppressed-Transaction-2", &transaction_limiter, 2);
            canonical_query_name_at("Next-Query", &query_limiter, 1_000);
            canonical_transaction_name_at("Next-Transaction", &transaction_limiter, 1_000);
        });

        let observed: Vec<_> = warnings
            .iter()
            .map(|warning| {
                (
                    warning.name_field.as_str(),
                    warning.name.as_str(),
                    warning.suppressed,
                )
            })
            .collect();
        assert_eq!(
            observed,
            vec![
                ("query_name", "Bad-Query", Some(0)),
                ("transaction_name", "Bad-Transaction", Some(0)),
                ("query_name", "Next-Query", Some(1)),
                ("transaction_name", "Next-Transaction", Some(2)),
            ]
        );
    }

    #[test]
    fn warn_limiter_suppressed_count_saturates_at_u64_max() {
        let limiter = WarnLimiter::new();
        assert_eq!(limiter.should_warn(0), Some(0));
        limiter.suppressed.store(u64::MAX, Ordering::Relaxed);

        assert_eq!(limiter.should_warn(1), None);
        assert_eq!(limiter.should_warn(1_000), Some(u64::MAX));
    }

    #[test]
    fn suppressed_increment_retries_when_reset_happens_before_cas() {
        fn reset_suppressed(limiter: &WarnLimiter) {
            limiter.suppressed.swap(0, Ordering::Relaxed);
        }

        let mut limiter = WarnLimiter::new();
        limiter.before_suppressed_cas = Some(reset_suppressed);
        limiter.suppressed.store(u64::MAX, Ordering::Relaxed);

        limiter.record_suppressed();

        assert_eq!(
            limiter.suppressed.load(Ordering::Relaxed),
            1,
            "a reset between load and CAS must not lose the new suppression"
        );
    }

    #[test]
    fn concurrent_warn_limiter_selects_only_one_emitter_after_window() {
        const THREADS: usize = 16;
        let limiter = Arc::new(WarnLimiter::new());
        assert_eq!(limiter.should_warn(0), Some(0));
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        let mut tasks = Vec::new();
        for _ in 0..THREADS {
            let limiter = Arc::clone(&limiter);
            let barrier = Arc::clone(&barrier);
            tasks.push(std::thread::spawn(move || {
                barrier.wait();
                limiter.should_warn(1_000)
            }));
        }

        let decisions: Vec<_> = tasks
            .into_iter()
            .map(|task| task.join().expect("limiter thread must finish"))
            .collect();
        assert_eq!(
            decisions
                .iter()
                .filter(|decision| decision.is_some())
                .count(),
            1,
            "concurrent window expiry must select exactly one WARN emitter"
        );
        let emitted_with_first_group: u64 = decisions.into_iter().flatten().sum();
        let emitted_after_group = limiter
            .should_warn(2_000)
            .expect("the next window must emit");
        assert_eq!(
            emitted_with_first_group + emitted_after_group,
            (THREADS - 1) as u64,
            "every non-emitting call must be counted exactly once"
        );
    }
}
