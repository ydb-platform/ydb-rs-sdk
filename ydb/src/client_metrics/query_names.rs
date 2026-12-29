//! Caller-supplied query names and their bounded per-recorder handle cache.
//!
//! Names outside `[a-z0-9_]{1,64}` are recorded under `__invalid__`; every
//! valid name keeps its own series. Cache eviction removes only SDK-owned
//! handles: a later operation registers the name again with its original label.

use std::borrow::Cow;
#[cfg(test)]
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Instant;

use super::dynamic;

/// Fallback `query_name` label value for names outside `[a-z0-9_]{1,64}`.
const INVALID_QUERY_NAME: &str = "__invalid__";
/// Maximum valid name length and the logging truncation threshold, in bytes.
const MAX_QUERY_NAME_BYTES: usize = 64;
/// Minimum interval between emitted warnings of one limiter, in milliseconds.
const WARN_INTERVAL_MS: u64 = 1_000;
/// Sentinel in the `now_ms` timestamp domain (`u64::MAX`) meaning "never warned";
/// `warn_now_ms` never produces it, even on clock overflow.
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
    #[cfg(test)]
    if let Some(limiter) = test_warn_limiter_override(kind) {
        return limiter;
    }
    match kind {
        MetricNameKind::Query => &QUERY_NAME_WARN_LIMITER,
        MetricNameKind::Transaction => &TRANSACTION_NAME_WARN_LIMITER,
    }
}

#[cfg(test)]
thread_local! {
    static TEST_QUERY_WARN_LIMITER: Cell<Option<&'static WarnLimiter>> = const { Cell::new(None) };
    static TEST_TRANSACTION_WARN_LIMITER: Cell<Option<&'static WarnLimiter>> =
        const { Cell::new(None) };
    static TEST_WARN_NOW_MS: Cell<Option<u64>> = const { Cell::new(None) };
}

#[cfg(test)]
fn test_warn_limiter_override(kind: MetricNameKind) -> Option<&'static WarnLimiter> {
    match kind {
        MetricNameKind::Query => TEST_QUERY_WARN_LIMITER.with(Cell::get),
        MetricNameKind::Transaction => TEST_TRANSACTION_WARN_LIMITER.with(Cell::get),
    }
}

struct WarnLimiter {
    last_warn_ms: AtomicU64,
    suppressed: AtomicU64,
    #[cfg(test)]
    before_suppressed_cas: Option<fn(&WarnLimiter)>,
    #[cfg(test)]
    before_last_warn_cas: Option<fn(&WarnLimiter, u64)>,
}

impl WarnLimiter {
    const fn new() -> Self {
        Self {
            last_warn_ms: AtomicU64::new(NEVER_WARNED),
            suppressed: AtomicU64::new(0),
            #[cfg(test)]
            before_suppressed_cas: None,
            #[cfg(test)]
            before_last_warn_cas: None,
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

    /// Checks the rate limit at `now_ms` and mutates state via interior mutability:
    /// on an allowed emission it advances `last_warn_ms` and resets `suppressed`,
    /// returning the prior suppressed count; within a window it only increments
    /// `suppressed` and returns `None`.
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

            #[cfg(test)]
            if let Some(hook) = self.before_last_warn_cas {
                hook(self, now_ms);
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
    #[cfg(test)]
    if let Some(now_ms) = TEST_WARN_NOW_MS.with(Cell::get) {
        return now_ms;
    }
    // Clamp to the largest timestamp below the sentinel so clock overflow cannot
    // produce NEVER_WARNED (which would mark the limiter as never having warned).
    u64::try_from(WARN_EPOCH.elapsed().as_millis()).unwrap_or(NEVER_WARNED - 1)
}

/// Internal per-client capacity for logical transaction/query-name pairs, not
/// a limit on accepted names.
pub(crate) const DEFAULT_QUERY_HANDLE_CACHE_CAPACITY: usize = 1000;
/// Reserved `query_name` key for a transaction root: `""` in `query_name` is always
/// the root pair, while named query pairs have a non-empty `query_name`.
const TRANSACTION_HANDLES_QUERY_NAME: &str = "";
/// Ring probes per candidate during one eviction: two traversals cover one full
/// round of second chances for every referenced candidate before eviction.
const CLOCK_PROBES_PER_CANDIDATE: usize = 2;

type QueryPairKey = (Arc<str>, Arc<str>);

/// One cache pair: a root entry keyed by `(transaction_name, "")` populates
/// `transaction` and leaves `named` unset; a named child keyed by a non-empty
/// `query_name` populates `named` and leaves `transaction` unset.
#[derive(Default)]
struct QueryHandleCacheEntry {
    transaction: Option<Arc<dynamic::QueryTransactionHandles>>,
    named: Option<Arc<dynamic::QueryNamedHandles>>,
    referenced: AtomicBool,
}

#[derive(Default)]
struct QueryHandleCacheInner {
    entries: HashMap<Arc<str>, HashMap<Arc<str>, QueryHandleCacheEntry>>,
    order: VecDeque<QueryPairKey>,
}

#[cfg(test)]
type AfterWriteLockHook = Arc<dyn Fn(&mut QueryHandleCacheInner, &str, &str) + Send + Sync>;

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
    #[cfg(test)]
    after_write_lock: Option<AfterWriteLockHook>,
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
            #[cfg(test)]
            after_write_lock: None,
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

    // Unlike dynamic::cached_in, this cache also maintains CLOCK capacity eviction
    // with reference bits and root protection, so cached_in's plain map insert does not fit.
    fn get_or_insert<H>(
        &self,
        transaction_name: &str,
        query_name: &str,
        get: impl Fn(&QueryHandleCacheEntry) -> Option<Arc<H>>,
        set: impl FnOnce(&mut QueryHandleCacheEntry, Arc<H>),
        build: impl FnOnce() -> Arc<H>,
    ) -> Arc<H> {
        {
            let cache = self
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = cache.get_entry(transaction_name, query_name)
                && let Some(handles) = get(entry)
            {
                if !entry.referenced.load(Ordering::Relaxed) {
                    entry.referenced.store(true, Ordering::Relaxed);
                }
                return handles;
            }
        }

        let mut cache = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        #[cfg(test)]
        if let Some(hook) = &self.after_write_lock {
            hook(&mut cache, transaction_name, query_name);
        }
        if let Some(entry) = cache.get_entry(transaction_name, query_name)
            && let Some(handles) = get(entry)
        {
            if !entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(true, Ordering::Relaxed);
            }
            return handles;
        }

        let new_pair = cache.get_entry(transaction_name, query_name).is_none();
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
    fn get_entry(
        &self,
        transaction_name: &str,
        query_name: &str,
    ) -> Option<&QueryHandleCacheEntry> {
        self.entries
            .get(transaction_name)
            .and_then(|queries| queries.get(query_name))
    }

    fn evict_one(&mut self, protected_transaction: Option<&str>) -> bool {
        // CLOCK instead of LRU keeps hits under a read lock: they only set an
        // atomic flag and never reorder the queue. One eviction grants at most
        // one full round of second chances, then removes the next unreferenced pair.
        // A root with named children is protected, as is the root of a named pair
        // being inserted. Protected roots rotate without losing their reference bit.
        let candidates = self.order.len();
        for _ in 0..=candidates.saturating_mul(CLOCK_PROBES_PER_CANDIDATE) {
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
            // `order` and `entries` are maintained together under one write lock;
            // a stale queue key (if ever introduced) is safely dropped from CLOCK.
            let Some(queries) = self.entries.get_mut(transaction_name.as_ref()) else {
                continue;
            };
            let Some(entry) = queries.get_mut(query_name.as_ref()) else {
                continue;
            };
            if entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(false, Ordering::Relaxed);
                self.order.push_back((transaction_name, query_name));
                continue;
            }

            queries.remove(query_name.as_ref());
            let remove_transaction = queries.is_empty();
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

/// Validates `name` and, when invalid, consults the limiter once. Returns `Ok(name)`
/// for valid names, `Err(Some(suppressed))` when an invalid name should warn now,
/// and `Err(None)` when an invalid name is rate-limited in this window.
fn check_name_warning<'a>(
    name: &'a str,
    limiter: &WarnLimiter,
    now_ms: u64,
) -> Result<&'a str, Option<u64>> {
    if is_valid_query_name(name) {
        return Ok(name);
    }
    Err(limiter.should_warn(now_ms))
}

fn canonical_query_name_at<'a>(name: &'a str, limiter: &WarnLimiter, now_ms: u64) -> &'a str {
    match check_name_warning(name, limiter, now_ms) {
        Ok(valid) => valid,
        Err(Some(suppressed)) => {
            tracing::warn!(
                query_name = %query_name_for_log(name),
                suppressed,
                "invalid query name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`; {suppressed} warning(s) suppressed"
            );
            INVALID_QUERY_NAME
        }
        Err(None) => INVALID_QUERY_NAME,
    }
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
    match check_name_warning(name, limiter, now_ms) {
        Ok(valid) => valid,
        Err(Some(suppressed)) => {
            tracing::warn!(
                transaction_name = %query_name_for_log(name),
                suppressed,
                "invalid transaction name: expected [a-z0-9_]{{1,64}}; using `{INVALID_QUERY_NAME}`; {suppressed} warning(s) suppressed"
            );
            INVALID_QUERY_NAME
        }
        Err(None) => INVALID_QUERY_NAME,
    }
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
            before_terminal_handles: None,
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
    fn query_handle_cache_referenced_root_survives_new_name_stream() {
        let cache = QueryHandleCache::default();
        let active = cache.transaction("active", || transaction_handles("active"));
        // Mark the pair referenced on a read hit so CLOCK grants it a second chance.
        assert!(Arc::ptr_eq(
            &active,
            &cache.transaction("active", || transaction_handles("active"))
        ));

        for index in 0..DEFAULT_QUERY_HANDLE_CACHE_CAPACITY {
            cache.transaction(&format!("stream_{index}"), || transaction_handles("stream"));
        }

        assert_eq!(
            cache.len(),
            DEFAULT_QUERY_HANDLE_CACHE_CAPACITY,
            "cache must stay within capacity after a full-cache stream of new names"
        );
        assert!(cache.contains("active", ""));
        assert!(
            Arc::ptr_eq(
                &active,
                &cache.transaction("active", || transaction_handles("active"))
            ),
            "referenced active root must survive a full stream of new names"
        );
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
    fn query_handle_cache_write_lock_recheck_reuses_concurrently_inserted_entry() {
        let mut cache = QueryHandleCache::with_capacity(2);
        assert_eq!(cache.len(), 0);

        let inserted = transaction_handles("shared");
        let hook_handles = Arc::clone(&inserted);
        cache.after_write_lock = Some(Arc::new(move |inner, transaction_name, query_name| {
            if transaction_name == "shared"
                && query_name == TRANSACTION_HANDLES_QUERY_NAME
                && !inner.entries.contains_key(transaction_name)
            {
                let entry = QueryHandleCacheEntry {
                    transaction: Some(Arc::clone(&hook_handles)),
                    ..Default::default()
                };
                inner
                    .entries
                    .entry(Arc::from(transaction_name))
                    .or_default()
                    .insert(Arc::from(query_name), entry);
                inner
                    .order
                    .push_back((Arc::from(transaction_name), Arc::from(query_name)));
            }
        }));

        let mut builds = 0;
        let returned = cache.transaction("shared", || {
            builds += 1;
            transaction_handles("shared")
        });

        assert!(Arc::ptr_eq(&returned, &inserted));
        assert_eq!(
            builds, 0,
            "recheck under the write lock must reuse the concurrently inserted handles"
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
        assert_eq!(limiter.should_warn(WARN_INTERVAL_MS - 1), None);

        assert_eq!(limiter.should_warn(WARN_INTERVAL_MS), Some(2));
        assert_eq!(limiter.should_warn(WARN_INTERVAL_MS), None);
        assert_eq!(limiter.should_warn(2 * WARN_INTERVAL_MS), Some(1));
    }

    #[test]
    fn warn_limiter_backward_clock_suppresses_without_underflow() {
        let limiter = WarnLimiter::new();
        assert_eq!(limiter.should_warn(WARN_INTERVAL_MS), Some(0));

        assert_eq!(limiter.should_warn(WARN_INTERVAL_MS - 1), None);
        assert_eq!(limiter.should_warn(2 * WARN_INTERVAL_MS), Some(1));
    }

    #[test]
    fn invalid_query_name_warning_reports_suppressed_count() {
        let limiter = WarnLimiter::new();
        let warnings = warning_events(|| {
            canonical_query_name_at("Bad-Name", &limiter, 0);
            canonical_query_name_at("Other-Bad-Name", &limiter, 1);
            canonical_query_name_at("Third-Bad-Name", &limiter, WARN_INTERVAL_MS - 1);
            canonical_query_name_at("After-Window", &limiter, WARN_INTERVAL_MS);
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
            .should_warn(2 * WARN_INTERVAL_MS)
            .expect("the next window must emit");
        assert_eq!(
            emitted_with_first_group + emitted_after_group,
            (THREADS - 1) as u64,
            "every non-emitting call must be counted exactly once"
        );
    }

    #[test]
    fn should_warn_rechecks_window_after_failed_cas_updates_last_warn_ms() {
        fn store_now_ms_as_last_warn(limiter: &WarnLimiter, now_ms: u64) {
            limiter.last_warn_ms.store(now_ms, Ordering::Relaxed);
        }

        let mut limiter = WarnLimiter::new();
        assert_eq!(limiter.should_warn(0), Some(0));

        limiter.before_last_warn_cas = Some(store_now_ms_as_last_warn);
        assert_eq!(
            limiter.should_warn(WARN_INTERVAL_MS),
            None,
            "a concurrent window advance applied before CAS must suppress this caller"
        );

        limiter.before_last_warn_cas = None;
        assert_eq!(
            limiter.should_warn(2 * WARN_INTERVAL_MS),
            Some(1),
            "the single suppressed call must be reported in the next window"
        );
    }

    struct WarnOverrideGuard;

    impl WarnOverrideGuard {
        fn new(now_ms: u64) -> Self {
            TEST_QUERY_WARN_LIMITER.with(|cell| cell.set(Some(test_warn_limiter())));
            TEST_TRANSACTION_WARN_LIMITER.with(|cell| cell.set(Some(test_warn_limiter())));
            TEST_WARN_NOW_MS.with(|cell| cell.set(Some(now_ms)));
            Self
        }
    }

    impl Drop for WarnOverrideGuard {
        fn drop(&mut self) {
            TEST_QUERY_WARN_LIMITER.with(|cell| cell.set(None));
            TEST_TRANSACTION_WARN_LIMITER.with(|cell| cell.set(None));
            TEST_WARN_NOW_MS.with(|cell| cell.set(None));
        }
    }

    fn test_warn_limiter() -> &'static WarnLimiter {
        Box::leak(Box::new(WarnLimiter::new()))
    }

    fn set_test_now_ms(now_ms: u64) {
        TEST_WARN_NOW_MS.with(|cell| cell.set(Some(now_ms)));
    }

    fn warning_tuples(warnings: &[RecordedWarning]) -> Vec<(&str, &str, Option<u64>)> {
        warnings
            .iter()
            .map(|warning| {
                (
                    warning.name_field.as_str(),
                    warning.name.as_str(),
                    warning.suppressed,
                )
            })
            .collect()
    }

    fn assert_wrapper_rate_limits(canonicalize: fn(&str) -> &str, field_name: &str) {
        let _guard = WarnOverrideGuard::new(0);
        let warnings = warning_events(|| {
            assert_eq!(canonicalize("Bad-Name"), INVALID_QUERY_NAME);
            set_test_now_ms(500);
            assert_eq!(canonicalize("Suppressed-Name"), INVALID_QUERY_NAME);
            set_test_now_ms(1_000);
            assert_eq!(canonicalize("After-Window-Name"), INVALID_QUERY_NAME);
        });

        assert_eq!(
            warning_tuples(&warnings),
            vec![
                (field_name, "Bad-Name", Some(0)),
                (field_name, "After-Window-Name", Some(1)),
            ]
        );
    }

    #[test]
    fn canonical_query_name_wrapper_rate_limits_with_injected_time() {
        assert_wrapper_rate_limits(canonical_query_name, "query_name");
    }

    #[test]
    fn canonical_transaction_name_wrapper_rate_limits_with_injected_time() {
        assert_wrapper_rate_limits(canonical_transaction_name, "transaction_name");
    }

    #[test]
    fn canonical_name_wrappers_use_independent_limiters() {
        {
            let _guard = WarnOverrideGuard::new(0);
            let warnings = warning_events(|| {
                canonical_query_name("Bad-Query-0");
                canonical_transaction_name("Bad-Transaction-0");
            });
            assert_eq!(
                warning_tuples(&warnings),
                vec![
                    ("query_name", "Bad-Query-0", Some(0)),
                    ("transaction_name", "Bad-Transaction-0", Some(0)),
                ]
            );
        }

        // An already-warned limiter of one kind suppresses only warnings of that kind.
        let cases = [
            (
                canonical_query_name as fn(&str) -> &str,
                "query_name",
                canonical_transaction_name as fn(&str) -> &str,
                "transaction_name",
            ),
            (
                canonical_transaction_name as fn(&str) -> &str,
                "transaction_name",
                canonical_query_name as fn(&str) -> &str,
                "query_name",
            ),
        ];
        for (first_fn, first_field, second_fn, second_field) in cases {
            let _guard = WarnOverrideGuard::new(0);
            let first_input = format!("Bad-{first_field}-first");
            let suppressed_input = format!("Suppressed-{first_field}-500");
            let other_input = format!("Other-{second_field}-500");

            let first = warning_events(|| {
                first_fn(&first_input);
            });
            assert_eq!(
                warning_tuples(&first),
                vec![(first_field, first_input.as_str(), Some(0))]
            );

            let second = warning_events(|| {
                set_test_now_ms(500);
                first_fn(&suppressed_input);
                second_fn(&other_input);
            });
            assert_eq!(
                warning_tuples(&second),
                vec![(second_field, other_input.as_str(), Some(0))]
            );
        }
    }

    #[test]
    fn canonical_name_wrappers_do_not_warn_for_valid_names() {
        let _guard = WarnOverrideGuard::new(0);

        let warnings = warning_events(|| {
            for now_ms in [0, 500, 1_000] {
                set_test_now_ms(now_ms);
                assert_eq!(canonical_query_name("valid_query_1"), "valid_query_1");
                assert_eq!(canonical_transaction_name("valid_tx_1"), "valid_tx_1");
            }
        });

        assert!(warnings.is_empty(), "valid names must never warn");
    }
}
