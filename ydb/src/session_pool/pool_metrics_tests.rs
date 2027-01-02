//! Tests for the synchronous session pool metrics (issue #267, section 5).
//!
//! Gauges are re-emitted from pool counters at every mutation site. The property
//! test drives a randomized acquire/return/drop sequence and checks the recorded
//! values against a ledger derived from the operations themselves — an oracle
//! independent of the pool's internal accounting (gauges are emitted from
//! `SessionPool::stats()`, so comparing them against `stats()` alone would be
//! circular). The `stats()` comparison is kept as a secondary invariant: it catches
//! mutation sites that forgot to re-emit the gauges at all.

use std::time::Duration;

use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

use crate::client_metrics::test_recorder::TestRecorder;
use crate::session_pool::{SessionPool, SessionPoolLease, SessionPoolSettings};
use std::sync::Arc;

fn bench_pool(settings: SessionPoolSettings) -> (SessionPool, Arc<TestRecorder>) {
    let recorder = Arc::new(TestRecorder::new());
    let pool = SessionPool::new_explicit_bench_with_metrics(settings, recorder.clone());
    (pool, recorder)
}

fn gauge(recorder: &TestRecorder, name: &str, state: &str) -> f64 {
    recorder.gauge_value_with_label(name, "ydb.query.session.state", state)
}

fn close_count(recorder: &TestRecorder, reason: &str) -> u64 {
    let name = crate::client_metrics::test_recorder::session_pool_close_family(reason);
    recorder.counter_value_with_label(name, "reason", reason)
}

async fn wait_for_pending(recorder: &TestRecorder) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while recorder.gauge_value("ydb.query.session.acquire.pending") != 1.0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("waiter must become pending before the shared deadline");
}

fn assert_pending_refresh_is_idempotent(recorder: &TestRecorder) {
    let observations = recorder.gauge_observations("ydb.query.session.acquire.pending");
    assert!(
        observations.len() >= 3,
        "pending wait and two final refreshes must be recorded, got {observations:?}"
    );
    let tail = &observations[observations.len() - 3..];
    assert_eq!(
        tail,
        &[1.0, 0.0, 0.0],
        "the pending guard must clear the gauge and the permit guard must repeat a zero delta"
    );
}

/// Expected metric state computed from the test's own operations, independent of
/// the pool's internal counters.
#[derive(Default)]
struct Ledger {
    idle: f64,
    active: f64,
    closed_pool_full: u64,
    closed_bad: u64,
    closed_shutdown: u64,
    created: u64,
}

impl Ledger {
    fn closed(&self, reason: &str) -> u64 {
        match reason {
            "pool_full" => self.closed_pool_full,
            "bad_session" => self.closed_bad,
            "pool_graceful_shutdown" => self.closed_shutdown,
            _ => 0,
        }
    }
}

/// Assert the recorded metrics match the operation ledger.
fn assert_matches_ledger(recorder: &TestRecorder, ledger: &Ledger, limit: usize) {
    assert_eq!(
        gauge(recorder, "ydb.query.session.count", "idle"),
        ledger.idle,
        "idle gauge must match the operation ledger"
    );
    assert_eq!(
        gauge(recorder, "ydb.query.session.count", "used"),
        ledger.active,
        "active gauge must match the operation ledger"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.creating"),
        0.0,
        "creating gauge must be zero between operations"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "pending gauge must be zero: the ledger allows no concurrent waiters"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.max"),
        limit as f64,
        "size limit gauge must match the configured limit"
    );
    assert_eq!(
        recorder.counter_value("ydb.query.session.created"),
        ledger.created,
        "created sessions must exactly match the operation ledger"
    );
    for reason in crate::client_metrics::SessionPoolCloseReason::LABELS {
        assert_eq!(
            close_count(recorder, reason),
            ledger.closed(reason),
            "{reason} closes must exactly match the operation ledger"
        );
    }
    assert_eq!(
        recorder.counter_value("ydb.query.session.closed"),
        ledger.closed_bad + ledger.closed_shutdown,
        "canonical closes must exactly match the independent close-reason ledger"
    );
    assert_eq!(
        recorder.counter_value("ydb.query.session.retired"),
        ledger.closed_pool_full,
        "retired sessions must exactly match the independent close-reason ledger"
    );
}

/// Assert the recorded gauges exactly match the pool's own stats snapshot.
fn assert_gauges_match_stats(pool: &SessionPool, recorder: &TestRecorder) {
    let stats = pool.stats();
    assert_eq!(
        gauge(recorder, "ydb.query.session.count", "idle"),
        stats.idle as f64,
        "idle gauge must match stats().idle"
    );
    assert_eq!(
        gauge(recorder, "ydb.query.session.count", "used"),
        stats.in_use as f64,
        "active gauge must match stats().in_use"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.creating"),
        stats.create_in_progress as f64,
        "creating gauge must match stats().create_in_progress"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.max"),
        stats.limit as f64,
        "size limit gauge must match the configured limit"
    );
}

#[test]
fn pool_creation_emits_limit_gauge() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(7));
    assert_eq!(recorder.gauge_value("ydb.query.session.max"), 7.0);
    assert_gauges_match_stats(&pool, &recorder);
}

#[tokio::test]
async fn acquire_return_and_drop_keep_gauges_in_sync() {
    let limit = 4;
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(limit));

    let idle_obs_before = recorder
        .gauge_observations_with_label("ydb.query.session.count", "ydb.query.session.state", "idle")
        .len();
    let used_obs_before = recorder
        .gauge_observations_with_label("ydb.query.session.count", "ydb.query.session.state", "used")
        .len();
    let first_lease = pool.acquire_explicit().await.expect("first acquire");
    first_lease.return_to_pool();
    let reused_lease = pool.acquire_explicit().await.expect("reuse acquire");
    drop(reused_lease);
    let idle_obs = recorder.gauge_observations_with_label(
        "ydb.query.session.count",
        "ydb.query.session.state",
        "idle",
    );
    let used_obs = recorder.gauge_observations_with_label(
        "ydb.query.session.count",
        "ydb.query.session.state",
        "used",
    );
    // Pin exact observation tails, not only final sums: idle reuse emits 1.0 -> 0.0
    // and the abnormal drop leaves used at a single 1.0 -> 0.0 without double-counting.
    assert_eq!(
        &idle_obs[idle_obs_before..],
        &[0.0, 0.0, 0.0, 1.0, 0.0, 0.0],
        "idle observations must show one return to idle and one reuse without extra increments"
    );
    assert_eq!(
        &used_obs[used_obs_before..],
        &[0.0, 1.0, 1.0, 0.0, 1.0, 0.0],
        "used observations must end at 0.0 after one reuse and one abnormal drop"
    );

    let mut held = Vec::new();
    let mut ledger = Ledger {
        idle: 0.0,
        active: 0.0,
        closed_pool_full: 0,
        closed_bad: 1,
        closed_shutdown: 0,
        created: 1,
    };
    let mut acquire_calls = 2u64;
    let mut rng = StdRng::seed_from_u64(42);
    for _step in 0..200 {
        match rng.gen_range(0..3) {
            0 | 1 if held.len() < limit => {
                let lease = pool
                    .acquire_explicit()
                    .await
                    .expect("bench pool acquire must succeed");
                held.push(lease);
                ledger.active += 1.0;
                // Reuse moves a session from idle instead of creating one.
                if ledger.idle > 0.0 {
                    ledger.idle -= 1.0;
                } else {
                    ledger.created += 1;
                }
                acquire_calls += 1;
            }
            _ if !held.is_empty() => {
                let index = rng.gen_range(0..held.len());
                let lease = held.swap_remove(index);
                match rng.gen_range(0..2) {
                    // Normal return: idle if there is room, closed as overflow otherwise.
                    0 => {
                        lease.return_to_pool();
                        ledger.active -= 1.0;
                        if ledger.idle < limit as f64 {
                            ledger.idle += 1.0;
                        } else {
                            ledger.closed_pool_full += 1;
                        }
                    }
                    // Abnormal drop: session is discarded and counted as bad.
                    _ => {
                        drop(lease);
                        ledger.active -= 1.0;
                        ledger.closed_bad += 1;
                    }
                }
            }
            _ => {}
        }
        // The ledger is the independent oracle; the stats() comparison additionally
        // catches mutation sites that forgot to re-emit the gauges.
        assert_matches_ledger(&recorder, &ledger, limit);
        assert_gauges_match_stats(&pool, &recorder);
    }

    // Drain all held leases so the pool is quiescent, then verify once more.
    for lease in held {
        lease.return_to_pool();
        ledger.active -= 1.0;
        if ledger.idle < limit as f64 {
            ledger.idle += 1.0;
        } else {
            ledger.closed_pool_full += 1;
        }
    }
    assert_matches_ledger(&recorder, &ledger, limit);
    assert_gauges_match_stats(&pool, &recorder);
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "no acquirer may stay pending after the sequence"
    );

    // Every acquire attempt in the sequence was successful.
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.acquire.completed", "result", "ok"),
        acquire_calls,
        "acquire counter must cover all attempts"
    );

    ledger.closed_shutdown += ledger.idle as u64;
    ledger.idle = 0.0;
    drop(pool);
    assert_eq!(recorder.gauge_value("ydb.query.session.count"), 0.0);
    assert_eq!(recorder.gauge_value("ydb.query.session.max"), 0.0);
    assert_eq!(
        recorder.counter_value("ydb.query.session.created"),
        ledger.created,
        "pool teardown must preserve the exact created count"
    );
    for reason in crate::client_metrics::SessionPoolCloseReason::LABELS {
        assert_eq!(close_count(&recorder, reason), ledger.closed(reason));
    }
    assert_eq!(
        recorder.counter_value("ydb.query.session.closed")
            + recorder.counter_value("ydb.query.session.retired"),
        ledger.created,
        "pool teardown must account for every independently counted created session"
    );
}

#[tokio::test]
async fn acquire_timeout_counts_timeout_and_clears_pending() {
    let (pool, recorder) = bench_pool(
        SessionPoolSettings::new()
            .with_limit(1)
            .with_acquire_timeout(Duration::from_millis(50)),
    );

    let lease = pool
        .acquire_explicit()
        .await
        .expect("first acquire on empty pool must succeed");
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "immediate acquire must not stay pending"
    );
    assert!(
        recorder
            .gauge_observations("ydb.query.session.acquire.pending")
            .iter()
            .all(|value| *value == 0.0),
        "a fast-path acquire must never increment pending"
    );

    let result = pool.acquire_explicit().await;
    assert!(result.is_err(), "acquire at capacity must time out");

    assert_eq!(
        recorder.counter_value_with_label(
            "ydb.query.session.acquire.completed",
            "result",
            "timeout"
        ),
        1,
        "the timed-out acquire must be counted as timeout"
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "pending gauge must return to zero after the timeout"
    );
    assert_pending_refresh_is_idempotent(&recorder);
    assert_gauges_match_stats(&pool, &recorder);

    let _ = lease;
}

type PendingWaiter = tokio::task::JoinHandle<crate::YdbResult<SessionPoolLease>>;

async fn lease_with_pending_waiter() -> (
    SessionPool,
    Arc<TestRecorder>,
    SessionPoolLease,
    PendingWaiter,
) {
    let (pool, recorder) = bench_pool(
        SessionPoolSettings::new()
            .with_limit(1)
            .with_acquire_timeout(Duration::from_secs(10)),
    );
    let lease = pool
        .acquire_explicit()
        .await
        .expect("first acquire on empty pool must succeed");
    let waiter_pool = pool.clone();
    let waiter = tokio::spawn(async move { waiter_pool.acquire_explicit().await });

    wait_for_pending(&recorder).await;
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        1.0,
        "a blocked acquirer must be visible in the pending gauge"
    );
    (pool, recorder, lease, waiter)
}

fn assert_waiter_outcome_recorded(pool: &SessionPool, recorder: &TestRecorder, outcome: &str) {
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "pending gauge must clear after the waiter finishes"
    );
    assert_eq!(
        recorder
            .counter_value_with_label("ydb.query.session.acquire.completed", "result", outcome,),
        1,
        "the waiter outcome must be recorded once as {outcome}"
    );
    assert_eq!(
        recorder.counter_value("ydb.query.session.acquire.completed"),
        2,
        "successful first acquire and finished waiter must each be recorded once"
    );
    assert_pending_refresh_is_idempotent(recorder);
    assert_gauges_match_stats(pool, recorder);
}

#[tokio::test]
async fn pending_gauge_tracks_waiters_while_blocked() {
    let (pool, recorder, lease, waiter) = lease_with_pending_waiter().await;

    // Returning the first lease unblocks the waiter.
    lease.return_to_pool();
    let waited = waiter
        .await
        .expect("waiter task must not panic")
        .expect("waiter must acquire after release");
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0,
        "pending gauge must return to zero after unblocking"
    );
    waited.return_to_pool();
    assert_gauges_match_stats(&pool, &recorder);
}

#[tokio::test]
async fn cancelled_acquire_records_cancelled_and_clears_pending() {
    let (pool, recorder, _lease, waiter) = lease_with_pending_waiter().await;

    waiter.abort();
    let error = waiter.await.err().expect("waiter task must be cancelled");
    assert!(error.is_cancelled());

    assert_waiter_outcome_recorded(&pool, &recorder, "cancelled");
}

#[tokio::test]
async fn closed_acquire_records_error_and_clears_pending() {
    let (pool, recorder, lease, waiter) = lease_with_pending_waiter().await;

    pool.close_acquires_for_metrics_tests();
    let error = waiter
        .await
        .expect("waiter task must not panic")
        .err()
        .expect("closing the semaphore must fail the waiting acquire");
    assert!(
        matches!(&error, crate::YdbError::Transport(message) if message.contains("session pool closed")),
        "closed pool must surface Transport(\"session pool closed\"), got {error:?}"
    );
    assert!(error.to_string().contains("session pool closed"));

    assert_waiter_outcome_recorded(&pool, &recorder, "error");

    lease.return_to_pool();
    assert_gauges_match_stats(&pool, &recorder);
}

#[tokio::test]
async fn create_failure_releases_permit_before_gauge_update() {
    let recorder = Arc::new(TestRecorder::new());
    let pool = SessionPool::new_explicit_bench_with_metrics_and_create_failures(
        SessionPoolSettings::new().with_limit(1),
        recorder.clone(),
        1,
    );

    let result = pool.acquire_explicit().await;
    assert!(result.is_err(), "injected create failure must surface");
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "used"), 0.0);
    assert_eq!(recorder.gauge_value("ydb.query.session.creating"), 0.0);
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.acquire.completed", "result", "error"),
        1
    );
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0
    );
    assert_gauges_match_stats(&pool, &recorder);
}

#[tokio::test]
async fn session_creates_are_counted_and_measured() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(2));

    let first = pool.acquire_explicit().await.expect("create first session");
    let second = pool
        .acquire_explicit()
        .await
        .expect("create second session");

    assert_eq!(
        recorder.counter_value("ydb.query.session.created"),
        2,
        "each created session must be counted"
    );
    let observations = recorder.histogram_observations("ydb.query.session.create_time");
    assert_eq!(
        observations.len(),
        2,
        "each successful create must record a duration"
    );

    drop(first);
    drop(second);
}

#[tokio::test]
async fn close_reasons_are_recorded() {
    // usage_limit: session closed on return after reaching the use limit.
    let (pool, recorder) = bench_pool(
        SessionPoolSettings::new()
            .with_limit(1)
            .with_item_usage_limit(1),
    );
    let lease = pool.acquire_explicit().await.expect("acquire");
    lease.return_to_pool();
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.retired", "reason", "usage_limit"),
        1,
        "session closed at the usage limit must be counted"
    );

    // max_age: session lifetime expiry is distinct from the use-count limit.
    let (pool, recorder) = bench_pool(
        SessionPoolSettings::new()
            .with_limit(1)
            .with_item_usage_ttl(Duration::from_millis(30)),
    );
    let lease = pool.acquire_explicit().await.expect("acquire");
    tokio::time::sleep(Duration::from_millis(60)).await;
    lease.return_to_pool();
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.retired", "reason", "max_age"),
        1,
        "session closed at its lifetime limit must be counted as max_age"
    );
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.retired", "reason", "usage_limit"),
        0
    );

    // bad_session: lease dropped without returning.
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(1));
    let lease = pool.acquire_explicit().await.expect("acquire");
    drop(lease);
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.closed", "reason", "bad_session"),
        1,
        "abnormally dropped lease must count as bad session"
    );
    assert_gauges_match_stats(&pool, &recorder);

    // pool_idle_timeout: idle session closed on the next acquire attempt.
    let (pool, recorder) = bench_pool(
        SessionPoolSettings::new()
            .with_limit(1)
            .with_idle_ttl(Duration::from_millis(30)),
    );
    let lease = pool.acquire_explicit().await.expect("acquire");
    lease.return_to_pool();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let _replacement = pool.acquire_explicit().await.expect("replacement session");
    assert_eq!(
        recorder.counter_value_with_label(
            "ydb.query.session.closed",
            "reason",
            "pool_idle_timeout"
        ),
        1,
        "expired idle session must be counted as pool_idle_timeout close"
    );

    // node_shutdown: idle sessions drained for a node.
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(2));
    let lease = pool.acquire_explicit().await.expect("acquire");
    lease.return_to_pool();
    pool.observer_for_metrics_tests()
        .node_shutdown(&http::Uri::from_static("http://127.0.0.1/bench"));
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.closed", "reason", "node_shutdown"),
        1,
        "drained idle sessions must be counted as node_shutdown close"
    );
    assert_gauges_match_stats(&pool, &recorder);
}

async fn assert_invalidated_session_close(
    invalidate: fn(&mut SessionPoolLease),
    return_to_pool: bool,
    expected_reason: &str,
    other_reason: &str,
) {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(1));
    let mut lease = pool.acquire_explicit().await.expect("acquire");
    invalidate(&mut lease);
    if return_to_pool {
        lease.return_to_pool();
    } else {
        drop(lease);
    }

    assert_eq!(close_count(&recorder, expected_reason), 1);
    assert_eq!(close_count(&recorder, other_reason), 0);
    assert_gauges_match_stats(&pool, &recorder);
}

#[tokio::test]
async fn returned_transport_error_closes_with_transport_error_reason() {
    assert_invalidated_session_close(
        SessionPoolLease::invalidate_transport_error,
        true,
        "transport_error",
        "bad_session",
    )
    .await;
}

#[tokio::test]
async fn returned_broken_session_closes_with_bad_session_reason() {
    assert_invalidated_session_close(
        SessionPoolLease::invalidate,
        true,
        "bad_session",
        "transport_error",
    )
    .await;
}

#[tokio::test]
async fn abnormal_drop_preserves_transport_error_reason() {
    assert_invalidated_session_close(
        SessionPoolLease::invalidate_transport_error,
        false,
        "transport_error",
        "bad_session",
    )
    .await;
}

#[tokio::test]
async fn session_use_duration_is_recorded_on_return() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(1));

    let lease = pool.acquire_explicit().await.expect("acquire");
    tokio::time::sleep(Duration::from_millis(5)).await;
    lease.return_to_pool();

    let observations = recorder.histogram_observations("ydb.query.session.use.duration");
    assert_eq!(observations.len(), 1, "exactly one use duration on return");
    assert!(
        observations[0] >= 0.004,
        "use duration must cover the lease time, got {}",
        observations[0]
    );
}

#[test]
fn attach_stream_close_reasons_are_counted_via_observer() {
    use crate::client_metrics::SessionPoolAttachStreamCloseReason;

    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(1));
    for reason in [
        SessionPoolAttachStreamCloseReason::SessionShutdown,
        SessionPoolAttachStreamCloseReason::NodeShutdown,
        SessionPoolAttachStreamCloseReason::StreamClosed,
        SessionPoolAttachStreamCloseReason::Error,
    ] {
        pool.observer_for_metrics_tests()
            .attach_stream_closed(reason);
    }

    for reason in SessionPoolAttachStreamCloseReason::LABELS {
        assert_eq!(
            recorder.counter_value_with_label(
                "ydb.query.session.attach_stream.closed",
                "reason",
                reason
            ),
            1,
            "AttachSession close reason {reason} must be recorded"
        );
    }
}

#[tokio::test]
async fn warm_up_overflow_closes_sessions_as_pool_full() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(2));
    pool.warm_up_for_tests(5)
        .await
        .expect("warm-up must succeed");

    assert_eq!(gauge(&recorder, "ydb.query.session.count", "idle"), 2.0);
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.retired", "reason", "pool_full"),
        3
    );
    assert_eq!(
        recorder.counter_value_with_label("ydb.query.session.retired", "reason", "usage_limit"),
        0
    );
}

#[tokio::test]
async fn two_pools_contribute_deltas_and_drop_independently() {
    let recorder = Arc::new(TestRecorder::new());
    let first = SessionPool::new_explicit_bench_with_metrics(
        SessionPoolSettings::new().with_limit(2),
        recorder.clone(),
    );
    let second = SessionPool::new_explicit_bench_with_metrics(
        SessionPoolSettings::new().with_limit(3),
        recorder.clone(),
    );
    assert_eq!(recorder.gauge_value("ydb.query.session.max"), 5.0);

    let first_lease = first.acquire_explicit().await.expect("first pool acquire");
    let second_lease = second
        .acquire_explicit()
        .await
        .expect("second pool acquire");
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "used"), 2.0);
    first_lease.return_to_pool();
    second_lease.return_to_pool();
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "idle"), 2.0);

    drop(first);
    assert_eq!(recorder.gauge_value("ydb.query.session.max"), 3.0);
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "idle"), 1.0);
    assert_eq!(
        recorder.counter_value_with_label(
            "ydb.query.session.closed",
            "reason",
            "pool_graceful_shutdown"
        ),
        1
    );

    drop(second);
    assert_eq!(recorder.gauge_value("ydb.query.session.count"), 0.0);
    assert_eq!(recorder.gauge_value("ydb.query.session.max"), 0.0);
    assert_eq!(
        recorder.gauge_value("ydb.query.session.acquire.pending"),
        0.0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_mutations_keep_additive_gauges_consistent() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(4));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        tasks.push(tokio::spawn({
            let pool = pool.clone();
            async move {
                for _ in 0..25 {
                    let lease = pool.acquire_explicit().await.expect("parallel acquire");
                    tokio::task::yield_now().await;
                    lease.return_to_pool();
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("parallel worker must finish");
    }

    assert_gauges_match_stats(&pool, &recorder);
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "used"), 0.0);
    assert_eq!(gauge(&recorder, "ydb.query.session.count", "idle"), 4.0);
    assert!(
        recorder
            .gauge_observations("ydb.query.session.count")
            .iter()
            .all(|value| *value >= 0.0),
        "ordered per-pool deltas must never produce negative gauges"
    );
}

#[test]
fn default_recorder_smoke_for_pool_constructors() {
    let (pool, recorder) = bench_pool(SessionPoolSettings::new().with_limit(1));
    assert_gauges_match_stats(&pool, &recorder);
}
