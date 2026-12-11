# R10g Transaction Metrics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking. Subagents are disabled for this run; execute inline.

**Goal:** Add `RetryTxBuilder::with_name(impl Into<Cow<'static, str>>)` and propagate an optional `transaction_name` through transaction and nested-query metrics. Every affected series uses a uniform label set: unnamed calls carry `transaction_name=""`.

**Architecture:** A crate-private borrowed `QueryLabels` context carries independent transaction and query names. `DefaultMetricsRecorder` keeps existing pre-registered handles for unnamed calls and uses bounded per-client FIFO caches for handles carrying a transaction name; transaction attempts and stream terminal guards propagate the same context.

**Tech Stack:** Rust 1.88 MSRV, Rust 1.99.1 lint toolchain, Tokio, existing `MetricsBackend`/`MetricsRecorder`, MockServer integration tests, Prometheus example and Grafana JSON.

## Global Constraints

- No `unwrap`/`expect`/`panic!`/`unsafe` in production code; tests may use `unwrap`/`expect`.
- No new dependencies, `Cargo.toml`/`Cargo.lock` changes, version bumps, or MSRV changes.
- Public addition is exactly `RetryTxBuilder::with_name(impl Into<Cow<'static, str>>)`; other new types remain crate-private.
- No global query/transaction string interner and no overflow bucket other than the existing malformed-name `__invalid__` canonicalization.
- Amended after the `metrics_prometheus 0.11.2` cardinality failure: every affected series carries `transaction_name`; unnamed transactions and calls outside transactions use `transaction_name=""` with their existing pre-registered handles.
- Each terminal outcome and actually started retry is recorded exactly once.
- Comments, rustdoc, errors and logs are English; project `.kilo` documents are Russian.
- Final gate: `cargo fmt --check`, CI Clippy, workspace/no-default/explicit-metrics tests, locked check, Taplo, diff check and benchmark build.

## File Structure

- `ydb/src/client_metrics/mod.rs`: `QueryLabels`, recorder signatures, label construction, named transaction/query emission and unit tests.
- `ydb/src/client_metrics/dynamic.rs`: bounded transaction terminal/query handle caches and nested named-query handles.
- `ydb/src/client_metrics/query_names.rs`: shared transaction-name canonicalization; reuse the existing bounded cache.
- `ydb/src/client_query/retry_tx.rs`: approved builder method and name storage.
- `ydb/src/client_query/mod.rs`: `run_retry_tx`/`create_tx_attempt` propagation and transaction terminal/retry emission.
- `ydb/src/client_query/exec.rs`: transaction name in `TxExecContext`, borrowed labels for execution.
- `ydb/src/client_query/builders.rs`, `script.rs`, `explain_query.rs`, `stream_facade.rs`: `QueryLabels` propagation through one-shot, terminal and stream paths.
- `ydb/tests/mock_server/metrics.rs`, `query_metrics.rs`, `client_metrics.rs`: exact multi-label assertions, R10g behavior and reserved-key coverage.
- `ydb/src/client_builder.rs`: rustdoc for reserved `transaction_name`.
- `ydb/examples/metrics/{scenarios/query.rs,README.md,grafana/dashboards/ydb-sdk-metrics.json}`: `transfer`/`debit_account` scenario and queries.
- `.kilo/План метрик для YDB Rust SDK.md`, `.kilo/Точки инжекции метрик ydb-rs-sdk.md`, `.kilo/plans/{metrics-implementation-progress.md,pr-description.md}`: synchronized Russian design/progress.
- `.agents/context/systemPatterns.md`: stable internal query-label/cache architecture.

---

### Task 1: Introduce `QueryLabels` and preserve unnamed behavior

**Files:**
- Modify: `ydb/src/client_metrics/mod.rs`, `dynamic.rs`, `query_names.rs`
- Modify callers: `ydb/src/client_query/builders.rs`, `script.rs`, `explain_query.rs`, `stream_facade.rs`
- Test: existing `cargo test -p ydb --lib client_metrics`

**Interfaces:**
- Produces: `QueryLabels<'a> { transaction_name: Option<&'a str>, query_name: Option<&'a str> }`.
- Produces: `canonical_transaction_name(&str) -> &str`, with the same validity rules as `canonical_query_name` and a `transaction_name` warning field.
- Consumes: existing pre-registered `MetricsNames` handles and `QueryNameCache<H>`.

- [ ] **Step 1: Add a regression test for independent labels**

Add a unit test that constructs `QueryLabels::new(Some("transfer"), Some("debit_account"))` and asserts both fields independently, plus `QueryLabels::default()` equals two `None` values:

```rust
let labels = QueryLabels::new(Some("transfer"), Some("debit_account"));
assert_eq!(labels.transaction_name, Some("transfer"));
assert_eq!(labels.query_name, Some("debit_account"));
let unnamed = QueryLabels::default();
assert_eq!((unnamed.transaction_name, unnamed.query_name), (None, None));
```

- [ ] **Step 2: Verify the test fails to compile**

Run: `cargo test -p ydb --lib client_metrics::tests::query_labels_keep_transaction_and_query_names_independent`
Expected: FAIL because `QueryLabels` is not defined.

- [ ] **Step 3: Add the context and migrate call sites**

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QueryLabels<'a> {
    pub(crate) transaction_name: Option<&'a str>,
    pub(crate) query_name: Option<&'a str>,
}

impl<'a> QueryLabels<'a> {
    pub(crate) fn new(transaction_name: Option<&'a str>, query_name: Option<&'a str>) -> Self {
        Self { transaction_name, query_name }
    }
}
```

Change `record_query_operation` to accept `labels: QueryLabels<'_>` in place of `query_name`. Use `labels.transaction_name` for common and named recorder calls and `labels.query_name` only for named series. Client/script/explain paths pass `QueryLabels::new(None, opts.query_name.as_deref())`; transaction paths will supply the transaction name in Task 3. Keep the existing terminal guard and partial-result emission order.

Add `canonical_transaction_name` by sharing validation/canonicalization with query names; malformed transaction names log `transaction_name`, not `query_name`, and never interrupt execution.

- [ ] **Step 4: Run focused tests**

Run: `cargo test -p ydb --lib client_metrics`
Expected: all existing client-metric unit tests and the new context test PASS; unnamed calls use their pre-registered handles with `transaction_name=""`.

---

### Task 2: Name `retry_tx` and add labeled terminal/retry handles

**Files:**
- Modify: `ydb/src/client_query/retry_tx.rs`, `mod.rs`, `exec.rs`
- Modify: `ydb/src/client_metrics/{mod.rs,dynamic.rs}`
- Test: `ydb/tests/query_metrics.rs`

**Interfaces:**
- Produces: `RetryTxBuilder::with_name(impl Into<Cow<'static, str>>) -> Self`.
- Produces: `run_retry_tx(..., transaction_name: Option<Cow<'static, str>>)`.
- Produces: `TxExecContext { transaction_name: Option<Cow<'static, str>>, ... }`.
- Produces: bounded `DynamicCaches::query_transactions` handles for terminal totals, duration and retries.

- [ ] **Step 1: Add failing MockServer transaction tests**

Extend `tx_with_client` with a named variant that calls `.with_name(name)`. Cover commit, explicit rollback, business error after rollback, infrastructure error with `RetrySettings::dont_retry()`, and `AbortThenSucceedHandler` retries. Every assertion must match both labels, for example:

```rust
assert_eq!(
    counter_value_with_labels(
        &registry,
        "ydb_query_transactions_total",
        &[("result", "commit"), ("transaction_name", "transfer")],
    ),
    1
);
assert_eq!(
    counter_value_with_labels(
        &registry,
        "ydb_query_transaction_retries_total",
        &[("status_code", "ABORTED"), ("transaction_name", "transfer")],
    ),
    3
);
```

Add `counter_value_with_labels` and `histogram_sample_count_with_labels` to `mock_server/metrics.rs`; each helper filters one metric family by all requested key/value pairs. Assert exact terminal and retry counts to reject double accounting. Retain existing unnamed tests and assert that their series carry `transaction_name=""`.

- [ ] **Step 2: Verify missing API and labels fail**

Run: `cargo test -p ydb --test query_metrics named_transaction`
Expected: initial compile FAIL because `RetryTxBuilder::with_name` does not exist; after the temporary API stub, behavioral assertions FAIL with 0 labeled observations. Remove the stub before the real implementation.

- [ ] **Step 3: Implement builder and propagation**

```rust
pub fn with_name(mut self, transaction_name: impl Into<Cow<'static, str>>) -> Self {
    self.transaction_name = Some(transaction_name.into());
    self
}
```

Initialize the field to `None`, move it into `run_retry_tx`, borrow it for every retry and terminal call, and clone it into each attempt's `TxExecContext`. Pass `transaction_name.as_deref()` to `query_transaction` and `query_transaction_retry`.

- [ ] **Step 4: Implement bounded named transaction handles**

Add `QueryTransactionHandles` containing the canonical `Arc<str>`, `[CounterHandle; QueryTransactionResult::LABEL_COUNT]`, one duration histogram and a status-keyed retry map. Store entries in `QueryNameCache<QueryTransactionHandles>` with the existing capacity 1000 and FIFO eviction. For `None`, retain `MetricsNames::query_transactions_total`, `query_transaction_duration_seconds` and `dynamic.query_tx_retries`, all registered with `transaction_name=""`. For `Some`, register the same three existing metric names with the canonical transaction label.

Add unit tests that fill the transaction cache beyond capacity, evict `transfer`, record it again, and verify that the re-registered handle still carries `transaction_name="transfer"`; also verify malformed names share `__invalid__`.

- [ ] **Step 5: Run focused tests**

Run: `cargo test -p ydb --lib client_metrics && cargo test -p ydb --test query_metrics`
Expected: PASS, including exact commit/rollback/error/retry counts and `transaction_name=""` on unnamed series.

---

### Task 3: Propagate `transaction_name` into nested and streaming queries

**Files:**
- Modify: `ydb/src/client_metrics/{mod.rs,dynamic.rs}`
- Modify: `ydb/src/client_query/{builders.rs,exec.rs,stream_facade.rs}`
- Test: `ydb/tests/query_metrics.rs`

**Interfaces:**
- Consumes: approved builder and `TxExecContext::transaction_name` from Task 2.
- Produces: bounded per-transaction common-query handles and nested per-query named handles.
- Produces: `QueryLabels::new(tx.transaction_name.as_deref(), opts.query_name.as_deref())` on every tx path.

- [ ] **Step 1: Add failing nested-query tests**

In a named `retry_tx("transfer")`, execute an unnamed `exec` and a named `query_row().with_name("debit_account")`. Assert:

```rust
assert_eq!(
    counter_value_with_labels(
        &registry,
        "ydb_query_named_operations_total",
        &[("transaction_name", "transfer"), ("query_name", "debit_account"), ("result", "ok")],
    ),
    1
);
assert_eq!(
    counter_value_with_labels(
        &registry,
        "ydb_query_operations_total",
        &[("transaction_name", "transfer"), ("operation", "exec"), ("result", "ok")],
    ),
    1
);
```

Assert that the unnamed nested query has no `query_name`, while named duration/errors/rows/bytes carry both labels. Add a tx-owned `query` stream test that closes successfully and a drop/error test proving one terminal record with `transaction_name`. Keep one-shot named-query and unnamed-tx assertions with `transaction_name=""`; named queries outside a transaction also use the empty transaction label.

- [ ] **Step 2: Run the tests and confirm absent labels**

Run: `cargo test -p ydb --test query_metrics transaction_name`
Expected: FAIL because nested query series currently have only their pre-R10g labels.

- [ ] **Step 3: Add bounded transaction-scoped query handles**

Add per-transaction `QueryOperationHandles` for the existing operation/result counters, duration, errors, rows and bytes. Store them in `QueryNameCache<QueryOperationHandles>`; include a nested `QueryNameCache<QueryNamedHandles>` for named steps. Reuse canonical transaction/query strings and existing metric names. On read hits reuse `Arc` handles; on eviction register the same original label values again. Do not emit an additional operation when selecting a cache.

- [ ] **Step 4: Route all tx terminal paths through `QueryLabels`**

For `ExecTarget::Tx`, construct labels from `TxExecContext`; for `ExecTarget::Client`, use `transaction_name=None`. Store an owned `Option<Cow<'static, str>>` transaction name in `StreamTerminalMetrics` alongside the query name so close/error/Drop remains independent of the borrowed tx context. Use the same `QueryLabels` for common and named terminal/size calls, including the existing partial-result error branch.

- [ ] **Step 5: Run unit and MockServer query suites**

Run: `cargo test -p ydb --lib client_metrics && cargo test -p ydb --test query_metrics --test query_tx`
Expected: PASS with both labels on named nested queries, only `transaction_name` on unnamed nested queries, and exactly-once stream accounting.

---

### Task 4: Reserve the label and synchronize user-facing assets

**Files:**
- Modify: `ydb/src/client_builder.rs`, `ydb/src/client_metrics/mod.rs`
- Test: `ydb/tests/client_metrics.rs`, `query_metrics.rs`
- Modify: example scenario/README/dashboard and the documentation listed in File Structure

- [ ] **Step 1: Extend the failing reserved-key test**

Add `"transaction_name"` to the explicit key array in `reserved_metrics_label_keys_rejected_without_registrations`. Extend the unit coverage test to emit named transaction terminal/retry and nested common/named query series before comparing actual registered keys with `RESERVED_METRIC_LABEL_KEYS`.

Run: `cargo test -p ydb --test client_metrics reserved_metrics_label_keys_rejected_without_registrations`
Expected: FAIL because `build()` accepts `transaction_name` before the implementation.

- [ ] **Step 2: Reserve and document the key**

Add `"transaction_name"` to `RESERVED_METRIC_LABEL_KEYS` immediately after `"query_name"` and to the rustdoc list in `ClientBuilder::with_metrics_label`. Keep the independent integration-test list explicit rather than deriving it from the production constant.

Run the reserved-key and client-metrics unit coverage tests; expected PASS with no registrations after rejected builds and no stale reserved keys.

- [ ] **Step 3: Update the runnable example and dashboard**

In `retry_tx_commit_tick`, name the transaction `transfer`; name its update step `debit_account`. Update rustdoc and README label sets, documenting the uniform `transaction_name` label with an empty value for unnamed calls. Add Grafana panels or extend existing expressions to filter:

```promql
sum by (query_name, result) (rate(ydb_query_named_operations_total{driver_name="metrics-example",transaction_name="transfer"}[$__rate_interval]))
sum by (result) (rate(ydb_query_transactions_total{driver_name="metrics-example",transaction_name="transfer"}[$__rate_interval]))
```

Validate JSON with `python -m json.tool ydb/examples/metrics/grafana/dashboards/ydb-sdk-metrics.json >/dev/null` and compile the example through the workspace all-targets checks.

- [ ] **Step 4: Update specifications and progress**

Synchronize §6.1/6.2/8.2, future cycles 5a/5b, injection anchors, PR description and `.agents/context/systemPatterns.md`. Record the approved API, cache semantics, actual test names and results in R10g progress; do not change historical R8/R10e/R10f records except to mark their committed hashes where needed.

---

### Task 5: Full verification and R10g commit

**Files:**
- Verify all touched files; no new production scope.

- [ ] **Step 1: Run focused stress checks**

Run 30 parallel-thread iterations each of `cargo test -p ydb --test query_metrics` and `cargo test -p ydb --test client_metrics`, plus 30 iterations of `cargo test -p ydb --lib client_metrics`. Stop on the first failure and preserve its complete output; do not use `--test-threads=1`.

- [ ] **Step 2: Run the full gate**

```bash
cargo fmt --check
cargo +1.99.1 clippy --workspace --all-targets --no-deps --exclude=ydb-grpc -- -D warnings
cargo +1.99.1 clippy -p ydb --all-targets --no-default-features --no-deps -- -D warnings
cargo test --workspace --no-fail-fast
cargo test -p ydb --no-default-features --no-fail-fast
cargo test -p ydb --no-default-features --features metrics --no-fail-fast
cargo check -p ydb --lib --locked
taplo fmt --check
git diff --check
cargo bench -p ydb --bench metrics_dynamic_cache --no-run
```

Expected: every command exits 0; record actual passed/failed/ignored totals for all three test configurations and `ydb` lib.

- [ ] **Step 3: Review the complete diff**

Check that every affected metric name has a uniform label set with `transaction_name=""` on unnamed calls, no named metric is emitted twice, no global name interner or dependency was introduced, only the approved public method was added, and no generated `ydb-grpc` file changed. Run `git status --short` and `git diff --check` after formatting.

- [ ] **Step 4: Commit R10g only after the green gate**

```bash
git add -A
git commit -m "Fix #267: add named transaction metrics"
```

Do not push. Report the commit hash, changed files, test totals and stress results.
