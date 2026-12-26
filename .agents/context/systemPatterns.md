# System Patterns

## Workspace structure

```
ydb-rs-sdk/
├── ydb/                            # Public SDK (main crate)
│   └── examples/                   # cargo example targets (*.rs)
├── ydb-grpc/                       # Generated protobuf + tonic stubs
├── tests/slo/                      # SLO workloads (ydb-slo-action)
└── .agents/                        # Agent workspace (context/, rules/)
```

## Layered architecture (`ydb` crate)

```
ClientBuilder
    └── Client                    # driver: discovery, session pool, retry budget
            ├── table_client()    # Table API (DDL, read_rows, bulk upsert)
            ├── query_client()    # Query Service (YQL, retry_tx, scripts)
            ├── scheme_client()   # directory listing, describe path
            ├── topic_client()    # readers/writers
            ├── coordination_client()
            └── operation_client()  # long-running operations (get/list/forget/cancel)

Client
    ├── SessionPool               # shared CreateSession + AttachSession (table + query)
    ├── RetryControl              # driver-wide RetryBudget + RetryMetrics (RPS counters)
    └── GrpcConnectionManager     # per-endpoint channels + interceptors
            └── grpc_wrapper/     # raw tonic clients
                    └── ydb-grpc  # prost message types
```

Service clients (`TableClient`, `QueryClient`, …) are lightweight handles cloned from `Client`; they share the same pool, connection manager, and retry budget.

## Metrics ownership

`ClientBuilder` constructs a crate-private `MetricsRecorder` over the public `MetricsBackend` interface. Static metric handles live in `MetricsNames`; dynamic handles use per-recorder caches. gRPC endpoint labels are not globally interned: each `ConnectionPool` entry owns an `Arc<EndpointContext>` containing the original `Arc<str>` and a bound `GrpcEndpointMetrics` context. Channels stamp that shared context into calls, and stream contexts retain its bound handles.

After a successful discovery update, a weak pool subscriber removes stale pool entries and all six endpoint-partitioned gRPC caches. Active operations retain detached partitions without reinserting them into the shared cache, so the last SDK reference is released only after pool removal and completion of the remaining context owners. Pool removal decrements the active-entry gauge exactly once; external metric backends may retain already registered series. Independent discovery and balancer subscribers may temporarily recreate a removed address before the next successful update; this is bounded re-creation, not a leak. `MetricsDetail::Basic` aggregates without endpoint labels, while `Endpoints` preserves every original address.

gRPC statuses cross the internal recorder boundary as the closed `GrpcCode` enum, and YDB query status labels are `&'static str`. `parse_grpc_path` returns canonical `Arc<str>` service/method pairs from a process-wide cache capped at 256 paths; paths beyond that capacity are parsed correctly without insertion. Per-recorder nested handle maps use borrowed `&str` lookups and construct no path keys on a hit. There is no process-global string interner.

Query metrics use a crate-private borrowed `QueryLabels` context with independent transaction and query names. `RetryTxBuilder::with_name` stores an optional `Cow<'static, str>`; `run_retry_tx` propagates it through every attempt's `TxExecContext`, and stream terminal guards retain owned names for close/error/drop accounting. Unnamed calls use pre-registered handles with `transaction_name=""`; named transactions use one bounded per-client CLOCK cache containing terminal, common-query, and nested named-query handles. Common-query and terminal series are registered lazily on their first metric record, so unused operations allocate no handles. Read hits set a reference bit without reordering; eviction grants one second-chance round and removes named children before their transaction root, so a cached child never outlives its root. Cached entries retain their canonical strings so eviction and re-registration preserve the original labels; there is no global query/transaction name interner.

### Canonical metric names and target identity

The SDK/backend contract uses OTel-style dot-names and explicit `MetricUnit` values. `metrics-exporter-prometheus` translates metric and label dots to underscores; the example does not enable recommended naming, so it adds no `_total`, `_seconds`, or `_bytes` suffixes. Custom bucket matchers therefore use canonical `.duration` and `.create_time` suffixes or exact full names, while PromQL uses translated underscore-names.

`ClientBuilder::build` derives `MetricsTarget` from the connection string: the discovery endpoint comes from `Uri::authority`, and the database is its database path. Canonical `ydb.client.operation.duration` and both `ydb.client.retry.duration` variants carry `database`, discovery `endpoint`, and `operation.name`; transaction retries additionally carry `transaction_name`. All `ydb.query.session.*` series carry `ydb.query.session.pool.name=<endpoint>/<database>`. Session count has only `ydb.query.session.state=idle|used`; in-flight creation is the separate `ydb.query.session.creating` gauge. Session closure and retirement are disjoint: `closed` records canonical close reasons, while `retired` records `usage_limit`, `max_age`, and `pool_full`. `SessionHealth` atomically retains the first actual attach terminal cause so listener shutdown, node shutdown, attach closure, and transport errors are not collapsed into `bad_session`.

Common query series distinguish RPC `operation.name` from helper-level `query.operation`; named series keep only `query_name` and `transaction_name` rather than inventing an operation attribute. SDK-owned keys, including the dotted target/session/query keys, are reserved against user static-label overrides. The Prometheus mock-server adapter translates dot-names for its older `metrics-prometheus` recorder and adds an empty `transaction_name` only to the non-transaction retry representation required by that recorder; production canonical label sets remain unchanged.

## Table vs Query clients

**By design**, `TableClient` does not run SQL. It covers Table Service RPCs only: schema DDL, describe, `read_rows`, `bulk_upsert` (with automatic retries). All YQL goes through `QueryClient`.

## Key modules

| Module | Responsibility |
|--------|----------------|
| `client_builder.rs` | Connection string, credentials, discovery, optional `with_retry_budget` |
| `client.rs` | `Client`, `clone_with_retry_budget`, `retry_metrics`, factory methods |
| `retry_budget.rs` | `RetryBudget` trait, `LimitedRetryBudget`, `PercentOfRpsRetryBudget`, `PercentRetryBudget` |
| `client_query/` | Query Service: one-shot exec, `retry_tx`, scripts, transaction types |
| `client_table/` | Table Service: builders with per-call `.timeout()` / `.idempotent()`, session-backed RPCs |
| `client_operation/` | Operation Service: get/list/forget/cancel with retries |
| `session_pool/` | Shared session pool for table + query (`SessionPool`, `TableSessionPool`) |
| `grpc_connection_manager.rs` | Auth + discovery interceptors, channel lookup |
| `connection_pool.rs` | gRPC channel lifecycle per endpoint |
| `load_balancer/` | `RandomBalancer`, `StaticBalancer`, `NearestDcBalancer` |
| `grpc_wrapper/` | Thin wrappers around tonic services |
| `errors.rs` | `YdbError`, status mapping, `NeedRetry` classification |
| `types.rs` | YDB value types, conversions |

## Retry and timeout patterns

### Per-call builders (replaces `clone_with_*`)

Client-level `clone_with_timeout`, `clone_with_retry`, `clone_with_idempotent`, and per-call `.retry_budget()` were **removed** in 0.16.0. Override defaults on each operation builder:

```rust
client.query_client()
    .retry_tx(async |tx| { /* ... */ })
    .timeout(Duration::from_secs(30))
    .idempotent(true)
    .await?;

table_client
    .read_rows(path, keys, None)
    .timeout(Duration::from_secs(5))
    .idempotent(true)
    .await?;
```

### Per-call `.timeout()` (wall-clock deadline)

- Table: `table_client.read_rows(...).timeout(d).await`
- Query one-shot: `query_client.exec("...").timeout(d).await`
- Operation: `operation_client.get_operation(id).timeout(d).await`

**Semantics:**

| Condition | Behavior |
|-----------|----------|
| No `.timeout()` | Retry until a non-retryable error |
| `.idempotent(true)` | Also retry `NeedRetry::IdempotentOnly` |
| `.timeout(d)` | Wall-clock budget for the whole call (attempts + backoff + budget wait) |

No `max_retries` — deadline-based only (see `AGENTS.md`).

### `retry_tx` (Query Service interactive transactions)

`QueryClient::retry_tx(callback)` returns a builder (requires Rust 1.88+, `AsyncFnMut`):

```rust
client.query_client()
    .retry_tx(async |tx| { /* tx.exec / tx.query_row */ })
    .isolation(TxMode::SerializableReadWrite)
    .with_begin()           // optional explicit BeginTransaction RPC
    .idempotent(true)       // outer retry loop
    .timeout(Duration::from_secs(30))
    .await?;
```

`.timeout(d)` sets an absolute deadline propagated to every RPC inside the callback; per-call `.timeout()` inside the callback uses `min(call, remaining)`.

Implementation: `client_query/retry_tx.rs`, `client_query/mod.rs` (`run_retry_tx`), `client_query/exec.rs` (`retry_until`).

### Driver-wide retry budget (rate limiter)

**Not a timeout** — limits how many retries per second the driver may attempt cluster-wide, to avoid retry storms when YDB is unhealthy.

One `RetryBudget` per `Client` (default: unlimited, internal `UnlimitedRetryBudget`).

- Set at build: `ClientBuilder::with_retry_budget(budget)`
- Or child driver: `client.clone_with_retry_budget(budget)` — shares pool/connections, new budget
- `RetryBudget::acquire(deadline)` is called on the **second and each subsequent** retry attempt (after backoff)
- When exhausted: wait for quota or until call deadline
- Applies to: table, query one-shot, `retry_tx`, operation client retry loops

Built-in: `LimitedRetryBudget` (N retries/sec), `PercentOfRpsRetryBudget` (% of driver RPS via `RetryMetrics`), `PercentRetryBudget` (probabilistic, go-sdk parity). Custom implementations via `RetryBudget` trait + `async_trait`.

Topic reader/writer reconnectors use separate `Retry` in their options — not the driver retry budget.

### Table retries

`client_table/call_options.rs` — `retry_table_operation` uses `Retry` trait (`IndefiniteRetrier` / `TimeoutRetrier`) plus driver budget acquire after backoff. Per-call `.idempotent()` overrides operation defaults (`true` for `read_rows`/`bulk_upsert`, `false` for DDL/describe).

### Query retries

`client_query/exec.rs` — `run_with_retry` / `retry_until` for one-shot calls; shared `pause_before_retry` in `retry_budget.rs`.

## Recurring patterns

### `grpc_wrapper` naming

Raw service clients live under `grpc_wrapper/raw_*` (e.g. `raw_table_service`, `raw_query_service`). Public clients compose these with pool + interceptors.

### Integration tests

Files like `client_table_test_integration.rs`, `client_query/integration_test.rs` use `#[ignore]` and `YDB_CONNECTION_STRING`.

### Builder pattern

`ClientBuilder`, per-call operation builders (`.timeout()`, `.idempotent()`), topic reader/writer options, `retry_tx` builder, and several config types use builders or `derive_builder`.

## Adding a new API

1. Confirm protobuf support exists in `ydb-grpc` (regenerate if needed).
2. Add `grpc_wrapper/raw_*` client methods.
3. Expose through a `client_*` module with retries, per-call options, and error mapping.
4. Wire retry loops through `pause_before_retry` / `acquire_retry_budget` if they retry transient errors.
5. Re-export stable types from `lib.rs`.
6. Add unit tests; add `#[ignore]` integration test if server interaction is required.

## Anti-patterns

- Leaking `ydb-grpc` types in the public `ydb` API without a stable wrapper.
- Bypassing the connection pool for production RPC paths.
- Per-client `clone_with_timeout` / `clone_with_retry` — use builders instead.
- Adding dependencies without workspace-level version alignment.
