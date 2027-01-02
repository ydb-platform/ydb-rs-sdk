# Metrics example

A long-running emulator of an active YDB client that drives **every metric
series implemented in the SDK** (client counters, gRPC transport, session
pool, query service) and exports them in Prometheus format on
`http://localhost:9090/metrics` (override the port with `METRICS_PORT`). When
overriding the port, also update `victoria/scrape.yml`, whose static scrape
target does not expand environment variables.

The stack ships with a Docker Compose file that starts a local YDB,
VictoriaMetrics (scraping the example every 1 s), and Grafana with a
provisioned dashboard — no manual setup needed.

## Quick start

```bash
# from the repository root
docker compose -f ydb/examples/metrics/docker-compose.yaml up -d
cargo run --example metrics

# open the provisioned dashboard (anonymous Viewer access)
open http://localhost:3000/d/ydb-sdk-metrics
```

The compose file includes the repo-root YDB service, so it is self-contained.
If you already have the root `docker compose` stack running (its YDB owns
ports 2135/2136), start only the observability services:

```bash
docker compose -f ydb/examples/metrics/docker-compose.yaml up -d victoriametrics grafana
```

Or bring your own YDB (and compose stack) via `YDB_CONNECTION_STRING`:

```bash
YDB_CONNECTION_STRING=grpc://localhost:2136/local cargo run --example metrics
curl localhost:9090/metrics
```

Run one scenario by passing its number after Cargo's `--` separator, or display
the complete CLI help:

```bash
# Run only the session-pool scenario
cargo run --example metrics -- 2

# Run only the script subscenario of the query scenario
cargo run --example metrics -- 1 7

# Show usage, scenario numbers, environment variables, and examples
cargo run --example metrics -- --help
```

Without a scenario number, all four scenarios run concurrently as before.
Scenario `1` without a subscenario number picks a random query subscenario on
every tick. A second positional number selects one query subscenario and is
rejected for scenarios `2`–`4`.

Shutdown: Ctrl+C or `kill -TERM`. Scenarios share a 5 s grace period;
unresponsive tasks are then aborted and awaited. The client is dropped last,
which emits `ydb_query_session_closed{reason="pool_graceful_shutdown"}`.
The example then keeps the Tokio runtime alive for a bounded 250 ms cleanup
grace, allowing detached `DeleteSession` calls to finish before process exit.

## How it works

`main.rs` installs the Prometheus recorder (`metrics-exporter-prometheus`)
**before** building the client: the SDK binds all metric handles at
`Client::build()` time, so a recorder installed later would leave every handle
on the no-op recorder. The client is built without
`with_metrics_recorder` (the shortest demo — the SDK's `metrics` feature is
enabled by default and binds to the ambient global recorder). Shared and
reconnect drivers carry
`driver_name="metrics-example"` (via `with_driver_name`) and
`app="metrics-example"` (via `with_metrics_label`). The dedicated session-pool
burst driver uses `driver_name="metrics-example-burst"` and the same `app`
label. The example opts into `MetricsDetail::Endpoints` to demonstrate
per-endpoint gRPC series. SDK clients use aggregated `MetricsDetail::Basic`
series without an `endpoint` label by default. Use the dashboard's **Driver**
variable to select either `metrics-example` or `metrics-example-burst`; the
default is `metrics-example`. Endpoint detail preserves every
original address without a cap or overflow bucket. The connection pool owns
each endpoint `Arc`; issued channels, calls, and streams retain it. After a
successful discovery update removes a node, the SDK deletes its pool entry and
six dynamic-cache partitions. Active operations finish through detached
handles, releasing the last SDK reference when they complete. An external
backend may retain the already registered series. gRPC service/method handles
use canonical `Arc<str>` path values directly, with borrowed nested-map lookups
on cache hits. The process-wide canonical path cache holds at most 256 entries;
additional paths are parsed without caching. gRPC status keys use a closed enum
and YDB query status keys use static strings, so no process-global string
interner is needed.

SDK registrations and custom backends use OTel-style dot-names such as
`ydb.client.retry.duration`. `metrics-exporter-prometheus` renders the same
instruments with underscores (`ydb_client_retry_duration`) and translates
`operation.name`, `query.operation`, `ydb.query.session.pool.name`, and
`ydb.query.session.state` to `operation_name`, `query_operation`,
`ydb_query_session_pool_name`, and `ydb_query_session_state`. The builder does
not enable recommended naming, so it adds no automatic `_total`, `_seconds`,
or `_bytes` suffixes.

Duration histograms are exported with custom buckets
(`PrometheusBuilder::set_buckets_for_metric`): all SDK durations are recorded
in **seconds**. The `.duration` and `.create_time` suffix matchers select the
canonical SDK names before exposition. The shared buckets span 0.0005–60 s.
Result rows are exact counts; result bytes are approximate u64 counts. Both
share the `RESULT_SIZE_BUCKETS` list and use explicit full-name matchers.
`MetricUnit::Count` covers every count family, including OpenTelemetry count
families annotated with `{session}` or `{operation}` units (the public enum has
no separate variants for annotation units).
Histograms render as `<name>_bucket/_sum/_count`; Grafana uses
`histogram_quantile` over the translated names.

By default, four independent scenario loops run with randomized 5 s – 3 min
intervals. Pass a scenario number from the **#** column to run only that loop:

| # | Scenario | What it does | Metric series it moves |
|---|----------|--------------|------------------------|
| 1 | `scenarios/query.rs` | Each tick picks one of: parameterized `query_row`, a failing query against a missing table, `retry_tx` commit (upsert + count), `retry_tx` explicit rollback, materialized result set + multi-result-set stream, DDL create/drop, `execute_script` + poll + `fetch_script_results`, `explain`, a named `query_row` (`.with_name(...)`), a named failing query | Client counters + `ydb_client_retry_duration`; `ydb_query_operation_completed{operation_name,query_operation,result}`, `ydb_query_operation_duration`, `ydb_query_operation_result_rows/bytes`, `ydb_query_operation_failed`, `ydb_query_transaction_completed`; named variants `ydb_query_named_*{query_name}`; session pool acquire/use; every RPC in `ydb_grpc_client_requests` |
| 2 | `scenarios/session_pool.rs` | Builds a dedicated `metrics-example-burst` driver with `with_session_pool(limit=5, warm_up=2, item_usage_limit=10, idle_ttl=30s)`. Ten streams hold five leases and queue five callers for 20 s, then ten parallel `query_row`s run and the populated pool stays idle for 20 s | `ydb_query_session_count{ydb_query_session_state}`, `ydb_query_session_creating`, `ydb_query_session_max`, `ydb_query_session_acquire_pending`, `ydb_query_session_acquire_completed/_duration{result}`, `ydb_query_session_created`, `ydb_query_session_closed{reason}` (`pool_idle_timeout`, graceful shutdown), `ydb_query_session_retired{reason="usage_limit"}`, `ydb_query_session_create_time`, `ydb_query_session_use_duration` |
| 3 | `scenarios/topic.rs` | Creates a directory + topic with a consumer, produces 5 application messages (batched into gRPC envelopes), consumes them with commit (deadline-bounded), drops everything | `ydb_client_topic_created`, `ydb_grpc_client_stream_messages{direction="sent"\|"received"}` on `StreamRead`/`StreamWrite`, topic/scheme RPCs in `ydb_grpc_client_requests` |
| 4 | `scenarios/reconnect.rs` | Warms up the shared session pool, builds a fresh driver and swaps it into the shared slot, then waits 20 s for old-driver cleanup and several scrapes (no public `stop()` on `Client`) | `ydb_client_driver_created`, `ydb_grpc_client_connections{state="connecting"\|"active"}`, `ydb_grpc_client_connection_establish_duration{result="ok"}`, discovery RPCs, `ydb_query_session_closed{reason="pool_graceful_shutdown"}` on the old driver |

### Query subscenarios

Pass the query scenario number `1`, followed by a subscenario number. For
example, `cargo run --example metrics -- 1 7` repeatedly runs the script
subscenario at randomized intervals.

| # | Query subscenario |
|---|-------------------|
| 1 | Parameterized `query_row` |
| 2 | Expected failing query against a missing table |
| 3 | `retry_tx` with commit |
| 4 | `retry_tx` with explicit rollback |
| 5 | Materialized result set and multi-result-set stream |
| 6 | DDL create/drop |
| 7 | `execute_script`, polling, and `fetch_script_results` |
| 8 | `explain` |
| 9 | Named `query_row` |
| 10 | Named failing query |

The failing-query tick is a useful teaching point: the gRPC RPC succeeds
(`grpc_code="ok"`), so only the query-service series move —
`ydb_query_operation_completed{result="error"}` and
`ydb_query_operation_failed{status_code=...}`.
`explain` uses an implicit session without acquiring a pooled session, so its
operation and duration series move without pool acquire/use observations.

### Reading stream, connection, and graph series

`ydb_grpc_client_stream_messages` counts physical gRPC messages, not application
messages. Topic initialization and each write batch are separate wire envelopes,
so five application messages can produce only two `StreamWrite` sent increments
(init + one batch). `StreamRead` batches likewise need not match application
message counts. `ExecuteQuery` records `direction="received"` for response
parts; its unary request initiation is not a `direction="sent"` stream message.

Topic `writer.stop()` and reader drop intentionally cancel their long-lived
streams. The resulting `cancelled` transport increments are expected and do not
indicate loss of the five acknowledged application messages. Best-effort topic
pre-cleanup also calls `drop_topic` before creation; when no previous topic
exists, the SDK's operation instrumentation logs the ignored NotFound error.
This expected log is separate from message delivery.

Connection and session-pool gauges are additive across pools that share the
same recorder and labels. In particular, discovery and ordinary service RPCs
can own different connection pools with the same endpoint label, so two active
entries do not by themselves indicate a leak. Dropping a pool removes only its
own contribution.

VictoriaMetrics scrapes every 1 s. `rate()` needs prior samples, so a new series
has an initial warmup gap. Stopping the exporter creates a real observation
boundary, and VictoriaMetrics may mark the old series stale; these gaps are not
missed intermediate scrapes. Use raw counters or `increase()` when diagnosing
individual increments rather than treating warmup/restart gaps as data loss.

`ydb_query_transaction_retry_started{transaction_name,status_code}` stays at zero under normal
conditions — nothing retryable happens against a healthy local YDB. Stop the
YDB container mid-run (`docker compose -f ydb/examples/metrics/docker-compose.yaml stop ydb`)
to watch ABORTED / UNAVAILABLE retries, `ydb_query_operation_failed`, and
`ydb_grpc_client_errors`
light up, then start it again to watch the SDK recover.

## Metric series covered

All series carry the static label `app="metrics-example"`. Their `driver_name`
is `metrics-example` or `metrics-example-burst`, as described above. Label value
sets are otherwise closed enums — dashboards must use these exact strings:

- **Client:** `ydb_client_driver_created`, `ydb_client_table_created`,
  `ydb_client_query_created`, `ydb_client_scheme_created`,
  `ydb_client_topic_created`, `ydb_client_query_row_calls`,
  `ydb_client_transaction_query_row_calls`,
  `ydb_client_transaction_exec_calls`,
  `ydb_client_transaction_commit_calls`,
  `ydb_client_transaction_rollback_calls`,
  `ydb_client_retry_duration` (seconds),
  `ydb_client_operation_duration` (seconds).
- **gRPC:** `ydb_grpc_client_requests{endpoint,service,method,grpc_code}`,
  `ydb_grpc_client_request_duration{endpoint,service,method}`,
  `ydb_grpc_client_errors{endpoint,grpc_code}`,
  `ydb_grpc_client_stream_messages{endpoint,service,method,direction}`,
  `ydb_grpc_client_connections{endpoint,state}`, `ydb_grpc_client_connection_establish_duration{endpoint,result=ok|error}`.
- **Session pool:** every series carries `ydb_query_session_pool_name`.
  `ydb_query_session_count{ydb_query_session_state=idle|used}` is separate from
  `ydb_query_session_creating`; the other series are
  `ydb_query_session_max`, `ydb_query_session_acquire_pending`,
  `ydb_query_session_acquire_completed{result=ok|timeout|error|cancelled}`,
  `ydb_query_session_acquire_duration{result}`,
  `ydb_query_session_create_time`, `ydb_query_session_created`, and
  `ydb_query_session_use_duration`.
  `ydb_query_session_closed{reason=pool_idle_timeout|bad_session|pool_graceful_shutdown|transport_error|session_shutdown|node_shutdown|attach_closed}`
  contains canonical close events, while
  `ydb_query_session_retired{reason=usage_limit|max_age|pool_full}` contains the
  disjoint SDK-only retirement events.
  `ydb_query_session_attach_stream_closed{reason=session_shutdown|node_shutdown|attach_closed|transport_error}`
  reports listener termination rather than session closure itself. Terminal YDB
  `BadSession`/`SessionExpired` statuses from AttachSession use `attach_closed`
  for this listener event and `bad_session` for the session close, never
  `transport_error` unless an actual transport error occurred. Other terminal
  YDB statuses, including `SessionBusy` and `Overloaded`, and non-transport
  client-side `DeadlineExceeded` errors use `attach_closed` for both events
  rather than claiming a transport failure or introducing a new reason value.
  `DeadlineExceeded` therefore splits by origin: a server gRPC
  `Code::DeadlineExceeded` status arrives as `TransportGRPCStatus` and stays
  `transport_error` for both events, while an `YdbError::DeadlineExceeded`
  value takes the non-transport `attach_closed` path.
  Pool gauges are additive across pools sharing a recorder; dropping a pool
  subtracts only its own contribution. `cancelled` means the acquire future was
  dropped before completion. Aborting an attach listener during ordinary session
  cleanup does not emit an attach-stream closure.
- **Query service:** common operation series carry both `operation_name` (the
  RPC: `ExecuteQuery`, `ExecuteScript`, or `FetchScriptResults`) and
  `query_operation` (the SDK helper: `exec`, `query_row`, `query_result_set`,
  `query`, `execute_script`, `fetch_script_results`, or `explain`).
  They are `ydb_query_operation_completed{transaction_name,operation_name,query_operation,result=ok|error}`,
  `ydb_query_operation_duration{transaction_name,operation_name,query_operation}`,
  `ydb_query_operation_result_rows{transaction_name,operation_name,query_operation}`,
  `ydb_query_operation_result_bytes{transaction_name,operation_name,query_operation}`
  (emitted only for operations returning result data, not `execute_script` or
  `explain`), and
  `ydb_query_operation_failed{transaction_name,operation_name,query_operation,status_code}`
  (`CLIENT_ERROR` for client-side shape/conversion failures).
  `ydb_query_transaction_completed{transaction_name,result=commit|rollback|error}`
  and `ydb_query_transaction_retry_started{transaction_name,status_code}` retain
  their terminal semantics; retries are counted only when the next attempt starts.
  `ydb_client_retry_duration{operation_name="ExecuteQuery"}` measures non-tx row
  retries, while the same metric with `operation_name="RetryTransaction"` and
  `transaction_name` measures the whole `retry_tx` cycle.
  `ydb_client_operation_duration{operation_name="ExecuteQuery"}` measures one
  interactive transaction attempt. Both canonical client durations also carry
  `database` and the discovery `endpoint`. Ordinary `query_row` records these
  durations before `FromYdbRow`; `.optional()` records after its optional row
  conversion, so that conversion time is included in the corresponding canonical
  client duration.
  `RetryTxBuilder::with_name("transfer")` names the whole transaction; every nested
  query inherits that value independently of its own query name. Common and
  named query and transaction series outside a named transaction use
  `transaction_name=""`. The non-transaction canonical client retry duration
  has no transaction label; its `operation_name` distinguishes it from the
  transaction series.
  Stream outcomes, durations, and sizes are recorded once at close, failure, or
  drop; dropping an unclosed stream produces `CANCELLED`.
- **Named queries** (only for calls carrying `.with_name("...")`, mirrored from
  the common series): `ydb_query_named_operation_completed{transaction_name,query_name,result}`,
  `ydb_query_named_operation_duration{transaction_name,query_name}`,
  `ydb_query_named_operation_failed{transaction_name,query_name,status_code}`,
  `ydb_query_named_result_rows{transaction_name,query_name}`,
  `ydb_query_named_result_bytes{transaction_name,query_name}`. Use constants or a small, bounded
  set of generated names (for example, one per request handler), matching
  `[a-z0-9_]{1,64}`. Static strings and owned `String` values are accepted as
  `Cow<'static, str>`. Never use query text, parameters, identifiers, or other
  unbounded runtime data. The default metrics adapter records malformed query names
  under `query_name="__invalid__"` and malformed transaction names under
  `transaction_name="__invalid__"`, without interrupting execution. Two separate
  process-wide limiters emit at most one warning per second each (one for query
  names, one for transaction names); the next warning includes the number
  suppressed. All malformed names of each kind
  share a single cache entry (`__invalid__`). Each client keeps at most 1000 logical
  `(transaction_name, query_name)` combinations in one internal CLOCK cache,
  including transaction roots and named queries outside named transactions.
  Terminal/retry and common-operation handles of one transaction share an entry;
  a read hit marks it referenced without reordering. Eviction removes one entry,
  selecting named children before their transaction root.
  This is not a name limit or an overflow bucket: an evicted name is registered again
  with its original label, while an external backend may retain all previously
  registered series. Common operations inside a transaction register
  `ydb.query.operation.completed` (two `result` series: `ok` and `error`),
  `ydb.query.operation.duration`, `ydb.query.operation.result.rows`, and
  `ydb.query.operation.result.bytes` together when an operation outcome or result
  size is first recorded, and `ydb.query.operation.failed` registers one counter
  per status code when an error with that code is first recorded. The four
  terminal series (three `ydb.query.transaction.completed` counters: `commit`,
  `rollback`, and `error`, plus one `ydb.client.retry.duration` histogram) are
  registered together only when a transaction outcome or retry is first recorded,
  and `ydb.query.transaction.retry.started` registers one counter per status code
  when a retry with that code is first recorded. Named-query series are registered
  separately for each `(transaction_name, query_name)` pair.

## Migrating existing queries and alerts

The OTel alignment is a breaking metrics-contract change: old instruments are
removed rather than emitted as aliases, and the semantic splits above are
disjoint series. Update PromQL, alerts, and recording rules to the translated
underscore-names and new label keys. In particular, replace the old session
`active` state with `used`, query by `ydb_query_session_creating` separately,
and do not combine the closed and retired reasons into one family. Historical
samples already stored in a TSDB keep their old names; when temporarily joining
old and new history, exclude the rollout overlap to avoid double counting.

## Known limitations

- `ydb_grpc_client_errors` includes `grpc_code="cancelled"` when long-lived streams
  are dropped during expected reconnects or shutdown. Exclude that code from
  alerts if such reconnects are normal for your workload.
- `ydb_grpc_client_connections{state="idle"}` is **never emitted**: pool channels are
  created with `connect_lazy`, so an idle live-socket state cannot be observed.
  The gauge tracks pool entries, not live sockets. Each initialized entry adds
  one to `state="active"`; dropping its pool or removing the entry after a
  successful discovery subtracts that contribution exactly once.
- `ydb_query_session_acquire_completed{result="timeout|error"}` needs an
  overloaded or unavailable YDB; see the retry experiment above.

## Files

- `main.rs` — exporter install, client build, scenario scheduler, Ctrl+C/SIGTERM.
- `exporter.rs` — `PrometheusBuilder`: listener, histogram buckets, `install()`.
- `scenarios/` — the four scenario loops.
- `docker-compose.yaml` — includes the repo-root YDB service; adds
  VictoriaMetrics and Grafana (requires Docker Compose >= 2.20 for `include`).
- `victoria/scrape.yml` — scrape job for `host.docker.internal:9090`.
- `grafana/provisioning/` — datasource (`uid: victoria`) and dashboard provider.
- `grafana/dashboards/ydb-sdk-metrics.json` — provisioned dashboard, 4 sections
  (Client, Query Service, Session Pool, gRPC), ~29 panels.
