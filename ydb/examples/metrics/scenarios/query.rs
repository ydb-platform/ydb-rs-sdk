//! Query-service scenarios: one-shot queries, failing queries, retried
//! transactions (commit and rollback), streaming, DDL, and scripts.
//!
//! Each tick runs the selected subscenario or picks one at random. The comments
//! map every operation to the metric series it moves:
//! - `ydb_client_query_row_calls`, `ydb_client_transaction_*_calls`,
//!   `ydb_client_retry_duration` (seconds), `ydb_client_operation_duration`;
//! - query service: `ydb_query_operation_completed{transaction_name,operation_name,query_operation,result}`,
//!   `ydb_query_operation_duration{transaction_name,operation_name,query_operation}` (seconds),
//!   `ydb_query_operation_result_rows` / `ydb_query_operation_result_bytes{transaction_name,operation_name,query_operation}` (u64),
//!   `ydb_query_operation_failed{transaction_name,operation_name,query_operation,status_code}`,
//!   `ydb_query_transaction_completed{transaction_name,result}`,
//!   `ydb_client_retry_duration{transaction_name}`,
//!   `ydb_query_transaction_retry_started{transaction_name,status_code}`;
//! - named queries (`.with_name(...)`): the same outcomes mirrored into
//!   `ydb_query_named_operation_completed{query_name,result}`,
//!   `ydb_query_named_operation_duration{query_name}`,
//!   `ydb_query_named_operation_failed{query_name,status_code}`,
//!   `ydb_query_named_result_rows` / `ydb_query_named_result_bytes{query_name}`;
//! - session pool on the implicit-session path: `ydb_query_session_acquire_*`,
//!   `ydb_query_session_use_duration`;
//! - gRPC: every RPC lands in `ydb_grpc_client_requests{endpoint,service,method,grpc_code}`
//!   (+ duration histogram), the query stream adds
//!   `ydb_grpc_client_stream_messages{direction="received"}`.

use std::time::Duration;

use rand::Rng;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use ydb::{Transaction, YdbError, YdbResult, closure};

use crate::SharedClient;
use crate::scenarios::sleep_jittered;

const TABLE: &str = "metrics_example";
const MIN_INTERVAL: Duration = Duration::from_secs(5);
const MAX_INTERVAL: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum QuerySubscenario {
    QueryRow = 1,
    FailingQuery = 2,
    RetryTxCommit = 3,
    RetryTxRollback = 4,
    Stream = 5,
    ExecDdl = 6,
    Script = 7,
    Explain = 8,
    NamedQueryRow = 9,
    NamedFailingQuery = 10,
}

impl QuerySubscenario {
    const ALL: [Self; 10] = [
        Self::QueryRow,
        Self::FailingQuery,
        Self::RetryTxCommit,
        Self::RetryTxRollback,
        Self::Stream,
        Self::ExecDdl,
        Self::Script,
        Self::Explain,
        Self::NamedQueryRow,
        Self::NamedFailingQuery,
    ];
}

pub(crate) fn parse_query_subscenario(value: &str) -> Result<QuerySubscenario, String> {
    match value {
        "1" => Ok(QuerySubscenario::QueryRow),
        "2" => Ok(QuerySubscenario::FailingQuery),
        "3" => Ok(QuerySubscenario::RetryTxCommit),
        "4" => Ok(QuerySubscenario::RetryTxRollback),
        "5" => Ok(QuerySubscenario::Stream),
        "6" => Ok(QuerySubscenario::ExecDdl),
        "7" => Ok(QuerySubscenario::Script),
        "8" => Ok(QuerySubscenario::Explain),
        "9" => Ok(QuerySubscenario::NamedQueryRow),
        "10" => Ok(QuerySubscenario::NamedFailingQuery),
        _ => Err(format!(
            "expected a query subscenario number from 1 to 10, got {value:?}"
        )),
    }
}

fn tick_subscenario(selected: Option<QuerySubscenario>) -> QuerySubscenario {
    selected.unwrap_or_else(|| {
        let index = rand::thread_rng().gen_range(0..QuerySubscenario::ALL.len());
        QuerySubscenario::ALL[index]
    })
}

/// Pick the selected or a random subscenario per tick against the current client.
pub(crate) async fn run(
    client: SharedClient,
    cancel: CancellationToken,
    selected: Option<QuerySubscenario>,
) {
    // One-time DDL so the transactional scenarios have a table to work with.
    if let Err(err) = ensure_table(&client.read().await.clone()).await {
        warn!(
            ?err,
            "table setup failed; DDL/transaction scenarios will fail until it succeeds"
        );
    }

    loop {
        if !sleep_jittered(&cancel, MIN_INTERVAL, MAX_INTERVAL).await {
            return;
        }
        let client = client.read().await.clone();
        let result = match tick_subscenario(selected) {
            QuerySubscenario::QueryRow => query_row_tick(&client).await,
            QuerySubscenario::FailingQuery => failing_query_tick(&client).await,
            QuerySubscenario::RetryTxCommit => retry_tx_commit_tick(&client).await,
            QuerySubscenario::RetryTxRollback => retry_tx_rollback_tick(&client).await,
            QuerySubscenario::Stream => stream_tick(&client).await,
            QuerySubscenario::ExecDdl => exec_ddl_tick(&client).await,
            QuerySubscenario::Script => script_tick(&client).await,
            QuerySubscenario::Explain => explain_tick(&client).await,
            QuerySubscenario::NamedQueryRow => named_query_row_tick(&client).await,
            QuerySubscenario::NamedFailingQuery => named_failing_query_tick(&client).await,
        };
        if let Err(err) = result {
            warn!(?err, "query scenario tick failed");
        }
    }
}

async fn ensure_table(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    qc.exec(format!(
        "CREATE TABLE IF NOT EXISTS {TABLE} (id Uint64 NOT NULL, val Utf8, PRIMARY KEY(id))"
    ))
    .await?;
    Ok(())
}

/// One-shot parameterized `query_row`.
///
/// Moves: `ydb_client_query_row_calls`,
/// `ydb_query_operation_completed{query_operation="query_row",result="ok"}`, the
/// operation duration/rows/bytes histograms, `ydb_client_retry_duration`,
/// session pool acquire/use series.
async fn query_row_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    let mut row = qc
        .query_row("SELECT $value AS value")
        .param("$value", 42_u64)
        .await?;
    let _value: Option<u64> = row.remove_field_by_name("value")?.try_into()?;
    Ok(())
}

/// Explain the example query without executing it.
///
/// Moves `ydb_query_operation_completed{query_operation="explain",result="ok"}` and its
/// duration histogram. Explain has no result rows/bytes observations.
async fn explain_tick(client: &ydb::Client) -> YdbResult<()> {
    let qc = client.query_client();
    let explanation = qc.explain(format!("SELECT id, val FROM {TABLE}")).await?;
    tracing::debug!(
        plan = %explanation.query_plan,
        ast = %explanation.query_ast,
        "query explained"
    );
    Ok(())
}

/// A syntactically valid query against a missing table.
///
/// Teaching point: the gRPC RPC itself succeeds (`grpc_code="ok"` in
/// `ydb_grpc_client_requests`) — the failure is application-level, so the
/// query-service series move instead:
/// `ydb_query_operation_completed{query_operation="query_row",result="error"}` and
/// `ydb_query_operation_failed{query_operation="query_row",status_code=...}`.
async fn failing_query_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    match qc
        .query_row("SELECT * FROM no_such_table_for_metrics_demo")
        .await
    {
        Ok(_) => {
            warn!("missing-table query unexpectedly succeeded");
            Ok(())
        }
        Err(err) => {
            tracing::debug!(?err, "expected query failure observed");
            Ok(())
        }
    }
}

/// `retry_tx` that upserts and reads back: Ok from the callback commits.
///
/// Moves: `ydb_client_transaction_exec_calls`,
/// `ydb_client_transaction_query_row_calls`,
/// `ydb_client_transaction_commit_calls`,
/// `ydb_query_transaction_completed{result="commit",transaction_name="transfer"}`,
/// `ydb_client_retry_duration{transaction_name="transfer"}`,
/// `ydb_query_named_operation_completed{transaction_name="transfer",query_name="debit_account"}`,
/// `ydb_client_operation_duration`.
async fn retry_tx_commit_tick(client: &ydb::Client) -> YdbResult<()> {
    let qc = client.query_client();
    let count: u64 = qc
        .retry_tx(closure!(async |tx: &mut Transaction| {
            tx.exec(format!(
                "UPSERT INTO {TABLE} (id, val) VALUES (1, \"committed\")"
            ))
            .with_name("debit_account")
            .await?;
            let mut row = tx
                .query_row(format!("SELECT COUNT(*) AS cnt FROM {TABLE}"))
                .await?;
            let cnt: Option<u64> = row.remove_field_by_name("cnt")?.try_into()?;
            Ok(cnt.unwrap_or(0))
        }))
        .with_name("transfer")
        .await?;
    tracing::debug!(count, "retry_tx committed");
    Ok(())
}

/// `retry_tx` that rolls the transaction back explicitly.
///
/// Moves: `ydb_query_transaction_completed{result="rollback"}` (or `"error"` if
/// the rollback itself fails). `ydb_query_transaction_retry_started{status_code}`
/// stays zero here — nothing retryable happens; to see retries, stop the local
/// YDB mid-run so the SDK observes ABORTED/UNAVAILABLE statuses.
async fn retry_tx_rollback_tick(client: &ydb::Client) -> YdbResult<()> {
    let qc = client.query_client();
    qc.retry_tx(closure!(async |tx: &mut Transaction| {
        tx.exec(format!("DELETE FROM {TABLE} WHERE id = 987654321"))
            .await?;
        // Explicit rollback: no commit, no retry, no error.
        tx.rollback().await?;
        Ok(())
    }))
    .await?;
    Ok(())
}

/// Materialized multi-row result set plus a multi-result-set stream.
///
/// Moves: `ydb_query_operation_completed{query_operation="query_result_set"|"query"}`,
/// accumulated `ydb_query_operation_result_rows` / `ydb_query_operation_result_bytes`, and
/// `ydb_grpc_client_stream_messages{direction="received"}` on the query-stream
/// RPC (each received part is one stream message).
async fn stream_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();

    let result_set = qc
        .query_result_set(format!("SELECT id, val FROM {TABLE}"))
        .await?;
    let mut rows = 0_u64;
    for _row in result_set {
        rows += 1;
    }
    tracing::debug!(rows, "materialized result set drained");

    let mut stream = qc.query("SELECT 1 AS a; SELECT 2 AS b, 3 AS c;").await?;
    let mut sets = 0_u64;
    while let Some(result_set) = stream.next_result_set().await? {
        sets += 1;
        for _row in result_set {
            rows += 1;
        }
    }
    stream.close().await?;
    tracing::debug!(rows, sets, "stream drained");
    Ok(())
}

/// DDL round trip through `exec`.
///
/// Moves: `ydb_query_operation_completed{query_operation="exec",result="ok"}` plus the
/// operation duration histogram.
async fn exec_ddl_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    qc.exec(format!(
        "CREATE TABLE IF NOT EXISTS {TABLE}_ddl (id Uint64 NOT NULL, PRIMARY KEY(id))"
    ))
    .await?;
    qc.exec(format!("DROP TABLE {TABLE}_ddl")).await?;
    Ok(())
}

/// Named one-shot `query_row`: the `.with_name(...)` constant mirrors the
/// outcome into the named series alongside the common ones.
///
/// Moves: `ydb_query_named_operation_completed{query_name="example_get_value",result="ok"}`,
/// `ydb_query_named_operation_duration{query_name="example_get_value"}`,
/// `ydb_query_named_result_rows` / `ydb_query_named_result_bytes{query_name="example_get_value"}`,
/// plus the common `ydb_query_operation_completed{query_operation="query_row"}` series.
async fn named_query_row_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    let mut row = qc
        .query_row("SELECT $value AS value")
        .param("$value", 42_u64)
        .with_name("example_get_value")
        .await?;
    let _value: Option<u64> = row.remove_field_by_name("value")?.try_into()?;
    Ok(())
}

/// Named failing query: a missing table under a constant name.
///
/// Moves: `ydb_query_named_operation_completed{query_name="example_missing_table",result="error"}`
/// and `ydb_query_named_operation_failed{query_name="example_missing_table",status_code=...}`
/// (plus the common error series).
async fn named_failing_query_tick(client: &ydb::Client) -> YdbResult<()> {
    let mut qc = client.query_client();
    match qc
        .query_row("SELECT * FROM no_such_table_for_metrics_demo")
        .with_name("example_missing_table")
        .await
    {
        Ok(_) => {
            warn!("missing-table query unexpectedly succeeded");
            Ok(())
        }
        Err(err) => {
            tracing::debug!(?err, "expected named query failure observed");
            Ok(())
        }
    }
}

/// Long-running script: start, poll until ready, paginate results.
/// Moves operation/duration histograms for both `execute_script` and
/// `fetch_script_results`. Only `fetch_script_results` records rows/bytes.
async fn script_tick(client: &ydb::Client) -> YdbResult<()> {
    use std::time::Instant;

    use tokio::time::sleep;

    let mut qc = client.query_client();
    let op_client = client.operation_client();

    qc.exec(format!("DELETE FROM {TABLE}")).await?;
    qc.exec(format!(
        "UPSERT INTO {TABLE} (id, val) VALUES (7, \"scripted\")"
    ))
    .await?;

    let op = qc
        .execute_script(format!("SELECT id, val FROM {TABLE} WHERE id = $id"))
        .param("$id", 7_u64)
        .results_ttl(Duration::from_secs(3600))
        .await?;

    let poll_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if Instant::now() >= poll_deadline {
            return Err(YdbError::Custom(
                "script operation polling timed out".into(),
            ));
        }
        let status = op_client.get_operation(&op.id).await?;
        if status.ready {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }

    let mut next_token = String::new();
    loop {
        let page = qc
            .fetch_script_results(&op.id)
            .result_set_index(0)
            .rows_limit(100)
            .fetch_token(&next_token)
            .await?;
        next_token = page.next_fetch_token;
        for mut row in page.result_set {
            let id: Option<u64> = row.remove_field_by_name("id")?.try_into()?;
            tracing::debug!(?id, "script row");
        }
        if next_token.is_empty() {
            break;
        }
    }

    op_client.forget_operation(&op.id).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{QuerySubscenario, tick_subscenario};

    #[test]
    fn selected_subscenario_is_used_instead_of_random_choice() {
        assert_eq!(
            tick_subscenario(Some(QuerySubscenario::Script)),
            QuerySubscenario::Script
        );
    }
}
