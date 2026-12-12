use super::TxMode;
use crate::errors::{YdbError, YdbResult};
use crate::session_pool::SessionPoolSettings;
use crate::test_integration_helper::{create_client, create_client_with_session_pool};
use crate::types::Value;
use crate::{Transaction, closure, ydb_struct};
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;
use tracing_test::traced_test;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

macro_rules! idem {
    ($builder:expr_2021) => {
        $builder.idempotent(true).timeout(TEST_TIMEOUT)
    };
}

fn unique_table_name(prefix: &str) -> String {
    format!(
        "{prefix}_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time before UNIX epoch")
            .as_nanos()
    )
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_select_one() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();

    let mut row = idem!(qc.query_row("SELECT 1 + 1 AS sum")).await?;
    let sum: i64 = row.remove_field_by_name("sum")?.try_into()?;
    assert_eq!(sum, 2);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_decodes_empty_lists_by_their_type() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();

    let mut row = idem!(qc.query_row(
        "SELECT
            ListCreate(Uint64) AS empty,
            AsList(ListCreate(Uint64), AsList(1ul)) AS nested,
            Just(ListCreate(Uint64)) AS optional,
            AsStruct(ListCreate(Uint64) AS refs, 7u AS n) AS in_struct"
    ))
    .await?;

    let empty: Vec<u64> = row.remove_field_by_name("empty")?.try_into()?;
    assert_eq!(empty, Vec::<u64>::new());
    let nested: Vec<Vec<u64>> = row.remove_field_by_name("nested")?.try_into()?;
    assert_eq!(nested, vec![vec![], vec![1]]);
    let Value::Optional(optional) = row.remove_field_by_name("optional")? else {
        panic!("an optional column decodes as an optional value");
    };
    let optional: Vec<u64> = optional
        .value
        .expect("the optional list is present")
        .try_into()?;
    assert_eq!(optional, Vec::<u64>::new());
    let mut in_struct: HashMap<String, Value> =
        row.remove_field_by_name("in_struct")?.try_into()?;
    let refs: Vec<u64> = in_struct
        .remove("refs")
        .expect("the struct has its list member")
        .try_into()?;
    assert_eq!(refs, Vec::<u64>::new());
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_exec_ddl() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let table_name = unique_table_name("query_client_test_exec_ddl");

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (id Int64, val Utf8, PRIMARY KEY(id))"
    )))
    .await?;
    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_autocommit_by_default() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let table_name = unique_table_name("query_client_with_commit");

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (id Int64, val Int64, PRIMARY KEY(id))"
    )))
    .await?;

    idem!(
        qc.exec(format!(
            "UPSERT INTO {table_name} (id, val) VALUES ($id, $val)"
        ))
        .param("$id", 1_i64)
        .param("$val", 77_i64)
    )
    .await?;

    let mut row = idem!(qc.query_row(format!("SELECT val FROM {table_name} WHERE id = 1"))).await?;
    let val: Option<i64> = row.remove_field_by_name("val")?.try_into()?;
    assert_eq!(val, Some(77));

    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_multi_result_set() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let set_count = qc
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let mut stream = tx.query("SELECT 42 AS a; SELECT 1 AS b, 2 AS c;").await?;
            let mut count = 0usize;
            while stream.next_result_set().await?.is_some() {
                count += 1;
            }
            stream.close().await?;
            Ok(count)
        }))
        .timeout(TEST_TIMEOUT)
        .await?;

    assert_eq!(set_count, 2);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_retry_tx_upsert() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let table_name = unique_table_name("query_client_test_upsert");

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (id Int64, val Utf8, PRIMARY KEY(id))"
    )))
    .await?;

    let upsert = format!("UPSERT INTO {table_name} (id, val) VALUES ($id, $val)");

    qc.retry_tx(closure!([&upsert], async |tx: &mut Transaction| {
        for id in 0..3_i64 {
            tx.exec(upsert)
                .param("$id", id)
                .param("$val", format!("v{id}"))
                .await?;
        }
        Ok(())
    }))
    .timeout(TEST_TIMEOUT)
    .await?;

    let mut row = idem!(qc.query_row(format!("SELECT COUNT(*) AS cnt FROM {table_name}"))).await?;
    let cnt: u64 = row.remove_field_by_name("cnt")?.try_into()?;
    assert_eq!(cnt, 3);

    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_pooled_session_select() -> YdbResult<()> {
    let client =
        create_client_with_session_pool(SessionPoolSettings::new().with_limit(4).with_warm_up(1))
            .await?;
    let mut qc = client.query_client();

    let mut row = idem!(qc.query_row("SELECT 1 + 1 AS sum")).await?;
    let sum: i64 = row.remove_field_by_name("sum")?.try_into()?;
    assert_eq!(sum, 2);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_implicit_session_select() -> YdbResult<()> {
    let client = create_client_with_session_pool(SessionPoolSettings::new().with_limit(1)).await?;
    let mut qc = client.query_client();

    let mut row = idem!(qc.query_row("SELECT 1 + 1 AS sum").with_implicit_session()).await?;
    let sum: i64 = row.remove_field_by_name("sum")?.try_into()?;
    assert_eq!(sum, 2);

    let stats = client.session_pool_stats();
    assert_eq!(stats.in_use, 0);
    assert_eq!(stats.idle, 0);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_snapshot_read_only_tx() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let value: i64 = qc
        .retry_tx(closure!(async |tx: &mut Transaction| {
            let mut row = tx.query_row("SELECT 42 AS v").await?;
            Ok(row.remove_field_by_name("v")?.try_into()?)
        }))
        .isolation(TxMode::SnapshotReadOnly)
        .timeout(TEST_TIMEOUT)
        .await?;

    assert_eq!(value, 42);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_lazy_tx_materializes_on_first_query() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let table_name = unique_table_name("query_lazy_tx");

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (id Int64, val Int64, PRIMARY KEY(id))"
    )))
    .await?;

    qc.retry_tx(closure!([&table_name], async |tx: &mut Transaction| {
        assert!(
            tx.tx_id_for_test().is_none(),
            "lazy transaction must not have tx_id before the first query"
        );

        tx.exec(format!(
            "UPSERT INTO {table_name} (id, val) VALUES ($id, $val)"
        ))
        .param("$id", 1_i64)
        .param("$val", 42_i64)
        .await?;

        let _tx_id = tx
            .tx_id_for_test()
            .filter(|id| !id.is_empty())
            .expect("lazy transaction must receive tx_id from the first ExecuteQuery");

        let mut row = tx
            .query_row(format!("SELECT val FROM {table_name} WHERE id = 1"))
            .await?;
        let val: Option<i64> = row.remove_field_by_name("val")?.try_into()?;
        assert_eq!(val, Some(42));

        Ok(())
    }))
    .timeout(TEST_TIMEOUT)
    .await?;

    let mut row = idem!(qc.query_row(format!("SELECT val FROM {table_name} WHERE id = 1"))).await?;
    let val: Option<i64> = row.remove_field_by_name("val")?.try_into()?;
    assert_eq!(val, Some(42));

    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_lazy_tx_commit_without_queries() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let value = qc
        .retry_tx(closure!(async |tx: &mut Transaction| {
            assert!(tx.tx_id_for_test().is_none());
            Ok(7_i32)
        }))
        .timeout(TEST_TIMEOUT)
        .await?;

    assert_eq!(value, 7);
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_explicit_begin_via_begin() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    qc.retry_tx(closure!(async |tx: &mut Transaction| {
        assert!(
            tx.tx_id_for_test().is_none(),
            "lazy transaction must not have tx_id before begin()"
        );
        tx.begin().await?;
        assert!(
            tx.tx_id_for_test().is_some_and(|id| !id.is_empty()),
            "explicit begin() must set tx_id before the first query"
        );

        let mut row = tx.query_row("SELECT 1 AS v").await?;
        let v: i64 = row.remove_field_by_name("v")?.try_into()?;
        assert_eq!(v, 1);
        Ok(())
    }))
    .timeout(TEST_TIMEOUT)
    .await?;

    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_explicit_begin_via_client_option() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    qc.retry_tx(closure!(async |tx: &mut Transaction| {
        tx.exec("SELECT 1 AS v").await?;
        assert!(
            tx.tx_id_for_test().is_some_and(|id| !id.is_empty()),
            "with_begin must obtain tx_id on the first operation via BeginTransaction RPC"
        );
        Ok(())
    }))
    .with_begin()
    .timeout(TEST_TIMEOUT)
    .await?;

    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_with_commit_on_last_query() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let table_name = unique_table_name("query_with_commit");

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (id Int64, val Int64, PRIMARY KEY(id))"
    )))
    .await?;

    qc.retry_tx(closure!([&table_name], async |tx: &mut Transaction| {
        tx.exec(format!(
            "UPSERT INTO {table_name} (id, val) VALUES ($id, $val)"
        ))
        .param("$id", 1_i64)
        .param("$val", 99_i64)
        .with_commit(true)
        .await?;

        assert!(
            tx.query_row(format!("SELECT val FROM {table_name} WHERE id = 1"))
                .await
                .is_err(),
            "query after with_commit must fail"
        );

        Ok(())
    }))
    .timeout(TEST_TIMEOUT)
    .await?;

    let mut row = idem!(qc.query_row(format!("SELECT val FROM {table_name} WHERE id = 1"))).await?;
    let val: Option<i64> = row.remove_field_by_name("val")?.try_into()?;
    assert_eq!(val, Some(99));

    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_execute_script() -> YdbResult<()> {
    let client = create_client().await?;
    let mut qc = client.query_client();
    let op_client = client.operation_client();
    let table_name = unique_table_name("query_execute_script");

    const UPSERT_ROWS_COUNT: i32 = 100_000;
    const BATCH_SIZE: i32 = 10_000;
    const EXPECTED_CHECKSUM: u64 = 4_999_950_000;

    assert_eq!(UPSERT_ROWS_COUNT % BATCH_SIZE, 0);

    let _ = idem!(qc.exec(format!("DROP TABLE IF EXISTS {table_name}"))).await;
    idem!(qc.exec(format!(
        "CREATE TABLE {table_name} (val Int64, PRIMARY KEY (val))"
    )))
    .await?;

    let upsert_query = format!("UPSERT INTO {table_name} SELECT val FROM AS_TABLE($values);");

    let mut upserted = 0_u32;
    for batch in 0..(UPSERT_ROWS_COUNT / BATCH_SIZE) {
        let from = batch * BATCH_SIZE;
        let to = from + BATCH_SIZE;
        let example = ydb_struct!("val" => 0_i32);
        let values: Vec<Value> = (from..to).map(|j| ydb_struct!("val" => j)).collect();
        let list = Value::list_from(example, values)?;
        idem!(qc.exec(&upsert_query).param("$values", list)).await?;
        upserted += (to - from) as u32;
    }
    assert_eq!(upserted, UPSERT_ROWS_COUNT as u32);

    let mut row = idem!(qc.query_row(format!("SELECT COUNT(*) AS cnt FROM {table_name}"))).await?;
    let rows_from_db: Option<u64> = row.remove_field_by_name("cnt")?.try_into()?;
    assert_eq!(rows_from_db.unwrap_or(0), UPSERT_ROWS_COUNT as u64);

    let mut row = idem!(qc.query_row(format!("SELECT SUM(val) AS s FROM {table_name}"))).await?;
    let checksum_from_db: Option<i64> = row.remove_field_by_name("s")?.try_into()?;
    assert_eq!(checksum_from_db.unwrap_or(0) as u64, EXPECTED_CHECKSUM);

    let op = qc
        .execute_script(format!("SELECT val FROM {table_name};"))
        .results_ttl(Duration::from_secs(3600))
        .timeout(TEST_TIMEOUT)
        .await?;

    let poll_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        assert!(
            Instant::now() < poll_deadline,
            "script operation did not become ready within 120s"
        );
        let status = op_client.get_operation(&op.id).await?;
        if status.ready {
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }

    let mut next_token = String::new();
    let mut rows_count = 0_usize;
    let mut checksum = 0_u64;

    loop {
        let page = qc
            .fetch_script_results(&op.id)
            .result_set_index(0)
            .rows_limit(1000)
            .fetch_token(&next_token)
            .timeout(TEST_TIMEOUT)
            .await?;
        next_token = page.next_fetch_token;
        assert_eq!(page.result_set_index, 0);

        for mut row in page.result_set {
            rows_count += 1;
            let val: Option<i64> = row.remove_field_by_name("val")?.try_into()?;
            checksum += val.unwrap_or(0) as u64;
        }

        if next_token.is_empty() {
            break;
        }
    }

    assert_eq!(rows_count, UPSERT_ROWS_COUNT as usize);
    assert_eq!(checksum, EXPECTED_CHECKSUM);

    op_client.forget_operation(&op.id).await?;
    idem!(qc.exec(format!("DROP TABLE {table_name}"))).await?;
    Ok(())
}

/// A read-only system table: present on every YDB instance, no fixture setup needed.
const SYSTEM_QUERY: &str = "SELECT * FROM `.sys/nodes`";

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_explain_returns_plan_and_ast() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let explained = qc.explain(SYSTEM_QUERY).timeout(TEST_TIMEOUT).await?;

    // Plan is JSON and AST is MiniKQL; both are server-version dependent, so assert only that
    // the server filled them in.
    assert!(
        !explained.query_plan.is_empty(),
        "query_plan must not be empty"
    );
    assert!(
        !explained.query_ast.is_empty(),
        "query_ast must not be empty"
    );
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_explain_rejects_invalid_syntax() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let err = qc
        .explain("SELECT FROM WHERE")
        .timeout(TEST_TIMEOUT)
        .await
        .expect_err("explain must reject invalid syntax");
    assert!(
        matches!(err, YdbError::YdbStatusError(_)),
        "expected a server status error, got {err:?}"
    );
    Ok(())
}

/// EXPLAIN compiles the query, so it resolves schema too — a missing table fails here.
#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_explain_rejects_missing_table() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let table = unique_table_name("no_such_table");
    let err = qc
        .explain(format!("SELECT * FROM `{table}`"))
        .timeout(TEST_TIMEOUT)
        .await
        .expect_err("explain must reject a missing table");
    assert!(
        matches!(err, YdbError::YdbStatusError(_)),
        "expected a server status error, got {err:?}"
    );
    Ok(())
}

/// Statements with nothing to plan (DDL) come back without `exec_stats`.
#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn query_client_explain_reports_statement_without_plan() -> YdbResult<()> {
    let client = create_client().await?;
    let qc = client.query_client();

    let table = unique_table_name("explain_ddl");
    let err = qc
        .explain(format!("CREATE TABLE {table} (id Int64, PRIMARY KEY(id))"))
        .timeout(TEST_TIMEOUT)
        .await
        .expect_err("DDL has no plan to return");
    assert!(
        matches!(err, YdbError::Custom(message) if message.contains("no query plan")),
        "expected the no-plan error"
    );
    Ok(())
}

#[tokio::test]
#[traced_test]
#[ignore] // need YDB access
async fn table_path_prefix_isolates_handles_and_transactions() -> YdbResult<()> {
    let client = create_client().await?;
    let mut scheme = client.scheme_client();
    let mut clients = Vec::new();
    for (directory, value) in [("query_prefix_first", 11_i64), ("query_prefix_second", 22)] {
        let path = format!("{}/{directory}", client.database());
        scheme.make_directory(path.clone()).await?;
        let mut scoped = client.query_client().with_table_path_prefix(path)?;
        idem!(scoped.exec("DROP TABLE IF EXISTS items")).await?;
        idem!(scoped.exec("CREATE TABLE items (id Int64, value Int64, PRIMARY KEY(id))")).await?;
        idem!(
            scoped
                .exec("UPSERT INTO items (id, value) VALUES (1, $value)")
                .param("$value", value)
        )
        .await?;
        clients.push(scoped);
    }
    let verify = async |mut scoped: super::QueryClient, expected: i64| {
        let read = "SELECT value FROM items WHERE id = $id";
        let mut row = idem!(scoped.query_row(read).param("$id", 1_i64)).await?;
        let value: Option<i64> = row.remove_field_by_name("value")?.try_into()?;
        assert_eq!(value, Some(expected));
        scoped
            .explain(read.replace("$id", "1"))
            .timeout(TEST_TIMEOUT)
            .await?;
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let value = scoped
            .retry_tx(closure!([&attempts], async |tx: &mut Transaction| {
                let mut row = tx.query_row("SELECT value FROM items WHERE id = 1").await?;
                let value: Option<i64> = row.remove_field_by_name("value")?.try_into()?;
                if attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                    return Err(YdbError::YdbStatusError(crate::errors::YdbStatusError::new(
                        "retry prefix inheritance",
                        ydb_grpc::ydb_proto::status_ids::StatusCode::Aborted as i32,
                        Vec::new(),
                    ))
                    .into());
                }
                Ok(value)
            }))
            .timeout(TEST_TIMEOUT)
            .await?;
        assert_eq!(value, Some(expected));
        assert!(attempts.load(std::sync::atomic::Ordering::Relaxed) >= 2);
        let operation = scoped
            .execute_script(read)
            .param("$id", 1_i64)
            .results_ttl(Duration::from_secs(60))
            .timeout(TEST_TIMEOUT)
            .await?;
        let operation_client = client.operation_client();
        tokio::time::timeout(Duration::from_secs(120), async {
            while !operation_client.get_operation(&operation.id).await?.ready {
                sleep(Duration::from_millis(100)).await;
            }
            YdbResult::Ok(())
        })
        .await
        .expect("script must finish")?;
        let page = scoped
            .fetch_script_results(&operation.id)
            .timeout(TEST_TIMEOUT)
            .await?;
        let mut rows = page.result_set.into_iter();
        let mut row = rows.next().expect("script returns one row");
        let value: Option<i64> = row.remove_field_by_name("value")?.try_into()?;
        assert_eq!(value, Some(expected));
        assert!(rows.next().is_none());
        YdbResult::Ok(())
    };
    let mut clients = clients.into_iter();
    let (first, second) = tokio::join!(
        verify(clients.next().expect("first scoped client"), 11),
        verify(clients.next().expect("second scoped client"), 22),
    );
    first?;
    second?;
    let first_table = format!("{}/query_prefix_first/items", client.database());
    let second_prefix = format!("{}/query_prefix_second", client.database());
    let root_relative_table = first_table
        .strip_prefix('/')
        .expect("absolute table path starts with /")
        .to_owned();
    let cases = [
        (client.query_client(), first_table.clone()),
        (
            client
                .query_client()
                .with_table_path_prefix(second_prefix)?,
            first_table,
        ),
        (
            client.query_client().with_table_path_prefix("/")?,
            root_relative_table,
        ),
    ];
    for (mut query_client, table_path) in cases {
        let mut row =
            idem!(query_client.query_row(format!("SELECT value FROM `{table_path}` WHERE id = 1")))
                .await?;
        let value: Option<i64> = row.remove_field_by_name("value")?.try_into()?;
        assert_eq!(value, Some(11));
    }

    let mut special_prefix = client
        .query_client()
        .with_table_path_prefix("/local/a\\\"\n\r\t\u{1}кириллица")?;
    let mut row = idem!(
        special_prefix
            .query_row("DECLARE $value AS Int64; SELECT $value AS value;")
            .param("$value", 42_i64)
    )
    .await?;
    let value: i64 = row.remove_field_by_name("value")?.try_into()?;
    assert_eq!(value, 42);
    Ok(())
}
