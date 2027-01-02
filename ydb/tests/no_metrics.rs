//! Runtime coverage for the default no-op recorder without default features.
//!
//! Run explicitly with:
//! `cargo test -p ydb --no-default-features --test no_metrics`.

mod mock_server;

use ydb::{ClientBuilder, YdbResult};

use crate::mock_server::query::QueryRowHandler;
use crate::mock_server::server::MockServer;

const DATABASE: &str = "/local";

#[tokio::test]
#[tracing_test::traced_test]
async fn query_succeeds_with_default_noop_metrics_recorder() -> YdbResult<()> {
    let handler = QueryRowHandler::new(tokio::sync::mpsc::unbounded_channel().0);
    let (server, _reply_tx) = MockServer::start(handler).await;
    let client = ClientBuilder::new_from_connection_string(format!(
        "{}{DATABASE}?use_discovery=false",
        server.endpoint()
    ))?
    .build()
    .await?;

    let mut row = client.query_client().query_row("SELECT 42 AS val").await?;
    let value: Option<i64> = row.remove_field_by_name("val")?.try_into()?;

    assert_eq!(
        value,
        Some(42),
        "a query without a metrics backend must return the mock row unchanged"
    );
    Ok(())
}
