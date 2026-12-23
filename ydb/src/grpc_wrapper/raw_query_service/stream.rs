use std::collections::BTreeMap;
use std::time::Duration;

use tracing::warn;

use crate::client_metrics::StreamDirection;
use crate::grpc_wrapper::grpc_stream_wrapper::GrpcStreamMetricsBound;
use crate::grpc_wrapper::raw_errors::RawResult;
use crate::grpc_wrapper::raw_query_service::execute_query::{
    RawQueryStatsPlan, append_rows_from_part, check_part, plan_from_part, stats_from_part,
    tx_id_from_part,
};
use crate::grpc_wrapper::raw_table_service::value::RawResultSet;
use ydb_grpc::ydb_proto::query::ExecuteQueryResponsePart;

pub(crate) struct StreamCloseMeta {
    pub tx_id: Option<String>,
}

#[derive(Default)]
struct PartialResultSet {
    columns: Vec<crate::grpc_wrapper::raw_table_service::value::RawColumn>,
    rows: Vec<Vec<crate::grpc_wrapper::raw_table_service::value::RawValue>>,
    truncated: bool,
}

pub(crate) struct ExecuteQueryStream {
    grpc: Option<tonic::Streaming<ExecuteQueryResponsePart>>,
    next_index: i64,
    pending_part: Option<ExecuteQueryResponsePart>,
    captured_tx_id: Option<String>,
    finished: bool,
    stats: Option<Duration>,
    plan: Option<RawQueryStatsPlan>,
    stream_metrics: Option<GrpcStreamMetricsBound>,
    #[cfg(test)]
    stale_index_drops: usize,
    #[cfg(test)]
    test_parts: Option<Vec<ExecuteQueryResponsePart>>,
    #[cfg(test)]
    test_close_error: Option<crate::grpc_wrapper::raw_errors::RawError>,
}

impl Drop for ExecuteQueryStream {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl ExecuteQueryStream {
    pub fn new(
        stream: tonic::Streaming<ExecuteQueryResponsePart>,
        stream_metrics: Option<GrpcStreamMetricsBound>,
    ) -> Self {
        Self {
            grpc: Some(stream),
            next_index: 0,
            pending_part: None,
            captured_tx_id: None,
            finished: false,
            stats: None,
            plan: None,
            stream_metrics,
            #[cfg(test)]
            stale_index_drops: 0,
            #[cfg(test)]
            test_parts: None,
            #[cfg(test)]
            test_close_error: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_test_parts(mut parts: Vec<ExecuteQueryResponsePart>) -> Self {
        parts.reverse();
        Self {
            grpc: None,
            next_index: 0,
            pending_part: None,
            captured_tx_id: None,
            finished: false,
            stats: None,
            plan: None,
            stream_metrics: None,
            stale_index_drops: 0,
            test_parts: Some(parts),
            test_close_error: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_close_error(
        mut self,
        error: crate::grpc_wrapper::raw_errors::RawError,
    ) -> Self {
        self.test_close_error = Some(error);
        self
    }

    pub fn stats(&self) -> Option<Duration> {
        self.stats
    }

    /// Query plan and AST from `exec_stats`, whichever the server filled in.
    ///
    /// In practice only `EXPLAIN` responses carry them: `collect_stats` sends `STATS_MODE_BASIC`,
    /// which reports neither. See [`RawQueryStatsPlan`] for the full matrix.
    pub(crate) fn take_query_plan(&mut self) -> Option<RawQueryStatsPlan> {
        self.plan.take()
    }

    fn absorb_part_metadata(&mut self, part: &ExecuteQueryResponsePart) -> Option<String> {
        if let Some(duration) = stats_from_part(part) {
            self.stats = Some(duration);
        }
        if let Some(plan) = plan_from_part(part) {
            self.plan = Some(plan);
        }
        if let Some(id) = tx_id_from_part(part) {
            self.captured_tx_id = Some(id.clone());
            return Some(id);
        }
        None
    }

    fn ingest_part(&mut self, part: &ExecuteQueryResponsePart) -> RawResult<Option<String>> {
        let tx_id = self.absorb_part_metadata(part);
        check_part(part)?;
        Ok(tx_id)
    }

    async fn grpc_message(
        stream: &mut tonic::Streaming<ExecuteQueryResponsePart>,
        metrics: Option<&GrpcStreamMetricsBound>,
    ) -> RawResult<Option<ExecuteQueryResponsePart>> {
        let part = stream.message().await?;
        if part.is_some()
            && let Some(metrics) = metrics
        {
            metrics.message(StreamDirection::Received);
        }
        Ok(part)
    }

    async fn recv_part(&mut self) -> RawResult<Option<ExecuteQueryResponsePart>> {
        if self.finished {
            return Ok(None);
        }
        if let Some(part) = self.pending_part.take() {
            return Ok(Some(part));
        }
        #[cfg(test)]
        if let Some(parts) = &mut self.test_parts {
            return match parts.pop() {
                Some(part) => Ok(Some(part)),
                None => {
                    self.finished = true;
                    Ok(None)
                }
            };
        }
        match self.grpc.as_mut() {
            Some(stream) => match Self::grpc_message(stream, self.stream_metrics.as_ref()).await? {
                Some(part) => Ok(Some(part)),
                None => {
                    self.finished = true;
                    Ok(None)
                }
            },
            None => {
                self.finished = true;
                Ok(None)
            }
        }
    }

    fn append_part_to_index(
        by_index: &mut BTreeMap<i64, PartialResultSet>,
        part: ExecuteQueryResponsePart,
    ) -> RawResult<()> {
        if part.result_set.is_none() {
            return Ok(());
        }
        let index = part.result_set_index;
        let partial = by_index.entry(index).or_default();
        append_rows_from_part(
            &mut partial.columns,
            &mut partial.rows,
            &mut partial.truncated,
            part,
        )
    }

    async fn finish_with_error(
        &mut self,
        error: crate::grpc_wrapper::raw_errors::RawError,
    ) -> crate::grpc_wrapper::raw_errors::RawError {
        if !matches!(
            error,
            crate::grpc_wrapper::raw_errors::RawError::YdbStatus(_)
        ) {
            return error;
        }

        // A YDB operation status is an application-level terminal outcome, not a
        // transport failure. Consume the clean response trailer so dropping the
        // stream cannot turn it into a synthetic CANCELLED transport error. If
        // the trailer itself fails, prefer that transport error: the session is
        // no longer known to be reusable.
        let drain_result: RawResult<()> = async {
            while let Some(part) = self.recv_part().await? {
                self.absorb_part_metadata(&part);
            }
            Ok(())
        }
        .await;
        drop(self.grpc.take());
        self.finished = true;
        match drain_result {
            Ok(()) => error,
            Err(transport_error) => transport_error,
        }
    }

    /// Drain the stream and assemble all result sets, buffering parts by
    /// `result_set_index`. Required when `concurrent_result_sets=true` because
    /// the server may interleave parts from different result sets.
    pub async fn materialize_all_result_sets(&mut self) -> RawResult<Vec<RawResultSet>> {
        let mut by_index: BTreeMap<i64, PartialResultSet> = BTreeMap::new();

        let result: RawResult<Vec<RawResultSet>> = async {
            while let Some(part) = self.recv_part().await? {
                if let Err(error) = self.ingest_part(&part) {
                    return Err(self.finish_with_error(error).await);
                }
                Self::append_part_to_index(&mut by_index, part)?;
            }

            Ok(by_index
                .into_values()
                .map(|partial| RawResultSet {
                    columns: partial.columns,
                    rows: partial.rows,
                    truncated: partial.truncated,
                })
                .collect())
        }
        .await;

        drop(self.grpc.take());
        self.finished = true;
        result
    }

    /// Read the first response part so transaction `tx_id` is captured before iteration.
    pub async fn prime_first_part(&mut self) -> RawResult<()> {
        if self.pending_part.is_some() || self.grpc.is_none() || self.finished {
            return Ok(());
        }
        let Some(stream) = self.grpc.as_mut() else {
            return Ok(());
        };
        match Self::grpc_message(stream, self.stream_metrics.as_ref()).await? {
            Some(part) => {
                if let Err(error) = self.ingest_part(&part) {
                    return Err(self.finish_with_error(error).await);
                }
                self.pending_part = Some(part);
            }
            None => self.finished = true,
        }
        Ok(())
    }

    pub async fn next_result_set(&mut self) -> RawResult<Option<(RawResultSet, Option<String>)>> {
        if self.finished {
            return Ok(None);
        }

        let mut columns = Vec::new();
        let mut rows = Vec::new();
        let mut truncated = false;
        let mut tx_id = None;

        loop {
            let target_index = self.next_index;
            let part = match self.recv_part().await? {
                Some(part) => part,
                None => {
                    if rows.is_empty() && columns.is_empty() {
                        return Ok(None);
                    }
                    return Ok(Some((
                        RawResultSet {
                            columns,
                            rows,
                            truncated,
                        },
                        tx_id,
                    )));
                }
            };

            let tx_id_from_part = match self.ingest_part(&part) {
                Ok(tx_id) => tx_id,
                Err(error) => return Err(self.finish_with_error(error).await),
            };
            if tx_id_from_part.is_some() {
                tx_id = tx_id_from_part;
            }
            if part.result_set.is_none() {
                continue;
            }

            if part.result_set_index < target_index {
                #[cfg(test)]
                {
                    self.stale_index_drops += 1;
                }
                warn!(
                    got = part.result_set_index,
                    expected = target_index,
                    "dropping stream part with stale result_set_index"
                );
                continue;
            }

            if part.result_set_index > target_index {
                if rows.is_empty() && columns.is_empty() {
                    if part.result_set_index > self.next_index + 1 {
                        warn!(
                            from = self.next_index,
                            to = part.result_set_index,
                            "skipping result set indices in stream"
                        );
                    }
                    self.next_index = part.result_set_index;
                } else {
                    self.pending_part = Some(part);
                    self.next_index += 1;
                    return Ok(Some((
                        RawResultSet {
                            columns,
                            rows,
                            truncated,
                        },
                        tx_id,
                    )));
                }
            }

            append_rows_from_part(&mut columns, &mut rows, &mut truncated, part)?;

            let collecting_index = self.next_index;
            match self.recv_part().await? {
                Some(next) => {
                    let tx_id_from_part = match self.ingest_part(&next) {
                        Ok(tx_id) => tx_id,
                        Err(error) => return Err(self.finish_with_error(error).await),
                    };
                    if tx_id_from_part.is_some() {
                        tx_id = tx_id_from_part;
                    }
                    if next.result_set.is_none() {
                        continue;
                    }
                    if next.result_set_index > collecting_index {
                        self.pending_part = Some(next);
                        self.next_index += 1;
                        return Ok(Some((
                            RawResultSet {
                                columns,
                                rows,
                                truncated,
                            },
                            tx_id,
                        )));
                    }
                    if next.result_set_index < collecting_index {
                        #[cfg(test)]
                        {
                            self.stale_index_drops += 1;
                        }
                        warn!(
                            got = next.result_set_index,
                            expected = collecting_index,
                            "dropping stream part with stale result_set_index"
                        );
                        continue;
                    }
                    append_rows_from_part(&mut columns, &mut rows, &mut truncated, next)?;
                }
                None => {
                    self.finished = true;
                    self.next_index += 1;
                    if rows.is_empty() && columns.is_empty() {
                        return Ok(None);
                    }
                    return Ok(Some((
                        RawResultSet {
                            columns,
                            rows,
                            truncated,
                        },
                        tx_id,
                    )));
                }
            }
        }
    }

    pub fn take_captured_tx_id(&mut self) -> Option<String> {
        if let Some(id) = self.captured_tx_id.take() {
            return Some(id);
        }
        self.pending_part.as_ref().and_then(tx_id_from_part)
    }

    pub(crate) fn in_progress(&self) -> bool {
        !self.finished
    }

    /// Drop the gRPC stream without draining unread parts (sends RST_STREAM).
    pub fn cancel(&mut self) {
        if let Some(part) = self.pending_part.take() {
            self.absorb_part_metadata(&part);
        }
        drop(self.grpc.take());
        self.finished = true;
    }

    pub async fn close(&mut self) -> RawResult<StreamCloseMeta> {
        if let Some(part) = self.pending_part.take() {
            self.absorb_part_metadata(&part);
        }
        drop(self.grpc.take());
        self.finished = true;
        #[cfg(test)]
        if let Some(error) = self.test_close_error.take() {
            return Err(error);
        }
        Ok(StreamCloseMeta {
            tx_id: self.captured_tx_id.take(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc_wrapper::raw_table_service::value::{RawResultSet, RawValue};
    use ydb_grpc::ydb_proto::query::ExecuteQueryResponsePart;
    use ydb_grpc::ydb_proto::status_ids::StatusCode;

    fn part_with_row(index: i64, column: &str, value: i64) -> ExecuteQueryResponsePart {
        let col_type = crate::grpc_wrapper::raw_table_service::value::r#type::RawType::Int64.into();
        let row = ydb_grpc::ydb_proto::Value {
            items: vec![RawValue::Int64(value).into()],
            ..Default::default()
        };
        part_with_rows(
            index,
            Some(vec![ydb_grpc::ydb_proto::Column {
                name: column.to_string(),
                r#type: Some(col_type),
            }]),
            vec![row],
        )
    }

    fn part_with_rows(
        index: i64,
        columns: Option<Vec<ydb_grpc::ydb_proto::Column>>,
        rows: Vec<ydb_grpc::ydb_proto::Value>,
    ) -> ExecuteQueryResponsePart {
        ExecuteQueryResponsePart {
            status: StatusCode::Success as i32,
            issues: vec![],
            result_set_index: index,
            result_set: columns.map(|columns| ydb_grpc::ydb_proto::ResultSet {
                columns,
                rows,
                truncated: false,
                ..Default::default()
            }),
            exec_stats: None,
            tx_meta: None,
        }
    }

    fn error_part(index: i64) -> ExecuteQueryResponsePart {
        ExecuteQueryResponsePart {
            status: StatusCode::BadRequest as i32,
            issues: vec![],
            result_set_index: index,
            result_set: None,
            exec_stats: None,
            tx_meta: None,
        }
    }

    fn metadata_only_part(index: i64) -> ExecuteQueryResponsePart {
        ExecuteQueryResponsePart {
            status: StatusCode::Success as i32,
            issues: vec![],
            result_set_index: index,
            result_set: None,
            exec_stats: None,
            tx_meta: None,
        }
    }

    fn row_values(set: &RawResultSet) -> Vec<i64> {
        set.rows
            .iter()
            .map(|row| match row.first() {
                Some(RawValue::Int64(v)) => *v,
                other => panic!("unexpected cell: {other:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn materialize_all_result_sets_reassembles_interleaved_parts() {
        // Server may deliver RS0/RS1 parts out of order when concurrent_result_sets=true.
        let mut stream = ExecuteQueryStream::from_test_parts(vec![
            part_with_row(0, "a", 10),
            part_with_row(1, "b", 20),
            part_with_row(0, "a", 11),
            part_with_row(1, "b", 21),
        ]);

        let sets = stream
            .materialize_all_result_sets()
            .await
            .expect("materialize stream");

        assert_eq!(sets.len(), 2);
        assert_eq!(row_values(&sets[0]), vec![10, 11]);
        assert_eq!(row_values(&sets[1]), vec![20, 21]);
    }

    #[tokio::test]
    async fn materialize_all_result_sets_accepts_empty_continuation_parts() {
        let col_type = crate::grpc_wrapper::raw_table_service::value::r#type::RawType::Int64.into();
        let row = |v: i64| ydb_grpc::ydb_proto::Value {
            items: vec![RawValue::Int64(v).into()],
            ..Default::default()
        };
        let columns = vec![ydb_grpc::ydb_proto::Column {
            name: "a".to_string(),
            r#type: Some(col_type),
        }];

        let mut stream = ExecuteQueryStream::from_test_parts(vec![
            part_with_rows(0, Some(columns.clone()), vec![row(10)]),
            part_with_rows(0, None, vec![]),
            part_with_rows(0, Some(vec![]), vec![row(11)]),
        ]);

        let sets = stream
            .materialize_all_result_sets()
            .await
            .expect("materialize stream");

        assert_eq!(sets.len(), 1);
        assert_eq!(row_values(&sets[0]), vec![10, 11]);
        assert!(stream.finished);
        assert!(stream.grpc.is_none());
    }

    #[tokio::test]
    async fn materialize_all_result_sets_propagates_part_errors() {
        let mut stream =
            ExecuteQueryStream::from_test_parts(vec![part_with_row(0, "a", 10), error_part(1)]);

        let err = stream
            .materialize_all_result_sets()
            .await
            .expect_err("expected part status error");

        assert!(matches!(
            err,
            crate::grpc_wrapper::raw_errors::RawError::YdbStatus(_)
        ));
        assert!(stream.finished);
        assert!(stream.grpc.is_none());
    }

    #[tokio::test]
    async fn materialize_all_result_sets_drains_clean_status_errors() {
        let mut stream =
            ExecuteQueryStream::from_test_parts(vec![error_part(0), metadata_only_part(0)]);

        let err = stream
            .materialize_all_result_sets()
            .await
            .expect_err("expected part status error");

        assert!(matches!(
            err,
            crate::grpc_wrapper::raw_errors::RawError::YdbStatus(_)
        ));
        assert!(
            stream
                .test_parts
                .as_ref()
                .is_some_and(|parts| parts.is_empty()),
            "a terminal YDB status must drain the clean response before returning"
        );
    }

    #[tokio::test]
    async fn next_result_set_accepts_trailing_metadata_without_stale_drop() {
        let mut stream = ExecuteQueryStream::from_test_parts(vec![
            part_with_row(0, "a", 10),
            part_with_row(1, "b", 20),
            metadata_only_part(0),
        ]);

        let (first, _) = stream
            .next_result_set()
            .await
            .expect("first result set")
            .expect("first result set must exist");
        let (second, _) = stream
            .next_result_set()
            .await
            .expect("second result set")
            .expect("second result set must exist");
        assert!(
            stream
                .next_result_set()
                .await
                .expect("stream end")
                .is_none()
        );

        assert_eq!(row_values(&first), vec![10]);
        assert_eq!(row_values(&second), vec![20]);
        assert_eq!(
            stream.stale_index_drops, 0,
            "trailing metadata must not be dropped as a stale data part"
        );
    }

    #[tokio::test]
    async fn materialize_all_result_sets_skips_metadata_only_parts() {
        let mut stream = ExecuteQueryStream::from_test_parts(vec![
            metadata_only_part(0),
            part_with_row(0, "a", 10),
            metadata_only_part(1),
        ]);

        let sets = stream
            .materialize_all_result_sets()
            .await
            .expect("materialize stream");

        assert_eq!(sets.len(), 1);
        assert_eq!(row_values(&sets[0]), vec![10]);
    }
}
