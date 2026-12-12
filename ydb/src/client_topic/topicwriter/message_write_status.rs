use ydb_grpc::ydb_proto::topic::stream_write_message::write_response;

use crate::{YdbError, YdbResult};

/// Details of a message written to a topic partition.
#[cfg_attr(not(feature = "force-exhaustive-all"), non_exhaustive)]
#[derive(Debug)]
pub struct MessageWriteInfo {
    /// Offset assigned to the message within the partition.
    pub offset: i64,
}

/// Reason the server skipped a topic message.
#[cfg_attr(not(feature = "force-exhaustive-all"), non_exhaustive)]
#[derive(Debug)]
pub enum MessageSkipReason {
    /// The server did not specify a reason.
    Unspecified,
    /// The server has already seen this sequence number for the producer.
    AlreadyWritten,
    /// A reason code that this SDK version does not recognize.
    UnknownReasonCode(i32),
}

/// Details of a topic write accepted as part of a transaction.
#[cfg_attr(not(feature = "force-exhaustive-all"), non_exhaustive)]
#[derive(Debug)]
pub struct MessageWriteInTxInfo {}

/// Acknowledgement returned by [`TopicWriter::write_with_ack`](crate::TopicWriter::write_with_ack)
/// or by awaiting the future from [`write_with_ack_future`](crate::TopicWriter::write_with_ack_future).
///
/// A producer retrying the same message with the same producer ID and sequence
/// number can distinguish a duplicate from other skipped writes.
///
/// ```no_run
/// use ydb::{MessageSkipReason, MessageWriteStatus, TopicWriter, TopicWriterMessage, YdbResult};
///
/// async fn confirmed(writer: &TopicWriter, message: TopicWriterMessage) -> YdbResult<bool> {
///     let status = writer.write_with_ack(message).await?;
///     Ok(matches!(
///         status,
///         MessageWriteStatus::Written(_)
///             | MessageWriteStatus::Skipped(MessageSkipReason::AlreadyWritten)
///     ))
/// }
/// ```
#[cfg_attr(not(feature = "force-exhaustive-all"), non_exhaustive)]
#[derive(Debug)]
pub enum MessageWriteStatus {
    /// The server wrote the message and assigned it an offset.
    Written(MessageWriteInfo),
    /// The server skipped the write for the given reason.
    Skipped(MessageSkipReason),
    /// The message becomes visible only after the transaction commits.
    WrittenInTx(MessageWriteInTxInfo),
    /// The acknowledgement contained no recognized write status.
    Unknown,
}

pub(crate) struct WriteAck {
    pub seq_no: i64,
    pub status: MessageWriteStatus,
}

pub(crate) type MessageWriteStatusValidator =
    fn(MessageWriteStatus) -> YdbResult<MessageWriteStatus>;

pub(crate) fn accept_any_write_status(status: MessageWriteStatus) -> YdbResult<MessageWriteStatus> {
    Ok(status)
}

pub(crate) fn expect_transactional_write_status(
    status: MessageWriteStatus,
) -> YdbResult<MessageWriteStatus> {
    match status {
        MessageWriteStatus::WrittenInTx(_) => Ok(status),
        other_status => Err(YdbError::custom(format!(
            "expected WrittenInTx ack from server, got: {other_status:?}"
        ))),
    }
}

impl From<i32> for MessageSkipReason {
    fn from(value: i32) -> Self {
        use write_response::write_ack::skipped::Reason;

        let Ok(reason) = Reason::try_from(value) else {
            return MessageSkipReason::UnknownReasonCode(value);
        };

        match reason {
            Reason::Unspecified => MessageSkipReason::Unspecified,
            Reason::AlreadyWritten => MessageSkipReason::AlreadyWritten,
        }
    }
}

impl From<Option<write_response::write_ack::MessageWriteStatus>> for MessageWriteStatus {
    fn from(value: Option<write_response::write_ack::MessageWriteStatus>) -> Self {
        match value {
            None => MessageWriteStatus::Unknown,
            Some(write_response::write_ack::MessageWriteStatus::Written(write_info)) => {
                MessageWriteStatus::Written(MessageWriteInfo {
                    offset: write_info.offset,
                })
            }
            Some(write_response::write_ack::MessageWriteStatus::Skipped(skip_info)) => {
                MessageWriteStatus::Skipped(MessageSkipReason::from(skip_info.reason))
            }
            Some(write_response::write_ack::MessageWriteStatus::WrittenInTx(_write_info)) => {
                MessageWriteStatus::WrittenInTx(MessageWriteInTxInfo {})
            }
        }
    }
}

impl From<write_response::WriteAck> for WriteAck {
    fn from(value: write_response::WriteAck) -> Self {
        Self {
            seq_no: value.seq_no,
            status: MessageWriteStatus::from(value.message_write_status),
        }
    }
}
