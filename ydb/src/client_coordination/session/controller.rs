use std::{
    collections::HashMap,
    sync::{Arc, atomic},
};
use tracing::log::trace;

use tokio::sync::{Mutex, mpsc};
use ydb_grpc::ydb_proto::coordination::{SessionRequest, session_request};

use crate::{YdbError, YdbResult};

pub trait IdentifiedMessage {
    fn id(&self) -> u64;
    fn set_id(&mut self, id: u64);
}

pub struct RequestController<Response: IdentifiedMessage> {
    last_req_id: atomic::AtomicU64,
    messages_sender: mpsc::UnboundedSender<SessionRequest>,
    active_requests: Arc<Mutex<HashMap<u64, tokio::sync::mpsc::UnboundedSender<Response>>>>,
}

impl<Response: IdentifiedMessage> RequestController<Response> {
    pub fn new(messages_sender: mpsc::UnboundedSender<SessionRequest>) -> Self {
        Self {
            last_req_id: atomic::AtomicU64::new(0),
            messages_sender,
            active_requests: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn send<Request: IdentifiedMessage + Into<session_request::Request>>(
        &self,
        req: Request,
    ) -> YdbResult<tokio::sync::mpsc::UnboundedReceiver<Response>> {
        self.send_with(req, |_| {}).await
    }

    /// Like [`send`](Self::send), and calls `before_send` with the request id
    /// before the request leaves.
    ///
    /// Lets a caller register anything else the server will address by the same
    /// id, such as a semaphore watch, with no window in which it could arrive
    /// unrouted.
    pub async fn send_with<Request: IdentifiedMessage + Into<session_request::Request>>(
        &self,
        mut req: Request,
        before_send: impl FnOnce(u64),
    ) -> YdbResult<tokio::sync::mpsc::UnboundedReceiver<Response>> {
        let curr_id = self.last_req_id.fetch_add(1, atomic::Ordering::AcqRel);

        let (tx, rx): (
            tokio::sync::mpsc::UnboundedSender<Response>,
            tokio::sync::mpsc::UnboundedReceiver<Response>,
        ) = tokio::sync::mpsc::unbounded_channel();

        req.set_id(curr_id);
        before_send(curr_id);
        self.messages_sender
            .send(SessionRequest {
                request: Some(req.into()),
            })
            .map_err(|_| YdbError::Custom("can't send".to_string()))?;

        {
            let mut active_requests = self.active_requests.lock().await;
            active_requests.insert(curr_id, tx);
        }

        Ok(rx)
    }

    pub async fn get_response(&self, response: Response) -> YdbResult<()> {
        let waiter = self.active_requests.lock().await.remove(&response.id());
        match waiter {
            Some(sender) => {
                sender
                    .send(response)
                    .map_err(|_| YdbError::Custom("can't send".to_string()))?;
            }
            None => {
                trace!("got response for already unknown id: {}", response.id());
            }
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc_wrapper::raw_coordination_service::session::release_semaphore::{
        RawReleaseSemaphoreRequest, RawReleaseSemaphoreResult,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn send_with_calls_hook_before_sending() {
        let (messages_tx, mut messages_rx) = mpsc::unbounded_channel();
        let controller = RequestController::<RawReleaseSemaphoreResult>::new(messages_tx);

        let mut seen = None;
        let _rx = controller
            .send_with(
                RawReleaseSemaphoreRequest::new("semaphore".to_string()),
                |req_id| seen = Some((req_id, messages_rx.try_recv().is_ok())),
            )
            .await
            .unwrap();

        assert_eq!(seen, Some((0, false)));
        assert!(messages_rx.try_recv().is_ok());
    }
}
