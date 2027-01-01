use std::{
    collections::HashMap,
    sync::{Arc, atomic},
};
use tracing::{debug, trace};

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
    /// once the reply channel is registered and before the request leaves.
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

        // Registered before sending: the reply is dispatched by the session's
        // receiver task, which can handle it before this call resumes.
        self.active_requests.lock().await.insert(curr_id, tx);
        before_send(curr_id);

        if self
            .messages_sender
            .send(SessionRequest {
                request: Some(req.into()),
            })
            .is_err()
        {
            self.active_requests.lock().await.remove(&curr_id);
            return Err(YdbError::Custom("can't send".to_string()));
        }

        Ok(rx)
    }

    /// Sends a request whose reply nobody waits for.
    ///
    /// Synchronous, so that `Drop` can call it, and so that the request takes
    /// its place on the stream before anything the caller sends next. No reply
    /// channel is registered: the reply is dropped as one for an unknown id.
    pub fn send_detached<Request: IdentifiedMessage + Into<session_request::Request>>(
        &self,
        mut req: Request,
    ) -> YdbResult<()> {
        req.set_id(self.last_req_id.fetch_add(1, atomic::Ordering::AcqRel));
        self.messages_sender
            .send(SessionRequest {
                request: Some(req.into()),
            })
            .map_err(|_| YdbError::Custom("can't send".to_string()))
    }

    pub async fn get_response(&self, response: Response) -> YdbResult<()> {
        let id = response.id();
        let waiter = self.active_requests.lock().await.remove(&id);
        match waiter {
            Some(sender) => {
                // A closed channel means the caller stopped waiting, e.g. its
                // future was dropped by a timeout. That is not a session failure,
                // so it must not end the session for the other callers.
                if sender.send(response).is_err() {
                    debug!("dropped response for abandoned request id: {}", id);
                }
            }
            None => {
                trace!("got response for already unknown id: {}", id);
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

    fn released(req_id: u64) -> RawReleaseSemaphoreResult {
        RawReleaseSemaphoreResult {
            req_id,
            released: true,
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_registers_request_before_sending_it() {
        let (messages_tx, mut messages_rx) = mpsc::unbounded_channel();
        let controller = Arc::new(RequestController::<RawReleaseSemaphoreResult>::new(
            messages_tx,
        ));

        let held = controller.active_requests.lock().await;
        let sending = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .send(RawReleaseSemaphoreRequest::new("semaphore".to_string()))
                    .await
            }
        });
        // On a current-thread runtime this runs `send` until it waits for the lock.
        tokio::task::yield_now().await;
        assert_eq!(
            messages_rx.try_recv().unwrap_err(),
            mpsc::error::TryRecvError::Empty,
            "request left before its reply channel was registered"
        );
        drop(held);

        let mut rx = sending.await.unwrap().unwrap();
        assert!(messages_rx.recv().await.is_some());
        controller.get_response(released(0)).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().req_id, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn response_to_abandoned_request_keeps_session() {
        let (messages_tx, _messages_rx) = mpsc::unbounded_channel();
        let controller = RequestController::<RawReleaseSemaphoreResult>::new(messages_tx);

        let rx = controller
            .send(RawReleaseSemaphoreRequest::new("semaphore".to_string()))
            .await
            .unwrap();
        drop(rx);

        assert!(controller.get_response(released(0)).await.is_ok());
        assert!(controller.active_requests.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_detached_registers_no_reply_channel() {
        let (messages_tx, mut messages_rx) = mpsc::unbounded_channel();
        let controller = RequestController::<RawReleaseSemaphoreResult>::new(messages_tx);

        controller
            .send_detached(RawReleaseSemaphoreRequest::new("semaphore".to_string()))
            .unwrap();

        assert!(messages_rx.try_recv().is_ok());
        assert!(controller.active_requests.lock().await.is_empty());
        assert!(controller.get_response(released(0)).await.is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_with_calls_hook_after_registering_and_before_sending() {
        let (messages_tx, mut messages_rx) = mpsc::unbounded_channel();
        let controller = RequestController::<RawReleaseSemaphoreResult>::new(messages_tx);

        let mut seen = None;
        let _rx = controller
            .send_with(
                RawReleaseSemaphoreRequest::new("semaphore".to_string()),
                |req_id| {
                    let registered = controller
                        .active_requests
                        .try_lock()
                        .is_ok_and(|requests| requests.contains_key(&req_id));
                    let sent = messages_rx.try_recv().is_ok();
                    seen = Some((req_id, registered, sent));
                },
            )
            .await
            .unwrap();

        assert_eq!(seen, Some((0, true, false)));
        assert!(messages_rx.try_recv().is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_send_unregisters_request() {
        let (messages_tx, messages_rx) = mpsc::unbounded_channel();
        drop(messages_rx);
        let controller = RequestController::<RawReleaseSemaphoreResult>::new(messages_tx);

        let result = controller
            .send(RawReleaseSemaphoreRequest::new("semaphore".to_string()))
            .await;

        assert!(matches!(result, Err(YdbError::Custom(message)) if message == "can't send"));
        assert!(controller.active_requests.lock().await.is_empty());
    }
}
