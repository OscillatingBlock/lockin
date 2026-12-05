use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::Result;
use lockin_proto::message::{Envelope, LockinRequest, LockinResponse, Message, MessageId};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Duration;
use tracing::{debug, error, info, instrument, warn};

type PendingMap = Arc<Mutex<HashMap<MessageId, oneshot::Sender<Envelope>>>>;

#[derive(Clone)]
pub struct TransportManager {
    to_net: mpsc::Sender<Envelope>,
    pending: PendingMap,
    next_id: Arc<AtomicU64>,
    max_leader_retries: u64,
    server_switch_tx: mpsc::Sender<()>,
}

#[derive(Error, Debug)]
pub enum TransportError {
    #[error("request timed out")]
    Timeout,

    #[error("recieved invalid response type")]
    InvalidResponseType,

    #[error("Disconnected")]
    Disconnected,

    #[error("Not leader")]
    NotLeader { leader_hint: Option<String> },
}

/// Removes an unfinished request entry from `PendingMap` when dropped unless disarmed.
struct PendingGuard<'a> {
    pending: &'a PendingMap,
    msg_id: MessageId,
    active: bool,
}

impl<'a> PendingGuard<'a> {
    /// Registers a response sender for `msg_id` in `pending`.
    fn new(pending: &'a PendingMap, msg_id: MessageId, tx: oneshot::Sender<Envelope>) -> Self {
        let mut guard = pending.lock().unwrap();
        let env_id = msg_id.as_u64();
        guard.insert(msg_id.clone(), tx);
        debug!(
            target: "transport",
            msg_id = env_id,
            pending_count = guard.len(),
            "registered pending request"
        );
        Self {
            pending,
            msg_id,
            active: true,
        }
    }

    /// Marks the request as handled so dropping does not remove a pending entry.
    fn disarm(mut self) {
        self.active = false;
    }
}

impl Drop for PendingGuard<'_> {
    /// Cleans up the pending request if dropped while still active.
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut guard = self.pending.lock().unwrap();
        let env_id = self.msg_id.as_u64();
        let removed = guard.remove(&self.msg_id).is_some();
        warn!(
            target: "transport",
            msg_id = env_id,
            removed_pending = removed,
            pending_count = guard.len(),
            "cleaned up pending request on exit"
        );
    }
}

impl TransportManager {
    pub fn new(
        to_net: mpsc::Sender<Envelope>,
        from_net: mpsc::Receiver<Envelope>,
        server_switch_tx: mpsc::Sender<()>,
    ) -> (Self, Dispatcher) {
        info!(
            target: "transport",
            "initializing TransportManager and Dispatcher"
        );
        let pending = Arc::new(Mutex::new(HashMap::new()));
        (
            Self {
                to_net,
                pending: pending.clone(),
                next_id: Arc::new(AtomicU64::new(0)),
                max_leader_retries: 5,
                server_switch_tx,
            },
            Dispatcher::new(from_net, pending),
        )
    }

    pub async fn call(&self, req: LockinRequest) -> Result<LockinResponse, TransportError> {
        let duration = Duration::from_millis(12000);
        self.call_with_duration(req, duration).await
    }

    #[instrument(skip(self, req), fields(timeout_ms = duration.as_millis() as u64))]
    pub async fn call_with_duration(
        &self,
        req: LockinRequest,
        duration: Duration,
    ) -> Result<LockinResponse, TransportError> {
        let mut leader_retries = 0;

        loop {
            match self.send_and_await(req.clone(), duration).await {
                Ok(response) => return Ok(response),
                Err(TransportError::NotLeader { leader_hint }) => {
                    leader_retries += 1;
                    if leader_retries > self.max_leader_retries {
                        warn!(
                            target: "transport",
                            leader_retries,
                            ?leader_hint,
                            "max NotLeader retries exceeded"
                        );
                        return Err(TransportError::NotLeader { leader_hint });
                    }

                    warn!(
                        target: "transport",
                        leader_retries,
                        ?leader_hint,
                        "NotLeader received; switching server and retrying"
                    );
                    self.request_server_switch(leader_hint).await?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn send_and_await(
        &self,
        req: LockinRequest,
        duration: Duration,
    ) -> Result<LockinResponse, TransportError> {
        let env = self.create_envelope(req);
        let env_id = env.id.clone();
        let timeout = duration.as_millis() as u64;

        let (tx, rx) = oneshot::channel::<Envelope>();
        let pending_guard = PendingGuard::new(&self.pending, env_id.clone(), tx);

        self.send_envelope(env, timeout).await?;
        let response = self
            .wait_for_response(rx, duration, env_id.as_u64())
            .await?;
        pending_guard.disarm();

        Ok(response)
    }

    async fn send_envelope(&self, env: Envelope, timeout: u64) -> Result<(), TransportError> {
        let env_id = env.id.clone();
        match self.to_net.send(env).await {
            Ok(_) => {
                debug!(
                    target: "transport",
                    msg_id = env_id.as_u64(),
                    timeout,
                    "sent request envelope successfully"
                );
                Ok(())
            }
            Err(e) => {
                error!(
                    target: "transport",
                    msg_id = env_id.as_u64(),
                    error = %e,
                    "failed to send request envelope to network channel"
                );
                return Err(TransportError::Disconnected);
            }
        }
    }

    async fn wait_for_response(
        &self,
        rx: oneshot::Receiver<Envelope>,
        duration: Duration,
        env_id: u64,
    ) -> Result<LockinResponse, TransportError> {
        let response = self.timeout_or_response(rx, duration, env_id).await?;

        debug!(
            target: "transport",
            msg_id = env_id,
            "request completed successfully"
        );
        Ok(response)
    }

    async fn request_server_switch(
        &self,
        leader_hint: Option<String>,
    ) -> Result<(), TransportError> {
        match self.server_switch_tx.send(()).await {
            Ok(_) => Ok(()),
            Err(e) => Err(TransportError::Disconnected),
        }
    }

    async fn timeout_or_response(
        &self,
        rx: oneshot::Receiver<Envelope>,
        duration: Duration,
        msg_id: u64,
    ) -> Result<LockinResponse, TransportError> {
        let future = async move {
            rx.await.map_err(|_| {
                warn!(
                    target: "transport",
                    msg_id,
                    "oneshot response channel dropped before reply arrived"
                );
                TransportError::Disconnected
            })
        };

        match tokio::time::timeout(duration, future).await {
            Ok(response) => {
                let env = response?;
                self.handle_envelope(env)
            }
            Err(_) => {
                warn!(
                    target: "transport",
                    msg_id,
                    timeout_ms = duration.as_millis() as u64,
                    "request timed out waiting for response"
                );
                Err(TransportError::Timeout)
            }
        }
    }

    fn handle_envelope(&self, env: Envelope) -> Result<LockinResponse, TransportError> {
        let msg_id = env.id.as_u64();
        let Message::Response(res) = env.msg else {
            warn!(
                target: "transport",
                msg_id,
                "received non-response envelope on response path"
            );
            return Err(TransportError::InvalidResponseType);
        };

        if let LockinResponse::NotLeader { ref leader_hint } = res {
            warn!(
                target: "transport",
                msg_id,
                ?leader_hint,
                "server returned NotLeader response"
            );
            return Err(TransportError::NotLeader {
                leader_hint: leader_hint.clone(),
            });
        }

        debug!(
            target: "transport",
            msg_id,
            "decoded valid LockinResponse"
        );
        Ok(res)
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn create_envelope(&self, req: LockinRequest) -> Envelope {
        let next_id = self.next_id();
        debug!(
            target: "transport",
            msg_id = next_id,
            ?req,
            "created request envelope"
        );
        Envelope {
            id: MessageId::from_u64(next_id),
            msg: Message::Request(req),
        }
    }
}

/// Reads inbound envelopes from the network and routes them to waiting callers.
pub struct Dispatcher {
    from_net: mpsc::Receiver<Envelope>,
    pending: PendingMap,
}

/// Tracks dispatch of a single inbound envelope and warns if dropped before completion.
struct DispatchGuard<'a> {
    pending: &'a PendingMap,
    msg_id: u64,
    completed: bool,
}

impl<'a> DispatchGuard<'a> {
    fn new(pending: &'a PendingMap, msg_id: u64) -> Self {
        Self {
            pending,
            msg_id,
            completed: false,
        }
    }

    /// Removes and returns the waiting response sender for `id`.
    fn take_sender(&mut self, id: &MessageId) -> Option<oneshot::Sender<Envelope>> {
        let mut guard = self.pending.lock().unwrap();
        let removed = guard.remove(id);
        debug!(
            target: "transport",
            msg_id = self.msg_id,
            found = removed.is_some(),
            remaining_pending = guard.len(),
            "dispatcher processed inbound envelope"
        );
        removed
    }

    /// Marks envelope dispatch as complete to suppress the exit warning.
    fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let remaining = self.pending.lock().unwrap().len();
        warn!(
            target: "transport",
            msg_id = self.msg_id,
            remaining_pending = remaining,
            "dispatcher exited envelope handling before completion"
        );
    }
}

impl Dispatcher {
    fn new(from_net: mpsc::Receiver<Envelope>, pending: PendingMap) -> Self {
        Self { from_net, pending }
    }

    pub async fn run(&mut self) {
        info!(target: "transport", "starting response Dispatcher loop");

        while let Some(env) = self.from_net.recv().await {
            self.dispatch_envelope(env);
        }

        self.cleanup_on_shutdown();
    }

    fn dispatch_envelope(&self, env: Envelope) {
        let msg_id = env.id.as_u64();
        let mut guard = DispatchGuard::new(&self.pending, msg_id);

        let Some(tx) = guard.take_sender(&env.id) else {
            warn!(
                target: "transport",
                msg_id,
                "received message for unknown or already-timed-out message ID"
            );
            guard.mark_completed();
            return;
        };

        if tx.send(env).is_err() {
            warn!(
                target: "transport",
                msg_id,
                "received message but caller receiver was already dropped"
            );
        }

        guard.mark_completed();
    }

    fn cleanup_on_shutdown(&self) {
        let dropped_count = {
            let mut guard = self.pending.lock().unwrap();
            let count = guard.len();
            guard.clear();
            count
        };

        warn!(
            target: "transport",
            dropped_pending_count = dropped_count,
            "from_net channel closed; dispatcher shutting down and clearing pending requests"
        );
    }
}
