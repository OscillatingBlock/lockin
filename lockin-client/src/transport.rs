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

struct PendingGuard<'a> {
    pending: &'a PendingMap,
    msg_id: MessageId,
    active: bool,
}

impl<'a> PendingGuard<'a> {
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

    fn disarm(mut self) {
        self.active = false;
    }
}

impl Drop for PendingGuard<'_> {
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
                            max_leader_retries = self.max_leader_retries,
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

    async fn request_server_switch(
        &self,
        leader_hint: Option<String>,
    ) -> Result<(), TransportError> {
        match self.server_switch_tx.send(()).await {
            Ok(_) => Ok(()),
            Err(e) => Err(TransportError::Disconnected),
        }
    }

    async fn send_and_await(
        &self,
        req: LockinRequest,
        duration: Duration,
    ) -> Result<LockinResponse, TransportError> {
        let env = self.create_envelope(req);
        let msg_id = env.id.clone();
        let env_id = msg_id.as_u64();
        let timeout_ms = duration.as_millis() as u64;

        let (tx, rx) = oneshot::channel::<Envelope>();
        let pending_guard = PendingGuard::new(&self.pending, msg_id.clone(), tx);

        if let Err(e) = self.to_net.send(env).await {
            error!(
                target: "transport",
                msg_id = env_id,
                error = %e,
                "failed to send request envelope to network channel"
            );
            return Err(TransportError::Disconnected);
        }

        debug!(
            target: "transport",
            msg_id = env_id,
            timeout_ms,
            "sent request envelope; awaiting response"
        );

        let response = self.timeout_or_response(rx, duration, env_id).await?;
        pending_guard.disarm();

        debug!(
            target: "transport",
            msg_id = env_id,
            "request completed successfully"
        );
        Ok(response)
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
}

pub struct Dispatcher {
    from_net: mpsc::Receiver<Envelope>,
    pending: PendingMap,
}

impl Dispatcher {
    fn new(from_net: mpsc::Receiver<Envelope>, pending: PendingMap) -> Self {
        Self { from_net, pending }
    }

    pub async fn run(&mut self) {
        info!(target: "transport", "starting response Dispatcher loop");
        println!("dispatcher running");

        while let Some(env) = self.from_net.recv().await {
            let msg_id = env.id.as_u64();
            let entry = {
                let mut guard = self.pending.lock().unwrap();
                let removed = guard.remove(&env.id);
                debug!(
                    target: "transport",
                    msg_id,
                    found = removed.is_some(),
                    remaining_pending = guard.len(),
                    "dispatcher processed inbound envelope"
                );
                removed
            };

            match entry {
                Some(tx) => {
                    if tx.send(env).is_err() {
                        warn!(
                            target: "transport",
                            msg_id,
                            "received message but caller receiver was already dropped"
                        );
                    }
                }
                None => {
                    warn!(
                        target: "transport",
                        msg_id,
                        "received message for unknown or already-timed-out message ID"
                    );
                }
            }
        }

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
