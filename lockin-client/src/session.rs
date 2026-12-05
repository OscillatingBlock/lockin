use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use lockin_proto::message::{LockinRequest, LockinResponse, SessionRequest, SessionResponse};
use tokio::sync::watch;
use tracing::{debug, error, info, instrument, warn};

use crate::transport::TransportManager;

const DEFAULT_LEASE_TIMEOUT_MS: u64 = 12_000;
const RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// Current lifecycle state of a Chubby client session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    Connecting,
    Safe,
    Jeopardy,
    Expired,
    Closed,
}

/// Strongly typed wrapper around a server-assigned session identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionId(u64);

impl SessionId {
    /// Creates a `SessionId` from a raw `u64`.
    pub fn from(id: u64) -> Self {
        Self(id)
    }

    /// Returns the underlying `u64` identifier.
    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

/// Manages session creation, lease renewals, grace-period recovery, and state broadcasts.
pub struct SessionManager {
    state: SessionState,
    lease_timeout: Duration,
    session_id: Option<SessionId>,
    transport: Arc<TransportManager>,
    state_tx: watch::Sender<SessionState>,
}

impl SessionManager {
    /// Creates a new `SessionManager` in `SessionState::Connecting`.
    pub fn new(transport: Arc<TransportManager>) -> Self {
        let (state_tx, _state_rx) = watch::channel(SessionState::Connecting);
        info!(
            target: "session",
            initial_state = ?SessionState::Connecting,
            initial_lease_timeout_ms = DEFAULT_LEASE_TIMEOUT_MS,
            "initializing SessionManager"
        );
        Self {
            state: SessionState::Connecting,
            lease_timeout: Duration::from_millis(DEFAULT_LEASE_TIMEOUT_MS),
            session_id: None,
            transport,
            state_tx,
        }
    }

    /// Creates a session on the server and returns a watcher for session state changes.
    #[instrument(skip(self), fields(state = ?self.state))]
    pub async fn create_session(&mut self) -> Result<watch::Receiver<SessionState>> {
        info!(target: "session", "sending create session request to server");
        let req = LockinRequest::Session(SessionRequest::Create);
        let response = self
            .transport
            .call(req)
            .await
            .context("failed to call server for create session request")?;

        debug!(target: "session", "received create session response from server");
        self.handle_create_session_response(response)
    }

    /// Validates a create-session reply, initializes session state, and returns a state receiver.
    fn handle_create_session_response(
        &mut self,
        response: LockinResponse,
    ) -> Result<watch::Receiver<SessionState>> {
        let LockinResponse::Session(SessionResponse::CreateOk {
            session_id,
            lease_timeout_ms,
        }) = response
        else {
            warn!(
                target: "session",
                ?response,
                "invalid response received for create session request"
            );
            anyhow::bail!("invalid response received");
        };

        let sid = SessionId::from(session_id);
        self.update_session_info(lease_timeout_ms, sid);
        self.set_state(SessionState::Safe);

        info!(
            target: "session",
            session_id = sid.as_u64(),
            lease_timeout_ms,
            state = ?self.state,
            "session created and active"
        );

        Ok(self.state_tx.subscribe())
    }

    /// Runs the background keepalive loop until the session expires or a fatal error occurs.
    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    pub async fn keepalive_session(mut self) -> Result<()> {
        info!(target: "session", "starting keepalive loop");

        loop {
            let duration = self.lease_timeout;
            debug!(
                target: "session",
                timeout_ms = duration.as_millis() as u64,
                "waiting for keepalive RPC"
            );

            match tokio::time::timeout(duration, self.send_keepalive_rpc()).await {
                Ok(response) => self.handle_keepalive_result(response).await,
                Err(elapsed) => {
                    warn!(
                        target: "session",
                        timeout_ms = duration.as_millis() as u64,
                        error = %elapsed,
                        "keepalive RPC timed out; entering JEOPARDY"
                    );
                    if let Err(err) = self.enter_jeopardy().await {
                        return Err(err);
                    }
                }
            }
        }
    }

    /// Handles a keepalive RPC result during normal operation, backing off on error.
    async fn handle_keepalive_result(&mut self, response: Result<(SessionId, u64)>) {
        let Ok((session_id, new_lease_ms)) = response else {
            let err = response.unwrap_err();
            warn!(
                target: "session",
                error = %err,
                "keepalive failed; backing off before retry"
            );
            tokio::time::sleep(RETRY_BACKOFF).await;
            return;
        };

        info!(
            target: "session",
            session_id = session_id.as_u64(),
            lease_timeout_ms = new_lease_ms,
            "received valid keepalive response"
        );
        self.update_session_info(new_lease_ms, session_id);
        if self.state != SessionState::Safe {
            self.set_state(SessionState::Safe);
        }
        // self.process_piggy_backed_response();
        // self.invalidate_cache();
    }

    /// Transitions to `Jeopardy` and runs the grace period until recovery or expiration.
    async fn enter_jeopardy(&mut self) -> Result<()> {
        self.set_state(SessionState::Jeopardy);
        // self.empty_cache();
        // self.disable_cache();

        if let Err(err) = self.run_grace_period().await {
            warn!(
                target: "session",
                error = %err,
                state = ?self.state,
                "grace period ended with error"
            );
            if self.state == SessionState::Expired {
                error!(
                    target: "session",
                    "session expired; exiting keepalive loop"
                );
                return Err(err);
            }
        }

        Ok(())
    }

    /// Sends a single `KeepAlive` RPC for the active session and returns `(SessionId, lease_timeout_ms)`.
    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    async fn send_keepalive_rpc(&self) -> Result<(SessionId, u64)> {
        let Some(session_id) = self.session_id else {
            error!(target: "session", "failed to send keepalive RPC: session_id is None");
            anyhow::bail!("failed to send keepalive rpc, session id not found");
        };

        let sid_val = session_id.as_u64();
        debug!(target: "session", session_id = sid_val, "sending keepalive RPC");

        let req = LockinRequest::Session(SessionRequest::KeepAlive {
            session_id: sid_val,
        });

        let response = self
            .transport
            .call(req)
            .await
            .inspect_err(|e| {
                warn!(
                    target: "session",
                    session_id = sid_val,
                    error = %e,
                    "failed to call server for keepalive request"
                );
            })
            .context("failed to call server for keepalive request")?;

        let LockinResponse::Session(SessionResponse::KeepAliveOk {
            session_id,
            lease_timeout_ms,
        }) = response
        else {
            warn!(
                target: "session",
                session_id = sid_val,
                ?response,
                "invalid response received for keepalive RPC"
            );
            anyhow::bail!("invalid response received");
        };

        debug!(
            target: "session",
            session_id,
            lease_timeout_ms,
            "keepalive RPC succeeded"
        );
        Ok((SessionId::from(session_id), lease_timeout_ms))
    }

    /// Waits for a successful keepalive during the grace period, or expires the session on timeout.
    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    async fn run_grace_period(&mut self) -> Result<()> {
        let duration = self.lease_timeout;
        info!(
            target: "session",
            grace_period_ms = duration.as_millis() as u64,
            "starting grace period for session recovery"
        );

        match tokio::time::timeout(duration, self.send_keepalive_rpc()).await {
            Ok(Ok((session_id, lease_timeout_ms))) => {
                // self.re_enable_cache();
                self.update_session_info(lease_timeout_ms, session_id);
                self.set_state(SessionState::Safe);
                info!(
                    target: "session",
                    session_id = session_id.as_u64(),
                    lease_timeout_ms,
                    state = ?self.state,
                    "received keepalive during grace period; session recovered to SAFE"
                );
                Ok(())
            }
            Ok(Err(_)) => {
                warn!(
                    target: "session",
                    "received invalid or failed keepalive response during grace period"
                );
                anyhow::bail!("received invalid response")
            }
            Err(elapsed) => {
                warn!(
                    target: "session",
                    grace_period_ms = duration.as_millis() as u64,
                    error = %elapsed,
                    "keepalive RPC not received in grace period; transitioning to EXPIRED"
                );
                self.set_state(SessionState::Expired);
                // self.invalidate_locks();
                // self.invalidate_handles();
                anyhow::bail!("session expired")
            }
        }
    }

    /// Updates the active session ID and lease duration.
    fn update_session_info(&mut self, lease_timeout_ms: u64, session_id: SessionId) {
        let prev_timeout = self.lease_timeout;
        self.session_id = Some(session_id);
        self.lease_timeout = Duration::from_millis(lease_timeout_ms);
        debug!(
            target: "session",
            session_id = session_id.as_u64(),
            prev_lease_timeout_ms = prev_timeout.as_millis() as u64,
            new_lease_timeout_ms = lease_timeout_ms,
            "updated session info"
        );
    }

    /// Updates `self.state` and broadcasts the new state to watchers.
    fn set_state(&mut self, next: SessionState) {
        let prev = self.state;
        self.state = next;
        debug!(
            target: "session",
            session_id = ?self.session_id.map(|s| s.as_u64()),
            from = ?prev,
            to = ?next,
            "session state changed"
        );

        if let Err(err) = self.state_tx.send(next) {
            warn!(
                target: "session",
                session_id = ?self.session_id.map(|s| s.as_u64()),
                state = ?next,
                error = %err,
                "failed to broadcast session state update"
            );
        }
    }
}
