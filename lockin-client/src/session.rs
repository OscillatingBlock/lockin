use lockin_proto::message::{
    LockinRequest, LockinResponse, SessionId, SessionRequest, SessionResponse,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use tracing::{debug, error, info, instrument, warn};

use crate::{
    error::{ClientError, ProtocolError, SessionError},
    transport::TransportManager,
};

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

/// Manages session creation, lease renewals, grace-period recovery, and state broadcasts.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Mutex<SessionInner>>,
    transport: Arc<TransportManager>,
    state_tx: watch::Sender<SessionState>,
}

pub struct SessionInner {
    pub state: SessionState,
    pub lease_timeout: Duration,
    pub session_id: Option<SessionId>,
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
            inner: Arc::new(Mutex::new(SessionInner {
                state: SessionState::Connecting,
                lease_timeout: Duration::from_millis(DEFAULT_LEASE_TIMEOUT_MS),
                session_id: None,
            })),
            transport,
            state_tx,
        }
    }

    /// Creates a session on the server and returns a watcher for session state changes.
    #[instrument(skip(self))]
    pub async fn create_session(&mut self) -> Result<watch::Receiver<SessionState>, ClientError> {
        info!(target: "session", state = ?self.state(), "sending create session request to server");
        let req = LockinRequest::Session(SessionRequest::Create);
        let response = self
            .transport
            .call(req)
            .await
            .map_err(ClientError::Transport)?;

        debug!(target: "session", "received create session response from server");
        self.handle_create_session_response(response)
    }

    /// Validates a create-session reply, initializes session state, and returns a state receiver.
    fn handle_create_session_response(
        &mut self,
        response: LockinResponse,
    ) -> Result<watch::Receiver<SessionState>, ClientError> {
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
            return Err(ClientError::Protocol(
                ProtocolError::UnexpectedResponse.into(),
            ));
        };

        let sid = SessionId::from(session_id);
        self.update_session_info(lease_timeout_ms, sid);
        self.set_state(SessionState::Safe);

        info!(
            target: "session",
            session_id = sid.as_u64(),
            lease_timeout_ms,
            state = ?self.state(),
            "session created and active"
        );

        Ok(self.state_tx.subscribe())
    }

    /// Runs the background keepalive loop until the session expires or a fatal error occurs.
    #[instrument(skip(self))]
    pub async fn keepalive_session(mut self) -> Result<(), ClientError> {
        info!(target: "session", session_id = ?self.session_id_u64(), "starting keepalive loop");

        loop {
            let duration = self.lease_timeout();
            debug!(
                target: "session",
                session_id = ?self.session_id_u64(),
                timeout_ms = duration.as_millis() as u64,
                "waiting for keepalive RPC"
            );

            match tokio::time::timeout(duration, self.send_keepalive_rpc()).await {
                Ok(response) => self.handle_keepalive_result(response).await,
                Err(elapsed) => {
                    warn!(
                        target: "session",
                        session_id = ?self.session_id_u64(),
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
    async fn handle_keepalive_result(&mut self, response: Result<(SessionId, u64), ClientError>) {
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
        if self.state() != SessionState::Safe {
            self.set_state(SessionState::Safe);
        }
        // self.process_piggy_backed_response();
        // self.invalidate_cache();
    }

    /// Transitions to `Jeopardy` and runs the grace period until recovery or expiration.
    async fn enter_jeopardy(&mut self) -> Result<(), ClientError> {
        self.set_state(SessionState::Jeopardy);
        // self.empty_cache();
        // self.disable_cache();

        if let Err(err) = self.run_grace_period().await {
            let current_state = self.state();
            warn!(
                target: "session",
                error = %err,
                state = ?current_state,
                "grace period ended with error"
            );
            if current_state == SessionState::Expired {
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
    #[instrument(skip(self))]
    async fn send_keepalive_rpc(&self) -> Result<(SessionId, u64), ClientError> {
        let Some(session_id) = self.session_id() else {
            error!(target: "session", "failed to send keepalive RPC: session_id is None");
            return Err(ClientError::Session(SessionError::SessionNotFound));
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
            .map_err(ClientError::Transport)?;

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
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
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
    #[instrument(skip(self))]
    async fn run_grace_period(&mut self) -> Result<(), ClientError> {
        let duration = self.lease_timeout();
        info!(
            target: "session",
            session_id = ?self.session_id_u64(),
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
                    state = ?self.state(),
                    "received keepalive during grace period; session recovered to SAFE"
                );
                Ok(())
            }
            Ok(Err(_)) => {
                warn!(
                    target: "session",
                    "received invalid or failed keepalive response during grace period"
                );
                Err(ClientError::Protocol(ProtocolError::UnexpectedResponse))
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
                Err(ClientError::Session(SessionError::SessionExpired))
            }
        }
    }

    /// Updates the active session ID and lease duration under a single lock acquisition.
    fn update_session_info(&mut self, lease_timeout_ms: u64, session_id: SessionId) {
        let (prev_timeout, sid_val) = {
            let mut inner = self.inner.lock().unwrap();
            let prev_timeout = inner.lease_timeout;
            inner.session_id = Some(session_id);
            inner.lease_timeout = Duration::from_millis(lease_timeout_ms);
            (prev_timeout, session_id.as_u64())
        };

        debug!(
            target: "session",
            session_id = sid_val,
            prev_lease_timeout_ms = prev_timeout.as_millis() as u64,
            new_lease_timeout_ms = lease_timeout_ms,
            "updated session info"
        );
    }

    /// Updates `state` under a single lock acquisition and broadcasts the change on `state_tx`.
    fn set_state(&mut self, next: SessionState) {
        let (prev, sid_val) = {
            let mut inner = self.inner.lock().unwrap();
            let prev = inner.state;
            inner.state = next;
            let sid_val = inner.session_id.map(|s| s.as_u64());
            (prev, sid_val)
        };

        debug!(
            target: "session",
            session_id = ?sid_val,
            from = ?prev,
            to = ?next,
            "session state changed"
        );

        // `send_replace` instead of `send`: `send` fails and does NOT store the value when
        // there are no receivers. That is exactly the situation during session creation:
        // the only receiver made in `new` is dropped immediately, and the client's receiver
        // is only created by `subscribe()` after the state has been set to Safe. With
        // `send`, `subscribe()` would hand out a receiver that still says Connecting.
        self.state_tx.send_replace(next);
    }

    /// Returns the active session ID if a session has been established.
    pub fn session_id(&self) -> Option<SessionId> {
        self.inner.lock().unwrap().session_id
    }

    /// Returns the active session ID as a raw `u64`, if set.
    fn session_id_u64(&self) -> Option<u64> {
        self.session_id().map(|s| s.as_u64())
    }

    /// Returns the current session state.
    pub fn state(&self) -> SessionState {
        self.inner.lock().unwrap().state
    }

    /// Returns the current lease timeout duration.
    fn lease_timeout(&self) -> Duration {
        self.inner.lock().unwrap().lease_timeout
    }
}
