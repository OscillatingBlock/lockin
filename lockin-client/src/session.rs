use std::{sync::Arc, time::Duration};

use anyhow::Context;
use lockin_proto::message::{LockinRequest, LockinResponse, SessionRequest, SessionResponse};
use tokio::sync::watch;
use tracing::{debug, error, info, instrument, warn};

use crate::transport::TransportManager;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SessionState {
    Connecting,
    Safe,
    Jeopardy,
    Expired,
    Closed,
}

pub struct SessionManager {
    state: SessionState,
    lease_timeout: Duration,
    session_id: Option<SessionId>,
    transport: Arc<TransportManager>,
    state_tx: watch::Sender<SessionState>,
}

#[derive(Debug, Clone, Copy)]
pub struct SessionId(u64);

impl SessionId {
    pub fn from(id: u64) -> Self {
        Self(id)
    }
    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

impl SessionManager {
    pub fn new(transport: Arc<TransportManager>) -> Self {
        let (state_tx, _state_rx) = watch::channel(SessionState::Connecting);
        info!(
            target: "session",
            initial_state = ?SessionState::Connecting,
            initial_lease_timeout_ms = 12000_u64,
            "initializing SessionManager"
        );
        Self {
            state: SessionState::Connecting,
            lease_timeout: Duration::from_millis(12000),
            session_id: None,
            state_tx,
            transport,
        }
    }

    #[instrument(skip(self), fields(state = ?self.state))]
    pub async fn create_session(&mut self) -> anyhow::Result<watch::Receiver<SessionState>> {
        let req = LockinRequest::Session(SessionRequest::Create);
        info!(target: "session", "sending create session request to server");

        let response = match self.transport.call(req).await {
            Ok(resp) => resp,
            Err(e) => {
                error!(
                    target: "session",
                    error = %e,
                    "failed to call server for create session request"
                );
                return Err(e).context("failed to call server for create session request");
            }
        };

        debug!(target: "session", "received create session response from server");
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
            anyhow::bail!("invalid response recieved");
        };

        let sid = SessionId::from(session_id);
        self.update_session_info(lease_timeout_ms, sid);
        self.set_safe_state();

        if let Err(e) = self.state_tx.send(SessionState::Safe) {
            warn!(
                target: "session",
                session_id = sid.as_u64(),
                error = %e,
                "failed to broadcast Safe state after session creation"
            );
        }

        info!(
            target: "session",
            session_id = sid.as_u64(),
            lease_timeout_ms,
            state = ?self.state,
            "session created and active"
        );

        Ok(self.state_tx.subscribe())
    }

    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    pub async fn keepalive_session(mut self) -> anyhow::Result<()> {
        info!(target: "session", "starting keepalive loop");

        loop {
            let duration = self.lease_timeout;
            let sid = self.session_id.map(|s| s.as_u64());
            debug!(
                target: "session",
                session_id = ?sid,
                timeout_ms = duration.as_millis() as u64,
                "waiting for keepalive RPC"
            );

            let future = self.send_keepalive_rpc();
            match tokio::time::timeout(duration, future).await {
                Ok(res) => match res {
                    Ok((session_id, new_lease_ms)) => {
                        info!(
                            target: "session",
                            session_id = session_id.as_u64(),
                            lease_timeout_ms = new_lease_ms,
                            "received valid keepalive response"
                        );
                        self.update_session_info(new_lease_ms, session_id);
                        if self.state != SessionState::Safe {
                            self.set_safe_state();
                        }
                        //self.process_piggy_backed_response();
                        //self.invalidate_cache();
                    }
                    Err(e) => {
                        warn!(
                            target: "session",
                            session_id = ?sid,
                            error = %e,
                            "received invalid or failed keepalive response, backing off before retry"
                        );
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                },
                Err(elapsed) => {
                    warn!(
                        target: "session",
                        session_id = ?sid,
                        timeout_ms = duration.as_millis() as u64,
                        error = %elapsed,
                        state = ?SessionState::Jeopardy,
                        "keepalive RPC timed out, entering JEOPARDY state"
                    );
                    self.set_jeopardy_state();
                    if let Err(e) = self.state_tx.send(SessionState::Jeopardy) {
                        warn!(
                            target: "session",
                            session_id = ?sid,
                            error = %e,
                            "failed to send Jeopardy state event update to watchers"
                        );
                    }
                    //self.empty_cache();
                    //self.disable_cache();

                    //START GRACE PERIOD
                    debug!(target: "session", session_id = ?sid, "entering grace period");
                    if let Err(e) = self.init_grace_period().await {
                        warn!(
                            target: "session",
                            session_id = ?sid,
                            error = %e,
                            state = ?self.state,
                            "grace period ended with error"
                        );
                        if self.state == SessionState::Expired {
                            error!(
                                target: "session",
                                session_id = ?sid,
                                "session expired; exiting keepalive loop"
                            );
                            return Err(e);
                        }
                    }
                }
            }
        }
    }

    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    async fn send_keepalive_rpc(&self) -> anyhow::Result<(SessionId, u64)> {
        let Some(session_id) = &self.session_id else {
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
            anyhow::bail!("invalid response recieved");
        };

        debug!(
            target: "session",
            session_id,
            lease_timeout_ms,
            "keepalive RPC succeeded"
        );
        Ok((SessionId::from(session_id), lease_timeout_ms))
    }

    #[instrument(skip(self), fields(session_id = self.session_id.map(|s| s.as_u64())))]
    async fn init_grace_period(&mut self) -> anyhow::Result<()> {
        let duration = self.lease_timeout;
        let sid = self.session_id.map(|s| s.as_u64());
        info!(
            target: "session",
            session_id = ?sid,
            grace_period_ms = duration.as_millis() as u64,
            "starting grace period for session recovery"
        );

        let future = self.send_keepalive_rpc();
        match tokio::time::timeout(duration, future).await {
            Ok(res) => {
                //self.re_enable_cache();
                let Ok((session_id, lease_timeout_ms)) = res else {
                    warn!(
                        target: "session",
                        session_id = ?sid,
                        "received invalid or failed keepalive response during grace period"
                    );
                    anyhow::bail!("recieved invalid response");
                };

                self.update_session_info(lease_timeout_ms, session_id);
                self.set_safe_state();

                if let Err(e) = self.state_tx.send(SessionState::Safe) {
                    warn!(
                        target: "session",
                        session_id = session_id.as_u64(),
                        error = %e,
                        "failed to send Safe state recovery update to watchers"
                    );
                }

                info!(
                    target: "session",
                    session_id = session_id.as_u64(),
                    lease_timeout_ms,
                    state = ?self.state,
                    "received keepalive during grace period; session recovered to SAFE"
                );
                Ok(())
            }
            Err(elapsed) => {
                warn!(
                    target: "session",
                    session_id = ?sid,
                    grace_period_ms = duration.as_millis() as u64,
                    error = %elapsed,
                    "keepalive RPC not received in grace period; transitioning to EXPIRED"
                );

                self.set_expired_state();
                if let Err(e) = self.state_tx.send(SessionState::Expired) {
                    error!(
                        target: "session",
                        session_id = ?sid,
                        error = %e,
                        "failed to send Expired state event update to watchers"
                    );
                    anyhow::bail!("failed to send expired state event update to user {e}");
                }
                //self.invalidate_locks();
                //self.invalidate_handles();
                anyhow::bail!("session expired");
            }
        }
    }

    fn update_session_info(&mut self, lease_timeout_ms: u64, session_id: SessionId) {
        let prev_timeout = self.lease_timeout;
        self.lease_timeout = Duration::from_millis(lease_timeout_ms);
        let sid_val = session_id.as_u64();
        self.session_id = Some(session_id);
        debug!(
            target: "session",
            session_id = sid_val,
            prev_lease_timeout_ms = prev_timeout.as_millis() as u64,
            new_lease_timeout_ms = lease_timeout_ms,
            "updated session info"
        );
    }
}

impl SessionManager {
    fn transition_state(&mut self, next: SessionState) {
        let prev = self.state;
        self.state = next;
        debug!(
            target: "session",
            session_id = ?self.session_id.map(|s| s.as_u64()),
            from = ?prev,
            to = ?next,
            "session state changed"
        );
    }

    fn set_safe_state(&mut self) {
        self.transition_state(SessionState::Safe);
    }

    fn set_connecting_state(&mut self) {
        self.transition_state(SessionState::Connecting);
    }

    fn set_jeopardy_state(&mut self) {
        self.transition_state(SessionState::Jeopardy);
    }

    fn set_expired_state(&mut self) {
        self.transition_state(SessionState::Expired);
    }
}
