use std::time::{Duration, Instant};

use tokio::task::JoinHandle;

pub struct ClientSession {
    session_id: SessionId,
    lease_deadline: Instant,
    //timeout telling when the lease expires
    //a conservative approximation of master's lease timeout
    lease_timeout: Duration,
    client_grace: Duration,
    state: SessionState,
}

#[derive(Debug, Clone)]
pub enum SessionState {
    Safe,
    Jeopardy,
    Expired,
}

#[derive(Debug, Clone)]
pub struct SessionId(u64);

impl SessionId {
    pub fn from(id: u64) -> Self {
        Self(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0.clone()
    }
}

impl ClientSession {
    pub fn run(&self) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
        let session = self.create_new_session();
        unimplemented!()
    }

    fn create_new_session(&self) -> anyhow::Result<()> {
        unimplemented!()
    }

    pub fn id(&self) -> SessionId {
        self.session_id.clone()
    }

    pub fn session_state(&self) -> SessionState {
        self.state.clone()
    }
}
