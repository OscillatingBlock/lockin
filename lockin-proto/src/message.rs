use serde::{Deserialize, Serialize};

use crate::error::{NamespaceError, SessionStoreError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub msg: Message,
    pub id: MessageId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct MessageId(u64);

impl MessageId {
    pub fn from_u64(id: u64) -> Self {
        Self(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0.clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    Request(LockinRequest),
    Response(LockinResponse),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LockinRequest {
    Namespace(NamespaceRequest),
    Session(SessionRequest),
}

/// Strongly typed wrapper around a server-assigned session identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceRequest {
    Write {
        req: NamespaceWriteRequest,
        id: SessionId,
    },
    Read {
        req: NamespaceReadRequest,
        id: SessionId,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceWriteRequest {
    Open {
        path: String,
        create: bool,
    },
    Mkdir {
        path: String,
    },
    SetContents {
        id: u64,
        expected_gen: u64,
        data: bytes::Bytes,
    },
    Delete {
        id: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceReadRequest {
    GetContents { id: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LockinResponse {
    Namespace(NamespaceResponse),
    NotLeader { leader_hint: Option<String> },
    Session(SessionResponse),
    Error(LockinServerError),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LockinServerError {
    NamespaceError(NamespaceError),
    SessionError(SessionStoreError),
    Internal(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum NamespaceResponse {
    OpenOk {
        id: u64,
        content_gen: u64,
        instance: u64,
    },
    MkdirOk {
        id: u64,
        content_gen: u64,
        instance: u64,
    },
    SetContentsOk {
        content_gen: u64,
        instance: u64,
    },
    GetContentsOk {
        data: bytes::Bytes,
        content_gen: u64,
        instance: u64,
    },
    DeleteOk,
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ErrorCode {
    NamespaceError,
    SessionError,
    Internal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SessionRequest {
    Create,
    KeepAlive { session_id: u64 },
    Close { session_id: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SessionResponse {
    CreateOk {
        session_id: u64,
        lease_timeout_ms: u64,
    },
    KeepAliveOk {
        session_id: u64,
        lease_timeout_ms: u64,
    },
    KeepAliveExpired,
    ExpireOk,
}
