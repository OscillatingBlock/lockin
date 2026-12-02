use serde::{Deserialize, Serialize};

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceRequest {
    Write(NamespaceWriteRequest),
    Read(NamespaceReadRequest),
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
    Error { code: ErrorCode, message: String },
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
    NotFound,
    NotFile,
    NotDirectory,
    CasMismatch,
    TooLarge,
    InvalidPath,
    CannotDeleteRoot,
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
