use lockin_proto::error::NamespaceError;
use thiserror::Error;

#[derive(Clone, Error, Debug)]
pub enum ClientError {
    #[error("create failed")]
    CreateFailed,
    #[error("create cancelled")]
    CreateCancelled,
    #[error("invalid session state")]
    SessionNotUsable,

    #[error("session error")]
    Session(SessionError),

    #[error("transport error")]
    Transport(TransportError),

    #[error("namespace error")]
    Namespace(NamespaceError),

    #[error("server error")]
    Server(ServerError),

    #[error("protocol error")]
    Protocol(ProtocolError),
}

#[derive(Clone, Error, Debug)]
pub enum SessionError {
    #[error("session expired")]
    SessionExpired,

    #[error("session closed")]
    Closed,

    #[error("session not found")]
    SessionNotFound,
}

#[derive(Clone, Error, Debug)]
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

#[derive(Clone, Error, Debug)]
pub enum ServerError {
    #[error("internal server error")]
    Internal(String),
}

#[derive(Clone, Error, Debug)]
pub enum ProtocolError {
    #[error("unexpected response")]
    UnexpectedResponse,
}
