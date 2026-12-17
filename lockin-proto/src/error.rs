use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Error, Debug, Serialize, Deserialize)]
pub enum NamespaceError {
    #[error("Namespace or path not found")]
    NotFound,

    #[error("Already exists")]
    AlreadyExists,

    #[error("Path is not a directory")]
    NotDirectory,

    #[error("Path is not a file")]
    NotFile,

    #[error("Directory is not empty")]
    DirectoryNotEmpty,

    #[error("CAS mismatch: expected {expected}, got {current}")]
    CasMismatch { expected: u64, current: u64 },

    #[error("Payload or file is too large")]
    TooLarge,

    #[error("Invalid path format")]
    InvalidPath,

    #[error("cannot delete root")]
    CannotDeleteRoot,

    #[error("internal server error")]
    Internal(String),

    #[error("Not a valid Namespace command")]
    NotNamespaceCommand,
}

#[derive(Clone, Error, Debug, Serialize, Deserialize)]
pub enum SessionStoreError {
    #[error("Session not found")]
    SessionNotFound,
    #[error("Invalid Session store command")]
    InvalidCommand,
}
