use thiserror::Error;

#[derive(Clone, Error, Debug)]
pub enum ClientError {
    #[error("create failed")]
    CreateFailed,
    #[error("create cancelled")]
    CreateCancelled,
}
