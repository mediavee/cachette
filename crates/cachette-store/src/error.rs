use std::io;

use rusqlite::{Error as SqliteError, ErrorCode};
use rustix::io::Errno;
use thiserror::Error;
use tokio::task::JoinError;

/// A rejected cache operation or a storage failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum StoreError {
    #[error("object exceeds the size limit")]
    TooLarge,
    #[error("insufficient free disk or in-flight capacity")]
    DiskFull,
    #[error("author quota exceeded")]
    QuotaExceeded,
    #[error("object not found")]
    NotFound,
    #[error("object already exists")]
    AlreadyExists,
    #[error("role cannot write")]
    Forbidden,
    #[error("storage I/O failed: {0}")]
    Io(#[source] io::Error),
    #[error("SQLite operation failed: {0}")]
    Sqlite(#[source] SqliteError),
    #[error("invalid input: {0}")]
    InvalidInput(&'static str),
    #[error("storage task failed: {0}")]
    Task(#[from] JoinError),
}

impl From<io::Error> for StoreError {
    fn from(error: io::Error) -> Self {
        match error.raw_os_error().map(Errno::from_raw_os_error) {
            Some(Errno::NOSPC | Errno::DQUOT) => Self::DiskFull,
            _ => Self::Io(error),
        }
    }
}

impl From<Errno> for StoreError {
    fn from(error: Errno) -> Self {
        io::Error::from(error).into()
    }
}

impl From<SqliteError> for StoreError {
    fn from(error: SqliteError) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::DiskFull) => Self::DiskFull,
            _ => Self::Sqlite(error),
        }
    }
}
