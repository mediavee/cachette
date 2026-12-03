//! The single error type of the crate.

use std::io;
use std::path::{Path, PathBuf};

use cachette_core::error::CoreError;
use thiserror::Error;
use uuid::Uuid;

/// Every failure `cachette-exec` can report.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ExecError {
    /// A filesystem or process operation failed.
    #[error("{}: {source}", path.display())]
    Io {
        /// The file or directory involved.
        path: PathBuf,
        /// The underlying error.
        #[source]
        source: io::Error,
    },
    /// A JSON state file could not be read or written.
    #[error("invalid JSON in {}: {source}", path.display())]
    Json {
        /// The state file.
        path: PathBuf,
        /// The underlying error.
        #[source]
        source: serde_json::Error,
    },
    /// A rule of `cachette-core` was violated.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// The submitted job cannot run on this host.
    #[error("invalid job: {0}")]
    InvalidJob(String),
    /// A declared input would let the task read something the key does not cover.
    #[error("unsafe input {path:?}: {reason}")]
    UnsafeInput {
        /// Repository-relative path.
        path: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// A declared output cannot be archived.
    #[error("unusable output {path:?}: {reason}")]
    UnusableOutput {
        /// Repository-relative path.
        path: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// An output archive entry would escape its output root or is of a forbidden kind.
    #[error("unsafe archive entry {entry:?}: {reason}")]
    UnsafeArchive {
        /// The path recorded in the archive.
        entry: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// A probe command could not run.
    #[error("probe {name:?} failed: {message}")]
    Probe {
        /// Probe name from `cachette.toml`.
        name: String,
        /// What went wrong.
        message: String,
    },
    /// Another guardian already owns the job.
    #[error("job {0} is already supervised by another guardian")]
    JobAlreadyRunning(Uuid),
    /// Another daemon already owns the state directory.
    #[error("a daemon already runs for {}", .0.display())]
    DaemonAlreadyRunning(PathBuf),
    /// The daemon cannot be reached.
    #[error("daemon unavailable: {0}")]
    DaemonUnavailable(String),
    /// The daemon answered something that is not a valid response.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The daemon refused or failed a request.
    #[error("daemon error: {0}")]
    Daemon(String),
    /// The job has no `exit.json`, no guardian holds its lock and no daemon answers.
    #[error("job {0} was orphaned: no guardian, no daemon and no exit.json; resubmit it")]
    JobOrphaned(Uuid),
    /// No job has this identifier.
    #[error("unknown job {0}")]
    UnknownJob(Uuid),
}

impl ExecError {
    /// Wraps an I/O error with the path it concerns.
    pub fn io(path: impl AsRef<Path>) -> impl FnOnce(io::Error) -> Self {
        let path = path.as_ref().to_path_buf();
        move |source| Self::Io { path, source }
    }

    pub(crate) fn json(path: impl AsRef<Path>) -> impl FnOnce(serde_json::Error) -> Self {
        let path = path.as_ref().to_path_buf();
        move |source| Self::Json { path, source }
    }
}
