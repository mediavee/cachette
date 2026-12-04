//! The single error type of the crate.

use std::io;
use std::path::PathBuf;

use thiserror::Error;

/// Every failure `cachette-core` can report.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CoreError {
    /// A duration string such as `90s` or `1h30m` could not be parsed.
    #[error("invalid duration {input:?}: {reason}")]
    InvalidDuration {
        /// The rejected input.
        input: String,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A tenant or author identifier does not match `[a-z0-9][a-z0-9_-]{0,63}`.
    #[error("invalid {kind} {input:?}: {reason}")]
    InvalidIdentifier {
        /// What the identifier names (`tenant`, `author`).
        kind: &'static str,
        /// The rejected input, truncated for display.
        input: String,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A cache key is unsafe or malformed.
    #[error("invalid cache key: {reason}")]
    InvalidKey {
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A repository-relative path is unsafe or malformed.
    #[error("invalid path {path:?}: {reason}")]
    InvalidPath {
        /// The rejected path.
        path: String,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A content hash is not 64 hexadecimal characters.
    #[error("invalid content hash: {reason}")]
    InvalidHash {
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A configuration file parsed but violates a rule.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    /// A GitHub Actions OIDC token does not satisfy the server policy.
    #[error("OIDC token rejected: {reason}")]
    OidcRejected {
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A TOML document could not be parsed.
    #[error("cannot parse TOML: {0}")]
    Toml(#[from] toml::de::Error),
    /// A file could not be read.
    #[error("cannot read {}: {source}", path.display())]
    Io {
        /// The file that failed to read.
        path: PathBuf,
        /// The underlying error.
        #[source]
        source: io::Error,
    },
}
