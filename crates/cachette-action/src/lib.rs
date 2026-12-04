//! Synchronous action cache and runner for `cachette run`.
//!
//! Every task runs on an independent copy-on-write snapshot of its declared inputs ([`snapshot`])
//! so concurrent edits to the worktree cannot poison the action key or outputs (`A -> B -> A`).
//! Results are stored in a local LRU action cache ([`local_cache`]) and optionally shared through
//! a Cachette server ([`remote`]) with fenced singleflight leases, BLAKE3-verified output
//! archives ([`outputs`]), miss diagnostics, and flake detection.

pub mod error;
pub mod layout;
pub mod local_cache;
pub mod outputs;
pub mod remote;
pub mod runner;
pub mod snapshot;

mod fsutil;

pub use error::ActionError;
pub use layout::CacheLayout;
pub use local_cache::{CacheEntry, LocalCache, NewEntry, RecentAction};
pub use outputs::{DEFAULT_MAX_EXTRACTED_BYTES, RestoreLimits, WorktreeLock};
pub use remote::{Lease, RemoteClient};
pub use runner::{
    ActionOutcome, ActionRunner, ActionSpec, DEFAULT_LOCAL_CACHE_MAX_BYTES,
    EXIT_OUTPUTS_NOT_MATERIALIZED, OutputsDisposition, RunOptions,
};
