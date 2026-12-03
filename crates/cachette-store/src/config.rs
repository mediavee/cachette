use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Whether to synchronize object files and their directory entries at publication.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Durability {
    /// Sync files and directory entries before acknowledging writes.
    #[default]
    Durable,
    /// Rely on startup reconciliation after a crash.
    Fast,
}

/// Disk, transfer and retention limits for the cache.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StoreConfig {
    /// Directory containing SQLite, tenant files and upload staging.
    pub data_dir: PathBuf,
    /// Payload budget per tenant for the blessed tier, in bytes.
    pub blessed_max_size: u64,
    /// Payload budget per tenant for the swarm tier, in bytes.
    pub swarm_max_size: u64,
    /// Maximum payload size of a single upload, in bytes.
    pub max_object_size: u64,
    /// Free space kept in reserve on the volume, in bytes.
    pub min_free_disk: u64,
    /// Maximum live swarm payload per tenant and author, in bytes.
    pub swarm_author_quota: u64,
    /// Lifetime of a swarm entry after it is created.
    pub swarm_default_ttl: Duration,
    /// Synchronization policy for published objects.
    pub durability: Durability,
    /// Maximum number of concurrent object transfers.
    pub io_concurrency: usize,
    /// Maximum reserved space for unfinished uploads, in bytes.
    pub max_inflight_bytes: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        const GIB: u64 = 1024 * 1024 * 1024;
        Self {
            data_dir: PathBuf::from("cachette-data"),
            blessed_max_size: 20 * GIB,
            swarm_max_size: 10 * GIB,
            max_object_size: GIB,
            min_free_disk: GIB,
            swarm_author_quota: 2 * GIB,
            swarm_default_ttl: Duration::from_secs(86_400),
            durability: Durability::Durable,
            io_concurrency: 16,
            max_inflight_bytes: 2 * GIB,
        }
    }
}
