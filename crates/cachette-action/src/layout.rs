//! Directory layout under the local action cache directory.

use std::path::{Path, PathBuf};

/// Directory tree rooted at the local cache directory (`~/.cache/cachette` by default).
#[derive(Debug, Clone)]
pub struct CacheLayout {
    root: PathBuf,
}

impl CacheLayout {
    /// Wraps a cache directory; nothing is created until it is used.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The cache directory itself.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Parent of every cached action (`actions/<key_hex>`).
    pub fn actions_dir(&self) -> PathBuf {
        self.root.join("actions")
    }

    /// Parent of recent manifest histories (`recent/<task>.json`) for `cachette diagnose`.
    pub fn recent_dir(&self) -> PathBuf {
        self.root.join("recent")
    }

    /// Temporary directory for in-flight snapshots and downloaded archives.
    pub fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    /// The `worktree.lock` of a worktree, kept outside the worktree itself.
    pub fn worktree_lock(&self, repo_root: &Path) -> PathBuf {
        let id = blake3::hash(repo_root.as_os_str().as_encoded_bytes()).to_hex();
        self.root
            .join("worktrees")
            .join(&id.as_str()[..32])
            .join("worktree.lock")
    }
}
