//! Where everything lives under the state directory.

use std::path::{Path, PathBuf};

use uuid::Uuid;

/// The directory tree rooted at the host's `state_dir`.
#[derive(Debug, Clone)]
pub struct StateLayout {
    root: PathBuf,
}

impl StateLayout {
    /// Wraps a state directory; nothing is created until it is used.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The state directory itself.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The Unix socket the daemon listens on.
    pub fn daemon_socket(&self) -> PathBuf {
        self.root.join("daemon.sock")
    }

    /// The lock that makes the daemon unique.
    pub fn daemon_lock(&self) -> PathBuf {
        self.root.join("daemon.lock")
    }

    /// The pid of the running daemon, written once it holds `daemon.lock`.
    pub fn daemon_pid(&self) -> PathBuf {
        self.root.join("daemon.pid")
    }

    /// Parent of every job directory.
    pub fn jobs_dir(&self) -> PathBuf {
        self.root.join("jobs")
    }

    /// Parent of every cached action.
    pub fn actions_dir(&self) -> PathBuf {
        self.root.join("actions")
    }

    /// The per-job files.
    pub fn job(&self, job_id: Uuid) -> JobPaths {
        JobPaths::new(self.jobs_dir().join(job_id.to_string()))
    }

    /// The `worktree.lock` of a worktree, kept out of the worktree itself.
    pub fn worktree_lock(&self, repo_root: &Path) -> PathBuf {
        let id = blake3::hash(repo_root.as_os_str().as_encoded_bytes()).to_hex();
        self.root
            .join("worktrees")
            .join(&id.as_str()[..32])
            .join("worktree.lock")
    }
}

/// The files of one job directory.
#[derive(Debug, Clone)]
pub struct JobPaths {
    /// `jobs/<id>`.
    pub dir: PathBuf,
    /// The submitted job and the host settings it runs under.
    pub record: PathBuf,
    /// The kernel lock held by the guardian for the whole life of the job.
    pub lock: PathBuf,
    /// Process identity, written once the command runs.
    pub meta: PathBuf,
    /// The final state, written atomically after the process group is gone.
    pub exit: PathBuf,
    /// Standard output of the command, opened `O_APPEND`.
    pub stdout: PathBuf,
    /// Standard error of the command, opened `O_APPEND`.
    pub stderr: PathBuf,
    /// Created by the daemon to ask the guardian to stop the job.
    pub cancel: PathBuf,
    /// The input snapshot a cacheable task runs on.
    pub snap: PathBuf,
    /// The action keys, published as soon as the snapshot is hashed.
    pub key: PathBuf,
    /// Created by the daemon when a second subscriber joins the job.
    pub shared: PathBuf,
    /// The archive of the declared outputs of a fresh build.
    pub outputs: PathBuf,
}

impl JobPaths {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            record: dir.join("job.json"),
            lock: dir.join("lock"),
            meta: dir.join("meta.json"),
            exit: dir.join("exit.json"),
            stdout: dir.join("stdout.log"),
            stderr: dir.join("stderr.log"),
            cancel: dir.join("cancel"),
            snap: dir.join("snap"),
            key: dir.join("key.json"),
            shared: dir.join("shared"),
            outputs: dir.join("outputs.tar.zst"),
            dir,
        }
    }
}
