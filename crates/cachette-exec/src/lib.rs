//! Local execution supervisor, kernel-backed host slots, job guardians, and action caching.
//!
//! Three actors cooperate through the state directory (`host.state_dir`):
//!
//! * the **guardian** ([`guardian::run_job_guardian`], `cachette __run-job <id>`) owns one job:
//!   the kernel lock `jobs/<id>/lock`, the logs, the process group and the final `exit.json`;
//! * the **daemon** ([`daemon::run_daemon`], `cachette __daemon`) queues jobs, schedules them
//!   on the host's slots and tracks which generation of which lineage still wants a result.
//!   It can crash at any time: the guardians keep running and the next daemon rebuilds the
//!   occupancy from the locks;
//! * the **client** ([`client::Client`]) talks to the daemon and reads the job directory.
//!
//! Cacheable tasks (`check`, `build`) run on an independent snapshot of their declared inputs
//! ([`snapshot`]); `build` outputs travel as an archive ([`outputs`]) kept in the local action
//! cache ([`local_cache`]) and, when a server is configured, in the shared one ([`remote`]).

pub mod client;
pub mod daemon;
pub mod error;
pub mod guardian;
pub mod job;
pub mod layout;
pub mod local_cache;
pub mod outputs;
pub mod remote;
pub mod snapshot;

mod fsutil;
mod process;
mod scheduler;
mod subscriptions;

pub use client::{Client, DaemonLaunch, DaemonStatus, SupersedeOutcome, WaitOutcome};
pub use daemon::{DaemonOptions, run_daemon, spawn_detached_daemon};
pub use error::ExecError;
pub use guardian::run_job_guardian;
pub use layout::StateLayout;
pub use local_cache::LocalCache;

/// Environment variable carrying the state directory to `__run-job` and `__daemon`.
pub const ENV_STATE_DIR: &str = "CACHETTE_STATE_DIR";
/// Environment variable carrying the path of the `host.toml` a daemon started by a client reads.
pub const ENV_HOST_CONFIG: &str = "CACHETTE_HOST_CONFIG";
/// First argument of the re-executed binary that runs one job: `cachette __run-job <job-id>`.
pub const GUARDIAN_SUBCOMMAND: &str = "__run-job";
/// First argument of the re-executed binary that runs the daemon: `cachette __daemon`.
pub const DAEMON_SUBCOMMAND: &str = "__daemon";
/// First argument of the short-lived binary that starts `__daemon` and exits at once, so the
/// daemon is re-parented to `init`: `cachette __spawn-daemon`.
pub const SPAWN_DAEMON_SUBCOMMAND: &str = "__spawn-daemon";
