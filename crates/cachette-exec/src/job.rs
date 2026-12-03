//! The files a job leaves in its directory, and the compact summary derived from them.

use std::path::Path;

use cachette_core::config::HostConfig;
use cachette_core::key::ContentHash;
use cachette_core::protocol::{JobSpec, JobState, JobSummary};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::{now_epoch_ms, read_json, read_json_opt, tail_of};
use crate::layout::{JobPaths, StateLayout};

/// How many bytes of each log feed [`JobSummary::tail`] and the verdict tails.
pub const TAIL_BYTES: u64 = 4096;

/// `job.json`: everything the guardian needs, written by the daemon before it spawns one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobRecord {
    /// Job identifier.
    pub job_id: Uuid,
    /// The submitted job.
    pub spec: JobSpec,
    /// The settings of the host the job runs on.
    pub host: HostConfig,
    /// Unix time of the submission, in milliseconds.
    pub submitted_epoch_ms: u64,
    /// Fingerprint of the inputs when the job was admitted; checked against the snapshot.
    pub expected_fingerprint: Option<ContentHash>,
}

/// `meta.json`: the identity of the supervised process group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobMeta {
    /// Process id of the guardian.
    pub guardian_pid: u32,
    /// Process id of the command, which is also its process group id.
    pub pid: u32,
    /// Process group of the command and everything it started.
    pub pgid: u32,
    /// Start time of the command as `ps` prints it, to detect pid reuse.
    pub leader_start: Option<String>,
    /// Unix time the command started, in milliseconds.
    pub started_epoch_ms: u64,
}

/// `key.json`: the keys computed from the snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobKeys {
    /// The action key.
    pub action_key: ContentHash,
    /// The key without probe outputs, comparable to a fingerprint of the live worktree.
    pub fingerprint: ContentHash,
}

/// Exit code of a job whose command succeeded but whose outputs could not be put in the
/// worktree (it changed meanwhile, or the restoration was refused). Never `0`: the caller
/// must not go on as if `dist/` were there.
pub const EXIT_OUTPUTS_NOT_MATERIALIZED: i32 = 76;

/// What happened to the declared outputs of a `build`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OutputsDisposition {
    /// The task declares no outputs.
    NotApplicable,
    /// The outputs were written into the worktree.
    Restored,
    /// The worktree no longer matches the inputs the job ran on: it was left untouched.
    SkippedStaleWorktree,
    /// Restoring the outputs failed; see the note.
    Failed,
}

/// `exit.json`: the final state, written once the whole process group is gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobExit {
    /// Terminal state.
    pub state: JobState,
    /// Exit code of the command, negative when killed by a signal.
    pub exit_code: Option<i32>,
    /// The result came from the cache.
    pub cache_hit: bool,
    /// Action key of a cacheable task.
    pub action_key: Option<ContentHash>,
    /// What happened to the declared outputs.
    pub outputs: OutputsDisposition,
    /// Unix time the command started, in milliseconds.
    pub started_epoch_ms: Option<u64>,
    /// Unix time the job finished, in milliseconds.
    pub finished_epoch_ms: u64,
    /// Human-readable remark: a flake, a stale worktree, a failure of the supervisor.
    pub note: Option<String>,
}

impl JobExit {
    pub(crate) fn new(state: JobState) -> Self {
        Self {
            state,
            exit_code: None,
            cache_hit: false,
            action_key: None,
            outputs: OutputsDisposition::NotApplicable,
            started_epoch_ms: None,
            finished_epoch_ms: now_epoch_ms(),
            note: None,
        }
    }

    pub(crate) fn failed(note: impl Into<String>) -> Self {
        Self {
            note: Some(note.into()),
            ..Self::new(JobState::Failed)
        }
    }
}

/// Builds the summary of a job from its files alone.
///
/// A job directory without `exit.json` is reported as running; `None` means the job was never
/// admitted (it may still be queued in a daemon).
pub fn disk_summary(layout: &StateLayout, job_id: Uuid) -> Result<Option<JobSummary>, ExecError> {
    let paths = layout.job(job_id);
    let Some(record) = read_json_opt::<JobRecord>(&paths.record)? else {
        return Ok(None);
    };
    let exit = read_json_opt::<JobExit>(&paths.exit)?;
    Ok(Some(summarize(&paths, &record, exit.as_ref())))
}

pub(crate) fn summarize(
    paths: &JobPaths,
    record: &JobRecord,
    exit: Option<&JobExit>,
) -> JobSummary {
    let now = now_epoch_ms();
    let end = exit.map_or(now, |e| e.finished_epoch_ms);
    let keys = read_json::<JobKeys>(&paths.key).ok();
    JobSummary {
        job_id: record.job_id,
        state: exit.map_or(JobState::Running, |e| e.state),
        queue_pos: None,
        elapsed_ms: end.saturating_sub(record.submitted_epoch_ms),
        eta_ms: None,
        exit_code: exit.and_then(|e| e.exit_code),
        cache_hit: exit.is_some_and(|e| e.cache_hit),
        action_key: exit
            .and_then(|e| e.action_key)
            .or_else(|| keys.map(|k| k.action_key)),
        stdout_path: Some(paths.stdout.clone()),
        stderr_path: Some(paths.stderr.clone()),
        tail: log_tail(&paths.stdout, &paths.stderr),
    }
}

/// The last lines of both logs, standard error marked.
pub(crate) fn log_tail(stdout: &Path, stderr: &Path) -> String {
    let mut lines: Vec<String> = Vec::new();
    let out = tail_of(stdout, TAIL_BYTES);
    lines.extend(out.lines().map(str::to_owned));
    let err = tail_of(stderr, TAIL_BYTES);
    lines.extend(err.lines().map(|l| format!("[stderr] {l}")));
    let skip = lines.len().saturating_sub(20);
    lines.split_off(skip).join("\n")
}
