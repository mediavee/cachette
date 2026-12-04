//! The per-job guardian: `cachette __run-job <id>`.
//!
//! The model is `conmon` / `containerd-shim`. The guardian outlives the daemon and the client:
//! it owns the kernel lock of the job, the log files and the process group of the command, and
//! it releases the lock only after the whole group is physically gone and `exit.json` is on
//! disk. The slot of a job is therefore occupied exactly as long as something of it runs.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use cachette_core::action::ActionVerdict;
use cachette_core::config::{HostConfig, TaskMode};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{
    ClaimRequest, ClaimResponse, CompleteRequest, FlakeEvent, JobSpec, JobState,
};
use rustix::io::Errno;
use rustix::process::{Signal, setsid};
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::{
    FileLock, LockAttempt, now_epoch_ms, read_json, read_json_opt, remove_any, tail_of,
    write_json_atomic,
};
use crate::job::{
    EXIT_OUTPUTS_NOT_MATERIALIZED, JobExit, JobKeys, JobMeta, JobRecord, OutputsDisposition,
    TAIL_BYTES,
};
use crate::layout::{JobPaths, StateLayout};
use crate::local_cache::{LocalCache, NewEntry};
use crate::outputs::{
    RestoreLimits, WorktreeLock, archive_outputs, ensure_outputs_disjoint_from_inputs,
    restore_outputs_with,
};
use crate::process::{group_exists, signal_group, start_token};
use crate::remote::{Lease, RemoteClient};
use crate::snapshot::{PreparedAction, join_rel, live_inputs, normalize_rel, prepare_snapshot};

const POLL: Duration = Duration::from_millis(10);
const FAST_POLL_STEPS: [Duration; 6] = [
    Duration::from_micros(250),
    Duration::from_micros(500),
    Duration::from_millis(1),
    Duration::from_millis(2),
    Duration::from_millis(5),
    POLL,
];
const LOCK_WAIT: Duration = Duration::from_secs(2);
const CLAIM_WAIT_MAX: Duration = Duration::from_secs(120);

/// Runs one job to completion. Called by `cachette __run-job <id>` with the state directory
/// of the daemon that spawned it.
///
/// The process becomes a session leader, takes the kernel lock of the job, runs the command
/// on its own process group with logs opened `O_APPEND`, and leaves `exit.json` behind. A
/// failure of the guardian itself is reported in `exit.json` as a failed job, not as an error.
pub fn run_job_guardian(state_dir: &Path, job_id: Uuid) -> Result<(), ExecError> {
    let layout = StateLayout::new(state_dir);
    let paths = layout.job(job_id);
    match setsid() {
        // Already a session leader (started by a shell job, or by a supervisor that detached us).
        Ok(_) | Err(Errno::PERM) => {}
        Err(e) => {
            return Err(ExecError::Io {
                path: PathBuf::from("setsid"),
                source: e.into(),
            });
        }
    }
    let lock = acquire_job_lock(&paths, job_id)?;
    // A guardian that started late, or twice, must not run a job that already has its verdict.
    if paths.exit.exists() {
        return Ok(());
    }
    let exit = match read_json::<JobRecord>(&paths.record) {
        Ok(record) => {
            let guardian = Guardian::new(&layout, &paths, &record);
            guardian
                .run()
                .unwrap_or_else(|e| JobExit::failed(format!("supervisor error: {e}")))
        }
        Err(e) => JobExit::failed(format!("cannot read the job record: {e}")),
    };
    write_json_atomic(&paths.exit, &exit)?;
    drop(lock);
    Ok(())
}

fn acquire_job_lock(paths: &JobPaths, job_id: Uuid) -> Result<FileLock, ExecError> {
    fs::create_dir_all(&paths.dir).map_err(ExecError::io(&paths.dir))?;
    let deadline = Instant::now() + LOCK_WAIT;
    loop {
        // The daemon probes the lock with a momentary exclusive attempt, hence the retries.
        match FileLock::try_acquire(&paths.lock)? {
            LockAttempt::Acquired(lock) => return Ok(lock),
            LockAttempt::Busy if Instant::now() >= deadline => {
                return Err(ExecError::JobAlreadyRunning(job_id));
            }
            LockAttempt::Busy => sleep(Duration::from_millis(5)),
        }
    }
}

struct CommandRun {
    exit_code: i32,
    cancelled: bool,
    started_epoch_ms: u64,
    duration: Duration,
}

struct CachedHit {
    verdict: ActionVerdict,
    outputs: Option<PathBuf>,
}

struct Guardian<'a> {
    layout: &'a StateLayout,
    paths: &'a JobPaths,
    record: &'a JobRecord,
}

impl<'a> Guardian<'a> {
    fn new(layout: &'a StateLayout, paths: &'a JobPaths, record: &'a JobRecord) -> Self {
        Self {
            layout,
            paths,
            record,
        }
    }

    fn spec(&self) -> &JobSpec {
        &self.record.spec
    }

    fn host(&self) -> &HostConfig {
        &self.record.host
    }

    fn cancelled(&self) -> bool {
        self.paths.cancel.exists()
    }

    fn open_log(path: &Path) -> Result<File, ExecError> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(ExecError::io(path))
    }

    fn note_to_stderr(&self, text: &str) {
        if let Ok(mut log) = Self::open_log(&self.paths.stderr) {
            let _ = writeln!(log, "{text}");
        }
    }

    fn run(&self) -> Result<JobExit, ExecError> {
        // Create both logs up front so attaching clients find them from the first instant.
        Self::open_log(&self.paths.stdout)?;
        Self::open_log(&self.paths.stderr)?;
        if self.cancelled() {
            return Ok(JobExit::new(JobState::Superseded));
        }
        if self.spec().task.is_cacheable() {
            let result = self.run_cacheable();
            let _ = remove_any(&self.paths.snap);
            let _ = fs::remove_file(&self.paths.outputs);
            result
        } else {
            self.run_in_place()
        }
    }

    fn run_in_place(&self) -> Result<JobExit, ExecError> {
        let spec = self.spec();
        // `run` gets the caller's whole environment, captured by the CLI: the daemon's own, left
        // over from whichever client started it, must never reach a command.
        let env = if spec.task.mode == TaskMode::Run {
            spec.env.clone()
        } else {
            crate::snapshot::execution_env(&spec.task, &spec.env)
        };
        let cwd = join_rel(&spec.repo_root, &normalize_rel(&spec.task.cwd));
        let run = self.run_command(&cwd, &env)?;
        let state = state_of(&run);
        if state == JobState::Succeeded {
            self.record_duration(&run);
        }
        Ok(JobExit {
            exit_code: Some(run.exit_code),
            started_epoch_ms: Some(run.started_epoch_ms),
            ..JobExit::new(state)
        })
    }

    fn cache(&self) -> Result<LocalCache, ExecError> {
        LocalCache::open(self.layout, self.host().local_cache_max_bytes)
    }

    fn record_duration(&self, run: &CommandRun) {
        if let Ok(cache) = self.cache() {
            let ms = u64::try_from(run.duration.as_millis()).unwrap_or(u64::MAX);
            let _ = cache.record_duration(&self.spec().task_name, ms);
        }
    }

    /// Spawns the command on its own process group and supervises it until nothing of it runs.
    fn run_command(
        &self,
        cwd: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<CommandRun, ExecError> {
        let spec = self.spec();
        let started = Instant::now();
        let started_epoch_ms = now_epoch_ms();
        let Some((program, args)) = spec.task.cmd.split_first() else {
            return Err(ExecError::InvalidJob("empty command".to_owned()));
        };
        let stdout = Self::open_log(&self.paths.stdout)?;
        let stderr = Self::open_log(&self.paths.stderr)?;
        let mut command = Command::new(program);
        command
            .args(args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .process_group(0)
            .env_clear()
            .envs(env);
        let child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                self.note_to_stderr(&format!("cachette: cannot start {program:?}: {e}"));
                return Ok(CommandRun {
                    exit_code: 127,
                    cancelled: false,
                    started_epoch_ms,
                    duration: started.elapsed(),
                });
            }
        };
        let pid = child.id();
        // `process_group(0)` made the command the leader of a group named after its pid.
        let meta = JobMeta {
            guardian_pid: std::process::id(),
            pid,
            pgid: pid,
            leader_start: start_token(pid),
            started_epoch_ms,
        };
        if let Err(e) = write_json_atomic(&self.paths.meta, &meta) {
            terminate_group(child, pid, Duration::ZERO);
            return Err(e);
        }
        let (status, cancelled) = self.supervise(child, pid)?;
        Ok(CommandRun {
            exit_code: exit_code_of(status),
            cancelled,
            started_epoch_ms,
            duration: started.elapsed(),
        })
    }

    /// Waits for the leader, then for every other member of its group.
    ///
    /// On cancellation the group gets `SIGTERM`, then `SIGKILL` after the grace period. The
    /// group is signalled before the leader is reaped, so a pid can never be reused underneath
    /// the signal; only once the group is empty does the function return.
    fn supervise(&self, mut child: Child, pgid: u32) -> Result<(ExitStatus, bool), ExecError> {
        let grace = Duration::from_secs(self.host().grace_period_secs);
        let mut term_sent: Option<Instant> = None;
        let mut status: Option<ExitStatus> = None;
        let mut step = 0_usize;
        loop {
            if self.cancelled() {
                match term_sent {
                    None => {
                        signal_group(pgid, Signal::TERM);
                        term_sent = Some(Instant::now());
                        step = 0;
                    }
                    Some(at) if at.elapsed() >= grace => signal_group(pgid, Signal::KILL),
                    Some(_) => {}
                }
            }
            if status.is_none() {
                match child.try_wait() {
                    Ok(done) => status = done,
                    Err(e) => {
                        signal_group(pgid, Signal::KILL);
                        let _ = child.wait();
                        return Err(ExecError::io(&self.paths.dir)(e));
                    }
                }
            }
            if let Some(status) = status {
                // Descendants that outlive the leader keep the slot until they end on their own.
                if !group_exists(pgid) {
                    return Ok((status, term_sent.is_some()));
                }
            }
            sleep(FAST_POLL_STEPS[step]);
            if step + 1 < FAST_POLL_STEPS.len() {
                step += 1;
            }
        }
    }

    fn run_cacheable(&self) -> Result<JobExit, ExecError> {
        let spec = self.spec();
        let prepared = prepare_snapshot(self.host(), spec, &self.paths.snap)?;
        write_json_atomic(
            &self.paths.key,
            &JobKeys {
                action_key: prepared.key,
                fingerprint: prepared.fingerprint,
            },
        )?;
        // The daemon publishes `shared` before it reads `key.json`, we publish `key.json` before
        // we read `shared`: at least one side sees the other, so a job promised to a second
        // subscriber is never run on different inputs.
        if let Some(expected) = self.record.expected_fingerprint
            && expected != prepared.fingerprint
            && self.paths.shared.exists()
        {
            return Ok(JobExit::failed(
                "the inputs changed between submission and snapshot while the job was shared; resubmit",
            ));
        }
        let cache = self.cache()?;
        let remote = RemoteClient::from_host(self.host());
        let mut baseline: Option<ActionVerdict> = None;
        if spec.no_cache {
            baseline = cache
                .lookup(&prepared.key)?
                .map(|entry| entry.verdict)
                .filter(|v| v.is_success() && !v.is_flaky);
        } else if let Some(hit) = self.find_cached(&cache, remote.as_ref(), &prepared)? {
            if !self.sampled_for_verification() {
                return Ok(self.serve_hit(&cache, &prepared, hit));
            }
            baseline = Some(hit.verdict);
        }
        let lease = match remote.as_ref() {
            Some(remote) => match self.claim_remotely(&cache, remote, &prepared)? {
                Claimed::Lease(lease) => Some(lease),
                Claimed::Hit(hit) => return Ok(self.serve_hit(&cache, &prepared, hit)),
                Claimed::Cancelled => return Ok(JobExit::new(JobState::Superseded)),
                Claimed::Unfenced => None,
            },
            None => None,
        };
        let run = self.run_command(&prepared.cwd, &prepared.env)?;
        if run.cancelled {
            return Ok(JobExit {
                exit_code: Some(run.exit_code),
                started_epoch_ms: Some(run.started_epoch_ms),
                action_key: Some(prepared.key),
                ..JobExit::new(JobState::Superseded)
            });
        }
        self.finish_run(
            &cache,
            remote.as_ref(),
            lease.as_ref(),
            &prepared,
            baseline,
            &run,
        )
    }

    fn sampled_for_verification(&self) -> bool {
        let rate = self.spec().task.verify_rate;
        if rate <= 0.0 {
            return false;
        }
        let bytes = Uuid::now_v7().into_bytes();
        let sample = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
        f64::from(sample) / (f64::from(u32::MAX) + 1.0) < rate
    }

    fn find_cached(
        &self,
        cache: &LocalCache,
        remote: Option<&RemoteClient>,
        prepared: &PreparedAction,
    ) -> Result<Option<CachedHit>, ExecError> {
        let needs_outputs = self.spec().task.mode == TaskMode::Build;
        if let Some(entry) = cache.lookup(&prepared.key)?
            && entry.verdict.is_success()
            && !entry.verdict.is_flaky
            && (!needs_outputs || entry.outputs.is_some())
        {
            return Ok(Some(CachedHit {
                verdict: entry.verdict,
                outputs: entry.outputs,
            }));
        }
        let Some(remote) = remote else {
            return Ok(None);
        };
        let Some(verdict) = remote.fetch_verdict(&prepared.key) else {
            return Ok(None);
        };
        if !verdict.is_success() || verdict.is_flaky {
            return Ok(None);
        }
        let outputs = if needs_outputs {
            // Without the digest of the archive there is nothing to check the download against.
            let Some(expected) = verdict.outputs_hash else {
                return Ok(None);
            };
            let downloaded = self.paths.dir.join("outputs.remote.tar.zst");
            if !remote.download_outputs(&prepared.key, &expected, &downloaded) {
                return Ok(None);
            }
            Some(downloaded)
        } else {
            None
        };
        cache.put(&NewEntry {
            verdict: &verdict,
            manifest: &prepared.manifest,
            outputs: outputs.as_deref(),
        })?;
        let outputs = cache.lookup(&prepared.key)?.and_then(|e| e.outputs);
        Ok(Some(CachedHit { verdict, outputs }))
    }

    fn claim_remotely(
        &self,
        cache: &LocalCache,
        remote: &RemoteClient,
        prepared: &PreparedAction,
    ) -> Result<Claimed, ExecError> {
        let request = ClaimRequest {
            action_key: prepared.key,
            host_id: self.host().host_id.clone(),
            task_name: self.spec().task_name.clone(),
            lease_secs: 600,
        };
        let deadline = Instant::now() + CLAIM_WAIT_MAX;
        loop {
            match remote.claim(&request, self.spec().lineage.as_ref()) {
                Some(ClaimResponse::Granted {
                    attempt_id,
                    lease_token,
                    ..
                }) => {
                    return Ok(Claimed::Lease(Lease {
                        attempt_id,
                        lease_token,
                    }));
                }
                Some(ClaimResponse::Busy { retry_after_ms, .. }) => {
                    if self.cancelled() {
                        return Ok(Claimed::Cancelled);
                    }
                    if Instant::now() >= deadline {
                        return Ok(Claimed::Unfenced);
                    }
                    sleep(Duration::from_millis(retry_after_ms.clamp(200, 2_000)));
                    if !self.spec().no_cache
                        && let Some(hit) = self.find_cached(cache, Some(remote), prepared)?
                    {
                        return Ok(Claimed::Hit(hit));
                    }
                }
                // A verdict was already looked up; `Cached` here means it raced in, or unsupported.
                Some(_) | None => return Ok(Claimed::Unfenced),
            }
        }
    }

    fn append_tails(&self, verdict: &ActionVerdict, key: &ContentHash) {
        for (path, text) in [
            (&self.paths.stdout, &verdict.stdout_tail),
            (&self.paths.stderr, &verdict.stderr_tail),
        ] {
            if let Ok(mut log) = Self::open_log(path) {
                let _ = log.write_all(text.as_bytes());
            }
        }
        self.note_to_stderr(&format!("cachette: cache hit {}", &key.to_hex()[..12]));
    }

    fn serve_hit(&self, cache: &LocalCache, prepared: &PreparedAction, hit: CachedHit) -> JobExit {
        self.append_tails(&hit.verdict, &prepared.key);
        let mut exit = JobExit {
            exit_code: Some(0),
            cache_hit: true,
            action_key: Some(prepared.key),
            ..JobExit::new(JobState::Cached)
        };
        if self.spec().task.mode == TaskMode::Build {
            let Some(archive) = hit.outputs else {
                return JobExit::failed("the cached build has no outputs archive");
            };
            let (disposition, note) = self.materialize(prepared, &archive);
            if disposition == OutputsDisposition::Failed
                && note
                    .as_deref()
                    .is_some_and(|n| n.contains("unsafe archive entry"))
            {
                let _ = cache.remove(&prepared.key);
            }
            self.settle_outputs(&mut exit, disposition, note);
        }
        exit
    }

    /// Records what happened to the outputs, and refuses to call a job successful when the
    /// outputs it promised are not in the worktree.
    fn settle_outputs(
        &self,
        exit: &mut JobExit,
        disposition: OutputsDisposition,
        note: Option<String>,
    ) {
        match disposition {
            OutputsDisposition::Failed => exit.state = JobState::Failed,
            OutputsDisposition::SkippedStaleWorktree if self.cancelled() => {
                exit.state = JobState::Superseded;
            }
            OutputsDisposition::SkippedStaleWorktree => {
                exit.state = JobState::Failed;
                exit.exit_code = Some(EXIT_OUTPUTS_NOT_MATERIALIZED);
            }
            _ => {}
        }
        if exit.state != JobState::Succeeded
            && exit.state != JobState::Cached
            && let Some(text) = &note
        {
            // `exit.json` carries it too, but the CLI only replays the logs.
            self.note_to_stderr(&format!("cachette: {text}"));
        }
        exit.outputs = disposition;
        exit.note = note;
    }

    /// Writes the declared outputs into the worktree, unless it moved on since the snapshot.
    fn materialize(
        &self,
        prepared: &PreparedAction,
        archive: &Path,
    ) -> (OutputsDisposition, Option<String>) {
        let spec = self.spec();
        let attempt = || -> Result<(OutputsDisposition, Option<String>), ExecError> {
            let lock = WorktreeLock::acquire(self.layout, &spec.repo_root)?;
            // Under the lock, the key and the generation must still be the ones that were asked for.
            if self.cancelled() {
                return Ok((
                    OutputsDisposition::SkippedStaleWorktree,
                    Some("superseded before the outputs were written".to_owned()),
                ));
            }
            let live = live_inputs(self.host(), spec)?;
            if live.fingerprint != prepared.fingerprint {
                return Ok((
                    OutputsDisposition::SkippedStaleWorktree,
                    Some(
                        "stale worktree: outputs skipped (it changed since the snapshot and was left untouched)"
                            .to_owned(),
                    ),
                ));
            }
            let outputs: Vec<String> = spec.task.outputs.iter().map(|o| normalize_rel(o)).collect();
            ensure_outputs_disjoint_from_inputs(&lock, &spec.repo_root, &outputs, &live.files)?;
            let limits = RestoreLimits {
                max_extracted_bytes: self.host().max_extract_bytes,
            };
            restore_outputs_with(&lock, archive, &spec.repo_root, &outputs, limits)?;
            Ok((OutputsDisposition::Restored, None))
        };
        attempt().unwrap_or_else(|e| {
            (
                OutputsDisposition::Failed,
                Some(format!("cannot restore outputs: {e}")),
            )
        })
    }

    fn finish_run(
        &self,
        cache: &LocalCache,
        remote: Option<&RemoteClient>,
        lease: Option<&Lease>,
        prepared: &PreparedAction,
        baseline: Option<ActionVerdict>,
        run: &CommandRun,
    ) -> Result<JobExit, ExecError> {
        let spec = self.spec();
        let key = prepared.key;
        let mut exit = JobExit {
            exit_code: Some(run.exit_code),
            action_key: Some(key),
            started_epoch_ms: Some(run.started_epoch_ms),
            ..JobExit::new(state_of(run))
        };
        let _ = cache.record_recent(&prepared.manifest, key);
        if run.exit_code != 0 {
            if let Some(first) = baseline {
                let event = FlakeEvent {
                    action_key: key,
                    task_name: spec.task_name.clone(),
                    host_id: self.host().host_id.clone(),
                    first_exit_code: first.exit_code,
                    second_exit_code: run.exit_code,
                    observed_at_epoch_s: now_epoch_ms() / 1_000,
                };
                cache.mark_flaky(&event)?;
                if let Some(remote) = remote {
                    remote.report_flake(&event);
                }
                exit.note = Some(format!(
                    "flaky: the same action passed before (exit {}) and now failed (exit {})",
                    first.exit_code, run.exit_code
                ));
            }
            return Ok(exit);
        }
        let is_build = spec.task.mode == TaskMode::Build;
        let (archive, outputs_hash) = if is_build {
            let outputs: Vec<String> = spec.task.outputs.iter().map(|o| normalize_rel(o)).collect();
            match archive_outputs(&self.paths.snap, &outputs, &self.paths.outputs) {
                Ok(hash) => (Some(self.paths.outputs.clone()), Some(hash)),
                Err(e) => {
                    exit.state = JobState::Failed;
                    exit.outputs = OutputsDisposition::Failed;
                    exit.note = Some(format!("cannot archive the declared outputs: {e}"));
                    return Ok(exit);
                }
            }
        } else {
            (None, None)
        };
        let verdict = ActionVerdict {
            action_key: key,
            exit_code: 0,
            duration_ms: u64::try_from(run.duration.as_millis()).unwrap_or(u64::MAX),
            stdout_tail: tail_of(&self.paths.stdout, TAIL_BYTES),
            stderr_tail: tail_of(&self.paths.stderr, TAIL_BYTES),
            outputs_hash,
            produced_by_host: self.host().host_id.clone(),
            created_at_epoch_s: now_epoch_ms() / 1_000,
            is_flaky: false,
        };
        if let (Some(remote), Some(lease)) = (remote, lease) {
            // A verdict published without its outputs would hand other hosts a build they cannot
            // restore: when the upload fails the lease simply expires.
            let uploaded = archive
                .as_ref()
                .is_none_or(|archive| remote.upload_outputs(&key, archive, Some(lease)));
            if uploaded {
                remote.complete(&CompleteRequest {
                    action_key: key,
                    attempt_id: lease.attempt_id,
                    lease_token: lease.lease_token.clone(),
                    verdict: verdict.clone(),
                });
            }
        }
        cache.put(&NewEntry {
            verdict: &verdict,
            manifest: &prepared.manifest,
            outputs: archive.as_deref(),
        })?;
        self.record_duration(run);
        if is_build {
            let stored = cache.lookup(&key)?.and_then(|e| e.outputs);
            let (disposition, note) = match stored {
                Some(path) => self.materialize(prepared, &path),
                None => (
                    OutputsDisposition::Failed,
                    Some("the outputs archive vanished from the cache".to_owned()),
                ),
            };
            self.settle_outputs(&mut exit, disposition, note);
        }
        Ok(exit)
    }
}

enum Claimed {
    Lease(Lease),
    Hit(CachedHit),
    Cancelled,
    /// The server could not be asked, or stayed busy: run locally and publish nothing remotely.
    Unfenced,
}

fn state_of(run: &CommandRun) -> JobState {
    if run.cancelled {
        JobState::Superseded
    } else if run.exit_code == 0 {
        JobState::Succeeded
    } else {
        JobState::Failed
    }
}

fn exit_code_of(status: ExitStatus) -> i32 {
    status
        .code()
        .or_else(|| status.signal().map(|signal| -signal))
        .unwrap_or(-1)
}

/// `SIGTERM`, a grace period, then `SIGKILL` until the group is empty. The leader is reaped
/// only after the first signal went out.
fn terminate_group(mut child: Child, pgid: u32, grace: Duration) {
    signal_group(pgid, Signal::TERM);
    let started = Instant::now();
    let mut reaped = false;
    loop {
        if started.elapsed() >= grace {
            signal_group(pgid, Signal::KILL);
        }
        if !reaped && matches!(child.try_wait(), Ok(Some(_)) | Err(_)) {
            reaped = true;
        }
        if reaped && !group_exists(pgid) {
            return;
        }
        sleep(POLL);
    }
}

/// Cleans up after a guardian that died: stops what is left of its process group, when it is
/// certain to be ours, and records the job as failed.
///
/// Identity is certain when the leader still runs with the start time recorded in `meta.json`.
/// When only orphans of a dead leader remain they cannot be told apart from an unrelated group
/// that reused the number, so they are waited for and never signalled.
pub(crate) fn reap_orphaned_job(paths: &JobPaths, grace: Duration) -> Result<(), ExecError> {
    if let Some(meta) = read_json_opt::<JobMeta>(&paths.meta)? {
        let verified = meta.leader_start.is_some() && start_token(meta.pid) == meta.leader_start;
        if verified {
            signal_group(meta.pgid, Signal::TERM);
        }
        let started = Instant::now();
        while group_exists(meta.pgid) {
            if verified && started.elapsed() >= grace {
                signal_group(meta.pgid, Signal::KILL);
            }
            sleep(POLL);
        }
    }
    if !paths.exit.exists() {
        write_json_atomic(
            &paths.exit,
            &JobExit::failed("the guardian disappeared; the process group was cleaned up"),
        )?;
    }
    Ok(())
}
