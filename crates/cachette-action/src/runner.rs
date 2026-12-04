//! Synchronous action execution on copy-on-write snapshots with local + remote caching.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use cachette_core::action::ActionVerdict;
use cachette_core::config::{TaskConfig, TaskMode, default_cache_dir, detect_host_id};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{ClaimRequest, ClaimResponse, CompleteRequest, FlakeEvent};
use serde::{Deserialize, Serialize};
use tempfile::Builder;
use uuid::Uuid;

use crate::error::ActionError;
use crate::fsutil::now_epoch_ms;
use crate::layout::CacheLayout;
use crate::local_cache::{LocalCache, NewEntry};
use crate::outputs::{
    DEFAULT_MAX_EXTRACTED_BYTES, RestoreLimits, WorktreeLock, archive_outputs,
    ensure_outputs_disjoint_from_inputs, restore_outputs_with,
};
use crate::remote::{Lease, RemoteClient};
use crate::snapshot::{PreparedAction, live_inputs, normalize_rel, prepare_snapshot};

/// Default LRU size cap of the local action cache (10 GiB).
pub const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;
/// How many trailing bytes of stdout/stderr are recorded in [`ActionVerdict`].
pub const TAIL_BYTES: usize = 4096;
/// Exit code when a `build` command exited 0 but its outputs could not be materialized into the
/// worktree (stale worktree or rejected archive). Never `0`: callers must not assume outputs exist.
pub const EXIT_OUTPUTS_NOT_MATERIALIZED: i32 = 76;

const CLAIM_WAIT_MAX: Duration = Duration::from_secs(120);

/// An action to execute under [`ActionRunner`].
#[derive(Debug, Clone, PartialEq)]
pub struct ActionSpec {
    /// Task name from `cachette.toml`.
    pub task_name: String,
    /// Validated task definition.
    pub task: TaskConfig,
    /// Absolute path of the repository worktree.
    pub repo_root: PathBuf,
    /// Resolved environment variables captured by the caller.
    pub env: BTreeMap<String, String>,
}

/// Settings for one [`ActionRunner`] invocation.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// Stable identifier for this host (hashed into non-`cross_host` action keys).
    pub host_id: String,
    /// Local action cache directory.
    pub cache_dir: PathBuf,
    /// LRU size budget of the local action cache in bytes.
    pub local_cache_max_bytes: u64,
    /// Maximum uncompressed size accepted when restoring a `build` outputs archive.
    pub max_extract_bytes: u64,
    /// Optional remote Cachette server URL.
    pub server_url: Option<String>,
    /// Optional bearer token for the remote server.
    pub token: Option<String>,
    /// Skip cache lookup and re-execute the task.
    pub no_cache: bool,
    /// Force verification of cache hits (`verify_rate = 1.0`).
    pub verify: bool,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            host_id: detect_host_id(),
            cache_dir: default_cache_dir(),
            local_cache_max_bytes: DEFAULT_LOCAL_CACHE_MAX_BYTES,
            max_extract_bytes: DEFAULT_MAX_EXTRACTED_BYTES,
            server_url: None,
            token: None,
            no_cache: false,
            verify: false,
        }
    }
}

/// What happened to the declared outputs of a `build` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OutputsDisposition {
    /// The task is a `check` task and declares no outputs.
    NotApplicable,
    /// The outputs were atomically written into the worktree.
    Restored,
    /// The worktree changed since the snapshot was taken: left untouched and exited 76.
    SkippedStaleWorktree,
    /// Archiving or restoring outputs failed.
    Failed,
}

/// Result of running one action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionOutcome {
    /// Task name.
    pub task_name: String,
    /// Computed BLAKE3 action key.
    pub action_key: ContentHash,
    /// Effective exit code (`0` only when succeeded/cached with outputs in place).
    pub exit_code: i32,
    /// Whether the result came from the local or remote cache.
    pub cache_hit: bool,
    /// Wall-clock duration in milliseconds.
    pub duration_ms: u64,
    /// What happened to declared `build` outputs.
    pub outputs: OutputsDisposition,
    /// Optional diagnostic note (flake, stale worktree, restore failure).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Executes a single task synchronously with copy-on-write snapshot isolation and caching.
#[derive(Debug)]
pub struct ActionRunner {
    options: RunOptions,
    layout: CacheLayout,
}

struct CachedHit {
    verdict: ActionVerdict,
    outputs: Option<PathBuf>,
}

struct CommandOutput {
    exit_code: i32,
    duration: Duration,
    stdout_tail: String,
    stderr_tail: String,
}

enum Claimed {
    Lease(Lease),
    Hit(CachedHit),
    Unfenced,
}

impl ActionRunner {
    /// Builds a runner using `options`.
    pub fn new(options: RunOptions) -> Self {
        let layout = CacheLayout::new(&options.cache_dir);
        Self { options, layout }
    }

    /// Runs `spec`, streaming command output live to `stdout` and `stderr`.
    pub fn run(
        &self,
        spec: &ActionSpec,
        stdout: &mut (dyn Write + Send),
        stderr: &mut (dyn Write + Send),
    ) -> Result<ActionOutcome, ActionError> {
        let started = Instant::now();
        if !spec.repo_root.is_absolute() {
            return Err(ActionError::InvalidAction(
                "`repo_root` must be an absolute path".to_owned(),
            ));
        }
        spec.task.validate(&spec.task_name)?;

        let cache = LocalCache::open(&self.layout, self.options.local_cache_max_bytes)?;
        let tmp_root = self.layout.tmp_dir();
        fs::create_dir_all(&tmp_root).map_err(ActionError::io(&tmp_root))?;
        let work = Builder::new()
            .prefix("run-")
            .tempdir_in(&tmp_root)
            .map_err(ActionError::io(&tmp_root))?;
        let snap_dir = work.path().join("snap");
        let archive_path = work.path().join("outputs.tar.zst");

        let prepared = prepare_snapshot(&self.options.host_id, spec, &snap_dir)?;
        let remote = self
            .options
            .server_url
            .as_deref()
            .filter(|url| !url.is_empty())
            .map(|url| RemoteClient::new(url, self.options.token.clone()));

        let mut baseline: Option<ActionVerdict> = None;
        if self.options.no_cache {
            baseline = cache
                .lookup(&prepared.key)?
                .map(|entry| entry.verdict)
                .filter(|v| v.is_success() && !v.is_flaky);
        } else if let Some(hit) =
            Self::find_cached(&cache, remote.as_ref(), spec, &prepared, work.path())?
        {
            if !self.sampled_for_verification(&spec.task) {
                return Ok(self.serve_hit(&cache, spec, &prepared, hit, started, stdout, stderr));
            }
            baseline = Some(hit.verdict);
        }

        let lease = match remote.as_ref() {
            Some(remote) => {
                match self.claim_remotely(&cache, remote, spec, &prepared, work.path())? {
                    Claimed::Lease(lease) => Some(lease),
                    Claimed::Hit(hit) => {
                        return Ok(
                            self.serve_hit(&cache, spec, &prepared, hit, started, stdout, stderr)
                        );
                    }
                    Claimed::Unfenced => None,
                }
            }
            None => None,
        };

        let run = run_command(&spec.task.cmd, &prepared.cwd, &prepared.env, stdout, stderr)?;
        let _ = cache.record_recent(&prepared.manifest, prepared.key);

        if run.exit_code != 0 {
            let mut note = None;
            if let Some(first) = baseline {
                let event = FlakeEvent {
                    action_key: prepared.key,
                    task_name: spec.task_name.clone(),
                    host_id: self.options.host_id.clone(),
                    first_exit_code: first.exit_code,
                    second_exit_code: run.exit_code,
                    observed_at_epoch_s: now_epoch_ms() / 1_000,
                };
                cache.mark_flaky(&event)?;
                if let Some(remote) = remote.as_ref() {
                    remote.report_flake(&event);
                }
                let text = format!(
                    "flaky: the same action passed before (exit {}) and now failed (exit {})",
                    first.exit_code, run.exit_code
                );
                let _ = writeln!(stderr, "cachette: {text}");
                note = Some(text);
            }
            return Ok(ActionOutcome {
                task_name: spec.task_name.clone(),
                action_key: prepared.key,
                exit_code: run.exit_code,
                cache_hit: false,
                duration_ms: elapsed_ms(started),
                outputs: OutputsDisposition::NotApplicable,
                note,
            });
        }

        let is_build = spec.task.mode == TaskMode::Build;
        let (archive, outputs_hash) = if is_build {
            let outputs: Vec<String> = spec.task.outputs.iter().map(|o| normalize_rel(o)).collect();
            match archive_outputs(&snap_dir, &outputs, &archive_path) {
                Ok(hash) => (Some(archive_path.clone()), Some(hash)),
                Err(error) => {
                    let note = format!("cannot archive the declared outputs: {error}");
                    let _ = writeln!(stderr, "cachette: {note}");
                    return Ok(ActionOutcome {
                        task_name: spec.task_name.clone(),
                        action_key: prepared.key,
                        exit_code: EXIT_OUTPUTS_NOT_MATERIALIZED,
                        cache_hit: false,
                        duration_ms: elapsed_ms(started),
                        outputs: OutputsDisposition::Failed,
                        note: Some(note),
                    });
                }
            }
        } else {
            (None, None)
        };

        let verdict = ActionVerdict {
            action_key: prepared.key,
            exit_code: 0,
            duration_ms: u64::try_from(run.duration.as_millis()).unwrap_or(u64::MAX),
            stdout_tail: run.stdout_tail,
            stderr_tail: run.stderr_tail,
            outputs_hash,
            produced_by_host: self.options.host_id.clone(),
            created_at_epoch_s: now_epoch_ms() / 1_000,
            is_flaky: false,
        };

        if let (Some(remote), Some(lease)) = (remote.as_ref(), lease.as_ref()) {
            let uploaded = archive
                .as_ref()
                .is_none_or(|path| remote.upload_outputs(&prepared.key, path, Some(lease)));
            if uploaded {
                remote.complete(&CompleteRequest {
                    action_key: prepared.key,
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

        let mut outcome = ActionOutcome {
            task_name: spec.task_name.clone(),
            action_key: prepared.key,
            exit_code: 0,
            cache_hit: false,
            duration_ms: elapsed_ms(started),
            outputs: OutputsDisposition::NotApplicable,
            note: None,
        };
        if is_build {
            let stored = cache.lookup(&prepared.key)?.and_then(|entry| entry.outputs);
            let (disposition, note) = match stored {
                Some(path) => self.materialize(spec, &prepared, &path),
                None => (
                    OutputsDisposition::Failed,
                    Some("the outputs archive vanished from the cache".to_owned()),
                ),
            };
            settle_outputs(&mut outcome, disposition, note, stderr);
        }
        Ok(outcome)
    }

    fn sampled_for_verification(&self, task: &TaskConfig) -> bool {
        if self.options.verify {
            return true;
        }
        let rate = task.verify_rate;
        if rate <= 0.0 {
            return false;
        }
        let bytes = Uuid::now_v7().into_bytes();
        let sample = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
        f64::from(sample) / (f64::from(u32::MAX) + 1.0) < rate
    }

    fn find_cached(
        cache: &LocalCache,
        remote: Option<&RemoteClient>,
        spec: &ActionSpec,
        prepared: &PreparedAction,
        work_dir: &Path,
    ) -> Result<Option<CachedHit>, ActionError> {
        let needs_outputs = spec.task.mode == TaskMode::Build;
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
            let Some(expected) = verdict.outputs_hash else {
                return Ok(None);
            };
            let downloaded = work_dir.join("outputs.remote.tar.zst");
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
        spec: &ActionSpec,
        prepared: &PreparedAction,
        work_dir: &Path,
    ) -> Result<Claimed, ActionError> {
        let request = ClaimRequest {
            action_key: prepared.key,
            host_id: self.options.host_id.clone(),
            task_name: spec.task_name.clone(),
            lease_secs: 600,
        };
        let deadline = Instant::now() + CLAIM_WAIT_MAX;
        loop {
            match remote.claim(&request) {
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
                    if Instant::now() >= deadline {
                        return Ok(Claimed::Unfenced);
                    }
                    sleep(Duration::from_millis(retry_after_ms.clamp(200, 2_000)));
                    if !self.options.no_cache
                        && let Some(hit) =
                            Self::find_cached(cache, Some(remote), spec, prepared, work_dir)?
                    {
                        return Ok(Claimed::Hit(hit));
                    }
                }
                Some(_) | None => return Ok(Claimed::Unfenced),
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "keeps hit handling cohesive without extra wrapper types"
    )]
    fn serve_hit(
        &self,
        cache: &LocalCache,
        spec: &ActionSpec,
        prepared: &PreparedAction,
        hit: CachedHit,
        started: Instant,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> ActionOutcome {
        let _ = stdout.write_all(hit.verdict.stdout_tail.as_bytes());
        let _ = stdout.flush();
        let _ = stderr.write_all(hit.verdict.stderr_tail.as_bytes());
        let _ = writeln!(
            stderr,
            "cachette: cache hit {}",
            &prepared.key.to_hex()[..12]
        );
        let _ = stderr.flush();
        let mut outcome = ActionOutcome {
            task_name: spec.task_name.clone(),
            action_key: prepared.key,
            exit_code: 0,
            cache_hit: true,
            duration_ms: elapsed_ms(started),
            outputs: OutputsDisposition::NotApplicable,
            note: None,
        };
        if spec.task.mode == TaskMode::Build {
            let Some(archive) = hit.outputs else {
                settle_outputs(
                    &mut outcome,
                    OutputsDisposition::Failed,
                    Some("the cached build has no outputs archive".to_owned()),
                    stderr,
                );
                return outcome;
            };
            let (disposition, note) = self.materialize(spec, prepared, &archive);
            if disposition == OutputsDisposition::Failed
                && note
                    .as_deref()
                    .is_some_and(|n| n.contains("unsafe archive entry"))
            {
                let _ = cache.remove(&prepared.key);
            }
            settle_outputs(&mut outcome, disposition, note, stderr);
        }
        outcome
    }

    fn materialize(
        &self,
        spec: &ActionSpec,
        prepared: &PreparedAction,
        archive: &Path,
    ) -> (OutputsDisposition, Option<String>) {
        let attempt = || -> Result<(OutputsDisposition, Option<String>), ActionError> {
            let lock = WorktreeLock::acquire(&self.layout, &spec.repo_root)?;
            let live = live_inputs(&self.options.host_id, spec)?;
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
                max_extracted_bytes: self.options.max_extract_bytes,
            };
            restore_outputs_with(&lock, archive, &spec.repo_root, &outputs, limits)?;
            Ok((OutputsDisposition::Restored, None))
        };
        attempt().unwrap_or_else(|error| {
            (
                OutputsDisposition::Failed,
                Some(format!("cannot restore outputs: {error}")),
            )
        })
    }
}

fn settle_outputs(
    outcome: &mut ActionOutcome,
    disposition: OutputsDisposition,
    note: Option<String>,
    stderr: &mut dyn Write,
) {
    match disposition {
        OutputsDisposition::Failed | OutputsDisposition::SkippedStaleWorktree => {
            outcome.exit_code = EXIT_OUTPUTS_NOT_MATERIALIZED;
            if let Some(text) = &note {
                let _ = writeln!(stderr, "cachette: {text}");
                let _ = stderr.flush();
            }
        }
        OutputsDisposition::NotApplicable | OutputsDisposition::Restored => {}
    }
    outcome.outputs = disposition;
    outcome.note = note;
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn exit_code_of(status: ExitStatus) -> i32 {
    status
        .code()
        .or_else(|| status.signal().map(|signal| -signal))
        .unwrap_or(-1)
}

/// Runs `cmd` synchronously in `cwd`, streaming stdout and stderr live while capturing the last
/// [`TAIL_BYTES`] of each stream.
fn run_command(
    cmd: &[String],
    cwd: &Path,
    env: &BTreeMap<String, String>,
    stdout_sink: &mut (dyn Write + Send),
    stderr_sink: &mut (dyn Write + Send),
) -> Result<CommandOutput, ActionError> {
    let started = Instant::now();
    let Some((program, args)) = cmd.split_first() else {
        return Err(ActionError::InvalidAction("empty command".to_owned()));
    };
    let mut child = match Command::new(program)
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .envs(env)
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            let text = format!("cachette: cannot start {program:?}: {error}\n");
            let _ = stderr_sink.write_all(text.as_bytes());
            let _ = stderr_sink.flush();
            return Ok(CommandOutput {
                exit_code: 127,
                duration: started.elapsed(),
                stdout_tail: String::new(),
                stderr_tail: text,
            });
        }
    };
    let child_stdout = child.stdout.take();
    let child_stderr = child.stderr.take();
    let (stdout_tail, stderr_tail) = std::thread::scope(|scope| {
        let out_handle = scope.spawn(|| tee_stream(child_stdout, stdout_sink));
        let err_handle = scope.spawn(|| tee_stream(child_stderr, stderr_sink));
        let out_tail = out_handle.join().unwrap_or_default();
        let err_tail = err_handle.join().unwrap_or_default();
        (out_tail, err_tail)
    });
    let status = child.wait().map_err(ActionError::io(cwd))?;
    Ok(CommandOutput {
        exit_code: exit_code_of(status),
        duration: started.elapsed(),
        stdout_tail,
        stderr_tail,
    })
}

fn tee_stream(pipe: Option<impl Read>, sink: &mut dyn Write) -> String {
    let Some(mut pipe) = pipe else {
        return String::new();
    };
    let mut tail = VecDeque::with_capacity(TAIL_BYTES);
    let mut buf = [0_u8; 16 * 1024];
    while let Ok(read) = pipe.read(&mut buf) {
        if read == 0 {
            break;
        }
        let chunk = &buf[..read];
        let _ = sink.write_all(chunk);
        let _ = sink.flush();
        if chunk.len() >= TAIL_BYTES {
            tail.clear();
            tail.extend(&chunk[chunk.len() - TAIL_BYTES..]);
        } else {
            let overflow = (tail.len() + chunk.len()).saturating_sub(TAIL_BYTES);
            tail.drain(..overflow);
            tail.extend(chunk);
        }
    }
    let bytes: Vec<u8> = tail.into_iter().collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runner(cache_dir: &Path) -> ActionRunner {
        ActionRunner::new(RunOptions {
            host_id: "test-host".to_owned(),
            cache_dir: cache_dir.to_path_buf(),
            ..RunOptions::default()
        })
    }

    fn path_env() -> BTreeMap<String, String> {
        BTreeMap::from([(
            "PATH".to_owned(),
            std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned()),
        )])
    }

    #[test]
    fn check_caches_verdict_and_replays_output() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::write(repo.join("src/a.txt"), "v1").unwrap();
        let marker = dir.path().join("runs");
        let spec = ActionSpec {
            task_name: "check".to_owned(),
            task: TaskConfig {
                mode: TaskMode::Check,
                cmd: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!("echo ok && echo x >> '{}'", marker.display()),
                ],
                inputs: vec!["src/**".to_owned()],
                passthrough_env: vec!["PATH".to_owned()],
                ..TaskConfig::default()
            },
            repo_root: repo,
            env: path_env(),
        };
        let r = runner(&dir.path().join("cache"));
        let (mut out1, mut err1) = (Vec::new(), Vec::new());
        let first = r.run(&spec, &mut out1, &mut err1).unwrap();
        assert_eq!(first.exit_code, 0);
        assert!(!first.cache_hit);
        assert_eq!(String::from_utf8(out1).unwrap(), "ok\n");

        let (mut out2, mut err2) = (Vec::new(), Vec::new());
        let second = r.run(&spec, &mut out2, &mut err2).unwrap();
        assert_eq!(second.exit_code, 0);
        assert!(second.cache_hit);
        assert_eq!(String::from_utf8(out2).unwrap(), "ok\n");
        assert_eq!(fs::read_to_string(&marker).unwrap(), "x\n");
    }

    #[test]
    fn build_restores_outputs_and_exits_76_on_stale_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::write(repo.join("src/in.txt"), "hello").unwrap();

        let spec = ActionSpec {
            task_name: "build".to_owned(),
            task: TaskConfig {
                mode: TaskMode::Build,
                cmd: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!(
                        "mkdir -p dist && cat src/in.txt > dist/out.txt && echo changed > '{}/src/in.txt'",
                        repo.display()
                    ),
                ],
                inputs: vec!["src/**".to_owned()],
                outputs: vec!["dist".to_owned()],
                passthrough_env: vec!["PATH".to_owned()],
                ..TaskConfig::default()
            },
            repo_root: repo.clone(),
            env: path_env(),
        };
        let r = runner(&dir.path().join("cache"));
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let outcome = r.run(&spec, &mut out, &mut err).unwrap();
        assert_eq!(outcome.exit_code, EXIT_OUTPUTS_NOT_MATERIALIZED);
        assert_eq!(outcome.outputs, OutputsDisposition::SkippedStaleWorktree);
        assert!(!repo.join("dist").exists());
    }

    #[test]
    fn verify_detects_flaky_action_and_disables_cached_entry() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::write(repo.join("src/a.txt"), "a").unwrap();
        let flip = dir.path().join("flip");
        let spec = ActionSpec {
            task_name: "flaky".to_owned(),
            task: TaskConfig {
                mode: TaskMode::Check,
                cmd: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!(
                        "if [ -f '{0}' ]; then exit 2; else touch '{0}'; exit 0; fi",
                        flip.display()
                    ),
                ],
                inputs: vec!["src/**".to_owned()],
                passthrough_env: vec!["PATH".to_owned()],
                ..TaskConfig::default()
            },
            repo_root: repo,
            env: path_env(),
        };
        let cache_dir = dir.path().join("cache");
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let first = runner(&cache_dir).run(&spec, &mut out, &mut err).unwrap();
        assert_eq!(first.exit_code, 0);

        let verifier = ActionRunner::new(RunOptions {
            host_id: "test-host".to_owned(),
            cache_dir: cache_dir.clone(),
            verify: true,
            ..RunOptions::default()
        });
        let second = verifier.run(&spec, &mut out, &mut err).unwrap();
        assert_eq!(second.exit_code, 2);
        assert!(second.note.as_deref().unwrap().contains("flaky"));
        let cache = LocalCache::open(&CacheLayout::new(&cache_dir), u64::MAX).unwrap();
        assert_eq!(cache.flakes().unwrap().len(), 1);
    }
}
