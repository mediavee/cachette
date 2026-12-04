//! The synchronous client of the local daemon.
//!
//! Nothing here is async and nothing keeps a pipe to a job: logs and the final state are read
//! from the job directory, so a client can come and go (or be killed) while the job runs on.

use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use cachette_core::protocol::{DaemonRequest, DaemonResponse, JobSpec, JobSummary, LineageSpec};
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::FileLock;
use crate::job::disk_summary;
use crate::layout::{JobPaths, StateLayout};
use crate::{ENV_STATE_DIR, SPAWN_DAEMON_SUBCOMMAND};

const POLL_STEPS: [Duration; 6] = [
    Duration::from_micros(500),
    Duration::from_millis(1),
    Duration::from_millis(2),
    Duration::from_millis(5),
    Duration::from_millis(10),
    Duration::from_millis(25),
];
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(10);

struct Backoff {
    step: usize,
}

impl Backoff {
    const fn new() -> Self {
        Self { step: 0 }
    }

    const fn reset(&mut self) {
        self.step = 0;
    }

    fn pause(&mut self, deadline: Option<Instant>) {
        let mut delay = POLL_STEPS[self.step];
        if self.step + 1 < POLL_STEPS.len() {
            self.step += 1;
        }
        if let Some(limit) = deadline {
            delay = delay.min(limit.saturating_duration_since(Instant::now()));
        }
        if !delay.is_zero() {
            sleep(delay);
        }
    }
}
/// How long a daemon may stay silent on one request before the client gives up on it.
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How often `attach_job` looks for a job nobody supervises any more.
const ORPHAN_PROBE: Duration = Duration::from_secs(1);
/// How long a job must look abandoned before `attach_job` believes it: a guardian that was just
/// spawned has not taken its lock yet.
const ORPHAN_GRACE: Duration = Duration::from_secs(2);

/// How to start a daemon when none answers.
#[derive(Debug, Clone)]
pub struct DaemonLaunch {
    /// The executable that understands `__spawn-daemon`.
    pub cachette_bin: PathBuf,
    /// Extra environment for the daemon, for example the path of its `host.toml`.
    pub envs: Vec<(String, String)>,
}

/// What [`Client::wait_job`] observed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WaitOutcome {
    /// The job reached a terminal state.
    Finished(JobSummary),
    /// `wait_max` elapsed first: the job goes on, and `attach` picks it up again.
    StillRunning(JobSummary),
}

/// The effect of a supersede.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersedeOutcome {
    /// Jobs killed because their last subscriber left.
    pub cancelled_jobs: Vec<Uuid>,
    /// Subscriptions removed, including those of jobs kept alive by other subscribers.
    pub removed_subscriptions: u32,
    /// The generation was older than one already seen; nothing changed.
    pub stale: bool,
}

/// The daemon's view of the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonStatus {
    /// Daemon crate version.
    pub version: String,
    /// Protocol version the daemon speaks.
    pub protocol_version: u32,
    /// Every job the daemon knows, oldest first.
    pub jobs: Vec<JobSummary>,
}

/// A handle on the daemon of one state directory.
#[derive(Debug, Clone)]
pub struct Client {
    layout: StateLayout,
    launch: Option<DaemonLaunch>,
    request_timeout: Duration,
}

impl Client {
    /// A client that never starts a daemon by itself.
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            layout: StateLayout::new(state_dir),
            launch: None,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// Bounds how long one request waits for the daemon's answer (30 s by default): a daemon
    /// that accepts connections and never answers must not hang the client for ever.
    #[must_use]
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Starts a detached daemon on demand, when connecting fails.
    #[must_use]
    pub fn with_daemon_launch(mut self, launch: DaemonLaunch) -> Self {
        self.launch = Some(launch);
        self
    }

    /// The state directory layout.
    pub fn layout(&self) -> &StateLayout {
        &self.layout
    }

    fn try_connect(&self) -> std::io::Result<UnixStream> {
        UnixStream::connect(self.layout.daemon_socket())
    }

    fn connect(&self) -> Result<UnixStream, ExecError> {
        let first = match self.try_connect() {
            Ok(stream) => return Ok(stream),
            Err(e) => e,
        };
        let Some(launch) = &self.launch else {
            return Err(ExecError::DaemonUnavailable(first.to_string()));
        };
        std::fs::create_dir_all(self.layout.root()).map_err(ExecError::io(self.layout.root()))?;
        // The helper starts the daemon and exits at once, which re-parents the daemon to `init`.
        // Its own process group keeps a Ctrl-C aimed at this client away from the daemon while
        // the daemon is still being detached. A client that loses the race to start the daemon
        // is not an error: the loser exits on `daemon.lock` and the winner answers.
        let status = Command::new(&launch.cachette_bin)
            .arg(SPAWN_DAEMON_SUBCOMMAND)
            .env(ENV_STATE_DIR, self.layout.root())
            .envs(launch.envs.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .status()
            .map_err(ExecError::io(&launch.cachette_bin))?;
        if !status.success() {
            return Err(ExecError::DaemonUnavailable(format!(
                "{SPAWN_DAEMON_SUBCOMMAND} of {} failed: {status}",
                launch.cachette_bin.display()
            )));
        }
        let deadline = Instant::now() + DAEMON_START_TIMEOUT;
        let mut backoff = Backoff::new();
        loop {
            if let Ok(stream) = self.try_connect() {
                return Ok(stream);
            }
            if Instant::now() >= deadline {
                return Err(ExecError::DaemonUnavailable(format!(
                    "no daemon answered on {} after {DAEMON_START_TIMEOUT:?}",
                    self.layout.daemon_socket().display()
                )));
            }
            backoff.pause(Some(deadline));
        }
    }

    /// Sends one request and reads its answer.
    pub fn request(&self, request: &DaemonRequest) -> Result<DaemonResponse, ExecError> {
        let stream = self.connect()?;
        let socket_error = ExecError::io(self.layout.daemon_socket());
        for result in [
            stream.set_read_timeout(Some(self.request_timeout)),
            stream.set_write_timeout(Some(self.request_timeout)),
        ] {
            result.map_err(ExecError::io(self.layout.daemon_socket()))?;
        }
        let mut writer = stream
            .try_clone()
            .map_err(ExecError::io(self.layout.daemon_socket()))?;
        let mut text =
            serde_json::to_string(request).map_err(|e| ExecError::Protocol(e.to_string()))?;
        text.push('\n');
        writer
            .write_all(text.as_bytes())
            .map_err(ExecError::io(self.layout.daemon_socket()))?;
        let mut line = String::new();
        if let Err(e) = BufReader::new(stream).read_line(&mut line) {
            return Err(
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    ExecError::DaemonUnavailable(format!(
                        "the daemon did not answer within {:?}",
                        self.request_timeout
                    ))
                } else {
                    socket_error(e)
                },
            );
        }
        match serde_json::from_str(line.trim())
            .map_err(|e| ExecError::Protocol(format!("bad response {line:?}: {e}")))?
        {
            DaemonResponse::Error { message } => Err(ExecError::Daemon(message)),
            response => Ok(response),
        }
    }

    /// Enqueues a job, or joins an identical one that is already running.
    pub fn submit_job(&self, spec: JobSpec) -> Result<JobSummary, ExecError> {
        match self.request(&DaemonRequest::Submit {
            spec: Box::new(spec),
        })? {
            DaemonResponse::Submitted { summary } => Ok(summary),
            other => Err(ExecError::Protocol(format!(
                "unexpected answer to submit: {other:?}"
            ))),
        }
    }

    /// The state of one job. Without a daemon, the job directory answers for finished jobs.
    pub fn job_summary(&self, job_id: Uuid) -> Result<JobSummary, ExecError> {
        match self.request(&DaemonRequest::Status {
            job_id: Some(job_id),
        }) {
            Ok(DaemonResponse::Status { mut jobs }) => {
                jobs.pop().ok_or(ExecError::UnknownJob(job_id))
            }
            Ok(other) => Err(ExecError::Protocol(format!(
                "unexpected answer to status: {other:?}"
            ))),
            Err(ExecError::DaemonUnavailable(reason)) => {
                disk_summary(&self.layout, job_id)?.ok_or(ExecError::DaemonUnavailable(reason))
            }
            Err(ExecError::Daemon(message)) if message.starts_with("unknown job") => {
                Err(ExecError::UnknownJob(job_id))
            }
            Err(e) => Err(e),
        }
    }

    /// Waits for a job for at most `wait_max`.
    ///
    /// Past that, the job is left running and [`WaitOutcome::StillRunning`] carries its summary.
    pub fn wait_job(&self, job_id: Uuid, wait_max: Duration) -> Result<WaitOutcome, ExecError> {
        let deadline = Instant::now() + wait_max;
        let mut backoff = Backoff::new();
        loop {
            let summary = self.job_summary(job_id)?;
            if summary.state.is_terminal() {
                return Ok(WaitOutcome::Finished(summary));
            }
            if Instant::now() >= deadline {
                return Ok(WaitOutcome::StillRunning(summary));
            }
            backoff.pause(Some(deadline));
        }
    }

    /// Replays both logs from the start, follows them, and returns when the job has finished.
    ///
    /// Reads `stdout.log` and `stderr.log` by offset until `exit.json` appears: no pipe, no
    /// daemon needed once the job has been admitted.
    pub fn attach_job(
        &self,
        job_id: Uuid,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> Result<JobSummary, ExecError> {
        match self.attach_job_until(job_id, None, stdout, stderr)? {
            WaitOutcome::Finished(summary) | WaitOutcome::StillRunning(summary) => Ok(summary),
        }
    }

    /// Streams both logs live until the job finishes or `wait_max` elapses.
    ///
    /// When `wait_max` expires first, the job keeps running and [`WaitOutcome::StillRunning`]
    /// carries its current summary so the caller can exit `75` and re-attach later.
    pub fn attach_job_until(
        &self,
        job_id: Uuid,
        wait_max: Option<Duration>,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> Result<WaitOutcome, ExecError> {
        let paths = self.layout.job(job_id);
        let deadline = wait_max.map(|limit| Instant::now() + limit);
        let (mut out_offset, mut err_offset) = (0_u64, 0_u64);
        let mut last_probe: Option<Instant> = None;
        let mut abandoned_since: Option<Instant> = None;
        let mut backoff = Backoff::new();
        loop {
            // `exit.json` is written after the last byte of both logs: look first, then read.
            let finished = paths.exit.exists();
            let copied_out = copy_from(&paths.stdout, &mut out_offset, stdout)?;
            let copied_err = copy_from(&paths.stderr, &mut err_offset, stderr)?;
            if finished {
                let summary =
                    disk_summary(&self.layout, job_id)?.ok_or(ExecError::UnknownJob(job_id))?;
                return Ok(WaitOutcome::Finished(summary));
            }
            if copied_out > 0 || copied_err > 0 {
                backoff.reset();
            }
            if deadline.is_some_and(|limit| Instant::now() >= limit) {
                let summary = self.job_summary(job_id)?;
                if summary.state.is_terminal() {
                    let _ = copy_from(&paths.stdout, &mut out_offset, stdout)?;
                    let _ = copy_from(&paths.stderr, &mut err_offset, stderr)?;
                    return Ok(WaitOutcome::Finished(summary));
                }
                return Ok(WaitOutcome::StillRunning(summary));
            }
            if last_probe.is_none_or(|at| at.elapsed() >= ORPHAN_PROBE) {
                last_probe = Some(Instant::now());
                if paths.record.exists() {
                    if self.is_abandoned(&paths)? {
                        let since = *abandoned_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= ORPHAN_GRACE {
                            return Err(ExecError::JobOrphaned(job_id));
                        }
                    } else {
                        abandoned_since = None;
                    }
                } else {
                    // Still queued in the daemon, or lost with it.
                    let summary = self.job_summary(job_id)?;
                    if summary.state.is_terminal() {
                        return Ok(WaitOutcome::Finished(summary));
                    }
                }
            }
            backoff.pause(deadline);
        }
    }

    /// Whether nothing can ever write the `exit.json` of an admitted job: no daemon to reap it,
    /// no guardian holding its lock.
    fn is_abandoned(&self, paths: &JobPaths) -> Result<bool, ExecError> {
        if self.try_connect().is_ok() {
            return Ok(false);
        }
        // Lock first, `exit.json` second: a guardian writes them in the opposite order.
        let held = FileLock::is_held(&paths.lock)?;
        Ok(!held && !paths.exit.exists())
    }

    /// Retires the subscriptions of older generations of a lineage. An empty `task` covers
    /// every task of the lineage.
    pub fn supersede(&self, lineage: LineageSpec) -> Result<SupersedeOutcome, ExecError> {
        match self.request(&DaemonRequest::Supersede { lineage })? {
            DaemonResponse::Superseded {
                cancelled_jobs,
                removed_subscriptions,
                stale,
            } => Ok(SupersedeOutcome {
                cancelled_jobs,
                removed_subscriptions,
                stale,
            }),
            other => Err(ExecError::Protocol(format!(
                "unexpected answer to supersede: {other:?}"
            ))),
        }
    }

    /// Version, protocol and every known job.
    pub fn daemon_status(&self) -> Result<DaemonStatus, ExecError> {
        let DaemonResponse::Pong {
            version,
            protocol_version,
        } = self.request(&DaemonRequest::Ping)?
        else {
            return Err(ExecError::Protocol("unexpected answer to ping".to_owned()));
        };
        let jobs = match self.request(&DaemonRequest::Status { job_id: None })? {
            DaemonResponse::Status { jobs } => jobs,
            other => {
                return Err(ExecError::Protocol(format!(
                    "unexpected answer to status: {other:?}"
                )));
            }
        };
        Ok(DaemonStatus {
            version,
            protocol_version,
            jobs,
        })
    }

    /// Asks the daemon to exit. Running jobs are not touched.
    pub fn shutdown_daemon(&self) -> Result<(), ExecError> {
        match self.request(&DaemonRequest::Shutdown)? {
            DaemonResponse::ShuttingDown => Ok(()),
            other => Err(ExecError::Protocol(format!(
                "unexpected answer to shutdown: {other:?}"
            ))),
        }
    }
}

/// Copies what `path` gained since `offset` to `sink`, returning how many bytes were copied.
/// A file that does not exist yet is empty.
fn copy_from(path: &Path, offset: &mut u64, sink: &mut dyn Write) -> Result<u64, ExecError> {
    let Ok(mut file) = File::open(path) else {
        return Ok(0);
    };
    file.seek(SeekFrom::Start(*offset))
        .map_err(ExecError::io(path))?;
    let mut buffer = [0_u8; 16 * 1024];
    let mut total = 0_u64;
    loop {
        let read = file.read(&mut buffer).map_err(ExecError::io(path))?;
        if read == 0 {
            if total > 0 {
                sink.flush().map_err(ExecError::io(path))?;
            }
            return Ok(total);
        }
        sink.write_all(&buffer[..read])
            .map_err(ExecError::io(path))?;
        let chunk = u64::try_from(read).unwrap_or(0);
        *offset += chunk;
        total += chunk;
    }
}
