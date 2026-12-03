//! The synchronous client of the local daemon.
//!
//! Nothing here is async and nothing keeps a pipe to a job: logs and the final state are read
//! from the job directory, so a client can come and go (or be killed) while the job runs on.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use cachette_core::protocol::{DaemonRequest, DaemonResponse, JobSpec, JobSummary, LineageSpec};
use uuid::Uuid;

use crate::error::ExecError;
use crate::job::disk_summary;
use crate::layout::StateLayout;
use crate::{DAEMON_SUBCOMMAND, ENV_STATE_DIR};

const POLL: Duration = Duration::from_millis(25);
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(10);

/// How to start a daemon when none answers.
#[derive(Debug, Clone)]
pub struct DaemonLaunch {
    /// The executable that understands `__daemon`.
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
}

impl Client {
    /// A client that never starts a daemon by itself.
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            layout: StateLayout::new(state_dir),
            launch: None,
        }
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
        let mut child = Command::new(&launch.cachette_bin)
            .arg(DAEMON_SUBCOMMAND)
            .env(ENV_STATE_DIR, self.layout.root())
            .envs(launch.envs.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            // Its own process group: a Ctrl-C aimed at this client must not reach the daemon.
            .process_group(0)
            .spawn()
            .map_err(ExecError::io(&launch.cachette_bin))?;
        let deadline = Instant::now() + DAEMON_START_TIMEOUT;
        loop {
            if let Ok(stream) = self.try_connect() {
                return Ok(stream);
            }
            // Another client may have won the race to start it; ours then exits on `daemon.lock`.
            if let Ok(Some(status)) = child.try_wait()
                && !status.success()
                && let Ok(stream) = self.try_connect()
            {
                return Ok(stream);
            }
            if Instant::now() >= deadline {
                return Err(ExecError::DaemonUnavailable(format!(
                    "no daemon answered on {} after {DAEMON_START_TIMEOUT:?}",
                    self.layout.daemon_socket().display()
                )));
            }
            sleep(POLL);
        }
    }

    /// Sends one request and reads its answer.
    pub fn request(&self, request: &DaemonRequest) -> Result<DaemonResponse, ExecError> {
        let stream = self.connect()?;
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
        BufReader::new(stream)
            .read_line(&mut line)
            .map_err(ExecError::io(self.layout.daemon_socket()))?;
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
        loop {
            let summary = self.job_summary(job_id)?;
            if summary.state.is_terminal() {
                return Ok(WaitOutcome::Finished(summary));
            }
            if Instant::now() >= deadline {
                return Ok(WaitOutcome::StillRunning(summary));
            }
            sleep(POLL);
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
        let paths = self.layout.job(job_id);
        let (mut out_offset, mut err_offset) = (0_u64, 0_u64);
        let mut last_probe: Option<Instant> = None;
        loop {
            // `exit.json` is written after the last byte of both logs: look first, then read.
            let finished = paths.exit.exists();
            copy_from(&paths.stdout, &mut out_offset, stdout)?;
            copy_from(&paths.stderr, &mut err_offset, stderr)?;
            if finished {
                return disk_summary(&self.layout, job_id)?.ok_or(ExecError::UnknownJob(job_id));
            }
            if !paths.record.exists()
                && last_probe.is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
            {
                // Still queued in the daemon, or lost with it.
                last_probe = Some(Instant::now());
                let summary = self.job_summary(job_id)?;
                if summary.state.is_terminal() {
                    return Ok(summary);
                }
            }
            sleep(POLL);
        }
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

/// Copies what `path` gained since `offset` to `sink`. A file that does not exist yet is empty.
fn copy_from(path: &Path, offset: &mut u64, sink: &mut dyn Write) -> Result<(), ExecError> {
    let Ok(mut file) = File::open(path) else {
        return Ok(());
    };
    file.seek(SeekFrom::Start(*offset))
        .map_err(ExecError::io(path))?;
    let mut buffer = [0_u8; 16 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(ExecError::io(path))?;
        if read == 0 {
            sink.flush().map_err(ExecError::io(path))?;
            return Ok(());
        }
        sink.write_all(&buffer[..read])
            .map_err(ExecError::io(path))?;
        *offset += u64::try_from(read).unwrap_or(0);
    }
}
