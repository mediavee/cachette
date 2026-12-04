//! The local daemon: queue, subscriptions and scheduling over a Unix socket.
//!
//! The daemon is disposable. It never owns a process: slots are backed by the kernel locks the
//! guardians hold, so after a crash it rebuilds the real occupancy of the host from
//! `jobs/*/lock` and admits nothing until it knows.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use cachette_core::config::{HostConfig, InterruptPolicy, TaskMode};
use cachette_core::key::ContentHash;
use cachette_core::protocol::{
    DaemonRequest, DaemonResponse, JobSpec, JobState, JobSummary, LineageSpec, PROTOCOL_VERSION,
};
use rustix::io::Errno;
use rustix::process::setsid;
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::{
    FileLock, LockAttempt, now_epoch_ms, read_json, read_json_opt, remove_any, write_bytes_atomic,
    write_json_atomic, write_json_private,
};
use crate::guardian::reap_orphaned_job;
use crate::job::{JobExit, JobKeys, JobMeta, JobRecord, summarize};
use crate::layout::StateLayout;
use crate::local_cache::LocalCache;
use crate::scheduler::{self, Candidate, Capacity, Usage, Weight};
use crate::snapshot::live_fingerprint;
use crate::subscriptions::{Generations, Order, Subscription};
use crate::{DAEMON_SUBCOMMAND, ENV_STATE_DIR, GUARDIAN_SUBCOMMAND};

const TICK: Duration = Duration::from_millis(50);
const HEAD_POLL: Duration = Duration::from_millis(250);
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// A guardian that holds no lock and wrote no `meta.json` after this long never started.
const START_GRACE: Duration = Duration::from_secs(3);
const DEFAULT_ESTIMATE_MS: u64 = 30_000;
const KEEP_FINISHED: usize = 256;
const MAX_REQUEST_BYTES: u64 = 16 * 1024 * 1024;

/// How to run the daemon.
#[derive(Debug, Clone)]
pub struct DaemonOptions {
    /// Settings of this host; `state_dir` is where everything lives.
    pub host: HostConfig,
    /// The executable that understands `__run-job <id>`, re-executed once per job.
    pub cachette_bin: PathBuf,
}

enum Phase {
    Queued,
    Active {
        since: Instant,
    },
    /// The guardian vanished; a helper thread is cleaning its process group.
    Cleaning,
    Done(JobExit),
}

struct Job {
    record: JobRecord,
    weight: Weight,
    queued_at: Instant,
    phase: Phase,
    subs: Vec<Subscription>,
}

impl Job {
    fn is_terminal(&self) -> bool {
        matches!(self.phase, Phase::Done(_))
    }
}

#[derive(Default)]
struct Inner {
    jobs: BTreeMap<Uuid, Job>,
    generations: Generations,
}

struct Wake {
    pending: Mutex<bool>,
    signal: Condvar,
}

impl Wake {
    fn new() -> Self {
        Self {
            pending: Mutex::new(false),
            signal: Condvar::new(),
        }
    }

    fn notify(&self) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *pending = true;
        self.signal.notify_all();
    }

    fn wait_timeout(&self, timeout: Duration) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*pending {
            let (guard, _) = self
                .signal
                .wait_timeout(pending, timeout)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending = guard;
        }
        *pending = false;
    }
}

struct Daemon {
    layout: StateLayout,
    opts: DaemonOptions,
    capacity: Capacity,
    cache: LocalCache,
    inner: Mutex<Inner>,
    scheduler_wake: Arc<Wake>,
    watcher_wake: Wake,
    shutdown: AtomicBool,
}

/// Starts `<this executable> __daemon` detached from the caller and returns at once.
///
/// This is the body of `cachette __spawn-daemon`: the short-lived process that exits right after
/// the spawn, so the daemon is re-parented to `init` instead of staying a child of the client
/// (no zombie when it exits, no signal meant for the client's tree). The daemon makes itself a
/// session leader with `setsid`, which only works for a process that is not a group leader: it
/// is therefore deliberately not given its own process group here.
pub fn spawn_detached_daemon() -> Result<(), ExecError> {
    let exe = std::env::current_exe().map_err(ExecError::io("current_exe"))?;
    Command::new(&exe)
        .arg(DAEMON_SUBCOMMAND)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map(drop)
        .map_err(ExecError::io(&exe))
}

/// Runs the daemon until it receives `shutdown`. Blocks.
///
/// The process becomes a session leader first, so a hangup or a Ctrl-C of whoever started it
/// never reaches it.
///
/// Fails with [`ExecError::DaemonAlreadyRunning`] when another daemon holds `daemon.lock`.
pub fn run_daemon(opts: DaemonOptions) -> Result<(), ExecError> {
    match setsid() {
        // Already a session leader (a supervisor started us that way).
        Ok(_) | Err(Errno::PERM) => {}
        Err(e) => {
            return Err(ExecError::Io {
                path: PathBuf::from("setsid"),
                source: e.into(),
            });
        }
    }
    let layout = StateLayout::new(opts.host.state_dir.clone());
    fs::create_dir_all(layout.jobs_dir()).map_err(ExecError::io(layout.jobs_dir()))?;
    let _unique = match FileLock::try_acquire(&layout.daemon_lock())? {
        LockAttempt::Acquired(lock) => lock,
        LockAttempt::Busy => {
            return Err(ExecError::DaemonAlreadyRunning(layout.root().to_path_buf()));
        }
    };
    write_bytes_atomic(
        &layout.daemon_pid(),
        std::process::id().to_string().as_bytes(),
    )?;
    let socket = layout.daemon_socket();
    // The lock proves no live daemon owns the old socket file.
    let _ = fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).map_err(ExecError::io(&socket))?;

    let cache = LocalCache::open(&layout, opts.host.local_cache_max_bytes)?;
    let daemon = Arc::new(Daemon {
        capacity: Capacity::from_host(&opts.host),
        layout,
        opts,
        cache,
        inner: Mutex::new(Inner::default()),
        scheduler_wake: Arc::new(Wake::new()),
        watcher_wake: Wake::new(),
        shutdown: AtomicBool::new(false),
    });
    daemon.recover()?;
    daemon.prune_old_jobs();

    let scheduler = Arc::clone(&daemon);
    thread::spawn(move || {
        let mut last_prune = Instant::now();
        while !scheduler.shutdown.load(Ordering::Acquire) {
            scheduler.tick();
            if last_prune.elapsed() >= PRUNE_INTERVAL {
                scheduler.prune_old_jobs();
                last_prune = Instant::now();
            }
            scheduler.scheduler_wake.wait_timeout(TICK);
        }
    });
    let watcher = Arc::clone(&daemon);
    thread::spawn(move || {
        while !watcher.shutdown.load(Ordering::Acquire) {
            watcher.watch_heads();
            watcher.watcher_wake.wait_timeout(HEAD_POLL);
        }
    });

    while !daemon.shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if daemon.shutdown.load(Ordering::Acquire) {
                    break;
                }
                let daemon = Arc::clone(&daemon);
                thread::spawn(move || daemon.serve(&stream));
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(ExecError::io(&socket)(e)),
        }
    }
    let _ = fs::remove_file(&socket);
    let _ = fs::remove_file(daemon.layout.daemon_pid());
    Ok(())
}

fn weight_of(spec: &JobSpec) -> Weight {
    Weight {
        pool: spec.task.slot.clone(),
        cores: spec.task.weight_cores,
        mem_mib: spec.task.weight_mem_mib,
    }
}

fn subscription_of(spec: &JobSpec, head: Option<String>) -> Subscription {
    Subscription {
        protected: spec.lineage.as_ref().is_some_and(|l| l.protected_ref)
            || spec.task.interruptible == InterruptPolicy::Protected,
        lineage: spec.lineage.clone(),
        repo_root: spec.repo_root.clone(),
        head,
    }
}

/// The commit a worktree is at, or `None` outside Git.
pub(crate) fn git_head(repo_root: &std::path::Path) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["rev-parse", "--verify", "-q", "HEAD"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let head = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !head.is_empty()).then_some(head)
}

impl Daemon {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn serve(&self, stream: &UnixStream) {
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(120)));
        let Ok(writer) = stream.try_clone() else {
            return;
        };
        let mut writer = writer;
        let mut reader = BufReader::new(std::io::Read::take(stream, MAX_REQUEST_BYTES));
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            let response = match serde_json::from_str::<DaemonRequest>(line.trim()) {
                Ok(request) => self.handle(request),
                Err(e) => DaemonResponse::Error {
                    message: format!("invalid request: {e}"),
                },
            };
            let stop = matches!(response, DaemonResponse::ShuttingDown);
            let Ok(mut text) = serde_json::to_string(&response) else {
                return;
            };
            text.push('\n');
            if writer.write_all(text.as_bytes()).is_err() || stop {
                return;
            }
            reader.get_mut().set_limit(MAX_REQUEST_BYTES);
        }
    }

    fn handle(&self, request: DaemonRequest) -> DaemonResponse {
        match request {
            DaemonRequest::Submit { spec } => self.submit(&spec),
            DaemonRequest::Attach { job_id } => match self.summary_of(job_id) {
                Some(summary) => DaemonResponse::Attached { summary },
                None => DaemonResponse::Error {
                    message: format!("unknown job {job_id}"),
                },
            },
            DaemonRequest::Supersede { lineage } => self.supersede(&lineage),
            DaemonRequest::Status { job_id: Some(id) } => match self.summary_of(id) {
                Some(summary) => DaemonResponse::Status {
                    jobs: vec![summary],
                },
                None => DaemonResponse::Error {
                    message: format!("unknown job {id}"),
                },
            },
            DaemonRequest::Status { job_id: None } => DaemonResponse::Status {
                jobs: self.all_summaries(),
            },
            DaemonRequest::Ping => DaemonResponse::Pong {
                version: env!("CARGO_PKG_VERSION").to_owned(),
                protocol_version: PROTOCOL_VERSION,
            },
            DaemonRequest::Shutdown => {
                self.shutdown.store(true, Ordering::Release);
                self.scheduler_wake.notify();
                self.watcher_wake.notify();
                // Unblock the listener's blocking `accept()` immediately.
                let _ = UnixStream::connect(self.layout.daemon_socket());
                DaemonResponse::ShuttingDown
            }
            // `DaemonRequest` is non-exhaustive: a newer client may know more.
            _ => DaemonResponse::Error {
                message: "unsupported request".to_owned(),
            },
        }
    }

    // ----- submission and subscriptions -------------------------------------------------

    fn submit(&self, spec: &JobSpec) -> DaemonResponse {
        let fail = |message: String| DaemonResponse::Error { message };
        if !spec.repo_root.is_absolute() {
            return fail("`repo_root` must be an absolute path".to_owned());
        }
        if let Err(e) = spec.task.validate(&spec.task_name) {
            return fail(e.to_string());
        }
        if let Err(reason) = self.capacity.admits(&weight_of(spec)) {
            return fail(reason);
        }
        let shareable = spec.task.is_cacheable() && !spec.no_cache;
        let fingerprint = if shareable {
            match live_fingerprint(&self.opts.host, spec) {
                Ok(fp) => Some(fp),
                Err(e) => return fail(format!("cannot hash the inputs: {e}")),
            }
        } else {
            None
        };
        let head = if spec.watch_head {
            git_head(&spec.repo_root)
        } else {
            None
        };
        let subscription = subscription_of(spec, head);

        let mut inner = self.lock();
        if let Some(lineage) = &spec.lineage
            && inner.generations.observe(lineage) == Order::Stale
        {
            return fail(format!(
                "stale generation {} of {}/{}/{}: a newer one was already seen",
                lineage.generation, lineage.repo, lineage.lineage, lineage.task
            ));
        }
        let joined = fingerprint.and_then(|fp| self.try_join(&mut inner, fp, &subscription));
        let job_id = joined.unwrap_or_else(|| {
            let job_id = Uuid::now_v7();
            let mut host = self.opts.host.clone();
            if let Some(url) = &spec.server_url {
                host.server_url = Some(url.clone());
            }
            if let Some(path) = &spec.token_file {
                host.token_file = Some(path.clone());
            }
            let record = JobRecord {
                job_id,
                host,
                submitted_epoch_ms: now_epoch_ms(),
                expected_fingerprint: fingerprint,
                spec: spec.clone(),
            };
            inner.jobs.insert(
                job_id,
                Job {
                    weight: weight_of(spec),
                    record,
                    queued_at: Instant::now(),
                    phase: Phase::Queued,
                    subs: vec![subscription],
                },
            );
            job_id
        });
        if let Some(lineage) = &spec.lineage {
            self.retire_matching(&mut inner, lineage);
        }
        self.admit_ready(&mut inner);
        let summary = self.summary_in(&inner, job_id);
        drop(inner);
        summary.map_or_else(
            || fail("the job vanished".to_owned()),
            |summary| DaemonResponse::Submitted { summary },
        )
    }

    /// Adds `subscription` to a live job running the same action, if one exists.
    fn try_join(
        &self,
        inner: &mut Inner,
        fingerprint: ContentHash,
        subscription: &Subscription,
    ) -> Option<Uuid> {
        let id = inner.jobs.iter().find_map(|(id, job)| {
            (!job.is_terminal()
                && job.record.expected_fingerprint == Some(fingerprint)
                && !job.record.spec.no_cache
                // Outputs are written into the worktree of the job's own guardian: a build
                // submitted from another worktree needs its own job (and the cache serves it).
                && (job.record.spec.task.mode != TaskMode::Build
                    || job.record.spec.repo_root == subscription.repo_root)
                // The guardian writes `exit.json` before the next tick marks the job done: joining
                // it then would hand back a result whose outputs nobody restores.
                && !self.layout.job(*id).exit.exists())
            .then_some(*id)
        })?;
        let job = inner.jobs.get_mut(&id)?;
        job.subs.push(subscription.clone());
        let paths = self.layout.job(id);
        if matches!(job.phase, Phase::Active { .. } | Phase::Cleaning) {
            // Publish the marker, then look at the key the guardian published: one of us sees the other.
            let _ = fs::write(&paths.shared, b"");
            let diverged = read_json_opt::<JobKeys>(&paths.key)
                .ok()
                .flatten()
                .is_some_and(|keys| keys.fingerprint != fingerprint);
            if diverged {
                job.subs.pop();
                return None;
            }
        }
        Some(id)
    }

    /// Removes the subscriptions a newer generation replaces; kills jobs left with none.
    fn retire_matching(&self, inner: &mut Inner, target: &LineageSpec) -> (Vec<Uuid>, u32) {
        let mut cancelled = Vec::new();
        let mut removed = 0_u32;
        let ids: Vec<Uuid> = inner.jobs.keys().copied().collect();
        for id in ids {
            let Some(job) = inner.jobs.get_mut(&id) else {
                continue;
            };
            if job.is_terminal() {
                continue;
            }
            let before = job.subs.len();
            job.subs.retain(|sub| !sub.superseded_by(target));
            let dropped = before - job.subs.len();
            removed += u32::try_from(dropped).unwrap_or(u32::MAX);
            if dropped > 0 && job.subs.is_empty() {
                self.cancel_job(job);
                cancelled.push(id);
            }
        }
        (cancelled, removed)
    }

    fn supersede(&self, target: &LineageSpec) -> DaemonResponse {
        let mut inner = self.lock();
        if inner.generations.observe(target) == Order::Stale {
            return DaemonResponse::Superseded {
                cancelled_jobs: Vec::new(),
                removed_subscriptions: 0,
                stale: true,
            };
        }
        let (cancelled_jobs, removed_subscriptions) = self.retire_matching(&mut inner, target);
        drop(inner);
        self.scheduler_wake.notify();
        DaemonResponse::Superseded {
            cancelled_jobs,
            removed_subscriptions,
            stale: false,
        }
    }

    /// Stops a job nobody waits for: dropped from the queue, or told to stop through its guardian.
    fn cancel_job(&self, job: &mut Job) {
        let paths = self.layout.job(job.record.job_id);
        match job.phase {
            Phase::Queued => {
                let exit = JobExit::new(JobState::Superseded);
                let _ = fs::create_dir_all(&paths.dir)
                    .and_then(|()| {
                        write_json_private(&paths.record, &job.record)
                            .map_err(std::io::Error::other)
                    })
                    .and_then(|()| {
                        write_json_atomic(&paths.exit, &exit).map_err(std::io::Error::other)
                    });
                job.phase = Phase::Done(exit);
            }
            Phase::Active { .. } | Phase::Cleaning => {
                let _ = fs::write(&paths.cancel, b"");
            }
            Phase::Done(_) => {}
        }
    }

    /// `--watch-head`: a subscriber whose worktree moved to another commit stops waiting.
    fn watch_heads(&self) {
        let watched: Vec<(PathBuf, String)> = {
            let inner = self.lock();
            inner
                .jobs
                .values()
                .filter(|job| !job.is_terminal())
                .flat_map(|job| job.subs.iter())
                .filter_map(|sub| sub.head.clone().map(|head| (sub.repo_root.clone(), head)))
                .collect()
        };
        let mut moved: Vec<(PathBuf, String)> = Vec::new();
        for (root, head) in watched {
            if git_head(&root).is_some_and(|now| now != head)
                && !moved.contains(&(root.clone(), head.clone()))
            {
                moved.push((root, head));
            }
        }
        if moved.is_empty() {
            return;
        }
        let mut inner = self.lock();
        for job in inner.jobs.values_mut().filter(|job| !job.is_terminal()) {
            let before = job.subs.len();
            job.subs.retain(|sub| {
                !moved
                    .iter()
                    .any(|(root, head)| sub.repo_root == *root && sub.head.as_ref() == Some(head))
            });
            if job.subs.len() < before && job.subs.is_empty() {
                self.cancel_job(job);
            }
        }
    }

    // ----- recovery, reaping and admission ------------------------------------------------

    /// Rebuilds the daemon's view from the job directories left by a previous daemon.
    fn recover(&self) -> Result<(), ExecError> {
        let jobs_dir = self.layout.jobs_dir();
        let mut inner = self.lock();
        for entry in fs::read_dir(&jobs_dir)
            .map_err(ExecError::io(&jobs_dir))?
            .flatten()
        {
            let Some(job_id) = entry
                .file_name()
                .to_str()
                .and_then(|n| Uuid::parse_str(n).ok())
            else {
                continue;
            };
            let paths = self.layout.job(job_id);
            if paths.exit.exists() {
                continue;
            }
            let Ok(Some(record)) = read_json_opt::<JobRecord>(&paths.record) else {
                continue;
            };
            if let Some(lineage) = &record.spec.lineage {
                inner.generations.observe(lineage);
            }
            let head = if record.spec.watch_head {
                git_head(&record.spec.repo_root)
            } else {
                None
            };
            inner.jobs.insert(
                job_id,
                Job {
                    weight: weight_of(&record.spec),
                    subs: vec![subscription_of(&record.spec, head)],
                    queued_at: Instant::now(),
                    phase: Phase::Active {
                        since: Instant::now(),
                    },
                    record,
                },
            );
        }
        Ok(())
    }

    fn tick(&self) {
        let mut inner = self.lock();
        self.reap(&mut inner);
        self.admit_ready(&mut inner);
        trim_finished(&mut inner);
    }

    /// Removes old finished `jobs/<id>/` directories beyond the configured TTL or count cap.
    ///
    /// Never removes a directory without `exit.json` or whose kernel lock is still held.
    fn prune_old_jobs(&self) {
        let jobs_dir = self.layout.jobs_dir();
        let Ok(entries) = fs::read_dir(&jobs_dir) else {
            return;
        };
        let now_ms = now_epoch_ms();
        let retention_ms = self.opts.host.job_retention_secs.saturating_mul(1_000);
        let mut finished: Vec<(u64, Uuid, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let Some(job_id) = entry
                .file_name()
                .to_str()
                .and_then(|name| Uuid::parse_str(name).ok())
            else {
                continue;
            };
            let paths = self.layout.job(job_id);
            let Ok(Some(exit)) = read_json_opt::<JobExit>(&paths.exit) else {
                continue;
            };
            if FileLock::is_held(&paths.lock).unwrap_or(true) {
                continue;
            }
            finished.push((exit.finished_epoch_ms, job_id, paths.dir));
        }
        if finished.is_empty() {
            return;
        }
        // Oldest first so excess entries beyond `max_retained_jobs` are dropped in FIFO order.
        finished.sort_by_key(|(finished_ms, job_id, _)| (*finished_ms, *job_id));
        let keep_after = finished
            .len()
            .saturating_sub(self.opts.host.max_retained_jobs);
        for (index, (finished_ms, job_id, dir)) in finished.into_iter().enumerate() {
            let expired = retention_ms > 0 && now_ms.saturating_sub(finished_ms) >= retention_ms;
            if index < keep_after || expired {
                let _ = remove_any(&dir);
                self.lock().jobs.remove(&job_id);
            }
        }
    }

    /// Moves jobs to `Done` when their guardian reports, and deals with guardians that died.
    fn reap(&self, inner: &mut Inner) {
        let grace = Duration::from_secs(self.opts.host.grace_period_secs);
        for (id, job) in &mut inner.jobs {
            let paths = self.layout.job(*id);
            let since = match job.phase {
                Phase::Active { since } => since,
                Phase::Cleaning => Instant::now(),
                Phase::Queued | Phase::Done(_) => continue,
            };
            if paths.exit.exists() {
                job.phase = Phase::Done(
                    read_json(&paths.exit)
                        .unwrap_or_else(|e| JobExit::failed(format!("unreadable exit.json: {e}"))),
                );
                continue;
            }
            if matches!(job.phase, Phase::Cleaning) {
                continue;
            }
            // Probe the lock first, look for `exit.json` second: a guardian writes them in the
            // opposite order, so "free and no exit.json" cannot be a guardian mid-finish.
            let held = FileLock::is_held(&paths.lock).unwrap_or(true);
            if held || paths.exit.exists() {
                continue;
            }
            if paths.meta.exists() {
                job.phase = Phase::Cleaning;
                thread::spawn(move || {
                    let _ = reap_orphaned_job(&paths, grace);
                });
            } else if since.elapsed() >= START_GRACE {
                let exit = JobExit::failed("the guardian never started");
                let _ = write_json_atomic(&paths.exit, &exit);
                job.phase = Phase::Done(exit);
            }
        }
    }

    fn usage(inner: &Inner) -> Usage {
        let mut usage = Usage::default();
        for job in inner.jobs.values() {
            if matches!(job.phase, Phase::Active { .. } | Phase::Cleaning) {
                usage.add(&job.weight);
            }
        }
        usage
    }

    fn candidates(&self, inner: &Inner) -> Vec<Candidate> {
        let medians = self.cache.median_durations();
        inner
            .jobs
            .iter()
            .filter(|(_, job)| matches!(job.phase, Phase::Queued))
            .map(|(id, job)| Candidate {
                id: *id,
                weight: job.weight.clone(),
                estimate_ms: medians
                    .get(&job.record.spec.task_name)
                    .copied()
                    .unwrap_or(DEFAULT_ESTIMATE_MS),
                waited_ms: u64::try_from(job.queued_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            })
            .collect()
    }

    fn admit_ready(&self, inner: &mut Inner) {
        let mut usage = Self::usage(inner);
        loop {
            let queue = self.candidates(inner);
            if queue.is_empty() {
                return;
            }
            let Some(id) = scheduler::next(&self.capacity, &usage, &queue) else {
                return;
            };
            let Some(job) = inner.jobs.get_mut(&id) else {
                return;
            };
            usage.add(&job.weight);
            if let Err(e) = self.spawn_guardian(job) {
                let exit = JobExit::failed(format!("cannot start the guardian: {e}"));
                let _ = write_json_atomic(&self.layout.job(id).exit, &exit);
                job.phase = Phase::Done(exit);
            }
        }
    }

    fn spawn_guardian(&self, job: &mut Job) -> Result<(), ExecError> {
        let id = job.record.job_id;
        let paths = self.layout.job(id);
        fs::create_dir_all(&paths.dir).map_err(ExecError::io(&paths.dir))?;
        if job.subs.len() > 1 {
            fs::write(&paths.shared, b"").map_err(ExecError::io(&paths.shared))?;
        }
        // `job.json` carries the caller's environment, secrets included.
        write_json_private(&paths.record, &job.record)?;
        let mut child = Command::new(&self.opts.cachette_bin)
            .arg(GUARDIAN_SUBCOMMAND)
            .arg(id.to_string())
            .env(ENV_STATE_DIR, self.layout.root())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(ExecError::io(&self.opts.cachette_bin))?;
        // The guardian detaches itself with `setsid`; this thread avoids a zombie while we live
        // and wakes the scheduler as soon as the guardian exits so the slot is reclaimed at once.
        let wake = Arc::clone(&self.scheduler_wake);
        thread::spawn(move || {
            let _ = child.wait();
            wake.notify();
        });
        job.phase = Phase::Active {
            since: Instant::now(),
        };
        Ok(())
    }

    // ----- summaries ------------------------------------------------------------------------

    fn summary_of(&self, job_id: Uuid) -> Option<JobSummary> {
        let inner = self.lock();
        self.summary_in(&inner, job_id).or_else(|| {
            crate::job::disk_summary(&self.layout, job_id)
                .ok()
                .flatten()
        })
    }

    fn all_summaries(&self) -> Vec<JobSummary> {
        let inner = self.lock();
        let ids: Vec<Uuid> = inner.jobs.keys().copied().collect();
        ids.into_iter()
            .filter_map(|id| self.summary_in(&inner, id))
            .collect()
    }

    fn summary_in(&self, inner: &Inner, job_id: Uuid) -> Option<JobSummary> {
        let job = inner.jobs.get(&job_id)?;
        let paths = self.layout.job(job_id);
        let estimate = self
            .cache
            .median_durations()
            .get(&job.record.spec.task_name)
            .copied();
        let summary = match &job.phase {
            Phase::Queued => {
                let queue = self.candidates(inner);
                let position = scheduler::ranked(&queue)
                    .iter()
                    .position(|c| c.id == job_id)
                    .and_then(|p| u32::try_from(p).ok());
                JobSummary {
                    job_id,
                    state: JobState::Queued,
                    queue_pos: position,
                    elapsed_ms: now_epoch_ms().saturating_sub(job.record.submitted_epoch_ms),
                    eta_ms: estimate,
                    exit_code: None,
                    cache_hit: false,
                    action_key: None,
                    stdout_path: Some(paths.stdout),
                    stderr_path: Some(paths.stderr),
                    tail: String::new(),
                }
            }
            Phase::Active { .. } | Phase::Cleaning => {
                let mut summary = summarize(&paths, &job.record, None);
                let started = read_json_opt::<JobMeta>(&paths.meta)
                    .ok()
                    .flatten()
                    .map(|m| m.started_epoch_ms);
                let running_ms =
                    now_epoch_ms().saturating_sub(started.unwrap_or(job.record.submitted_epoch_ms));
                summary.eta_ms = estimate.map(|e| e.saturating_sub(running_ms));
                summary
            }
            Phase::Done(exit) => summarize(&paths, &job.record, Some(exit)),
        };
        Some(summary)
    }
}

/// Forgets the oldest finished jobs; their files stay on disk and still answer `attach`.
fn trim_finished(inner: &mut Inner) {
    let finished: Vec<Uuid> = inner
        .jobs
        .iter()
        .filter(|(_, job)| job.is_terminal())
        .map(|(id, _)| *id)
        .collect();
    let excess = finished.len().saturating_sub(KEEP_FINISHED);
    for id in finished.into_iter().take(excess) {
        inner.jobs.remove(&id);
    }
}
