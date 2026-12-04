//! Shared fixtures: a temporary host, a real daemon process and job builders.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use cachette_core::config::{HostConfig, TaskConfig, TaskMode};
use cachette_core::protocol::{JobSpec, JobSummary, LineageSpec};
use cachette_exec::job::{JobExit, JobMeta};
use cachette_exec::{Client, ENV_HOST_CONFIG, ENV_STATE_DIR, StateLayout};
use rustix::process::{Pid, Signal, kill_process_group, test_kill_process_group};
use tempfile::TempDir;
use uuid::Uuid;

pub(crate) const TESTBIN: &str = env!("CARGO_BIN_EXE_cachette-exec-testbin");
const PATIENCE: Duration = Duration::from_secs(30);

/// A temporary host: state directory, worktrees and scratch files.
pub(crate) struct Env {
    pub(crate) dir: TempDir,
    pub(crate) state: PathBuf,
    pub(crate) host: HostConfig,
    pub(crate) host_toml: PathBuf,
}

impl Env {
    /// A host with one `default` slot pool of `slots` cores.
    pub(crate) fn new(slots: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let host = HostConfig {
            host_id: "test-host".to_owned(),
            max_cores: slots,
            max_mem_mib: 4096,
            slots: BTreeMap::from([("default".to_owned(), slots)]),
            state_dir: state.clone(),
            local_cache_max_bytes: 1 << 30,
            grace_period_secs: 1,
            server_url: None,
            token_file: None,
            ..HostConfig::default_detected()
        };
        let host_toml = dir.path().join("host.toml");
        fs::write(&host_toml, toml::to_string(&host).unwrap()).unwrap();
        Self {
            dir,
            state,
            host,
            host_toml,
        }
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    pub(crate) fn layout(&self) -> StateLayout {
        StateLayout::new(&self.state)
    }

    pub(crate) fn client(&self) -> Client {
        Client::new(&self.state)
    }

    /// Makes the host talk to the cache server at `url`; call before starting a daemon.
    pub(crate) fn use_server(&mut self, url: &str) {
        self.host.server_url = Some(url.to_owned());
        fs::write(&self.host_toml, toml::to_string(&self.host).unwrap()).unwrap();
    }

    /// Starts a daemon process and waits until it answers.
    pub(crate) fn start_daemon(&self) -> DaemonProcess {
        self.start_daemon_with(&[])
    }

    /// Like [`Env::start_daemon`], with extra variables in the daemon's own environment.
    pub(crate) fn start_daemon_with(&self, envs: &[(&str, &str)]) -> DaemonProcess {
        let child = Command::new(TESTBIN)
            .arg("__daemon")
            .envs(envs.iter().copied())
            .env(ENV_STATE_DIR, &self.state)
            .env(ENV_HOST_CONFIG, &self.host_toml)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let daemon = DaemonProcess { child: Some(child) };
        let client = self.client();
        wait_until("the daemon to answer", || client.daemon_status().is_ok());
        daemon
    }

    /// A worktree with the given files.
    pub(crate) fn worktree(&self, name: &str, files: &[(&str, &str)]) -> PathBuf {
        let root = self.path(name);
        fs::create_dir_all(&root).unwrap();
        for (rel, content) in files {
            write(&root, rel, content);
        }
        root
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        // Whatever a failed test left behind must not outlive its temporary directory.
        let Ok(entries) = fs::read_dir(self.layout().jobs_dir()) else {
            return;
        };
        for entry in entries.flatten() {
            if let Ok(meta) = serde_json::from_slice::<JobMeta>(
                &fs::read(entry.path().join("meta.json")).unwrap_or_default(),
            ) && let Some(pgid) = i32::try_from(meta.pgid).ok().and_then(Pid::from_raw)
            {
                let _ = kill_process_group(pgid, Signal::KILL);
            }
        }
    }
}

/// A daemon child process, killed on drop.
pub(crate) struct DaemonProcess {
    child: Option<Child>,
}

impl DaemonProcess {
    /// `SIGKILL`: no cleanup of any kind, like a crash.
    pub(crate) fn crash(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        self.crash();
    }
}

pub(crate) fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

pub(crate) fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

pub(crate) fn touch(path: &Path) {
    fs::write(path, b"").unwrap();
}

pub(crate) fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(10));
    }
}

pub(crate) fn wait_for_file(path: &Path) {
    wait_until(&format!("{} to exist", path.display()), || path.exists());
}

/// The `PATH` of the test process, passed to tasks that declare it.
pub(crate) fn host_path() -> String {
    std::env::var("PATH").unwrap()
}

pub(crate) fn shell_task(script: &str, mode: TaskMode) -> TaskConfig {
    TaskConfig {
        mode,
        cmd: vec!["sh".to_owned(), "-c".to_owned(), script.to_owned()],
        env: vec!["PATH".to_owned()],
        ..TaskConfig::default()
    }
}

/// A cacheable task over `src`.
pub(crate) fn pure_task(script: &str, mode: TaskMode) -> TaskConfig {
    TaskConfig {
        inputs: vec!["src".to_owned()],
        ..shell_task(script, mode)
    }
}

pub(crate) fn job(repo_root: &Path, name: &str, task: TaskConfig) -> JobSpec {
    JobSpec {
        task_name: name.to_owned(),
        task,
        repo_root: repo_root.to_path_buf(),
        env: BTreeMap::from([("PATH".to_owned(), host_path())]),
        lineage: None,
        no_cache: false,
        watch_head: false,
        server_url: None,
        token_file: None,
    }
}

pub(crate) fn lineage(repo: &str, lineage: &str, task: &str, generation: u64) -> LineageSpec {
    LineageSpec {
        repo: repo.to_owned(),
        lineage: lineage.to_owned(),
        task: task.to_owned(),
        generation,
        protected_ref: false,
    }
}

/// A script that announces itself, waits for a release file, then announces its end.
pub(crate) fn gated(started: &Path, release: &Path, finished: &Path) -> String {
    format!(
        "touch '{}'; while [ ! -f '{}' ]; do sleep 0.02; done; touch '{}'",
        started.display(),
        release.display(),
        finished.display()
    )
}

pub(crate) fn wait_finished(client: &Client, job_id: Uuid) -> JobSummary {
    let outcome = client.wait_job(job_id, PATIENCE).unwrap();
    let cachette_exec::WaitOutcome::Finished(summary) = outcome else {
        unreachable!("job {job_id} did not finish within {PATIENCE:?}: {outcome:?}");
    };
    summary
}

pub(crate) fn wait_state(client: &Client, job_id: Uuid, state: cachette_core::protocol::JobState) {
    wait_until(&format!("job {job_id} to be {state:?}"), || {
        client.job_summary(job_id).is_ok_and(|s| s.state == state)
    });
}

pub(crate) fn exit_of(env: &Env, job_id: Uuid) -> JobExit {
    serde_json::from_slice(&fs::read(env.layout().job(job_id).exit).unwrap()).unwrap()
}

/// Whether nothing of the job's process group is left.
pub(crate) fn group_gone(env: &Env, job_id: Uuid) -> bool {
    let meta: JobMeta =
        serde_json::from_slice(&fs::read(env.layout().job(job_id).meta).unwrap()).unwrap();
    let pgid = Pid::from_raw(i32::try_from(meta.pgid).unwrap()).unwrap();
    test_kill_process_group(pgid).is_err()
}

/// Writes a tar.zst whose entries are given verbatim, bypassing any path check of the builder.
pub(crate) fn raw_archive(dest: &Path, entries: &[(&str, tar::EntryType, &str, &str)]) {
    let encoder = zstd::Encoder::new(fs::File::create(dest).unwrap(), 1).unwrap();
    let mut builder = tar::Builder::new(encoder);
    for (path, kind, link, data) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(*kind);
        header.set_mode(0o644);
        header.set_size(u64::try_from(data.len()).unwrap());
        {
            let gnu = header.as_gnu_mut().unwrap();
            gnu.name[..path.len()].copy_from_slice(path.as_bytes());
            gnu.linkname[..link.len()].copy_from_slice(link.as_bytes());
        }
        header.set_cksum();
        builder.append(&header, data.as_bytes()).unwrap();
    }
    builder
        .into_inner()
        .unwrap()
        .finish()
        .unwrap()
        .flush()
        .unwrap();
}

/// One request received by a [`MockServer`].
#[derive(Debug, Clone)]
pub(crate) struct Recorded {
    pub(crate) method: String,
    pub(crate) path: String,
    /// Header names are lower-cased.
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl Recorded {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// A canned answer: status and body.
pub(crate) type Reply = (u16, Vec<u8>);

type Handler = dyn Fn(&Recorded) -> Reply + Send + Sync;

/// A minimal HTTP/1.1 server on a free port that records every request and answers through a
/// closure: one request per connection, so nothing depends on keep-alive behaviour.
pub(crate) struct MockServer {
    pub(crate) url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
    stop: Arc<AtomicBool>,
}

impl MockServer {
    pub(crate) fn start(handler: impl Fn(&Recorded) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handler: Arc<Handler> = Arc::new(handler);
        {
            let (requests, stop) = (Arc::clone(&requests), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let (requests, handler) = (Arc::clone(&requests), Arc::clone(&handler));
                            thread::spawn(move || serve_once(stream, &requests, &*handler));
                        }
                        Err(_) => sleep(Duration::from_millis(5)),
                    }
                }
            });
        }
        Self {
            url,
            requests,
            stop,
        }
    }

    pub(crate) fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().unwrap().clone()
    }

    pub(crate) fn requests_to(&self, method: &str, path_part: &str) -> Vec<Recorded> {
        self.requests()
            .into_iter()
            .filter(|r| r.method == method && r.path.contains(path_part))
            .collect()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn serve_once(mut stream: TcpStream, requests: &Mutex<Vec<Recorded>>, handler: &Handler) {
    stream.set_nonblocking(false).unwrap();
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buffer[..head_end]).into_owned();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or_default().split_whitespace();
    let (method, path) = (
        first.next().unwrap_or_default().to_owned(),
        first.next().unwrap_or_default().to_owned(),
    );
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(k, _)| k == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    let mut body = buffer[head_end + 4..].to_vec();
    while body.len() < length {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    let recorded = Recorded {
        method,
        path,
        headers,
        body,
    };
    let (status, reply) = handler(&recorded);
    requests.lock().unwrap().push(recorded);
    let _ = write!(
        stream,
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        reply.len()
    );
    let _ = stream.write_all(&reply);
}
