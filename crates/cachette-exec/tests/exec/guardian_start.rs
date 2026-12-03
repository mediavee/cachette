//! A guardian that starts too late, and a client that waits for a job nobody supervises.

use std::fs::{self, File};
use std::io;
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::sync::mpsc;
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::job::{JobExit, JobRecord, OutputsDisposition};
use cachette_exec::{ENV_STATE_DIR, ExecError};
use rustix::fs::{FlockOperation, flock};
use uuid::Uuid;

use crate::common::{Env, TESTBIN, job, shell_task};

fn exit_json(note: &str) -> JobExit {
    JobExit {
        state: JobState::Succeeded,
        exit_code: Some(0),
        cache_hit: false,
        action_key: None,
        outputs: OutputsDisposition::NotApplicable,
        started_epoch_ms: None,
        finished_epoch_ms: 1,
        note: Some(note.to_owned()),
    }
}

/// Writes `job.json` for a job running `script`, the way a daemon would, and returns its id.
fn admit(env: &Env, script: &str) -> Uuid {
    let job_id = Uuid::now_v7();
    let repo = env.worktree("repo", &[]);
    let record = JobRecord {
        job_id,
        spec: job(&repo, "adhoc", shell_task(script, TaskMode::Run)),
        host: env.host.clone(),
        submitted_epoch_ms: 1,
        expected_fingerprint: None,
    };
    let paths = env.layout().job(job_id);
    fs::create_dir_all(&paths.dir).unwrap();
    fs::write(&paths.record, serde_json::to_vec(&record).unwrap()).unwrap();
    job_id
}

#[test]
fn a_guardian_does_not_rerun_a_job_that_already_has_its_exit_json() {
    let env = Env::new(1);
    let marker = env.path("ran");
    let job_id = admit(&env, &format!("touch '{}'", marker.display()));
    let paths = env.layout().job(job_id);
    fs::write(
        &paths.exit,
        serde_json::to_vec(&exit_json("the first guardian")).unwrap(),
    )
    .unwrap();

    let status = Command::new(TESTBIN)
        .arg("__run-job")
        .arg(job_id.to_string())
        .env(ENV_STATE_DIR, &env.state)
        .status()
        .unwrap();
    assert!(status.success());
    assert!(!marker.exists(), "the command ran a second time");
    assert!(!paths.stdout.exists(), "the guardian started working");
    let exit: JobExit = serde_json::from_slice(&fs::read(&paths.exit).unwrap()).unwrap();
    assert_eq!(exit.note.as_deref(), Some("the first guardian"));
}

#[test]
fn attach_gives_up_on_a_job_with_no_guardian_and_no_daemon() {
    let env = Env::new(1);
    let job_id = admit(&env, "true");
    let started = Instant::now();
    let err = env
        .client()
        .attach_job(job_id, &mut io::sink(), &mut io::sink())
        .unwrap_err();
    assert!(
        matches!(err, ExecError::JobOrphaned(id) if id == job_id),
        "{err}"
    );
    assert!(started.elapsed() < Duration::from_secs(15));
}

#[test]
fn attach_keeps_waiting_while_a_guardian_holds_the_lock() {
    let env = Env::new(1);
    let job_id = admit(&env, "true");
    let paths = env.layout().job(job_id);
    let lock = File::create(&paths.lock).unwrap();
    flock(&lock, FlockOperation::NonBlockingLockExclusive).unwrap();

    let (sender, receiver) = mpsc::channel();
    let client = env.client();
    thread::spawn(move || {
        let outcome = client.attach_job(job_id, &mut io::sink(), &mut io::sink());
        let _ = sender.send(outcome.map(|summary| summary.state));
    });
    assert!(
        receiver.recv_timeout(Duration::from_secs(4)).is_err(),
        "attach gave up on a job that is supervised"
    );
    fs::write(&paths.exit, serde_json::to_vec(&exit_json("done")).unwrap()).unwrap();
    drop(lock);
    let state = receiver
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap();
    assert_eq!(state, JobState::Succeeded);
}

#[test]
fn a_daemon_that_never_answers_does_not_hang_the_client() {
    let env = Env::new(1);
    fs::create_dir_all(&env.state).unwrap();
    let listener = UnixListener::bind(env.layout().daemon_socket()).unwrap();
    // Accepts, keeps the connection open, says nothing.
    thread::spawn(move || {
        let held: Vec<_> = listener.incoming().take(1).flatten().collect();
        sleep(Duration::from_secs(5));
        drop(held);
    });
    let client = env
        .client()
        .with_request_timeout(Duration::from_millis(300));
    let started = Instant::now();
    let err = client.daemon_status().unwrap_err();
    assert!(matches!(err, ExecError::DaemonUnavailable(_)), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
}
