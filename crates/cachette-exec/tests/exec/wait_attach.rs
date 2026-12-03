//! `--wait-max`, a client killed mid-wait, and `attach`.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::{ENV_STATE_DIR, WaitOutcome};
use uuid::Uuid;

use crate::common::{Env, TESTBIN, exit_of, job, shell_task};

#[test]
fn wait_max_returns_still_running_the_job_survives_the_client_and_attach_replays_everything() {
    let env = Env::new(2);
    let repo = env.worktree("repo", &[]);
    let _daemon = env.start_daemon();
    let client = env.client();

    let spec = job(
        &repo,
        "slow",
        shell_task(
            "echo first-line; echo to-stderr >&2; sleep 1.5; echo last-line",
            TaskMode::Run,
        ),
    );
    let spec_path = env.path("spec.json");
    std::fs::write(&spec_path, serde_json::to_vec(&spec).unwrap()).unwrap();

    // A separate client process submits, prints the job id, then waits; we kill it mid-wait.
    let mut waiter = Command::new(TESTBIN)
        .args(["submit-and-wait"])
        .arg(&spec_path)
        .arg("60000")
        .env(ENV_STATE_DIR, &env.state)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(waiter.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let job_id: Uuid = line.trim().parse().unwrap();
    waiter.kill().unwrap();
    waiter.wait().unwrap();

    let started = Instant::now();
    let outcome = client.wait_job(job_id, Duration::from_millis(150)).unwrap();
    let WaitOutcome::StillRunning(summary) = outcome else {
        unreachable!("the job should still be running after 150 ms: {outcome:?}");
    };
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "wait-max must return promptly"
    );
    assert_eq!(summary.state, JobState::Running);
    assert!(
        summary.tail.contains("first-line"),
        "compact summary carries a tail: {summary:?}"
    );

    // The job went on without any client; `attach` replays the whole log from the start.
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let done = client.attach_job(job_id, &mut out, &mut err).unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "first-line\nlast-line\n");
    assert_eq!(String::from_utf8(err).unwrap(), "to-stderr\n");
    assert_eq!(done.state, JobState::Succeeded);
    assert_eq!(done.exit_code, Some(0));
    assert_eq!(exit_of(&env, job_id).exit_code, Some(0));

    // Attaching again, long after, still works without the daemon's help.
    let (mut again, mut ignored) = (Vec::new(), Vec::new());
    client.attach_job(job_id, &mut again, &mut ignored).unwrap();
    assert!(String::from_utf8(again).unwrap().ends_with("last-line\n"));
}
