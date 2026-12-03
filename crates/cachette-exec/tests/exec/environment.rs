//! What a command sees of the environment, and who may read what the daemon stores about it.

use std::fs;
use std::os::unix::fs::PermissionsExt;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;

use crate::common::{Env, job, read, shell_task, wait_finished};

#[test]
fn run_gets_the_submitted_environment_and_never_the_daemons() {
    let env = Env::new(1);
    // The daemon keeps the environment of whichever client started it.
    let _daemon = env.start_daemon_with(&[("LEAK", "from-the-daemon"), ("FOO", "first")]);
    let client = env.client();
    let repo = env.worktree("repo", &[]);
    let out = env.path("out.txt");
    let task = shell_task(
        &format!("echo \"$FOO:$BAR:${{LEAK-unset}}\" > '{}'", out.display()),
        TaskMode::Run,
    );
    let mut spec = job(&repo, "adhoc", task);
    spec.env.insert("FOO".to_owned(), "second".to_owned());
    spec.env.insert("BAR".to_owned(), "ok".to_owned());

    let done = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    assert_eq!(done.state, JobState::Succeeded, "{done:?}");
    assert_eq!(read(&out), "second:ok:unset\n");
}

#[test]
fn job_json_is_readable_by_its_owner_only() {
    let env = Env::new(1);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[]);
    let mut spec = job(&repo, "adhoc", shell_task("true", TaskMode::Run));
    spec.env
        .insert("API_TOKEN".to_owned(), "hunter2".to_owned());
    let done = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    let record = env.layout().job(done.job_id).record;
    assert!(fs::read_to_string(&record).unwrap().contains("hunter2"));
    assert_eq!(
        fs::metadata(&record).unwrap().permissions().mode() & 0o777,
        0o600
    );
}
