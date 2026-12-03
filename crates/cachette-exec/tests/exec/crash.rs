//! A slot stays occupied until the last descendant of a job is gone, even across a daemon crash.

use std::fs;
use std::time::Duration;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;

use crate::common::{
    Env, exit_of, group_gone, job, read, shell_task, touch, wait_finished, wait_for_file,
    wait_until,
};

#[test]
fn a_descendant_outliving_the_leader_holds_the_slot_across_a_daemon_crash() {
    let env = Env::new(1);
    let repo = env.worktree("repo", &[]);
    let (leader_done, release, descendant_end, second_start) = (
        env.path("leader-done"),
        env.path("release"),
        env.path("descendant-end"),
        env.path("second-start"),
    );
    let mut daemon = env.start_daemon();
    let client = env.client();

    // Job 1: the leader exits at once, leaving a background process of the same group behind.
    let first = client
        .submit_job(job(
            &repo,
            "first",
            shell_task(
                &format!(
                    "( while [ ! -f '{}' ]; do sleep 0.02; done; touch '{}' ) & touch '{}'",
                    release.display(),
                    descendant_end.display(),
                    leader_done.display()
                ),
                TaskMode::Run,
            ),
        ))
        .unwrap();
    wait_for_file(&leader_done);
    let meta_path = env.layout().job(first.job_id).meta;
    wait_for_file(&meta_path);
    // The guardian reaps the leader; the group must outlive it.
    wait_until("the leader to be reaped", || {
        let meta: cachette_exec::job::JobMeta =
            serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
        rustix::process::test_kill_process(
            rustix::process::Pid::from_raw(i32::try_from(meta.pid).unwrap()).unwrap(),
        )
        .is_err()
    });
    assert!(
        !group_gone(&env, first.job_id),
        "the descendant is still alive"
    );

    // The daemon dies without any chance to clean up, and a new one takes over.
    daemon.crash();
    let _daemon = env.start_daemon();

    let second = client
        .submit_job(job(
            &repo,
            "second",
            shell_task(
                &format!("touch '{}'", second_start.display()),
                TaskMode::Run,
            ),
        ))
        .unwrap();
    assert_eq!(
        second.state,
        JobState::Queued,
        "the rebuilt daemon sees the slot as taken"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !second_start.exists(),
        "job 2 must not start while a descendant of job 1 runs"
    );
    assert_eq!(
        client.job_summary(second.job_id).unwrap().state,
        JobState::Queued
    );
    assert_eq!(
        client.job_summary(first.job_id).unwrap().state,
        JobState::Running
    );

    touch(&release);
    let second_done = wait_finished(&client, second.job_id);
    assert_eq!(second_done.state, JobState::Succeeded);
    let first_done = wait_finished(&client, first.job_id);
    assert_eq!(first_done.state, JobState::Succeeded);

    // Physical order, proven by timestamps.
    assert!(descendant_end.exists() && second_start.exists());
    let end = fs::metadata(&descendant_end).unwrap().modified().unwrap();
    let start = fs::metadata(&second_start).unwrap().modified().unwrap();
    assert!(
        start >= end,
        "job 2 started before the descendant of job 1 ended"
    );
    let first_exit = exit_of(&env, first.job_id);
    let second_exit = exit_of(&env, second.job_id);
    assert!(
        second_exit.started_epoch_ms.unwrap() >= first_exit.finished_epoch_ms,
        "job 2 started at {:?} before job 1 finished at {}",
        second_exit.started_epoch_ms,
        first_exit.finished_epoch_ms
    );
    assert!(group_gone(&env, first.job_id));
    assert_eq!(read(&second_start), "");
}
