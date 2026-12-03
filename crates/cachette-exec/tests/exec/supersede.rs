//! Detached HEAD rebase: PR jobs on a detached HEAD, generations and shared subscriptions.
//! An old job is killed cleanly, and never another PR's job nor a newer generation.

use std::process::Command;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::ExecError;

use crate::common::{
    Env, exit_of, gated, group_gone, job, lineage, pure_task, shell_task, touch, wait_finished,
    wait_for_file, wait_state, wait_until, write,
};

fn git(root: &std::path::Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

#[test]
fn generations_shared_actions_and_protected_refs() {
    let env = Env::new(8);
    let _daemon = env.start_daemon();
    let client = env.client();
    let pr42 = env.worktree("pr42", &[("src/a.txt", "v1")]);
    let pr67 = env.worktree("pr67", &[("src/a.txt", "v2")]);

    // PR #42 generation 1 starts.
    let (a_started, a_release, a_finished) = (
        env.path("a-started"),
        env.path("a-release"),
        env.path("a-finished"),
    );
    let mut gen1 = job(
        &pr42,
        "test",
        pure_task(&gated(&a_started, &a_release, &a_finished), TaskMode::Check),
    );
    gen1.lineage = Some(lineage("demo-repo", "pr-42", "test", 1));
    let first = client.submit_job(gen1).unwrap();
    wait_for_file(&a_started);

    // Generation 2 arrives (a new commit, hence other content): generation 1 is killed cleanly.
    write(&pr42, "src/a.txt", "v2");
    let (b_started, b_release, b_finished) = (
        env.path("b-started"),
        env.path("b-release"),
        env.path("b-finished"),
    );
    let mut gen2 = job(
        &pr42,
        "test",
        pure_task(&gated(&b_started, &b_release, &b_finished), TaskMode::Check),
    );
    gen2.lineage = Some(lineage("demo-repo", "pr-42", "test", 2));
    let second = client.submit_job(gen2.clone()).unwrap();
    assert_ne!(first.job_id, second.job_id);
    wait_state(&client, first.job_id, JobState::Superseded);
    assert!(
        !a_finished.exists(),
        "generation 1 was stopped, not completed"
    );
    assert!(
        group_gone(&env, first.job_id),
        "its whole process group is gone"
    );
    wait_for_file(&b_started);

    // A delayed event of generation 0 kills nothing and is refused.
    let stale = client
        .supersede(lineage("demo-repo", "pr-42", "test", 0))
        .unwrap();
    assert!(stale.stale && stale.cancelled_jobs.is_empty() && stale.removed_subscriptions == 0);
    let late = client
        .submit_job({
            let mut late = gen2;
            late.lineage = Some(lineage("demo-repo", "pr-42", "test", 0));
            late
        })
        .unwrap_err();
    assert!(
        matches!(&late, ExecError::Daemon(m) if m.contains("stale generation")),
        "{late}"
    );
    assert_eq!(
        client.job_summary(second.job_id).unwrap().state,
        JobState::Running
    );

    // PR #67 asks for the very same action (same content, same task): it joins the job.
    let mut shared = job(
        &pr67,
        "test",
        pure_task(&gated(&b_started, &b_release, &b_finished), TaskMode::Check),
    );
    shared.lineage = Some(lineage("demo-repo", "pr-67", "test", 1));
    let joined = client.submit_job(shared).unwrap();
    assert_eq!(
        joined.job_id, second.job_id,
        "one execution for two subscribers"
    );

    // Superseding PR #42 does not kill the job while PR #67 still waits for it.
    let moved_on = client
        .supersede(lineage("demo-repo", "pr-42", "test", 3))
        .unwrap();
    assert_eq!(moved_on.removed_subscriptions, 1);
    assert!(
        moved_on.cancelled_jobs.is_empty(),
        "PR #67 is still subscribed"
    );
    assert_eq!(
        client.job_summary(second.job_id).unwrap().state,
        JobState::Running
    );
    assert!(!env.layout().job(second.job_id).cancel.exists());
    assert!(!b_finished.exists());

    // Once the last subscriber leaves, it is killed.
    let last = client
        .supersede(lineage("demo-repo", "pr-67", "test", 2))
        .unwrap();
    assert_eq!(last.cancelled_jobs, [second.job_id]);
    wait_state(&client, second.job_id, JobState::Superseded);
    assert!(!b_finished.exists());
    assert!(group_gone(&env, second.job_id));
    assert_eq!(exit_of(&env, second.job_id).state, JobState::Superseded);

    // A protected ref (`main`) is never cancelled by a newer generation.
    let (m_started, m_release, m_finished) = (
        env.path("m-started"),
        env.path("m-release"),
        env.path("m-finished"),
    );
    let mut main_run = job(
        &pr42,
        "ci",
        shell_task(&gated(&m_started, &m_release, &m_finished), TaskMode::Run),
    );
    main_run.lineage = Some({
        let mut l = lineage("demo-repo", "main", "ci", 1);
        l.protected_ref = true;
        l
    });
    let protected = client.submit_job(main_run).unwrap();
    wait_for_file(&m_started);
    let outcome = client
        .supersede(lineage("demo-repo", "main", "ci", 2))
        .unwrap();
    assert_eq!(
        (outcome.removed_subscriptions, outcome.cancelled_jobs.len()),
        (0, 0)
    );
    touch(&m_release);
    let finished = wait_finished(&client, protected.job_id);
    assert_eq!(
        (finished.state, finished.exit_code),
        (JobState::Succeeded, Some(0))
    );
    assert!(m_finished.exists(), "the protected job ran to completion");
}

#[test]
fn watch_head_retires_the_subscription_when_a_detached_head_moves() {
    let env = Env::new(2);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[("src/a.txt", "v1")]);
    git(&repo, &["init", "-q"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "first"]);
    git(&repo, &["checkout", "-q", "--detach"]);

    let (started, release, finished) = (
        env.path("started"),
        env.path("release"),
        env.path("finished"),
    );
    let mut spec = job(
        &repo,
        "test",
        shell_task(&gated(&started, &release, &finished), TaskMode::Run),
    );
    spec.lineage = Some(lineage("demo-repo", "pr-9", "test", 1));
    spec.watch_head = true;
    let running = client.submit_job(spec).unwrap();
    wait_for_file(&started);
    assert_eq!(
        client.job_summary(running.job_id).unwrap().state,
        JobState::Running
    );

    // A rebase or a new commit moves the detached HEAD: nobody waits for this job any more.
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "second"]);
    wait_state(&client, running.job_id, JobState::Superseded);
    wait_until("the process group to be gone", || {
        group_gone(&env, running.job_id)
    });
    assert!(!finished.exists());
}
