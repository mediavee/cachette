//! The command runs on the snapshot, whatever happens to the worktree meanwhile.

use std::fs;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::snapshot::prepare_snapshot;

use crate::common::{Env, job, pure_task, read, touch, wait_finished, wait_for_file, write};

#[test]
fn an_input_edited_a_b_a_during_the_run_cannot_poison_the_cache() {
    let env = Env::new(2);
    let repo = env.worktree("repo", &[("src/a.txt", "A")]);
    let (started, go, seen, seen_again) = (
        env.path("started"),
        env.path("go"),
        env.path("seen"),
        env.path("seen2"),
    );
    let _daemon = env.start_daemon();
    let client = env.client();
    let script = format!(
        "touch '{}'; while [ ! -f '{}' ]; do sleep 0.02; done; cat src/a.txt > '{}'; cat src/a.txt > '{}'",
        started.display(),
        go.display(),
        seen.display(),
        seen_again.display()
    );
    let spec = job(&repo, "check", pure_task(&script, TaskMode::Check));

    let first = client.submit_job(spec.clone()).unwrap();
    wait_for_file(&started);
    // A -> B while the command is blocked: it must keep reading A.
    write(&repo, "src/a.txt", "B");
    touch(&go);
    let done = wait_finished(&client, first.job_id);
    assert_eq!(done.state, JobState::Succeeded);
    assert_eq!(
        read(&seen),
        "A",
        "the command read the snapshot, not the worktree"
    );
    assert_eq!(read(&seen_again), "A");
    // B -> A: the worktree is back to what the key describes.
    write(&repo, "src/a.txt", "A");

    // The key is the one of the content that really ran.
    let expected = prepare_snapshot(&env.host, &spec, &env.path("probe-snap"))
        .unwrap()
        .key;
    assert_eq!(done.action_key, Some(expected));

    // Second run: cache hit, the command does not execute again.
    fs::remove_file(&seen).unwrap();
    let hit = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(hit.state, JobState::Cached);
    assert!(hit.cache_hit);
    assert_eq!(hit.action_key, Some(expected));
    assert!(!seen.exists(), "a cache hit must not re-run the command");

    // The edited content has another key and is a miss.
    write(&repo, "src/a.txt", "B");
    fs::remove_file(&go).unwrap();
    let again = client.submit_job(spec).unwrap();
    wait_for_file(&started);
    touch(&go);
    let miss = wait_finished(&client, again.job_id);
    assert_eq!(miss.state, JobState::Succeeded);
    assert_ne!(miss.action_key, Some(expected));
    assert_eq!(read(&seen), "B");
}
