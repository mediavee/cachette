//! The same key producing two different verdicts marks the action flaky.

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::LocalCache;

use crate::common::{Env, job, pure_task, read, wait_finished};

#[test]
fn a_rerun_that_diverges_flags_the_action_and_stops_serving_it() {
    let env = Env::new(2);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[("src/a.txt", "A")]);
    let count = env.path("count");
    // Passes the first time it runs, fails afterwards.
    let script = format!(
        "n=$(cat '{0}' 2>/dev/null || echo 0); echo $((n+1)) > '{0}'; [ \"$n\" = 0 ]",
        count.display()
    );
    let spec = job(&repo, "check", pure_task(&script, TaskMode::Check));

    let first = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(first.state, JobState::Succeeded);

    let mut forced = spec.clone();
    forced.no_cache = true;
    let second = wait_finished(&client, client.submit_job(forced).unwrap().job_id);
    assert_eq!(second.state, JobState::Failed);
    let exit: cachette_exec::job::JobExit =
        serde_json::from_slice(&std::fs::read(env.layout().job(second.job_id).exit).unwrap())
            .unwrap();
    assert!(exit.note.unwrap().contains("flaky"));

    let cache = LocalCache::open(&env.layout(), u64::MAX).unwrap();
    let flakes = cache.flakes().unwrap();
    assert_eq!(flakes.len(), 1);
    assert_eq!(
        (flakes[0].first_exit_code, flakes[0].second_exit_code),
        (0, 1)
    );
    assert!(
        cache
            .lookup(&first.action_key.unwrap())
            .unwrap()
            .unwrap()
            .verdict
            .is_flaky
    );

    // A flaky action is never served from the cache again: it executes (and fails) every time.
    let third = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    assert_eq!(third.state, JobState::Failed);
    assert_eq!(read(&count).trim(), "3");
}
