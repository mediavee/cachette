//! `build` outputs: restored from the cache, never mixed between generations, never allowed to
//! escape their root.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::job::{EXIT_OUTPUTS_NOT_MATERIALIZED, OutputsDisposition};
use cachette_exec::outputs::{WorktreeLock, restore_outputs};
use cachette_exec::snapshot::prepare_snapshot;
use tar::EntryType;

use crate::common::{
    Env, exit_of, gated, job, pure_task, raw_archive, read, touch, wait_finished, wait_for_file,
    write,
};

fn build_task(script: &str) -> cachette_core::config::TaskConfig {
    cachette_core::config::TaskConfig {
        outputs: vec!["dist".to_owned()],
        ..pure_task(script, TaskMode::Build)
    }
}

fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn outputs_are_restored_from_the_cache_in_this_worktree_and_in_another() {
    let env = Env::new(2);
    let _daemon = env.start_daemon();
    let client = env.client();
    let runlog = env.path("runlog");
    let script = format!(
        "mkdir -p dist/sub && echo hello > dist/a.txt && printf '#!/bin/sh\\n' > dist/sub/run.sh \
         && chmod +x dist/sub/run.sh && ln -s a.txt dist/link && echo ran >> '{}'",
        runlog.display()
    );
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    let spec = job(&repo, "build", build_task(&script));

    let first = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(first.state, JobState::Succeeded, "{first:?}");
    assert_eq!(
        exit_of(&env, first.job_id).outputs,
        OutputsDisposition::Restored
    );
    assert_eq!(read(&repo.join("dist/a.txt")), "hello\n");
    assert_ne!(
        fs::metadata(repo.join("dist/sub/run.sh"))
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0
    );
    assert_eq!(
        fs::read_link(repo.join("dist/link")).unwrap(),
        Path::new("a.txt")
    );
    assert_eq!(read(&runlog), "ran\n");
    let key = first.action_key.unwrap();
    assert!(
        env.state
            .join("actions")
            .join(key.to_hex())
            .join("outputs.tar.zst")
            .exists()
    );

    // The same worktree, outputs deleted and junk added: the cache restores the exact tree.
    fs::remove_dir_all(repo.join("dist")).unwrap();
    write(&repo, "dist/junk.txt", "stale");
    let second = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    assert_eq!(second.state, JobState::Cached);
    assert_eq!(listing(&repo.join("dist")), ["a.txt", "link", "sub"]);
    assert_eq!(read(&runlog), "ran\n", "restored without running again");

    // Another worktree with the same inputs on the same host.
    let other = env.worktree("other", &[("src/lib.txt", "source")]);
    let third = wait_finished(
        &client,
        client
            .submit_job(job(&other, "build", build_task(&script)))
            .unwrap()
            .job_id,
    );
    assert_eq!(third.state, JobState::Cached);
    assert_eq!(third.action_key, Some(key));
    assert_eq!(read(&other.join("dist/a.txt")), "hello\n");
    assert_eq!(read(&runlog), "ran\n");
}

#[test]
fn concurrent_generations_never_mix_their_outputs() {
    let env = Env::new(4);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[("src/v.txt", "v1")]);
    let gate = |name: &str| {
        (
            env.path(&format!("{name}-started")),
            env.path(&format!("{name}-go")),
        )
    };
    let make = |name: &str, file: &str| {
        let (started, go) = gate(name);
        build_task(&format!(
            "{}; mkdir dist && echo {name} > dist/{file}",
            gated(&started, &go, &env.path(&format!("{name}-done")))
        ))
    };

    let old = client
        .submit_job(job(&repo, "build", make("old", "only-v1.txt")))
        .unwrap();
    wait_for_file(&gate("old").0);
    // The worktree moves on to v2 and a second job snapshots it.
    write(&repo, "src/v.txt", "v2");
    let new = client
        .submit_job(job(&repo, "build", make("new", "only-v2.txt")))
        .unwrap();
    wait_for_file(&gate("new").0);

    touch(&gate("new").1);
    assert_eq!(
        wait_finished(&client, new.job_id).state,
        JobState::Succeeded
    );
    assert_eq!(listing(&repo.join("dist")), ["only-v2.txt"]);

    // The old generation finishes last: its outputs describe v1 and must not touch dist/.
    touch(&gate("old").1);
    let old_done = wait_finished(&client, old.job_id);
    // The command succeeded but its outputs were not written: the job must not look successful.
    assert_eq!(old_done.state, JobState::Failed);
    assert_eq!(old_done.exit_code, Some(EXIT_OUTPUTS_NOT_MATERIALIZED));
    let old_exit = exit_of(&env, old.job_id);
    assert!(
        old_exit
            .note
            .unwrap()
            .contains("stale worktree: outputs skipped")
    );
    assert_eq!(
        exit_of(&env, old.job_id).outputs,
        OutputsDisposition::SkippedStaleWorktree
    );
    assert_eq!(listing(&repo.join("dist")), ["only-v2.txt"]);
    assert_eq!(read(&repo.join("dist/only-v2.txt")), "new\n");
}

#[test]
fn a_poisoned_cache_entry_is_rejected_and_the_worktree_is_left_alone() {
    let env = Env::new(2);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    fs::create_dir_all(repo.join(".git/hooks")).unwrap();
    let spec = job(
        &repo,
        "build",
        build_task("mkdir dist && echo clean > dist/a.txt"),
    );
    let first = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(first.state, JobState::Succeeded);
    let archive = env
        .state
        .join("actions")
        .join(first.action_key.unwrap().to_hex())
        .join("outputs.tar.zst");

    // Someone swaps the cached archive for one that escapes to `.git/hooks`.
    raw_archive(
        &archive,
        &[
            ("dist/", EntryType::Directory, "", ""),
            ("dist/hooks", EntryType::Symlink, "../.git/hooks", ""),
        ],
    );
    fs::remove_dir_all(repo.join("dist")).unwrap();
    let poisoned = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(poisoned.state, JobState::Failed, "{poisoned:?}");
    let exit = exit_of(&env, poisoned.job_id);
    assert_eq!(exit.outputs, OutputsDisposition::Failed);
    assert!(exit.note.unwrap().contains("unsafe archive entry"));
    assert!(!repo.join("dist").exists(), "nothing was written");
    assert_eq!(fs::read_dir(repo.join(".git/hooks")).unwrap().count(), 0);
    assert!(!archive.exists(), "the poisoned entry is evicted");

    // The next run rebuilds and heals the cache.
    let healed = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    assert_eq!(healed.state, JobState::Succeeded);
    assert_eq!(read(&repo.join("dist/a.txt")), "clean\n");
}

#[test]
fn hostile_archives_never_reach_git_hooks() {
    let env = Env::new(1);
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    fs::create_dir_all(repo.join(".git/hooks")).unwrap();
    let spec = job(&repo, "build", build_task("true"));
    let prepared = prepare_snapshot(&env.host, &spec, &env.path("snap")).unwrap();
    assert_eq!(prepared.key.to_hex().len(), 64);
    let lock = WorktreeLock::acquire(&env.layout(), &repo).unwrap();
    let outputs = vec!["dist".to_owned()];
    let archive = env.path("evil.tar.zst");
    for entries in [
        vec![
            ("dist/", EntryType::Directory, "", ""),
            ("dist/../.git/hooks/pwn", EntryType::Regular, "", "x"),
        ],
        vec![("../.git/hooks/pwn", EntryType::Regular, "", "x")],
        vec![
            ("dist/", EntryType::Directory, "", ""),
            ("dist/escape", EntryType::Symlink, "../.git/hooks", ""),
        ],
        vec![
            ("dist/", EntryType::Directory, "", ""),
            ("dist/abs", EntryType::Symlink, "/tmp", ""),
        ],
    ] {
        raw_archive(&archive, &entries);
        assert!(
            restore_outputs(&lock, &archive, &repo, &outputs).is_err(),
            "{entries:?}"
        );
        assert_eq!(fs::read_dir(repo.join(".git/hooks")).unwrap().count(), 0);
        assert!(!repo.join("dist").exists());
    }
}

#[test]
fn two_worktrees_building_the_same_inputs_each_get_their_own_outputs() {
    let env = Env::new(4);
    let _daemon = env.start_daemon();
    let client = env.client();
    let files = [("src/lib.txt", "source")];
    let (first, second) = (
        env.worktree("first", &files),
        env.worktree("second", &files),
    );
    let (started, go, finished) = (env.path("started"), env.path("go"), env.path("finished"));
    let task = build_task(&format!(
        "{}; mkdir dist && echo built > dist/a.txt",
        gated(&started, &go, &finished)
    ));

    let a = client
        .submit_job(job(&first, "build", task.clone()))
        .unwrap();
    wait_for_file(&started);
    std::thread::sleep(std::time::Duration::from_millis(100));
    // Same inputs, same action key, but another worktree: joining the running job would leave
    // this one without a `dist/`.
    let b = client.submit_job(job(&second, "build", task)).unwrap();
    assert_ne!(
        a.job_id, b.job_id,
        "the second worktree joined the first one's job"
    );

    touch(&go);
    for (done, repo) in [(a.job_id, &first), (b.job_id, &second)] {
        let summary = wait_finished(&client, done);
        assert!(
            matches!(summary.state, JobState::Succeeded | JobState::Cached),
            "{summary:?}"
        );
        assert_eq!(summary.exit_code.unwrap_or(0), 0);
        assert_eq!(
            read(&repo.join("dist/a.txt")),
            "built\n",
            "{}",
            repo.display()
        );
    }
}

#[test]
fn a_single_file_output_root_is_restored_from_the_cache() {
    let env = Env::new(2);
    let _daemon = env.start_daemon();
    let client = env.client();
    let runlog = env.path("runlog");
    let task = cachette_core::config::TaskConfig {
        outputs: vec!["app.txt".to_owned()],
        ..pure_task(
            &format!(
                "echo packed > app.txt && echo ran >> '{}'",
                runlog.display()
            ),
            TaskMode::Build,
        )
    };
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    let spec = job(&repo, "build", task.clone());

    let first = wait_finished(&client, client.submit_job(spec.clone()).unwrap().job_id);
    assert_eq!(first.state, JobState::Succeeded, "{first:?}");
    assert_eq!(read(&repo.join("app.txt")), "packed\n");

    fs::remove_file(repo.join("app.txt")).unwrap();
    let second = wait_finished(&client, client.submit_job(spec).unwrap().job_id);
    assert_eq!(second.state, JobState::Cached, "{second:?}");
    assert_eq!(read(&repo.join("app.txt")), "packed\n");

    let other = env.worktree("other", &[("src/lib.txt", "source")]);
    let third = wait_finished(
        &client,
        client
            .submit_job(job(&other, "build", task))
            .unwrap()
            .job_id,
    );
    assert_eq!(third.state, JobState::Cached, "{third:?}");
    assert_eq!(read(&other.join("app.txt")), "packed\n");
    assert_eq!(read(&runlog), "ran\n");
}
