//! `build` outputs: restored from the cache, never mixed between generations, never allowed to
//! escape their root.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use cachette_core::config::TaskMode;
use cachette_core::protocol::JobState;
use cachette_exec::job::OutputsDisposition;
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
    assert_eq!(old_done.state, JobState::Succeeded);
    let old_exit = exit_of(&env, old.job_id);
    assert_eq!(
        old_exit.outputs,
        OutputsDisposition::SkippedStaleWorktree,
        "{old_exit:?}"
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
