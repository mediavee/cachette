//! The cache server as the guardian sees it: leases, fenced uploads, verified downloads.

use std::fs;

use cachette_core::action::ActionVerdict;
use cachette_core::config::{TaskConfig, TaskMode};
use cachette_core::key::ContentHash;
use cachette_core::protocol::JobState;
use cachette_exec::remote::RemoteClient;
use cachette_exec::snapshot::prepare_snapshot;
use serde_json::Value;

use crate::common::{Env, MockServer, Recorded, Reply, job, pure_task, read, wait_finished};

const TOKEN: &str = "secret-lease-token";

fn build_task(runlog: &std::path::Path) -> TaskConfig {
    TaskConfig {
        outputs: vec!["dist".to_owned()],
        ..pure_task(
            &format!(
                "mkdir dist && echo built > dist/a.txt && echo ran >> '{}'",
                runlog.display()
            ),
            TaskMode::Build,
        )
    }
}

/// A server that grants every claim with `TOKEN` and answers `put_status` to output uploads.
fn granting(put_status: u16) -> MockServer {
    MockServer::start(move |request: &Recorded| match request.method.as_str() {
        "POST" if request.path.ends_with("/exec/claim") => (
            200,
            format!(
                r#"{{"status":"granted","attempt_id":7,"lease_secs":60,"lease_token":"{TOKEN}"}}"#
            )
            .into_bytes(),
        ),
        "PUT" if request.path.ends_with("/outputs") => (put_status, b"{}".to_vec()),
        "POST" if request.path.ends_with("/exec/complete") => (200, b"{}".to_vec()),
        _ => (404, Vec::new()),
    })
}

fn build_against(server: &MockServer) -> JobState {
    let mut env = Env::new(1);
    env.use_server(&server.url);
    let _daemon = env.start_daemon();
    let client = env.client();
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    let spec = job(&repo, "build", build_task(&env.path("runlog")));
    wait_finished(&client, client.submit_job(spec).unwrap().job_id).state
}

#[test]
fn outputs_are_uploaded_under_the_lease_and_complete_carries_its_token() {
    let server = granting(200);
    assert_eq!(build_against(&server), JobState::Succeeded);

    let uploads = server.requests_to("PUT", "/outputs");
    assert_eq!(uploads.len(), 1, "{:?}", server.requests());
    assert_eq!(uploads[0].header("x-cachette-attempt-id"), Some("7"));
    assert_eq!(uploads[0].header("x-cachette-lease-token"), Some(TOKEN));

    let completes = server.requests_to("POST", "/exec/complete");
    assert_eq!(completes.len(), 1);
    let body: Value = serde_json::from_slice(&completes[0].body).unwrap();
    assert_eq!(body["attempt_id"], 7);
    assert_eq!(body["lease_token"], TOKEN);
}

#[test]
fn a_failed_outputs_upload_never_publishes_the_verdict() {
    let server = granting(500);
    // The build itself still succeeds locally.
    assert_eq!(build_against(&server), JobState::Succeeded);

    assert_eq!(server.requests_to("PUT", "/outputs").len(), 1);
    assert!(
        server.requests_to("POST", "/exec/complete").is_empty(),
        "a verdict was published without its outputs: {:?}",
        server.requests()
    );
}

#[test]
fn a_download_is_kept_only_when_it_matches_the_digest_of_the_verdict() {
    let archive = b"the archive".to_vec();
    let server = {
        let archive = archive.clone();
        MockServer::start(move |_: &Recorded| -> Reply { (200, archive.clone()) })
    };
    let dir = tempfile::tempdir().unwrap();
    let client = RemoteClient::new(&server.url, None);
    let key = ContentHash::of(b"action");
    let dest = dir.path().join("outputs.tar.zst");

    assert!(!client.download_outputs(&key, &ContentHash::of(b"another archive"), &dest));
    assert!(
        !dest.exists(),
        "a mismatching archive must not stay on disk"
    );

    assert!(client.download_outputs(&key, &ContentHash::of(&archive), &dest));
    assert_eq!(fs::read(&dest).unwrap(), archive);
}

#[test]
fn a_tampered_remote_archive_is_never_served_as_a_cache_hit() {
    let mut env = Env::new(1);
    let runlog = env.path("runlog");
    let repo = env.worktree("repo", &[("src/lib.txt", "source")]);
    let spec = job(&repo, "build", build_task(&runlog));
    // The key the guardian will compute: the server must claim to know exactly that action.
    let key = prepare_snapshot(&env.host, &spec, &env.path("snap"))
        .unwrap()
        .key;
    let verdict = ActionVerdict {
        action_key: key,
        exit_code: 0,
        duration_ms: 1,
        stdout_tail: String::new(),
        stderr_tail: String::new(),
        outputs_hash: Some(ContentHash::of(b"the archive the producer made")),
        produced_by_host: "other".to_owned(),
        created_at_epoch_s: 1,
        is_flaky: false,
    };
    let verdict = serde_json::to_vec(&verdict).unwrap();
    let server = MockServer::start(move |request: &Recorded| {
        if request.method == "GET" && request.path.ends_with("/verdict") {
            (200, verdict.clone())
        } else if request.method == "GET" && request.path.ends_with("/outputs") {
            (200, b"a different archive".to_vec())
        } else {
            (404, Vec::new())
        }
    });

    env.use_server(&server.url);
    let _daemon = env.start_daemon();
    let client = env.client();
    let done = wait_finished(&client, client.submit_job(spec).unwrap().job_id);

    assert_eq!(
        server.requests_to("GET", "/outputs").len(),
        1,
        "the archive was never even downloaded"
    );
    assert_eq!(done.state, JobState::Succeeded, "{done:?}");
    assert!(!done.cache_hit);
    assert_eq!(read(&runlog), "ran\n", "the build must have run for real");
    assert_eq!(read(&repo.join("dist/a.txt")), "built\n");
}
