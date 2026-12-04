//! `cachette doctor`: audits `cachette.toml`, cache disk space, server connection, and build
//! caching anti-patterns.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Result;
use bytesize::ByteSize;
use rustix::fs::statvfs;
use serde::Serialize;

use crate::cli::DoctorArgs;
use crate::common::{
    find_repo_config, http_agent, join_url, out, out_json, resolve_cache, working_dir,
};

const FAIL_BELOW_FREE: u64 = 256 * 1024 * 1024;
const WARN_BELOW_FREE: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Ok,
    Warn,
    Fail,
}

#[derive(Debug, Serialize)]
struct Check {
    name: &'static str,
    status: Status,
    detail: String,
}

#[derive(Debug, Default)]
struct Report {
    checks: Vec<Check>,
}

impl Report {
    fn add(&mut self, name: &'static str, status: Status, detail: impl Into<String>) {
        self.checks.push(Check {
            name,
            status,
            detail: detail.into(),
        });
    }

    fn failed(&self) -> bool {
        self.checks.iter().any(|check| check.status == Status::Fail)
    }
}

pub(crate) fn run(args: &DoctorArgs) -> Result<ExitCode> {
    let cwd = working_dir(args.cwd.as_deref())?;
    let mut report = Report::default();

    let repo_server = check_repo_config(&mut report, &cwd);
    let (cache_dir, _) = resolve_cache(&args.cache)?;
    check_disk(&mut report, &cache_dir);
    let server = args
        .server
        .clone()
        .or(repo_server)
        .filter(|url| !url.is_empty());
    check_server(&mut report, server.as_deref());
    check_anti_patterns(&mut report, &cwd);

    if args.json {
        out_json(&report.checks)?;
    } else {
        for check in &report.checks {
            let tag = match check.status {
                Status::Ok => "ok  ",
                Status::Warn => "warn",
                Status::Fail => "FAIL",
            };
            out(&format!("[{tag}] {}: {}", check.name, check.detail))?;
        }
    }
    Ok(if report.failed() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn check_repo_config(report: &mut Report, cwd: &Path) -> Option<String> {
    match find_repo_config(cwd) {
        Ok(Some((root, config))) => {
            report.add(
                "cachette.toml",
                Status::Ok,
                format!(
                    "{} task(s) in {}",
                    config.tasks.len(),
                    root.join("cachette.toml").display()
                ),
            );
            config.server_url
        }
        Ok(None) => {
            report.add(
                "cachette.toml",
                Status::Warn,
                "none found: run `cachette init` (optional if using only native Gradle/sccache/Turbo/Bazel endpoints)",
            );
            None
        }
        Err(error) => {
            report.add("cachette.toml", Status::Fail, format!("{error:#}"));
            None
        }
    }
}

fn free_bytes(path: &Path) -> Option<u64> {
    let existing = path.ancestors().find(|ancestor| ancestor.exists())?;
    let stat = statvfs(existing).ok()?;
    Some(stat.f_bavail.saturating_mul(stat.f_frsize))
}

fn check_disk(report: &mut Report, cache_dir: &Path) {
    let Some(free) = free_bytes(cache_dir) else {
        report.add(
            "disk",
            Status::Warn,
            format!("cannot read the free space of {}", cache_dir.display()),
        );
        return;
    };
    let status = if free < FAIL_BELOW_FREE {
        Status::Fail
    } else if free < WARN_BELOW_FREE {
        Status::Warn
    } else {
        Status::Ok
    };
    report.add(
        "disk",
        status,
        format!("{} free for {}", ByteSize(free), cache_dir.display()),
    );
}

fn check_server(report: &mut Report, server: Option<&str>) {
    let Some(url) = server else {
        report.add("server", Status::Ok, "none configured: local cache only");
        return;
    };
    match http_agent(Duration::from_secs(3))
        .get(join_url(url, "/healthz"))
        .call()
    {
        Ok(response) if response.status().is_success() => {
            report.add("server", Status::Ok, format!("{url} answers /healthz"));
        }
        Ok(response) => report.add(
            "server",
            Status::Warn,
            format!(
                "{url}/healthz answered HTTP {}; execution stays local",
                response.status().as_u16()
            ),
        ),
        Err(error) => report.add(
            "server",
            Status::Warn,
            format!("{url} is unreachable ({error}); execution stays local"),
        ),
    }
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn check_anti_patterns(report: &mut Report, cwd: &Path) {
    let root = find_repo_config(cwd)
        .ok()
        .flatten()
        .map_or_else(|| cwd.to_path_buf(), |(root, _)| root);
    let cargo_config = read(&root.join(".cargo").join("config.toml"));
    let wrapper = std::env::var("RUSTC_WRAPPER").unwrap_or_default();
    let uses_sccache = wrapper.contains("sccache") || cargo_config.contains("sccache");

    if uses_sccache
        && (std::env::var("CARGO_INCREMENTAL").is_ok_and(|value| value == "1")
            || cargo_config.contains("incremental = true"))
    {
        report.add(
            "CARGO_INCREMENTAL",
            Status::Warn,
            "incremental compilation is on with sccache: sccache cannot cache those artifacts; set CARGO_INCREMENTAL=0",
        );
    }

    if root.join("Cargo.toml").is_file() {
        let flags = format!(
            "{} {} {cargo_config}",
            std::env::var("RUSTFLAGS").unwrap_or_default(),
            std::env::var("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default()
        );
        if !flags.contains("remap-path-prefix") {
            report.add(
                "remap-path-prefix",
                Status::Warn,
                "rustc embeds the worktree path in its output, so two worktrees never share a hit: add --remap-path-prefix=<worktree>=. to RUSTFLAGS",
            );
        }
    }

    let absolute = gradle_absolute_paths(&root);
    if !absolute.is_empty() {
        report.add(
            "gradle absolute paths",
            Status::Warn,
            format!(
                "absolute paths make the build differ between worktrees and hosts: {}",
                absolute.join("; ")
            ),
        );
    }
}

fn gradle_absolute_paths(root: &Path) -> Vec<String> {
    let files: [PathBuf; 2] = [
        root.join("gradle.properties"),
        root.join(".gradle").join("gradle.properties"),
    ];
    let mut found = Vec::new();
    for file in files {
        for line in read(&file).lines() {
            let line = line.trim();
            if line.starts_with('#') {
                continue;
            }
            if let Some((key, value)) = line.split_once('=') {
                let value = value.trim();
                let absolute = value.starts_with('/') || value.as_bytes().get(1..3) == Some(b":\\");
                if absolute {
                    found.push(format!("{}: {}={value}", file.display(), key.trim()));
                }
            }
        }
    }
    found
}
