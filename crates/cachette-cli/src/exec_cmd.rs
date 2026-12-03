//! `exec`, `attach` and the internal `__daemon` and `__run-job` entry points.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use cachette_core::config::{HostConfig, RepoConfig, TaskConfig, TaskMode};
use cachette_core::duration::format_duration;
use cachette_core::protocol::{JobSpec, JobState, JobSummary, LineageSpec};
use cachette_exec::{
    Client, DaemonLaunch, DaemonOptions, ENV_HOST_CONFIG, ENV_STATE_DIR, WaitOutcome, run_daemon,
    run_job_guardian,
};
use uuid::Uuid;

use crate::cli::{AttachArgs, ExecArgs, StateArgs};
use crate::common::{
    EXIT_STILL_RUNNING, Host, find_repo_config, load_host, note, out, out_json, working_dir,
};

/// How `exec` reports the end of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Text,
    Json,
}

/// Name given to ad-hoc commands, which are not in `cachette.toml`.
const ADHOC_TASK: &str = "adhoc";

pub(crate) fn run(args: &ExecArgs) -> Result<ExitCode> {
    let cwd = working_dir(args.cwd.as_deref())?;
    let found = find_repo_config(&cwd)?;
    let repo_root = found
        .as_ref()
        .map_or_else(|| cwd.clone(), |(root, _)| root.clone());
    let repo_config = found.map_or_else(RepoConfig::default, |(_, config)| config);

    let (task_name, mut task) = resolve_task(args, &repo_config, &repo_root, &cwd)?;
    if let Some(slot) = &args.slot {
        task.slot.clone_from(slot);
    }
    if args.verify {
        task.verify_rate = 1.0;
    }
    let env = declared_env(&task);
    let lineage = lineage_of(args, &repo_config, &repo_root, &task_name);

    let mut host = load_host(&args.state)?;
    host.apply_server(&args.server, repo_config.server_url.as_deref())?;
    let client = client_for(&host)?;

    let spec = JobSpec {
        task_name,
        task,
        repo_root,
        env,
        lineage,
        no_cache: args.no_cache,
        watch_head: args.watch_head,
    };
    let format = if args.json {
        Format::Json
    } else {
        Format::Text
    };
    let submitted = client.submit_job(spec)?;
    let job_id = submitted.job_id;

    if let Some(wait_max) = args.wait_max {
        return match client.wait_job(job_id, wait_max)? {
            WaitOutcome::StillRunning(summary) => {
                report_still_running(&summary, wait_max, format)?;
                Ok(ExitCode::from(EXIT_STILL_RUNNING))
            }
            // `WaitOutcome::Finished`, and whatever a newer daemon adds that ends the job.
            _ => finish(&client, job_id, format),
        };
    }
    finish(&client, job_id, format)
}

/// Replays the logs of a finished or running job, then reports how it ended.
fn finish(client: &Client, job_id: Uuid, format: Format) -> Result<ExitCode> {
    let json = format == Format::Json;
    let summary = if json {
        client.attach_job(job_id, &mut io::sink(), &mut io::sink())?
    } else {
        client.attach_job(job_id, &mut io::stdout().lock(), &mut io::stderr().lock())?
    };
    if json {
        out_json(&summary)?;
    } else {
        note(&footer(&summary));
    }
    Ok(exit_code(&summary))
}

fn footer(summary: &JobSummary) -> String {
    let how = if summary.cache_hit {
        " (cache hit)"
    } else {
        ""
    };
    format!(
        "cachette: job {} {:?}{how} in {}",
        summary.job_id,
        summary.state,
        format_duration(Duration::from_millis(summary.elapsed_ms.max(1)))
    )
}

fn report_still_running(summary: &JobSummary, waited: Duration, format: Format) -> Result<()> {
    if format == Format::Json {
        return out_json(summary);
    }
    let position = summary
        .queue_pos
        .map_or_else(String::new, |pos| format!(", queue position {pos}"));
    let eta = summary.eta_ms.map_or_else(String::new, |ms| {
        format!(
            ", eta {}",
            format_duration(Duration::from_millis(ms.max(1)))
        )
    });
    out(&format!(
        "job {} is still {:?} after {}{position}{eta}",
        summary.job_id,
        summary.state,
        format_duration(waited)
    ))?;
    out(&format!(
        "follow it with: cachette attach {}",
        summary.job_id
    ))?;
    if !summary.tail.is_empty() {
        out("--- tail ---")?;
        out(summary.tail.trim_end())?;
    }
    Ok(())
}

/// The exit code of the job, or 1 when it has none (superseded, lost).
fn exit_code(summary: &JobSummary) -> ExitCode {
    let code = match (summary.exit_code, summary.state) {
        (Some(code), _) => code,
        (None, JobState::Succeeded | JobState::Cached) => 0,
        (None, _) => 1,
    };
    // A signal death is negative: report it the way a shell does.
    let code = if code < 0 {
        128_i32.saturating_add(-code)
    } else {
        code
    };
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

fn resolve_task(
    args: &ExecArgs,
    repo_config: &RepoConfig,
    repo_root: &Path,
    cwd: &Path,
) -> Result<(String, TaskConfig)> {
    match (&args.task, args.cmd.is_empty()) {
        (Some(_), false) => bail!("give a task name or a command after `--`, not both"),
        (Some(name), true) => {
            let task = repo_config.tasks.get(name).with_context(|| {
                let known: Vec<&str> = repo_config.tasks.keys().map(String::as_str).collect();
                if known.is_empty() {
                    format!("no task {name:?}: there is no cachette.toml with tasks here")
                } else {
                    format!("no task {name:?}; known tasks: {}", known.join(", "))
                }
            })?;
            Ok((name.clone(), task.clone()))
        }
        (None, false) => {
            let rel = cwd
                .strip_prefix(repo_root)
                .unwrap_or_else(|_| Path::new(""));
            let task = TaskConfig {
                mode: TaskMode::Run,
                cmd: args.cmd.clone(),
                cwd: if rel.as_os_str().is_empty() {
                    ".".to_owned()
                } else {
                    rel.to_string_lossy().into_owned()
                },
                ..TaskConfig::default()
            };
            Ok((ADHOC_TASK.to_owned(), task))
        }
        (None, true) => bail!(
            "give a task name or a command: `cachette exec <task>` or `cachette exec -- <cmd>`"
        ),
    }
}

/// The declared variables that are set in this process.
fn declared_env(task: &TaskConfig) -> BTreeMap<String, String> {
    task.env
        .iter()
        .chain(&task.sensitive_env)
        .filter_map(|name| std::env::var(name).ok().map(|value| (name.clone(), value)))
        .collect()
}

fn lineage_of(
    args: &ExecArgs,
    repo_config: &RepoConfig,
    repo_root: &Path,
    task_name: &str,
) -> Option<LineageSpec> {
    let lineage = args.lineage.clone()?;
    let repo = args.repo.clone().unwrap_or_else(|| {
        repo_root.file_name().map_or_else(
            || "repo".to_owned(),
            |name| name.to_string_lossy().into_owned(),
        )
    });
    Some(LineageSpec {
        repo,
        lineage,
        task: task_name.to_owned(),
        generation: args.generation?,
        protected_ref: args
            .git_ref
            .as_deref()
            .is_some_and(|git_ref| repo_config.is_protected_ref(git_ref)),
    })
}

/// A client that starts a daemon on demand, with the settings of this host.
fn client_for(host: &Host) -> Result<Client> {
    let launch = DaemonLaunch {
        cachette_bin: std::env::current_exe().context("cannot locate the cachette binary")?,
        envs: vec![(
            ENV_HOST_CONFIG.to_owned(),
            host.config_file_for_daemon()?
                .to_string_lossy()
                .into_owned(),
        )],
    };
    let client = Client::new(host.state_dir()).with_daemon_launch(launch);
    check_socket_path(&client.layout().daemon_socket())?;
    Ok(client)
}

/// `sun_path` is 104 bytes on macOS and the BSDs, 108 on Linux, both with the final NUL.
const SOCKET_PATH_MAX: usize = if cfg!(any(target_os = "linux", target_os = "android")) {
    107
} else {
    103
};

/// A socket path the OS would refuse makes the daemon fail to bind, silently: say so up front.
fn check_socket_path(socket: &Path) -> Result<()> {
    let length = socket.as_os_str().len();
    if length > SOCKET_PATH_MAX {
        bail!(
            "the state directory is too deep for a Unix socket ({length} bytes in {}, at most {SOCKET_PATH_MAX}): pass a shorter --state-dir",
            socket.display()
        );
    }
    Ok(())
}

pub(crate) fn attach(args: &AttachArgs) -> Result<ExitCode> {
    let host = load_host(&args.state)?;
    let client = Client::new(host.state_dir());
    let summary = client.attach_job(
        args.job_id,
        &mut io::stdout().lock(),
        &mut io::stderr().lock(),
    )?;
    Ok(exit_code(&summary))
}

/// The settings a re-executed `__daemon` or `__run-job` finds in its environment.
fn internal_state() -> StateArgs {
    StateArgs {
        state_dir: std::env::var_os(ENV_STATE_DIR).map(PathBuf::from),
        host_config: std::env::var_os(ENV_HOST_CONFIG).map(PathBuf::from),
    }
}

pub(crate) fn daemon() -> Result<()> {
    let host: HostConfig = load_host(&internal_state())?.config;
    let cachette_bin = std::env::current_exe().context("cannot locate the cachette binary")?;
    run_daemon(DaemonOptions { host, cachette_bin })?;
    Ok(())
}

pub(crate) fn run_job(job_id: Uuid) -> Result<()> {
    let state_dir = std::env::var_os(ENV_STATE_DIR)
        .map(PathBuf::from)
        .with_context(|| format!("{ENV_STATE_DIR} is not set"))?;
    run_job_guardian(&state_dir, job_id)?;
    Ok(())
}
