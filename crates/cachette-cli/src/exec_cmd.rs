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
use cachette_exec::job::EXIT_OUTPUTS_NOT_MATERIALIZED;
use cachette_exec::{
    Client, DaemonLaunch, DaemonOptions, ENV_HOST_CONFIG, ENV_STATE_DIR, WaitOutcome, run_daemon,
    run_job_guardian, spawn_detached_daemon,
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
    let env = task_env(&task);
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

/// The exit code of the job, which is `0` only when the job succeeded (or was served from the
/// cache) with its outputs in place.
///
/// The command may well have exited with `0` while the job failed: its outputs could not be
/// restored, or it was superseded. Such a job must never look successful to a script.
fn exit_code(summary: &JobSummary) -> ExitCode {
    let code = match (summary.state, summary.exit_code) {
        (JobState::Succeeded | JobState::Cached, code) => code.unwrap_or(0),
        (JobState::Failed, Some(0)) => EXIT_OUTPUTS_NOT_MATERIALIZED,
        (_, Some(code)) if code != 0 => code,
        (_, _) => 1,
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

/// The environment the job runs with, taken from this process.
///
/// `run` gets all of it, the daemon never lends its own: it was started by whichever client came
/// first. `check` and `build` only see their declared variables, which are part of their key.
fn task_env(task: &TaskConfig) -> BTreeMap<String, String> {
    if task.mode == TaskMode::Run {
        return std::env::vars_os()
            .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
            .collect();
    }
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

pub(crate) fn spawn_daemon() -> Result<()> {
    spawn_detached_daemon()?;
    Ok(())
}

pub(crate) fn run_job(job_id: Uuid) -> Result<()> {
    let state_dir = std::env::var_os(ENV_STATE_DIR)
        .map(PathBuf::from)
        .with_context(|| format!("{ENV_STATE_DIR} is not set"))?;
    run_job_guardian(&state_dir, job_id)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(state: JobState, exit_code: Option<i32>) -> JobSummary {
        JobSummary {
            job_id: Uuid::nil(),
            state,
            queue_pos: None,
            elapsed_ms: 1,
            eta_ms: None,
            exit_code,
            cache_hit: false,
            action_key: None,
            stdout_path: None,
            stderr_path: None,
            tail: String::new(),
        }
    }

    #[test]
    fn only_a_job_that_succeeded_or_hit_the_cache_exits_zero() {
        let zero = ExitCode::from(0);
        for state in [JobState::Succeeded, JobState::Cached] {
            assert_eq!(exit_code(&summary(state, Some(0))), zero);
            assert_eq!(exit_code(&summary(state, None)), zero);
        }
        // The command exited 0 but the job did not succeed: outputs refused, or superseded.
        for state in [
            JobState::Failed,
            JobState::Superseded,
            JobState::Running,
            JobState::Queued,
        ] {
            for code in [Some(0), None] {
                assert_ne!(exit_code(&summary(state, code)), zero, "{state:?} {code:?}");
            }
        }
        assert_eq!(
            exit_code(&summary(JobState::Failed, Some(0))),
            ExitCode::from(76)
        );
        assert_eq!(
            exit_code(&summary(
                JobState::Failed,
                Some(EXIT_OUTPUTS_NOT_MATERIALIZED)
            )),
            ExitCode::from(76)
        );
        assert_eq!(
            exit_code(&summary(JobState::Failed, Some(3))),
            ExitCode::from(3)
        );
        // A signal death is reported the way a shell does.
        assert_eq!(
            exit_code(&summary(JobState::Failed, Some(-9))),
            ExitCode::from(137)
        );
    }

    #[test]
    fn run_gets_the_whole_environment_and_other_modes_only_what_they_declare() {
        let run = TaskConfig {
            mode: TaskMode::Run,
            ..TaskConfig::default()
        };
        let env = task_env(&run);
        assert_eq!(env.get("PATH"), std::env::var("PATH").ok().as_ref());
        let check = TaskConfig {
            mode: TaskMode::Check,
            env: vec!["PATH".to_owned()],
            ..TaskConfig::default()
        };
        assert_eq!(task_env(&check).keys().collect::<Vec<_>>(), ["PATH"]);
    }
}
