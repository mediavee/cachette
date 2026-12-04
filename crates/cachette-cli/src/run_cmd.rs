//! `cachette run <task>`: synchronous action execution with copy-on-write snapshot caching.

use std::collections::BTreeMap;
use std::io;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result};
use cachette_action::{
    ActionOutcome, ActionRunner, ActionSpec, DEFAULT_MAX_EXTRACTED_BYTES, RunOptions,
};
use cachette_core::config::{TaskConfig, detect_host_id};
use cachette_core::duration::format_duration;

use crate::cli::RunArgs;
use crate::common::{find_repo_config, note, out_json, resolve_cache, resolve_server, working_dir};

pub(crate) fn run(args: &RunArgs) -> Result<ExitCode> {
    let cwd = working_dir(args.cwd.as_deref())?;
    let (repo_root, repo_config) = find_repo_config(&cwd)?
        .context("no cachette.toml found in this directory or any parent; run `cachette init`")?;
    let task = repo_config.tasks.get(&args.task).with_context(|| {
        let known: Vec<&str> = repo_config.tasks.keys().map(String::as_str).collect();
        if known.is_empty() {
            format!("no task {:?}: cachette.toml defines no tasks", args.task)
        } else {
            format!("no task {:?}; known tasks: {}", args.task, known.join(", "))
        }
    })?;

    let (cache_dir, local_cache_max_bytes) = resolve_cache(&args.cache)?;
    let (server_url, token) = resolve_server(&args.server, repo_config.server_url.as_deref())?;
    let options = RunOptions {
        host_id: args.host_id.clone().unwrap_or_else(detect_host_id),
        cache_dir,
        local_cache_max_bytes,
        max_extract_bytes: args
            .max_extract_bytes
            .unwrap_or(DEFAULT_MAX_EXTRACTED_BYTES),
        server_url,
        token,
        no_cache: args.no_cache,
        verify: args.verify,
    };

    let spec = ActionSpec {
        task_name: args.task.clone(),
        task: task.clone(),
        repo_root,
        env: task_env(task),
    };
    let runner = ActionRunner::new(options);
    let outcome = if args.json {
        runner.run(&spec, &mut io::sink(), &mut io::sink())?
    } else {
        runner.run(&spec, &mut io::stdout(), &mut io::stderr())?
    };

    if args.json {
        out_json(&outcome)?;
    } else {
        note(&footer(&outcome));
    }
    Ok(exit_code(outcome.exit_code))
}

fn footer(outcome: &ActionOutcome) -> String {
    let how = if outcome.cache_hit {
        "cache hit"
    } else if outcome.exit_code == 0 {
        "succeeded"
    } else {
        "failed"
    };
    format!(
        "cachette: {} {how} ({}) in {}",
        outcome.task_name,
        &outcome.action_key.to_hex()[..12],
        format_duration(Duration::from_millis(outcome.duration_ms.max(1)))
    )
}

fn exit_code(code: i32) -> ExitCode {
    let code = if code < 0 {
        128_i32.saturating_add(-code)
    } else {
        code
    };
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

fn task_env(task: &TaskConfig) -> BTreeMap<String, String> {
    task.env
        .iter()
        .chain(&task.sensitive_env)
        .chain(&task.passthrough_env)
        .filter_map(|name| std::env::var(name).ok().map(|value| (name.clone(), value)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_translate_signals_like_a_shell() {
        assert_eq!(exit_code(0), ExitCode::from(0));
        assert_eq!(exit_code(76), ExitCode::from(76));
        assert_eq!(exit_code(-9), ExitCode::from(137));
    }

    #[test]
    fn task_env_collects_declared_and_passthrough_vars_only() {
        let task = TaskConfig {
            env: vec!["PATH".to_owned()],
            passthrough_env: vec!["HOME".to_owned()],
            ..TaskConfig::default()
        };
        let env = task_env(&task);
        assert!(env.contains_key("PATH"));
        assert!(env.len() <= 2);
    }
}
