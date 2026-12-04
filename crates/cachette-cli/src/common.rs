//! Helpers shared by the subcommands: terminal output, cache path resolution, and HTTP client.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use cachette_action::DEFAULT_LOCAL_CACHE_MAX_BYTES;
use cachette_core::config::{RepoConfig, default_cache_dir};
use serde::Serialize;
use ureq::Agent;

use crate::cli::{CacheArgs, ServerArgs};

const REPO_CONFIG: &str = "cachette.toml";

/// Prints one line on standard output and flushes it.
pub(crate) fn out(text: &str) -> Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{text}")?;
    stdout.flush()?;
    Ok(())
}

/// Prints one line of diagnostics on standard error; there is nobody to tell if it fails.
pub(crate) fn note(text: &str) {
    let _ = writeln!(io::stderr().lock(), "{text}");
}

/// Prints a value as pretty JSON on standard output.
pub(crate) fn out_json<T: Serialize>(value: &T) -> Result<()> {
    out(&serde_json::to_string_pretty(value)?)
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

pub(crate) fn home_dir() -> Result<PathBuf> {
    env_path("HOME").context("HOME is not set")
}

/// `$XDG_CONFIG_HOME` or `~/.config`.
pub(crate) fn config_dir() -> Result<PathBuf> {
    match env_path("XDG_CONFIG_HOME") {
        Some(dir) => Ok(dir),
        None => Ok(home_dir()?.join(".config")),
    }
}

/// Resolves the local action cache directory and size budget.
pub(crate) fn resolve_cache(args: &CacheArgs) -> Result<(PathBuf, u64)> {
    let dir = match &args.cache_dir {
        Some(path) => std::path::absolute(path)
            .with_context(|| format!("cannot resolve {}", path.display()))?,
        None => default_cache_dir(),
    };
    let max_bytes = args.cache_max_size.unwrap_or(DEFAULT_LOCAL_CACHE_MAX_BYTES);
    Ok((dir, max_bytes))
}

/// Resolves the remote server URL and bearer token from CLI flags / env / `cachette.toml`.
pub(crate) fn resolve_server(
    args: &ServerArgs,
    repo_server: Option<&str>,
) -> Result<(Option<String>, Option<String>)> {
    let url = args
        .server
        .clone()
        .or_else(|| repo_server.map(str::to_owned))
        .filter(|url| !url.is_empty());
    let token = if let Some(token) = &args.token {
        Some(token.clone())
    } else if let Some(path) = &args.token_file {
        let text = fs::read_to_string(path)
            .with_context(|| format!("cannot read token file {}", path.display()))?;
        let trimmed = text.trim().to_owned();
        (!trimmed.is_empty()).then_some(trimmed)
    } else {
        None
    };
    Ok((url, token))
}

/// Writes `bytes` to `path` through a temporary file in the same directory, so a reader never
/// sees half of it. `mode` is the Unix permission of the result.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let temporary = dir.join(format!(".{}.{}.tmp", file_name(path), std::process::id()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(mode)
        .open(&temporary)
        .with_context(|| format!("cannot write {}", temporary.display()))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path).with_context(|| format!("cannot replace {}", path.display()))
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
}

/// Looks for `cachette.toml` in `start` and its parents.
pub(crate) fn find_repo_config(start: &Path) -> Result<Option<(PathBuf, RepoConfig)>> {
    for dir in start.ancestors() {
        let path = dir.join(REPO_CONFIG);
        if path.is_file() {
            let config = RepoConfig::from_file(&path)
                .with_context(|| format!("invalid {}", path.display()))?;
            return Ok(Some((dir.to_path_buf(), config)));
        }
    }
    Ok(None)
}

/// The directory a command works in: the flag, else the current directory, canonicalized.
pub(crate) fn working_dir(flag: Option<&Path>) -> Result<PathBuf> {
    let dir = match flag {
        Some(dir) => dir.to_path_buf(),
        None => std::env::current_dir().context("cannot read the current directory")?,
    };
    dir.canonicalize()
        .with_context(|| format!("cannot open {}", dir.display()))
}

/// An HTTP agent for one-shot calls: statuses are answers, not errors.
pub(crate) fn http_agent(timeout: Duration) -> Agent {
    Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(5)))
        .timeout_global(Some(timeout))
        .http_status_as_error(false)
        .build()
        .into()
}

/// `base` and `path` joined with exactly one slash.
pub(crate) fn join_url(base: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_join_with_one_slash() {
        assert_eq!(join_url("http://h:1/", "/healthz"), "http://h:1/healthz");
        assert_eq!(join_url("http://h:1", "healthz"), "http://h:1/healthz");
    }
}
