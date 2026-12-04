//! Helpers shared by the subcommands: terminal output, host settings, server credentials.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use cachette_core::config::{HostConfig, RepoConfig};
use cachette_core::key::ContentHash;
use serde::Serialize;
use ureq::Agent;

use crate::cli::{ServerArgs, StateArgs};

/// Exit code of `exec --wait-max` when the job is still running (`EX_TEMPFAIL`).
pub(crate) const EXIT_STILL_RUNNING: u8 = 75;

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

/// Writes `path` unless it already holds exactly `bytes`.
pub(crate) fn write_if_changed(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    if fs::read(path).is_ok_and(|current| current == bytes) {
        return Ok(());
    }
    write_atomic(path, bytes, mode)
}

/// The settings of this host, and where they came from.
#[derive(Debug)]
pub(crate) struct Host {
    /// The effective settings, after the flags were applied.
    pub(crate) config: HostConfig,
    from_file: Option<(PathBuf, HostConfig)>,
}

/// `host.toml` of the user, when there is one.
fn default_host_file() -> Option<PathBuf> {
    config_dir()
        .ok()
        .map(|dir| dir.join("cachette").join("host.toml"))
        .filter(|path| path.is_file())
}

/// Loads `host.toml` (the flag, else the default location, else detected settings) and applies
/// the state directory override.
pub(crate) fn load_host(args: &StateArgs) -> Result<Host> {
    let file = args.host_config.clone().or_else(default_host_file);
    let (mut config, from_file) = match file {
        Some(path) => {
            let config = HostConfig::from_file(&path)
                .with_context(|| format!("invalid host config {}", path.display()))?;
            (config.clone(), Some((path, config)))
        }
        None => (HostConfig::default_detected(), None),
    };
    if let Some(dir) = &args.state_dir {
        config.state_dir = absolute(dir)?;
    }
    Ok(Host { config, from_file })
}

fn absolute(path: &Path) -> Result<PathBuf> {
    std::path::absolute(path).with_context(|| format!("cannot resolve {}", path.display()))
}

impl Host {
    /// Settings that did not come from a file.
    pub(crate) fn detected(config: HostConfig) -> Self {
        Self {
            config,
            from_file: None,
        }
    }

    pub(crate) fn state_dir(&self) -> &Path {
        &self.config.state_dir
    }

    /// A `host.toml` that carries the effective settings, for a daemon this process may start.
    ///
    /// The file the user wrote is used as is when no flag changed anything; otherwise the
    /// settings are written next to the state, where only this host reads them.
    pub(crate) fn config_file_for_daemon(&self) -> Result<PathBuf> {
        if let Some((path, original)) = &self.from_file
            && *original == self.config
        {
            return absolute(path);
        }
        let path = self.state_dir().join("host.effective.toml");
        let text = toml::to_string(&self.config).context("cannot serialize the host settings")?;
        write_if_changed(&path, text.as_bytes(), 0o600)?;
        Ok(path)
    }

    /// Points the settings at the server of the flags, falling back to `repo_server`.
    ///
    /// A token given by value goes to a private file, because a daemon only reads a path.
    pub(crate) fn apply_server(
        &mut self,
        args: &ServerArgs,
        repo_server: Option<&str>,
    ) -> Result<()> {
        if let Some(url) = &args.server {
            self.config.server_url = Some(url.clone());
        } else if self.config.server_url.as_deref().is_none_or(str::is_empty) {
            self.config.server_url = repo_server.map(str::to_owned);
        }
        if let Some(token) = &args.token {
            // Key the file by a hash of the token so concurrent repos with different tokens
            // sharing one host daemon never overwrite each other's credentials.
            let digest = ContentHash::of(token.as_bytes()).to_hex();
            let path = self
                .state_dir()
                .join("tokens")
                .join(format!("{}.token", &digest[..16]));
            write_if_changed(&path, format!("{token}\n").as_bytes(), 0o600)?;
            self.config.token_file = Some(path);
        } else if let Some(path) = &args.token_file {
            self.config.token_file = Some(absolute(path)?);
        }
        Ok(())
    }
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
    fn the_shipped_host_example_is_valid() {
        let host =
            HostConfig::from_toml_str(include_str!("../../../contrib/host.example.toml")).unwrap();
        assert_eq!(host.slots["heavy"], 2);
    }

    #[test]
    fn urls_join_with_one_slash() {
        assert_eq!(join_url("http://h:1/", "/healthz"), "http://h:1/healthz");
        assert_eq!(join_url("http://h:1", "healthz"), "http://h:1/healthz");
    }
}
