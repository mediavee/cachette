//! `cachette serve`: configuration layering, the Tokio runtime and graceful shutdown.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use bytesize::ByteSize;
use cachette_core::auth::OidcPolicy;
use cachette_core::duration::parse_duration;
use cachette_server::{ServerConfig, ServerHandle, TlsConfig, TokenConfig};
use cachette_store::Durability;
use serde::Deserialize;
use tokio::runtime::Builder;
use tokio::signal::unix::{SignalKind, signal};
use tracing::warn;
use tracing_subscriber::EnvFilter;

use crate::cli::{DurabilityArg, ServeArgs};
use crate::common::out;

/// A size as a number of bytes or text such as `"20GiB"`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum Size {
    Bytes(u64),
    Text(String),
}

impl Size {
    fn bytes(&self) -> Result<u64> {
        match self {
            Self::Bytes(bytes) => Ok(*bytes),
            Self::Text(text) => text
                .parse::<ByteSize>()
                .map(|size| size.as_u64())
                .map_err(|e| anyhow::anyhow!("invalid size {text:?}: {e}")),
        }
    }
}

/// A duration as seconds or text such as `"30s"`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum Span {
    Secs(u64),
    Text(String),
}

impl Span {
    fn duration(&self) -> Result<Duration> {
        match self {
            Self::Secs(secs) => Ok(Duration::from_secs(*secs)),
            Self::Text(text) => Ok(parse_duration(text)?),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DurabilityName {
    Durable,
    Fast,
}

/// The `--config` file: the same settings as the flags, with readable sizes and durations.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileConfig {
    listen: Option<SocketAddr>,
    data_dir: Option<PathBuf>,
    blessed_max_size: Option<Size>,
    swarm_max_size: Option<Size>,
    max_object_size: Option<Size>,
    min_free_disk: Option<Size>,
    swarm_author_quota: Option<Size>,
    max_inflight_bytes: Option<Size>,
    swarm_default_ttl: Option<Span>,
    request_timeout: Option<Span>,
    durability: Option<DurabilityName>,
    io_concurrency: Option<usize>,
    max_connections: Option<usize>,
    max_concurrent_transfers: Option<usize>,
    tokens: Vec<TokenConfig>,
    oidc: Option<OidcPolicy>,
    tls: Option<TlsConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TokensFile {
    tokens: Vec<TokenConfig>,
}

fn read_toml<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("invalid {}", path.display()))
}

/// Defaults, then the file; the environment and the flags were already merged by clap.
fn build_config(args: &ServeArgs) -> Result<ServerConfig> {
    let file: FileConfig = match &args.config {
        Some(path) => read_toml(path)?,
        None => FileConfig::default(),
    };
    let mut config = ServerConfig::default();
    let store = &mut config.store;

    let size = |flag: Option<u64>, file: &Option<Size>| -> Result<Option<u64>> {
        match flag {
            Some(bytes) => Ok(Some(bytes)),
            None => file.as_ref().map(Size::bytes).transpose(),
        }
    };
    if let Some(addr) = args.listen.or(file.listen) {
        config.listen_addr = addr;
    }
    if let Some(dir) = args.data_dir.clone().or(file.data_dir) {
        store.data_dir = dir;
    }
    if let Some(bytes) = size(args.blessed_max_size, &file.blessed_max_size)? {
        store.blessed_max_size = bytes;
    }
    if let Some(bytes) = size(args.swarm_max_size, &file.swarm_max_size)? {
        store.swarm_max_size = bytes;
    }
    if let Some(bytes) = size(args.min_free_disk, &file.min_free_disk)? {
        store.min_free_disk = bytes;
    }
    if let Some(bytes) = size(None, &file.max_object_size)? {
        store.max_object_size = bytes;
    }
    if let Some(bytes) = size(None, &file.swarm_author_quota)? {
        store.swarm_author_quota = bytes;
    }
    if let Some(bytes) = size(None, &file.max_inflight_bytes)? {
        store.max_inflight_bytes = bytes;
    }
    if let Some(span) = &file.swarm_default_ttl {
        store.swarm_default_ttl = span.duration()?;
    }
    if let Some(value) = file.io_concurrency {
        store.io_concurrency = value;
    }
    store.durability = match (args.durability, file.durability) {
        (Some(DurabilityArg::Durable), _) | (None, Some(DurabilityName::Durable)) => {
            Durability::Durable
        }
        (Some(DurabilityArg::Fast), _) | (None, Some(DurabilityName::Fast)) => Durability::Fast,
        (None, None) => store.durability,
    };

    if let Some(span) = &file.request_timeout {
        config.request_timeout = span.duration()?;
    }
    if let Some(value) = file.max_connections {
        config.max_connections = value;
    }
    if let Some(value) = file.max_concurrent_transfers {
        config.max_concurrent_transfers = value;
    }

    config.tokens = match &args.tokens {
        Some(path) => read_toml::<TokensFile>(path)?.tokens,
        None => file.tokens,
    };
    config.oidc = match &args.oidc_config {
        Some(path) => Some(read_toml(path)?),
        None => file.oidc,
    };
    config.tls = match (&args.tls_cert, &args.tls_key) {
        (Some(cert_path), Some(key_path)) => Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
        }),
        _ => file.tls,
    };
    Ok(config)
}

fn init_tracing() {
    let filter = EnvFilter::try_from_env("CACHETTE_LOG")
        .or_else(|_| EnvFilter::try_from_default_env())
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if std::env::var("CACHETTE_LOG_FORMAT").is_ok_and(|format| format == "json") {
        builder.json().init();
    } else {
        builder.init();
    }
}

pub(crate) fn run(args: &ServeArgs) -> Result<()> {
    let config = build_config(args)?;
    init_tracing();
    if config.tokens.is_empty() && config.oidc.is_none() {
        warn!("no token and no OIDC policy configured: every request will be refused");
    }
    let scheme = if config.tls.is_some() {
        "https"
    } else {
        "http"
    };

    let runtime = Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("cannot start the async runtime")?;
    runtime.block_on(async {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let server = ServerHandle::start(config).await?;
        // The first line, flushed: tests and supervisors read the bound address from it.
        out(&format!("listening {scheme}://{}", server.local_addr()))?;
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        server.shutdown().await?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};

    fn config_of(args: &[&str]) -> Result<ServerConfig> {
        let line = ["cachette", "serve"]
            .into_iter()
            .chain(args.iter().copied());
        match Cli::try_parse_from(line)?.command {
            Command::Serve(serve) => build_config(&serve),
            other => anyhow::bail!("not a serve command: {other:?}"),
        }
    }

    #[test]
    fn the_shipped_example_is_valid() {
        let file: FileConfig = toml::from_str(include_str!(
            "../../../contrib/cachette-server.example.toml"
        ))
        .unwrap();
        assert_eq!(file.tokens.len(), 2);
        assert_eq!(file.data_dir.unwrap(), PathBuf::from("/var/lib/cachette"));
    }

    #[test]
    fn flags_override_the_file_which_overrides_the_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("server.toml");
        std::fs::write(
            &file,
            "listen = \"127.0.0.1:1111\"\nblessed_max_size = \"2GiB\"\nswarm_max_size = 7\n",
        )
        .unwrap();
        let file = file.to_str().unwrap();

        let config = config_of(&["--config", file]).unwrap();
        assert_eq!(config.listen_addr.port(), 1111);
        assert_eq!(config.store.blessed_max_size, 2 * 1024 * 1024 * 1024);
        assert_eq!(config.store.swarm_max_size, 7);

        let config = config_of(&[
            "--config",
            file,
            "--listen",
            "127.0.0.1:2222",
            "--swarm-max-size",
            "1KiB",
        ])
        .unwrap();
        assert_eq!(config.listen_addr.port(), 2222);
        assert_eq!(config.store.swarm_max_size, 1024);
        assert_eq!(config.store.blessed_max_size, 2 * 1024 * 1024 * 1024);

        assert_eq!(
            config_of(&[]).unwrap().store.blessed_max_size,
            cachette_store::StoreConfig::default().blessed_max_size
        );
    }

    #[test]
    fn an_unknown_key_stops_the_server() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("server.toml");
        std::fs::write(&file, "lisen = \"127.0.0.1:1\"\n").unwrap();
        assert!(config_of(&["--config", file.to_str().unwrap()]).is_err());
    }
}
