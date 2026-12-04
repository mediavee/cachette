//! The command line: every subcommand and its flags.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytesize::ByteSize;
use cachette_core::duration::parse_duration;
use clap::{Args, Parser, Subcommand, ValueEnum};

/// Multi-protocol build and action cache with strict trust domains.
#[derive(Debug, Parser)]
#[command(name = "cachette", version, propagate_version = true)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Run the multi-protocol cache server
    Serve(ServeArgs),
    /// Run a task from `cachette.toml` with local and remote action caching
    Run(RunArgs),
    /// Write a starter `cachette.toml` for the project in the current directory
    Init(InitArgs),
    /// Print (or apply) client configuration for Gradle, sccache, Turborepo and Bazel
    Setup(SetupArgs),
    /// Explain the last cache miss of a task by diffing its two latest manifests
    Diagnose(DiagnoseArgs),
    /// Audit `cachette.toml`, local cache disk space, server connection and build anti-patterns
    Doctor(DoctorArgs),
    /// Delete the `swarm` entries of one author on the server
    PurgeAuthor(PurgeAuthorArgs),
    /// Trade a GitHub Actions OIDC token for a Cachette token
    OidcLogin(OidcLoginArgs),
}

/// Where the local action cache lives.
#[derive(Debug, Clone, Args)]
pub(crate) struct CacheArgs {
    /// Local action cache directory [default: `$XDG_CACHE_HOME/cachette` or `~/.cache/cachette`]
    #[arg(long, env = "CACHETTE_CACHE_DIR", value_name = "DIR")]
    pub(crate) cache_dir: Option<PathBuf>,
    /// Size cap of the local action cache, such as 10GiB
    #[arg(long, env = "CACHETTE_LOCAL_CACHE_MAX_SIZE", value_name = "SIZE", value_parser = size_arg)]
    pub(crate) cache_max_size: Option<u64>,
}

/// The remote cache server a command talks to.
#[derive(Debug, Clone, Args)]
pub(crate) struct ServerArgs {
    /// Cache server URL; overrides `cachette.toml`
    #[arg(long, env = "CACHETTE_SERVER", value_name = "URL")]
    pub(crate) server: Option<String>,
    /// Bearer token (prefer `--token-file` or `CACHETTE_TOKEN`: arguments show in `ps`)
    #[arg(
        long,
        env = "CACHETTE_TOKEN",
        value_name = "TOKEN",
        conflicts_with = "token_file",
        hide_env_values = true
    )]
    pub(crate) token: Option<String>,
    /// File holding the bearer token
    #[arg(long, env = "CACHETTE_TOKEN_FILE", value_name = "PATH")]
    pub(crate) token_file: Option<PathBuf>,
}

/// Parses `90s`, `1h30m`, ... for clap.
fn duration_arg(text: &str) -> Result<Duration, String> {
    parse_duration(text).map_err(|e| e.to_string())
}

/// Parses `20GiB`, `512MB` or a plain byte count for clap.
fn size_arg(text: &str) -> Result<u64, String> {
    text.parse::<ByteSize>().map(|size| size.as_u64())
}

#[derive(Debug, Args)]
pub(crate) struct RunArgs {
    /// Task name from `cachette.toml`
    #[arg(value_name = "TASK")]
    pub(crate) task: String,
    /// Skip the cache lookup and re-execute the task
    #[arg(long)]
    pub(crate) no_cache: bool,
    /// Re-execute cache hits to detect flaky or impure tasks
    #[arg(long)]
    pub(crate) verify: bool,
    /// Print one JSON summary instead of streaming task output
    #[arg(long)]
    pub(crate) json: bool,
    /// Directory of the repository to work in [default: current directory]
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    /// Stable host id hashed into non-`cross_host` action keys [default: OS hostname]
    #[arg(long, env = "CACHETTE_HOST_ID", value_name = "ID")]
    pub(crate) host_id: Option<String>,
    /// Maximum uncompressed size accepted when restoring a `build` archive [default: 512MiB]
    #[arg(long, env = "CACHETTE_MAX_EXTRACT_BYTES", value_name = "SIZE", value_parser = size_arg)]
    pub(crate) max_extract_bytes: Option<u64>,
    #[command(flatten)]
    pub(crate) server: ServerArgs,
    #[command(flatten)]
    pub(crate) cache: CacheArgs,
}

/// Durability of published cache objects.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum DurabilityArg {
    /// Sync files and directory entries before acknowledging writes
    Durable,
    /// Rely on startup reconciliation after a crash
    Fast,
}

#[derive(Debug, Args)]
pub(crate) struct ServeArgs {
    /// Server configuration file (TOML)
    #[arg(long, env = "CACHETTE_CONFIG", value_name = "PATH")]
    pub(crate) config: Option<PathBuf>,
    /// Address to listen on; port 0 picks a free port
    #[arg(long, env = "CACHETTE_LISTEN", value_name = "ADDR")]
    pub(crate) listen: Option<SocketAddr>,
    /// Directory of the cache
    #[arg(long, env = "CACHETTE_DATA_DIR", value_name = "DIR")]
    pub(crate) data_dir: Option<PathBuf>,
    /// Payload budget per tenant for the blessed tier, such as 20GiB
    #[arg(long, env = "CACHETTE_BLESSED_MAX_SIZE", value_name = "SIZE", value_parser = size_arg)]
    pub(crate) blessed_max_size: Option<u64>,
    /// Payload budget per tenant for the swarm tier, such as 10GiB
    #[arg(long, env = "CACHETTE_SWARM_MAX_SIZE", value_name = "SIZE", value_parser = size_arg)]
    pub(crate) swarm_max_size: Option<u64>,
    /// Free space kept in reserve on the volume, such as 1GiB
    #[arg(long, env = "CACHETTE_MIN_FREE_DISK", value_name = "SIZE", value_parser = size_arg)]
    pub(crate) min_free_disk: Option<u64>,
    /// TOML file with the `[[tokens]]` the server accepts; replaces the tokens of `--config`
    #[arg(long, env = "CACHETTE_TOKENS", value_name = "PATH")]
    pub(crate) tokens: Option<PathBuf>,
    /// Synchronization policy for published objects
    #[arg(long, env = "CACHETTE_DURABILITY", value_enum, value_name = "MODE")]
    pub(crate) durability: Option<DurabilityArg>,
    /// PEM certificate chain; serves HTTPS together with `--tls-key`
    #[arg(
        long,
        env = "CACHETTE_TLS_CERT",
        value_name = "PATH",
        requires = "tls_key"
    )]
    pub(crate) tls_cert: Option<PathBuf>,
    /// PEM private key of the certificate
    #[arg(
        long,
        env = "CACHETTE_TLS_KEY",
        value_name = "PATH",
        requires = "tls_cert"
    )]
    pub(crate) tls_key: Option<PathBuf>,
    /// TOML file with the GitHub OIDC policy; replaces `[oidc]` of `--config`
    #[arg(long, env = "CACHETTE_OIDC_CONFIG", value_name = "PATH")]
    pub(crate) oidc_config: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub(crate) struct InitArgs {
    /// Overwrite an existing `cachette.toml`
    #[arg(long)]
    pub(crate) force: bool,
}

#[derive(Debug, Args)]
#[expect(clippy::struct_excessive_bools, reason = "independent CLI flags")]
pub(crate) struct SetupArgs {
    /// Cache server URL
    #[arg(long, env = "CACHETTE_SERVER", value_name = "URL")]
    pub(crate) server: Option<String>,
    /// Environment variable that holds the token at build time
    #[arg(long, value_name = "VAR", default_value = "CACHETTE_TOKEN")]
    pub(crate) token_env: String,
    /// Configure Gradle's `HttpBuildCache`
    #[arg(long)]
    pub(crate) gradle: bool,
    /// Configure sccache's `WebDAV` backend
    #[arg(long)]
    pub(crate) sccache: bool,
    /// Configure Turborepo's remote cache
    #[arg(long)]
    pub(crate) turbo: bool,
    /// Configure Bazel's HTTP remote cache
    #[arg(long)]
    pub(crate) bazel: bool,
    /// Write the configuration (with a backup) instead of printing it
    #[arg(long)]
    pub(crate) apply: bool,
}

#[derive(Debug, Args)]
pub(crate) struct DoctorArgs {
    /// Cache server URL to probe [default: the one in `cachette.toml`]
    #[arg(long, env = "CACHETTE_SERVER", value_name = "URL")]
    pub(crate) server: Option<String>,
    /// Print JSON
    #[arg(long)]
    pub(crate) json: bool,
    /// Directory of the project to audit [default: current directory]
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    #[command(flatten)]
    pub(crate) cache: CacheArgs,
}

#[derive(Debug, Args)]
pub(crate) struct DiagnoseArgs {
    /// Task to explain [default: every task with history]
    #[arg(value_name = "TASK")]
    pub(crate) task: Option<String>,
    /// Print JSON
    #[arg(long)]
    pub(crate) json: bool,
    #[command(flatten)]
    pub(crate) cache: CacheArgs,
}

#[derive(Debug, Args)]
pub(crate) struct PurgeAuthorArgs {
    /// Author whose `swarm` entries are removed
    #[arg(long, value_name = "AUTHOR")]
    pub(crate) author: String,
    /// Only remove entries older than this, such as 24h
    #[arg(long, value_name = "DUR", value_parser = duration_arg)]
    pub(crate) older_than: Option<Duration>,
    /// Cache server URL
    #[arg(long, env = "CACHETTE_SERVER", value_name = "URL")]
    pub(crate) server: String,
    /// Admin token
    #[arg(
        long,
        env = "CACHETTE_TOKEN",
        value_name = "TOKEN",
        hide_env_values = true
    )]
    pub(crate) token: String,
}

#[derive(Debug, Args)]
pub(crate) struct OidcLoginArgs {
    /// Cache server URL
    #[arg(long, env = "CACHETTE_SERVER", value_name = "URL")]
    pub(crate) server: String,
    /// The GitHub OIDC JWT [default: requested from `ACTIONS_ID_TOKEN_REQUEST_URL`]
    #[arg(
        long,
        env = "CACHETTE_OIDC_JWT",
        value_name = "JWT",
        hide_env_values = true
    )]
    pub(crate) jwt: Option<String>,
    /// Fail unless the token belongs to this tenant (`github-<repository_id>`)
    #[arg(long, value_name = "TENANT")]
    pub(crate) tenant: Option<String>,
    /// `aud` claim to request from GitHub [default: the server URL]
    #[arg(long, value_name = "AUD")]
    pub(crate) audience: Option<String>,
    /// Print JSON instead of `key=value` lines
    #[arg(long)]
    pub(crate) json: bool,
}
