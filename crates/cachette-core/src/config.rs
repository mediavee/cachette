//! `cachette.toml` (per repository) and `host.toml` (per machine).

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use globset::{Glob, GlobBuilder, GlobSetBuilder};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::CoreError;
use crate::key::{validate_output_roots, validate_rel_path};

/// The only `cachette.toml` schema version this crate understands.
pub const CONFIG_VERSION: u32 = 1;

/// How `cachette exec` treats a task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskMode {
    /// Slot, detached execution and cancellation; never cached, never deduplicated.
    #[default]
    Run,
    /// Pure verdict: `exit == 0` is cached and concurrent runs are deduplicated.
    Check,
    /// Like `check`, plus declared `outputs` archived and restored.
    Build,
}

impl TaskMode {
    /// Stable lowercase name, also hashed into action keys.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Check => "check",
            Self::Build => "build",
        }
    }
}

/// Where a cacheable task runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IsolationMode {
    /// On an immutable snapshot of the declared inputs: immune to the worktree changing mid-run.
    #[default]
    Snapshot,
    /// Directly in the worktree: the task degrades to `run` semantics (no cache).
    InPlace,
}

/// Whether results may be shared between hosts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CrossHostSharing {
    /// The host id is part of the action key.
    #[default]
    Disabled,
    /// Only `os`, `arch` and `libc` are part of the action key.
    Enabled,
}

/// Whether a newer generation may kill a running job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum InterruptPolicy {
    /// Superseding kills the job once its last subscriber leaves.
    #[default]
    Allowed,
    /// The job always runs to completion.
    Protected,
}

/// An enum that TOML may spell as a boolean (`isolated = true`) or by name.
trait FlagEnum: Sized {
    const EXPECTED: &'static str;
    /// Value of `true`.
    const ON: Self;
    /// Value of `false`.
    const OFF: Self;
    fn from_name(name: &str) -> Option<Self>;
}

impl FlagEnum for IsolationMode {
    const EXPECTED: &'static str = "true, false, \"snapshot\" or \"in_place\"";

    const ON: Self = Self::Snapshot;
    const OFF: Self = Self::InPlace;

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "snapshot" => Some(Self::Snapshot),
            "in_place" => Some(Self::InPlace),
            _ => None,
        }
    }
}

impl FlagEnum for CrossHostSharing {
    const EXPECTED: &'static str = "true, false, \"enabled\" or \"disabled\"";

    const ON: Self = Self::Enabled;
    const OFF: Self = Self::Disabled;

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "enabled" => Some(Self::Enabled),
            "disabled" => Some(Self::Disabled),
            _ => None,
        }
    }
}

impl FlagEnum for InterruptPolicy {
    const EXPECTED: &'static str = "true, false, \"allowed\" or \"protected\"";

    const ON: Self = Self::Allowed;
    const OFF: Self = Self::Protected;

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "allowed" => Some(Self::Allowed),
            "protected" => Some(Self::Protected),
            _ => None,
        }
    }
}

fn flag_or_name<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: FlagEnum,
{
    struct FlagVisitor<T>(PhantomData<T>);

    impl<T: FlagEnum> Visitor<'_> for FlagVisitor<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(T::EXPECTED)
        }

        fn visit_bool<E: de::Error>(self, flag: bool) -> Result<T, E> {
            Ok(if flag { T::ON } else { T::OFF })
        }

        fn visit_str<E: de::Error>(self, name: &str) -> Result<T, E> {
            T::from_name(name).ok_or_else(|| E::invalid_value(de::Unexpected::Str(name), &self))
        }
    }

    deserializer.deserialize_any(FlagVisitor(PhantomData))
}

/// One task of `cachette.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskConfig {
    /// Execution mode.
    pub mode: TaskMode,
    /// The command as an argument vector; it is never run through a shell.
    pub cmd: Vec<String>,
    /// Working directory relative to the repository root.
    pub cwd: String,
    /// Paths or globs hashed into the action key.
    pub inputs: Vec<String>,
    /// Directory roots archived and restored by `build` tasks.
    pub outputs: Vec<String>,
    /// Names of environment variables passed to the task and hashed into the key.
    pub env: Vec<String>,
    /// Environment variables like `env` whose values are redacted in diagnostics.
    pub sensitive_env: Vec<String>,
    /// Environment variables forwarded to the task without affecting the action key
    /// (for example `PATH`, `HOME`, `CARGO_HOME`, `TMPDIR`).
    pub passthrough_env: Vec<String>,
    /// Named commands whose output is hashed into the key (for example `rustc --version`).
    pub probes: BTreeMap<String, Vec<String>>,
    /// Name of the host slot pool the task takes capacity from.
    pub slot: String,
    /// CPU cores the task occupies in its slot.
    pub weight_cores: u32,
    /// Memory the task occupies in its slot, in MiB; zero means not accounted.
    pub weight_mem_mib: u64,
    /// `isolated = true` or `"snapshot"` runs on a snapshot of the inputs.
    #[serde(deserialize_with = "flag_or_name")]
    pub isolated: IsolationMode,
    /// `cross_host = true` or `"enabled"` shares results between hosts.
    #[serde(deserialize_with = "flag_or_name")]
    pub cross_host: CrossHostSharing,
    /// `interruptible = false` or `"protected"` stops a newer generation from killing the job.
    #[serde(deserialize_with = "flag_or_name")]
    pub interruptible: InterruptPolicy,
    /// Fraction of cache hits re-executed to catch impure tasks, in `0.0..=1.0`.
    pub verify_rate: f64,
}

impl Default for TaskConfig {
    fn default() -> Self {
        Self {
            mode: TaskMode::default(),
            cmd: Vec::new(),
            cwd: ".".to_owned(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            env: Vec::new(),
            sensitive_env: Vec::new(),
            passthrough_env: Vec::new(),
            probes: BTreeMap::new(),
            slot: "default".to_owned(),
            weight_cores: 1,
            weight_mem_mib: 0,
            isolated: IsolationMode::default(),
            cross_host: CrossHostSharing::default(),
            interruptible: InterruptPolicy::default(),
            verify_rate: 0.0,
        }
    }
}

impl TaskConfig {
    /// Whether results of this task may be cached: a pure mode on an isolated snapshot.
    pub fn is_cacheable(&self) -> bool {
        self.mode != TaskMode::Run && self.isolated == IsolationMode::Snapshot
    }

    /// Checks every rule of one task; `name` only labels the error.
    pub fn validate(&self, name: &str) -> Result<(), CoreError> {
        let invalid = |detail: &str| CoreError::InvalidConfig(format!("task {name:?}: {detail}"));
        let path_err = |e: CoreError| invalid(&e.to_string());
        if self.cmd.first().is_none_or(String::is_empty) {
            return Err(invalid("`cmd` needs a non-empty program name"));
        }
        validate_rel_path(&self.cwd).map_err(path_err)?;
        for input in &self.inputs {
            validate_rel_path(input).map_err(path_err)?;
            Glob::new(input).map_err(|e| invalid(&format!("input {input:?}: {e}")))?;
        }
        validate_output_roots(&self.outputs, &self.inputs).map_err(path_err)?;
        match self.mode {
            TaskMode::Run => {}
            TaskMode::Check => {
                if self.inputs.is_empty() {
                    return Err(invalid("`check` tasks need non-empty `inputs`"));
                }
            }
            TaskMode::Build => {
                if self.inputs.is_empty() {
                    return Err(invalid("`build` tasks need non-empty `inputs`"));
                }
                if self.outputs.is_empty() {
                    return Err(invalid("`build` tasks need non-empty `outputs`"));
                }
            }
        }
        for var in self
            .env
            .iter()
            .chain(&self.sensitive_env)
            .chain(&self.passthrough_env)
        {
            if !is_env_name(var) {
                return Err(invalid(&format!(
                    "{var:?} is not a valid environment variable name"
                )));
            }
        }
        let hashed: HashSet<&str> = self
            .env
            .iter()
            .chain(&self.sensitive_env)
            .map(String::as_str)
            .collect();
        if let Some(var) = self.env.iter().find(|var| self.sensitive_env.contains(var)) {
            return Err(invalid(&format!(
                "variable {var:?} cannot appear in both `env` and `sensitive_env`"
            )));
        }
        if let Some(var) = self
            .passthrough_env
            .iter()
            .find(|var| hashed.contains(var.as_str()))
        {
            return Err(invalid(&format!(
                "variable {var:?} cannot appear in both `passthrough_env` and `env`/`sensitive_env`"
            )));
        }
        for (probe, argv) in &self.probes {
            if probe.is_empty() || argv.first().is_none_or(String::is_empty) {
                return Err(invalid(&format!(
                    "probe {probe:?} needs a name and a command"
                )));
            }
        }
        if self.slot.is_empty() {
            return Err(invalid("`slot` must not be empty"));
        }
        if self.weight_cores == 0 {
            return Err(invalid("`weight_cores` must be at least 1"));
        }
        if !(0.0..=1.0).contains(&self.verify_rate) {
            return Err(invalid("`verify_rate` must be within 0.0..=1.0"));
        }
        Ok(())
    }
}

fn is_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_task_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

const fn default_config_version() -> u32 {
    CONFIG_VERSION
}

fn default_protected_refs() -> Vec<String> {
    ["main", "master", "release/*"].map(str::to_owned).to_vec()
}

/// The repository file `cachette.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoConfig {
    /// Schema version; must be [`CONFIG_VERSION`].
    #[serde(default = "default_config_version")]
    pub version: u32,
    /// Cache server URL, when the repository shares results.
    #[serde(default)]
    pub server_url: Option<String>,
    /// Ref globs that running jobs of are never cancelled by default.
    #[serde(default = "default_protected_refs")]
    pub protected_refs: Vec<String>,
    /// Tasks by name.
    #[serde(default)]
    pub tasks: BTreeMap<String, TaskConfig>,
}

impl Default for RepoConfig {
    fn default() -> Self {
        Self {
            version: CONFIG_VERSION,
            server_url: None,
            protected_refs: default_protected_refs(),
            tasks: BTreeMap::new(),
        }
    }
}

impl RepoConfig {
    /// Parses and validates a `cachette.toml` document.
    pub fn from_toml_str(text: &str) -> Result<Self, CoreError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Reads, parses and validates a `cachette.toml` file.
    pub fn from_file(path: &Path) -> Result<Self, CoreError> {
        Self::from_toml_str(&read_file(path)?)
    }

    /// Checks the version, ref patterns and every task.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.version != CONFIG_VERSION {
            return Err(CoreError::InvalidConfig(format!(
                "unsupported version {}, expected {CONFIG_VERSION}",
                self.version
            )));
        }
        for pattern in &self.protected_refs {
            ref_glob(pattern).map_err(|e| {
                CoreError::InvalidConfig(format!("protected ref pattern {pattern:?}: {e}"))
            })?;
        }
        for (name, task) in &self.tasks {
            if !is_task_name(name) {
                return Err(CoreError::InvalidConfig(format!(
                    "task name {name:?} must be 1-64 characters of a-z, A-Z, 0-9, '_', '-' or '.'"
                )));
            }
            task.validate(name)?;
        }
        Ok(())
    }

    /// Whether `git_ref` (a short name such as `release/1.2`) matches `protected_refs`.
    ///
    /// `*` does not cross `/`, so `release/*` covers `release/1.2` but not `release/1/x`.
    pub fn is_protected_ref(&self, git_ref: &str) -> bool {
        let mut builder = GlobSetBuilder::new();
        for pattern in &self.protected_refs {
            if let Ok(glob) = ref_glob(pattern) {
                builder.add(glob);
            }
        }
        builder.build().is_ok_and(|set| set.is_match(git_ref))
    }
}

fn ref_glob(pattern: &str) -> Result<Glob, globset::Error> {
    GlobBuilder::new(pattern).literal_separator(true).build()
}

fn read_file(path: &Path) -> Result<String, CoreError> {
    fs::read_to_string(path).map_err(|source| CoreError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// The per-machine file `~/.config/cachette/host.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// Stable name of this machine, hashed into non-shared action keys.
    #[serde(default = "detect_host_id")]
    pub host_id: String,
    /// CPU cores the supervisor may hand out.
    #[serde(default = "detect_max_cores")]
    pub max_cores: u32,
    /// Memory the supervisor may hand out, in MiB.
    #[serde(default = "default_mem_mib")]
    pub max_mem_mib: u64,
    /// Capacity of each named slot pool, in weight units.
    #[serde(default = "default_slots")]
    pub slots: BTreeMap<String, u32>,
    /// Where jobs, logs, the lock files and the local action cache live.
    #[serde(default = "detect_state_dir")]
    pub state_dir: PathBuf,
    /// Size cap of the local action cache.
    #[serde(default = "default_local_cache_max_bytes")]
    pub local_cache_max_bytes: u64,
    /// Seconds between SIGTERM and SIGKILL of a cancelled job.
    #[serde(default = "default_grace_period_secs")]
    pub grace_period_secs: u64,
    /// How long finished job directories (`jobs/<id>`) stay on disk before pruning, in seconds.
    #[serde(default = "default_job_retention_secs")]
    pub job_retention_secs: u64,
    /// Maximum number of finished job directories kept on disk.
    #[serde(default = "default_max_retained_jobs")]
    pub max_retained_jobs: usize,
    /// Maximum uncompressed size accepted when restoring a `build` outputs archive, in bytes.
    #[serde(default = "default_max_extract_bytes")]
    pub max_extract_bytes: u64,
    /// Default cache server URL.
    #[serde(default)]
    pub server_url: Option<String>,
    /// File holding the server token.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self::default_detected()
    }
}

const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;
const DEFAULT_GRACE_PERIOD_SECS: u64 = 10;
const DEFAULT_JOB_RETENTION_SECS: u64 = 7 * 24 * 3600;
const DEFAULT_MAX_RETAINED_JOBS: usize = 512;
const DEFAULT_MAX_EXTRACT_BYTES: u64 = 512 * 1024 * 1024;
/// Used when the memory of the machine cannot be read.
const FALLBACK_MEM_MIB: u64 = 4096;

fn detect_max_cores() -> u32 {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .try_into()
        .unwrap_or(u32::MAX)
}

fn default_mem_mib() -> u64 {
    detect_mem_mib().unwrap_or(FALLBACK_MEM_MIB)
}

fn default_slots() -> BTreeMap<String, u32> {
    BTreeMap::from([("default".to_owned(), detect_max_cores())])
}

const fn default_local_cache_max_bytes() -> u64 {
    DEFAULT_LOCAL_CACHE_MAX_BYTES
}

const fn default_grace_period_secs() -> u64 {
    DEFAULT_GRACE_PERIOD_SECS
}

const fn default_job_retention_secs() -> u64 {
    DEFAULT_JOB_RETENTION_SECS
}

const fn default_max_retained_jobs() -> usize {
    DEFAULT_MAX_RETAINED_JOBS
}

const fn default_max_extract_bytes() -> u64 {
    DEFAULT_MAX_EXTRACT_BYTES
}

impl HostConfig {
    /// A configuration derived from this machine: one `default` slot pool covering all cores.
    ///
    /// Probing is best effort and never fails: memory falls back to 4 GiB and the host id to
    /// `localhost` when the machine cannot be queried.
    pub fn default_detected() -> Self {
        let max_cores = detect_max_cores();
        Self {
            host_id: detect_host_id(),
            max_cores,
            max_mem_mib: default_mem_mib(),
            slots: BTreeMap::from([("default".to_owned(), max_cores)]),
            state_dir: detect_state_dir(),
            local_cache_max_bytes: DEFAULT_LOCAL_CACHE_MAX_BYTES,
            grace_period_secs: DEFAULT_GRACE_PERIOD_SECS,
            job_retention_secs: DEFAULT_JOB_RETENTION_SECS,
            max_retained_jobs: DEFAULT_MAX_RETAINED_JOBS,
            max_extract_bytes: DEFAULT_MAX_EXTRACT_BYTES,
            server_url: None,
            token_file: None,
        }
    }

    /// Parses and validates a `host.toml` document; omitted keys take detected defaults.
    pub fn from_toml_str(text: &str) -> Result<Self, CoreError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Reads, parses and validates a `host.toml` file.
    pub fn from_file(path: &Path) -> Result<Self, CoreError> {
        Self::from_toml_str(&read_file(path)?)
    }

    /// Checks that the capacities are usable.
    pub fn validate(&self) -> Result<(), CoreError> {
        let invalid = |detail: &str| CoreError::InvalidConfig(format!("host: {detail}"));
        if self.host_id.trim().is_empty() {
            return Err(invalid("`host_id` must not be empty"));
        }
        if self.max_cores == 0 {
            return Err(invalid("`max_cores` must be at least 1"));
        }
        if self.max_mem_mib == 0 {
            return Err(invalid("`max_mem_mib` must be at least 1"));
        }
        if self.slots.is_empty() {
            return Err(invalid("`slots` needs at least one pool"));
        }
        if let Some((name, _)) = self
            .slots
            .iter()
            .find(|(name, capacity)| name.is_empty() || **capacity == 0)
        {
            return Err(invalid(&format!(
                "slot pool {name:?} needs a name and a capacity of at least 1"
            )));
        }
        if self.state_dir.as_os_str().is_empty() {
            return Err(invalid("`state_dir` must not be empty"));
        }
        if self.max_retained_jobs == 0 {
            return Err(invalid("`max_retained_jobs` must be at least 1"));
        }
        if self.max_extract_bytes == 0 {
            return Err(invalid("`max_extract_bytes` must be at least 1"));
        }
        Ok(())
    }
}

fn first_line(bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    let line = text.lines().next()?.trim();
    (!line.is_empty()).then(|| line.to_owned())
}

fn detect_host_id() -> String {
    let uname = rustix::system::uname();
    if let Some(name) = first_line(uname.nodename().to_bytes()) {
        return name;
    }
    fs::read("/etc/hostname")
        .ok()
        .and_then(|bytes| first_line(&bytes))
        .unwrap_or_else(|| "localhost".to_owned())
}

fn detect_mem_mib() -> Option<u64> {
    static MEM_MIB: OnceLock<Option<u64>> = OnceLock::new();
    *MEM_MIB.get_or_init(probe_mem_mib)
}

fn probe_mem_mib() -> Option<u64> {
    if let Ok(meminfo) = fs::read_to_string("/proc/meminfo") {
        let kib: u64 = meminfo
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?
            .split_whitespace()
            .next()?
            .parse()
            .ok()?;
        return Some(kib / 1024);
    }
    let out = Command::new("sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()
        .filter(|out| out.status.success())?;
    let bytes: u64 = first_line(&out.stdout)?.parse().ok()?;
    Some(bytes / (1024 * 1024))
}

fn detect_state_dir() -> PathBuf {
    let from_env = |name: &str| {
        std::env::var_os(name)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    from_env("XDG_STATE_HOME")
        .or_else(|| from_env("HOME").map(|home| home.join(".local").join("state")))
        .unwrap_or_else(std::env::temp_dir)
        .join("cachette")
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn build_task(outputs: &str, inputs: &str) -> String {
        format!(
            "[tasks.app]\nmode = \"build\"\ncmd = [\"make\"]\ninputs = {inputs}\noutputs = {outputs}\n"
        )
    }

    fn error_text(result: Result<RepoConfig, CoreError>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn minimal_config_gets_the_documented_defaults() {
        let config = RepoConfig::from_toml_str("").unwrap();
        assert_eq!(config.version, 1);
        assert_eq!(config.protected_refs, ["main", "master", "release/*"]);
        assert!(config.tasks.is_empty());
        let task: TaskConfig = toml::from_str("cmd = [\"true\"]").unwrap();
        assert_eq!(task.mode, TaskMode::Run);
        assert_eq!(task.cwd, ".");
        assert_eq!(task.slot, "default");
        assert_eq!(task.weight_cores, 1);
        assert_eq!(task.isolated, IsolationMode::Snapshot);
        assert_eq!(task.cross_host, CrossHostSharing::Disabled);
        assert_eq!(task.interruptible, InterruptPolicy::Allowed);
        assert!(!task.is_cacheable());
    }

    #[test]
    fn full_config_parses() {
        let config = RepoConfig::from_toml_str(
            r#"
            version = 1
            server_url = "https://cache.example"
            protected_refs = ["main"]

            [tasks.test]
            mode = "check"
            cmd = ["cargo", "test"]
            cwd = "crates/app"
            inputs = ["src/**/*.rs", "Cargo.toml"]
            env = ["RUSTFLAGS"]
            sensitive_env = ["API_TOKEN"]
            passthrough_env = ["PATH", "HOME"]
            slot = "heavy"
            weight_cores = 4
            weight_mem_mib = 8192
            isolated = true
            cross_host = true
            interruptible = false
            verify_rate = 0.05
            [tasks.test.probes]
            rustc = ["rustc", "--version"]
            "#,
        )
        .unwrap();
        let task = &config.tasks["test"];
        assert_eq!(task.mode, TaskMode::Check);
        assert_eq!(task.cross_host, CrossHostSharing::Enabled);
        assert_eq!(task.interruptible, InterruptPolicy::Protected);
        assert_eq!(task.probes["rustc"], ["rustc", "--version"]);
        assert!(task.is_cacheable());
        let reparsed = RepoConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(reparsed, config);
    }

    #[test]
    fn flag_enums_accept_names_and_reject_typos() {
        let task: TaskConfig = toml::from_str("isolated = \"in_place\"").unwrap();
        assert_eq!(task.isolated, IsolationMode::InPlace);
        assert!(!task.is_cacheable());
        let typo = toml::from_str::<TaskConfig>("isolated = \"snapshop\"").unwrap_err();
        assert!(typo.to_string().contains("snapshot"), "{typo}");
        assert!(toml::from_str::<TaskConfig>("cross_host = 3").is_err());
    }

    #[test]
    fn unknown_keys_and_versions_are_rejected() {
        assert!(RepoConfig::from_toml_str("surprise = 1").is_err());
        assert!(RepoConfig::from_toml_str("[tasks.a]\nsurprise = 1").is_err());
        assert!(error_text(RepoConfig::from_toml_str("version = 2")).contains("version"));
        assert!(RepoConfig::from_toml_str("[tasks.\"bad name\"]\ncmd = [\"x\"]").is_err());
    }

    #[test]
    fn build_requires_inputs_and_outputs() {
        let no_outputs = build_task("[]", "[\"src\"]");
        assert!(error_text(RepoConfig::from_toml_str(&no_outputs)).contains("outputs"));
        let no_inputs = build_task("[\"dist\"]", "[]");
        assert!(error_text(RepoConfig::from_toml_str(&no_inputs)).contains("inputs"));
        assert!(RepoConfig::from_toml_str(&build_task("[\"dist\"]", "[\"src\"]")).is_ok());
    }

    #[test]
    fn check_requires_inputs() {
        let bad = "[tasks.t]\nmode = \"check\"\ncmd = [\"x\"]";
        assert!(error_text(RepoConfig::from_toml_str(bad)).contains("inputs"));
    }

    #[test]
    fn build_outputs_overlapping_inputs_are_rejected() {
        for (outputs, inputs) in [
            ("[\"src\"]", "[\"src\"]"),
            ("[\"src/gen\"]", "[\"src\"]"),
            ("[\"src\"]", "[\"src/gen/x.rs\"]"),
            ("[\"crates\"]", "[\"crates/*/src/**\"]"),
            ("[\"target\"]", "[\"**/*.rs\"]"),
            ("[\"Out\"]", "[\"out\"]"),
        ] {
            let result = RepoConfig::from_toml_str(&build_task(outputs, inputs));
            assert!(
                error_text(result).contains("overlap"),
                "{outputs} vs {inputs} must overlap"
            );
        }
    }

    #[test]
    fn git_paths_are_rejected_everywhere() {
        for toml in [
            build_task("[\".git/hooks\"]", "[\"src\"]"),
            build_task("[\"dist\"]", "[\".git/HEAD\"]"),
            "[tasks.a]\ncmd = [\"x\"]\ncwd = \".git\"".to_owned(),
            build_task("[\"a/.git\"]", "[\"src\"]"),
            build_task("[\"../out\"]", "[\"src\"]"),
            build_task("[\"/abs\"]", "[\"src\"]"),
        ] {
            assert!(RepoConfig::from_toml_str(&toml).is_err(), "{toml}");
        }
    }

    #[test]
    fn verify_rate_must_be_a_probability() {
        for (rate, ok) in [
            ("0.0", true),
            ("1.0", true),
            ("0.5", true),
            ("1.01", false),
            ("-0.1", false),
            ("nan", false),
        ] {
            let toml = format!("[tasks.a]\ncmd = [\"x\"]\nverify_rate = {rate}");
            assert_eq!(RepoConfig::from_toml_str(&toml).is_ok(), ok, "{rate}");
        }
    }

    #[test]
    fn other_task_rules() {
        for toml in [
            "[tasks.a]\ncmd = []",
            "[tasks.a]\ncmd = [\"\"]",
            "[tasks.a]\ncmd = [\"x\"]\nweight_cores = 0",
            "[tasks.a]\ncmd = [\"x\"]\nenv = [\"1BAD\"]",
            "[tasks.a]\ncmd = [\"x\"]\nsensitive_env = [\"A=B\"]",
            "[tasks.a]\ncmd = [\"x\"]\npassthrough_env = [\"1BAD\"]",
            "[tasks.a]\ncmd = [\"x\"]\nenv = [\"A\"]\nsensitive_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\nenv = [\"A\"]\npassthrough_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\nsensitive_env = [\"A\"]\npassthrough_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\n[tasks.a.probes]\nv = []",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src/[\"]",
            "protected_refs = [\"[\"]",
        ] {
            assert!(RepoConfig::from_toml_str(toml).is_err(), "{toml}");
        }
    }

    #[test]
    fn protected_refs_match_globs_without_crossing_slashes() {
        let config = RepoConfig::default();
        for yes in ["main", "master", "release/1.2"] {
            assert!(config.is_protected_ref(yes), "{yes}");
        }
        for no in ["feature/x", "release", "release/1/x", "mainline"] {
            assert!(!config.is_protected_ref(no), "{no}");
        }
    }

    #[test]
    fn from_file_reads_and_reports_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cachette.toml");
        fs::write(&path, "[tasks.a]\ncmd = [\"x\"]").unwrap();
        assert!(
            RepoConfig::from_file(&path)
                .unwrap()
                .tasks
                .contains_key("a")
        );
        let missing = RepoConfig::from_file(&dir.path().join("nope.toml")).unwrap_err();
        assert!(matches!(missing, CoreError::Io { .. }));
    }

    #[test]
    fn host_detection_is_usable() {
        let host = HostConfig::default_detected();
        host.validate().unwrap();
        assert!(host.max_cores >= 1 && host.max_mem_mib >= 1);
        assert_eq!(host.slots["default"], host.max_cores);
        assert_eq!(host.local_cache_max_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(host.grace_period_secs, 10);
        assert!(host.state_dir.ends_with("cachette"));
    }

    #[test]
    fn host_toml_overrides_and_validates() {
        let host = HostConfig::from_toml_str(
            "host_id = \"runner-1\"\nmax_cores = 8\nmax_mem_mib = 16384\n[slots]\nheavy = 1\ndefault = 4\n",
        )
        .unwrap();
        assert_eq!(host.host_id, "runner-1");
        assert_eq!(host.slots.len(), 2);
        assert!(HostConfig::from_toml_str("max_cores = 0").is_err());
        assert!(HostConfig::from_toml_str("max_retained_jobs = 0").is_err());
        assert!(HostConfig::from_toml_str("max_extract_bytes = 0").is_err());
        assert!(HostConfig::from_toml_str("[slots]\ndefault = 0").is_err());
        assert!(HostConfig::from_toml_str("[slots]").is_err());
        assert!(HostConfig::from_toml_str("typo = 1").is_err());
    }

    fn path_strategy() -> impl Strategy<Value = String> {
        "[a-z]{1,5}(/[a-z]{1,5}){0,3}"
    }

    proptest! {
        #[test]
        fn build_output_equal_to_or_under_an_input_never_validates(
            input in path_strategy(),
            child in proptest::option::of("[a-z]{1,5}"),
        ) {
            let output = child.map_or_else(|| input.clone(), |c| format!("{input}/{c}"));
            let toml = build_task(&format!("[{output:?}]"), &format!("[{input:?}]"));
            prop_assert!(RepoConfig::from_toml_str(&toml).is_err());
        }

        #[test]
        fn build_with_disjoint_roots_validates(
            input in "in/[a-z]{1,5}(/[a-z]{1,5}){0,2}",
            output in "out/[a-z]{1,5}(/[a-z]{1,5}){0,2}",
        ) {
            let toml = build_task(&format!("[{output:?}]"), &format!("[{input:?}]"));
            prop_assert!(RepoConfig::from_toml_str(&toml).is_ok());
        }

        #[test]
        fn any_git_component_in_an_output_is_rejected(
            before in "([a-z]{1,4}/){0,2}",
            after in "(/[a-z]{1,4}){0,2}",
        ) {
            let output = format!("{before}.git{after}");
            let toml = build_task(&format!("[{output:?}]"), "[\"src\"]");
            prop_assert!(RepoConfig::from_toml_str(&toml).is_err());
        }

        #[test]
        fn verify_rate_validation_matches_the_range(rate in -2.0f64..3.0) {
            let task = TaskConfig {
                cmd: vec!["x".to_owned()],
                verify_rate: rate,
                ..TaskConfig::default()
            };
            prop_assert_eq!(task.validate("t").is_ok(), (0.0..=1.0).contains(&rate));
        }
    }
}
