//! Repository configuration (`cachette.toml`) and host environment helpers.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use globset::Glob;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::CoreError;
use crate::key::{validate_output_roots, validate_rel_path};

/// The only `cachette.toml` schema version this crate understands.
pub const CONFIG_VERSION: u32 = 1;

/// How `cachette run` treats a task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskMode {
    /// Pure verification: runs on an isolated copy-on-write snapshot; `exit == 0` is cached.
    #[default]
    Check,
    /// Like `check`, plus declared `outputs` archived and restored atomically.
    Build,
}

impl TaskMode {
    /// Stable lowercase name, also hashed into action keys.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Check => "check",
            Self::Build => "build",
        }
    }
}

/// Whether cached results may be shared between hosts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CrossHostSharing {
    /// The host id is hashed into the action key.
    #[default]
    Disabled,
    /// Only `os`, `arch` and `libc` are hashed into the action key.
    Enabled,
}

/// An enum that TOML may spell as a boolean (`cross_host = true`) or by name.
trait FlagEnum: Sized {
    const EXPECTED: &'static str;
    const ON: Self;
    const OFF: Self;
    fn from_name(name: &str) -> Option<Self>;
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
    /// Execution mode (`check` or `build`).
    pub mode: TaskMode,
    /// The command as an argument vector; it is never run through a shell.
    pub cmd: Vec<String>,
    /// Working directory relative to the repository root.
    pub cwd: String,
    /// Paths or globs hashed into the action key.
    pub inputs: Vec<String>,
    /// Directory or file roots archived and restored by `build` tasks.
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
    /// `cross_host = true` or `"enabled"` shares results between hosts.
    #[serde(deserialize_with = "flag_or_name")]
    pub cross_host: CrossHostSharing,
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
            cross_host: CrossHostSharing::default(),
            verify_rate: 0.0,
        }
    }
}

impl TaskConfig {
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
        if self.inputs.is_empty() {
            return Err(invalid(&format!(
                "`{}` tasks need non-empty `inputs`",
                self.mode.as_str()
            )));
        }
        if self.mode == TaskMode::Build && self.outputs.is_empty() {
            return Err(invalid("`build` tasks need non-empty `outputs`"));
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

/// The repository file `cachette.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoConfig {
    /// Schema version; must be [`CONFIG_VERSION`].
    #[serde(default = "default_config_version")]
    pub version: u32,
    /// Default cache server URL when the repository shares results remotely.
    #[serde(default)]
    pub server_url: Option<String>,
    /// Tasks addressable by name via `cachette run <name>`.
    #[serde(default)]
    pub tasks: BTreeMap<String, TaskConfig>,
}

impl Default for RepoConfig {
    fn default() -> Self {
        Self {
            version: CONFIG_VERSION,
            server_url: None,
            tasks: BTreeMap::new(),
        }
    }
}

fn read_file(path: &Path) -> Result<String, CoreError> {
    fs::read_to_string(path).map_err(|source| CoreError::Io {
        path: path.to_path_buf(),
        source,
    })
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

    /// Checks schema version and every task definition.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.version != CONFIG_VERSION {
            return Err(CoreError::InvalidConfig(format!(
                "unsupported cachette.toml version {} (expected {CONFIG_VERSION})",
                self.version
            )));
        }
        for (name, task) in &self.tasks {
            if !is_task_name(name) {
                return Err(CoreError::InvalidConfig(format!(
                    "invalid task name {name:?}"
                )));
            }
            task.validate(name)?;
        }
        Ok(())
    }
}

fn first_line(bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    let line = text.lines().next()?.trim();
    (!line.is_empty()).then(|| line.to_owned())
}

/// Stable host identifier derived from the OS hostname via `uname`, with zero subprocesses.
pub fn detect_host_id() -> String {
    let uname = rustix::system::uname();
    if let Some(name) = first_line(uname.nodename().to_bytes()) {
        return name;
    }
    fs::read("/etc/hostname")
        .ok()
        .and_then(|bytes| first_line(&bytes))
        .unwrap_or_else(|| "localhost".to_owned())
}

/// Default local action cache directory (`$XDG_CACHE_HOME/cachette` or `~/.cache/cachette`).
pub fn default_cache_dir() -> PathBuf {
    let from_env = |name: &str| {
        std::env::var_os(name)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    from_env("XDG_CACHE_HOME")
        .or_else(|| from_env("HOME").map(|home| home.join(".cache")))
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
        assert!(config.tasks.is_empty());
        let task: TaskConfig = toml::from_str("cmd = [\"true\"]\ninputs = [\"src\"]").unwrap();
        assert_eq!(task.mode, TaskMode::Check);
        assert_eq!(task.cwd, ".");
        assert_eq!(task.cross_host, CrossHostSharing::Disabled);
        task.validate("t").unwrap();
    }

    #[test]
    fn full_config_parses() {
        let config = RepoConfig::from_toml_str(
            r#"
            version = 1
            server_url = "https://cache.example"

            [tasks.test]
            mode = "check"
            cmd = ["cargo", "test"]
            cwd = "crates/app"
            inputs = ["src/**/*.rs", "Cargo.toml"]
            env = ["RUSTFLAGS"]
            sensitive_env = ["API_TOKEN"]
            passthrough_env = ["PATH", "HOME"]
            cross_host = true
            verify_rate = 0.05
            [tasks.test.probes]
            rustc = ["rustc", "--version"]
            "#,
        )
        .unwrap();
        let task = &config.tasks["test"];
        assert_eq!(task.mode, TaskMode::Check);
        assert_eq!(task.cross_host, CrossHostSharing::Enabled);
        assert_eq!(task.probes["rustc"], ["rustc", "--version"]);
        let reparsed = RepoConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(reparsed, config);
    }

    #[test]
    fn flag_enums_accept_names_and_reject_typos() {
        let task: TaskConfig = toml::from_str("cross_host = \"enabled\"").unwrap();
        assert_eq!(task.cross_host, CrossHostSharing::Enabled);
        let typo = toml::from_str::<TaskConfig>("cross_host = \"enabld\"").unwrap_err();
        assert!(typo.to_string().contains("enabled"), "{typo}");
        assert!(toml::from_str::<TaskConfig>("cross_host = 3").is_err());
    }

    #[test]
    fn unknown_keys_and_versions_are_rejected() {
        assert!(RepoConfig::from_toml_str("surprise = 1").is_err());
        assert!(RepoConfig::from_toml_str("[tasks.a]\nsurprise = 1").is_err());
        assert!(error_text(RepoConfig::from_toml_str("version = 2")).contains("version"));
        assert!(
            RepoConfig::from_toml_str("[tasks.\"bad name\"]\ncmd = [\"x\"]\ninputs = [\"src\"]")
                .is_err()
        );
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
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\ncwd = \".git\"".to_owned(),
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
            let toml =
                format!("[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nverify_rate = {rate}");
            assert_eq!(RepoConfig::from_toml_str(&toml).is_ok(), ok, "{rate}");
        }
    }

    #[test]
    fn other_task_rules() {
        for toml in [
            "[tasks.a]\ncmd = []\ninputs = [\"src\"]",
            "[tasks.a]\ncmd = [\"\"]\ninputs = [\"src\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nenv = [\"1BAD\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nsensitive_env = [\"A=B\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\npassthrough_env = [\"1BAD\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nenv = [\"A\"]\nsensitive_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nenv = [\"A\"]\npassthrough_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\nsensitive_env = [\"A\"]\npassthrough_env = [\"A\"]",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]\n[tasks.a.probes]\nv = []",
            "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src/[\"]",
        ] {
            assert!(RepoConfig::from_toml_str(toml).is_err(), "{toml}");
        }
    }

    #[test]
    fn from_file_reads_and_reports_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cachette.toml");
        fs::write(&path, "[tasks.a]\ncmd = [\"x\"]\ninputs = [\"src\"]").unwrap();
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
    fn host_helpers_return_usable_defaults() {
        assert_ne!(detect_host_id().trim(), "");
        assert!(default_cache_dir().ends_with("cachette"));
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
                inputs: vec!["src".to_owned()],
                verify_rate: rate,
                ..TaskConfig::default()
            };
            prop_assert_eq!(task.validate("t").is_ok(), (0.0..=1.0).contains(&rate));
        }
    }
}
