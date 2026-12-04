//! The canonical description of an action, its cache key, diagnostics and recorded verdict.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::config::TaskMode;
use crate::key::ContentHash;

/// Bumped whenever the key derivation or the manifest layout changes.
pub const ACTION_SCHEMA_VERSION: u32 = 1;

/// Placeholder shown instead of the value of a sensitive environment variable.
pub const REDACTED: &str = "<redacted>";

/// Where an action ran, as far as results may depend on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlatformFingerprint {
    /// Operating system (`linux`, `macos`).
    pub os: String,
    /// CPU architecture (`x86_64`, `aarch64`).
    pub arch: String,
    /// Set unless the task shares results across hosts.
    pub host_id: Option<String>,
    /// C library or SDK flavour, set when results are shared across hosts.
    pub libc: Option<String>,
}

/// One declared input file, as hashed into the key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputFileDigest {
    /// Path relative to the repository root.
    pub path: String,
    /// Unix permission bits; only the executable bit normally matters.
    pub mode: u32,
    /// Hex BLAKE3 of the content.
    pub blake3: String,
}

/// Everything an action's result may depend on. Two equal manifests mean the same result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionManifest {
    /// [`ACTION_SCHEMA_VERSION`] at the time of capture.
    pub schema_version: u32,
    /// Task name from `cachette.toml`.
    pub task_name: String,
    /// Execution mode.
    pub mode: TaskMode,
    /// Command as an argument vector.
    pub cmd: Vec<String>,
    /// Working directory relative to the repository root.
    pub rel_cwd: String,
    /// Declared output roots.
    pub outputs: Vec<String>,
    /// Platform the action ran on.
    pub platform: PlatformFingerprint,
    /// Resolved values of the declared environment variables.
    pub env: BTreeMap<String, String>,
    /// Keys of `env` whose values must not appear in diagnostics.
    pub sensitive_env_keys: BTreeSet<String>,
    /// Output of each probe command.
    pub probes: BTreeMap<String, String>,
    /// Declared input files with their digests.
    pub inputs: Vec<InputFileDigest>,
}

/// Feeds length-prefixed fields to BLAKE3 so no two field layouts can collide.
struct KeyHasher(blake3::Hasher);

impl KeyHasher {
    fn len(&mut self, len: usize) {
        self.0
            .update(&u64::try_from(len).unwrap_or(u64::MAX).to_le_bytes());
    }

    fn str(&mut self, text: &str) {
        self.len(text.len());
        self.0.update(text.as_bytes());
    }

    fn opt(&mut self, text: Option<&str>) {
        match text {
            Some(text) => {
                self.0.update(&[1]);
                self.str(text);
            }
            None => {
                self.0.update(&[0]);
            }
        }
    }

    fn list<'a>(&mut self, items: impl ExactSizeIterator<Item = &'a str>) {
        self.len(items.len());
        for item in items {
            self.str(item);
        }
    }
}

impl ActionManifest {
    /// The action key: BLAKE3 over every field in a fixed order.
    ///
    /// `outputs` and `inputs` are sorted first, so the order a client lists them in does not matter;
    /// `cmd` order does. `sensitive_env_keys` is not hashed: it only affects diagnostics, and the
    /// values of those variables are hashed like any other.
    pub fn compute_key(&self) -> ContentHash {
        let mut h = KeyHasher(blake3::Hasher::new());
        h.str("cachette.action");
        h.0.update(&self.schema_version.to_le_bytes());
        h.str(&self.task_name);
        h.str(self.mode.as_str());
        h.list(self.cmd.iter().map(String::as_str));
        h.str(&self.rel_cwd);

        let mut outputs: Vec<&str> = self.outputs.iter().map(String::as_str).collect();
        outputs.sort_unstable();
        h.list(outputs.into_iter());

        h.str(&self.platform.os);
        h.str(&self.platform.arch);
        h.opt(self.platform.host_id.as_deref());
        h.opt(self.platform.libc.as_deref());

        h.len(self.env.len());
        for (key, value) in &self.env {
            h.str(key);
            h.str(value);
        }
        h.len(self.probes.len());
        for (name, output) in &self.probes {
            h.str(name);
            h.str(output);
        }

        let mut inputs: Vec<&InputFileDigest> = self.inputs.iter().collect();
        inputs.sort_unstable_by(|a, b| {
            (&a.path, a.mode, &a.blake3).cmp(&(&b.path, b.mode, &b.blake3))
        });
        h.len(inputs.len());
        for input in inputs {
            h.str(&input.path);
            h.0.update(&input.mode.to_le_bytes());
            h.str(&input.blake3);
        }
        ContentHash::from_bytes(*h.0.finalize().as_bytes())
    }

    /// A copy that is safe to print or store in diagnostics: sensitive values become [`REDACTED`].
    #[must_use]
    pub fn redacted_for_diagnose(&self) -> Self {
        let mut redacted = self.clone();
        for key in &self.sensitive_env_keys {
            if let Some(value) = redacted.env.get_mut(key) {
                REDACTED.clone_into(value);
            }
        }
        redacted
    }
}

/// One difference between two manifests. Values of sensitive variables are never included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ManifestDiff {
    /// A scalar or list field differs; both sides are rendered as text.
    FieldChanged {
        /// Field name, with `platform.` for platform members.
        field: String,
        /// Left value.
        left: String,
        /// Right value.
        right: String,
    },
    /// An environment variable was added, removed or changed (`None` means absent).
    EnvChanged {
        /// Variable name.
        key: String,
        /// Left value, [`REDACTED`] for a sensitive variable.
        left: Option<String>,
        /// Right value, [`REDACTED`] for a sensitive variable.
        right: Option<String>,
    },
    /// A probe output was added, removed or changed (`None` means absent).
    ProbeChanged {
        /// Probe name.
        name: String,
        /// Left output.
        left: Option<String>,
        /// Right output.
        right: Option<String>,
    },
    /// An input exists only on the right.
    InputAdded {
        /// The new input.
        input: InputFileDigest,
    },
    /// An input exists only on the left.
    InputRemoved {
        /// The vanished input.
        input: InputFileDigest,
    },
    /// An input exists on both sides with a different mode or content.
    InputModified {
        /// Path of the input.
        path: String,
        /// Left digest.
        left: InputFileDigest,
        /// Right digest.
        right: InputFileDigest,
    },
}

/// Lists what differs between two manifests, in a stable order: fields, environment, probes,
/// then inputs by path.
///
/// A variable counts as sensitive when either side marks it so; its values are replaced by
/// [`REDACTED`], so a change is reported without leaking either value.
pub fn diff_manifests(left: &ActionManifest, right: &ActionManifest) -> Vec<ManifestDiff> {
    let mut diffs = Vec::new();

    let mut field = |name: &str, l: String, r: String| {
        if l != r {
            diffs.push(ManifestDiff::FieldChanged {
                field: name.to_owned(),
                left: l,
                right: r,
            });
        }
    };
    field(
        "schema_version",
        left.schema_version.to_string(),
        right.schema_version.to_string(),
    );
    field("task_name", left.task_name.clone(), right.task_name.clone());
    field(
        "mode",
        left.mode.as_str().to_owned(),
        right.mode.as_str().to_owned(),
    );
    field("cmd", format!("{:?}", left.cmd), format!("{:?}", right.cmd));
    field("rel_cwd", left.rel_cwd.clone(), right.rel_cwd.clone());
    let sorted = |paths: &[String]| {
        let mut paths = paths.to_vec();
        paths.sort_unstable();
        format!("{paths:?}")
    };
    field("outputs", sorted(&left.outputs), sorted(&right.outputs));
    field(
        "platform.os",
        left.platform.os.clone(),
        right.platform.os.clone(),
    );
    field(
        "platform.arch",
        left.platform.arch.clone(),
        right.platform.arch.clone(),
    );
    field(
        "platform.host_id",
        format!("{:?}", left.platform.host_id),
        format!("{:?}", right.platform.host_id),
    );
    field(
        "platform.libc",
        format!("{:?}", left.platform.libc),
        format!("{:?}", right.platform.libc),
    );
    field(
        "sensitive_env_keys",
        format!("{:?}", left.sensitive_env_keys),
        format!("{:?}", right.sensitive_env_keys),
    );

    let sensitive =
        |key: &str| left.sensitive_env_keys.contains(key) || right.sensitive_env_keys.contains(key);
    let env_keys: BTreeSet<&String> = left.env.keys().chain(right.env.keys()).collect();
    for key in env_keys {
        let (l, r) = (left.env.get(key), right.env.get(key));
        if l != r {
            let show = |value: Option<&String>| {
                value.map(|v| {
                    if sensitive(key) {
                        REDACTED.to_owned()
                    } else {
                        v.clone()
                    }
                })
            };
            diffs.push(ManifestDiff::EnvChanged {
                key: key.clone(),
                left: show(l),
                right: show(r),
            });
        }
    }

    let probe_names: BTreeSet<&String> = left.probes.keys().chain(right.probes.keys()).collect();
    for name in probe_names {
        let (l, r) = (left.probes.get(name), right.probes.get(name));
        if l != r {
            diffs.push(ManifestDiff::ProbeChanged {
                name: name.clone(),
                left: l.cloned(),
                right: r.cloned(),
            });
        }
    }

    let by_path = |manifest: &'_ ActionManifest| -> BTreeMap<String, InputFileDigest> {
        manifest
            .inputs
            .iter()
            .map(|input| (input.path.clone(), input.clone()))
            .collect()
    };
    let (left_inputs, right_inputs) = (by_path(left), by_path(right));
    let paths: BTreeSet<&String> = left_inputs.keys().chain(right_inputs.keys()).collect();
    for path in paths {
        match (left_inputs.get(path), right_inputs.get(path)) {
            (None, Some(added)) => diffs.push(ManifestDiff::InputAdded {
                input: added.clone(),
            }),
            (Some(removed), None) => {
                diffs.push(ManifestDiff::InputRemoved {
                    input: removed.clone(),
                });
            }
            (Some(l), Some(r)) if l != r => diffs.push(ManifestDiff::InputModified {
                path: path.clone(),
                left: l.clone(),
                right: r.clone(),
            }),
            _ => {}
        }
    }
    diffs
}

/// The recorded outcome of an executed action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionVerdict {
    /// Key of the action that produced this verdict.
    pub action_key: ContentHash,
    /// Process exit code; negative when the process was killed by a signal.
    pub exit_code: i32,
    /// Wall-clock duration of the run.
    pub duration_ms: u64,
    /// Last bytes of standard output.
    pub stdout_tail: String,
    /// Last bytes of standard error.
    pub stderr_tail: String,
    /// Hash of the archived outputs, for `build` actions.
    pub outputs_hash: Option<ContentHash>,
    /// Host that executed the action.
    pub produced_by_host: String,
    /// Unix time the verdict was recorded.
    pub created_at_epoch_s: u64,
    /// Set when the same key produced two different verdicts.
    pub is_flaky: bool,
}

impl ActionVerdict {
    /// Whether the action succeeded, the only verdict that is cached.
    pub const fn is_success(&self) -> bool {
        self.exit_code == 0
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn input(path: &str, content: &str) -> InputFileDigest {
        InputFileDigest {
            path: path.to_owned(),
            mode: 0o644,
            blake3: ContentHash::of(content.as_bytes()).to_hex(),
        }
    }

    fn manifest() -> ActionManifest {
        ActionManifest {
            schema_version: ACTION_SCHEMA_VERSION,
            task_name: "test".to_owned(),
            mode: TaskMode::Check,
            cmd: vec!["cargo".to_owned(), "test".to_owned()],
            rel_cwd: ".".to_owned(),
            outputs: vec!["target".to_owned(), "dist".to_owned()],
            platform: PlatformFingerprint {
                os: "linux".to_owned(),
                arch: "x86_64".to_owned(),
                host_id: None,
                libc: Some("gnu".to_owned()),
            },
            env: BTreeMap::from([
                ("RUSTFLAGS".to_owned(), "-D warnings".to_owned()),
                ("API_TOKEN".to_owned(), "hunter2-secret".to_owned()),
            ]),
            sensitive_env_keys: BTreeSet::from(["API_TOKEN".to_owned()]),
            probes: BTreeMap::from([("rustc".to_owned(), "rustc 1.90.0".to_owned())]),
            inputs: vec![input("src/lib.rs", "a"), input("Cargo.toml", "b")],
        }
    }

    #[test]
    fn key_is_deterministic_and_order_insensitive_for_sets() {
        let base = manifest();
        assert_eq!(base.compute_key(), manifest().compute_key());
        let mut shuffled = base.clone();
        shuffled.inputs.reverse();
        shuffled.outputs.reverse();
        assert_eq!(base.compute_key(), shuffled.compute_key());
        let json = serde_json::to_string(&base).unwrap();
        let decoded: ActionManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.compute_key(), base.compute_key());
    }

    type Mutation = fn(&mut ActionManifest);

    #[test]
    fn key_changes_with_every_component() {
        let base = manifest().compute_key();
        let mutations: [(&str, Mutation); 14] = [
            ("schema", |m| m.schema_version += 1),
            ("task", |m| m.task_name.push('x')),
            ("mode", |m| m.mode = TaskMode::Build),
            ("cmd", |m| m.cmd.push("--release".to_owned())),
            ("cmd order", |m| m.cmd.reverse()),
            ("cwd", |m| m.rel_cwd = "sub".to_owned()),
            ("outputs", |m| m.outputs.push("extra".to_owned())),
            ("os", |m| m.platform.os = "macos".to_owned()),
            ("host", |m| m.platform.host_id = Some("runner-1".to_owned())),
            ("libc", |m| m.platform.libc = None),
            ("env value", |m| {
                m.env.insert("RUSTFLAGS".to_owned(), String::new());
            }),
            ("secret value", |m| {
                m.env.insert("API_TOKEN".to_owned(), "other".to_owned());
            }),
            ("probe", |m| {
                m.probes
                    .insert("rustc".to_owned(), "rustc 1.91.0".to_owned());
            }),
            ("input content", |m| {
                m.inputs[0] = input("src/lib.rs", "changed");
            }),
        ];
        for (name, mutate) in mutations {
            let mut changed = manifest();
            mutate(&mut changed);
            assert_ne!(changed.compute_key(), base, "{name} must change the key");
        }
    }

    #[test]
    fn field_boundaries_cannot_collide() {
        let mut a = manifest();
        a.cmd = vec!["ab".to_owned(), "c".to_owned()];
        let mut b = manifest();
        b.cmd = vec!["a".to_owned(), "bc".to_owned()];
        assert_ne!(a.compute_key(), b.compute_key());
        let mut c = manifest();
        c.env = BTreeMap::from([("A".to_owned(), "BC".to_owned())]);
        let mut d = manifest();
        d.env = BTreeMap::from([("AB".to_owned(), "C".to_owned())]);
        assert_ne!(c.compute_key(), d.compute_key());
    }

    #[test]
    fn sensitivity_marking_does_not_change_the_key() {
        let mut other = manifest();
        other.sensitive_env_keys.clear();
        assert_eq!(other.compute_key(), manifest().compute_key());
    }

    #[test]
    fn redaction_masks_only_sensitive_values() {
        let redacted = manifest().redacted_for_diagnose();
        assert_eq!(redacted.env["API_TOKEN"], REDACTED);
        assert_eq!(redacted.env["RUSTFLAGS"], "-D warnings");
        assert!(!format!("{redacted:?}").contains("hunter2"));
    }

    #[test]
    fn diff_of_equal_manifests_is_empty() {
        assert_eq!(diff_manifests(&manifest(), &manifest()).len(), 0);
    }

    #[test]
    fn diff_reports_structured_changes_in_order() {
        let left = manifest();
        let mut right = manifest();
        right.cmd.push("--release".to_owned());
        right.platform.os = "macos".to_owned();
        right
            .env
            .insert("RUSTFLAGS".to_owned(), "-C debuginfo=0".to_owned());
        right.env.insert("NEW".to_owned(), "1".to_owned());
        right.probes.remove("rustc");
        right.inputs = vec![input("src/lib.rs", "a2"), input("README.md", "r")];

        let diffs = diff_manifests(&left, &right);
        assert!(matches!(&diffs[0], ManifestDiff::FieldChanged { field, .. } if field == "cmd"));
        assert!(
            matches!(&diffs[1], ManifestDiff::FieldChanged { field, .. } if field == "platform.os")
        );
        assert!(diffs.contains(&ManifestDiff::EnvChanged {
            key: "RUSTFLAGS".to_owned(),
            left: Some("-D warnings".to_owned()),
            right: Some("-C debuginfo=0".to_owned()),
        }));
        assert!(diffs.contains(&ManifestDiff::EnvChanged {
            key: "NEW".to_owned(),
            left: None,
            right: Some("1".to_owned()),
        }));
        assert!(diffs.contains(&ManifestDiff::ProbeChanged {
            name: "rustc".to_owned(),
            left: Some("rustc 1.90.0".to_owned()),
            right: None,
        }));
        assert!(diffs.contains(&ManifestDiff::InputAdded {
            input: input("README.md", "r")
        }));
        assert!(diffs.contains(&ManifestDiff::InputRemoved {
            input: input("Cargo.toml", "b")
        }));
        assert!(diffs.contains(&ManifestDiff::InputModified {
            path: "src/lib.rs".to_owned(),
            left: input("src/lib.rs", "a"),
            right: input("src/lib.rs", "a2"),
        }));
    }

    #[test]
    fn diff_masks_secrets_but_still_reports_the_change() {
        let left = manifest();
        let mut right = manifest();
        right
            .env
            .insert("API_TOKEN".to_owned(), "rotated-secret".to_owned());
        let diffs = diff_manifests(&left, &right);
        assert_eq!(
            diffs,
            [ManifestDiff::EnvChanged {
                key: "API_TOKEN".to_owned(),
                left: Some(REDACTED.to_owned()),
                right: Some(REDACTED.to_owned()),
            }]
        );
        let rendered = format!("{diffs:?}{}", serde_json::to_string(&diffs).unwrap());
        assert!(!rendered.contains("hunter2") && !rendered.contains("rotated"));
    }

    #[test]
    fn diff_masks_a_variable_marked_sensitive_on_one_side_only() {
        let mut left = manifest();
        left.sensitive_env_keys.clear();
        let mut right = manifest();
        right
            .env
            .insert("API_TOKEN".to_owned(), "rotated-secret".to_owned());
        let rendered = format!("{:?}", diff_manifests(&left, &right));
        assert!(!rendered.contains("hunter2") && !rendered.contains("rotated"));
    }

    #[test]
    fn verdict_roundtrips_through_json() {
        let verdict = ActionVerdict {
            action_key: manifest().compute_key(),
            exit_code: 0,
            duration_ms: 1_234,
            stdout_tail: "ok".to_owned(),
            stderr_tail: String::new(),
            outputs_hash: Some(ContentHash::of(b"out")),
            produced_by_host: "runner-1".to_owned(),
            created_at_epoch_s: 1_700_000_000,
            is_flaky: false,
        };
        let decoded: ActionVerdict =
            serde_json::from_str(&serde_json::to_string(&verdict).unwrap()).unwrap();
        assert_eq!(decoded, verdict);
        assert!(decoded.is_success());
    }

    fn arb_manifest() -> impl Strategy<Value = ActionManifest> {
        (
            "[a-z]{1,8}",
            prop::collection::vec("[a-z-]{1,8}", 1..4),
            prop::collection::btree_map("[A-Z]{1,6}", "[ -~]{0,12}", 0..5),
            prop::collection::btree_map("[a-z]{1,6}", "[ -~]{0,12}", 0..3),
            prop::collection::btree_map("[a-z/]{1,10}", "[a-f0-9]{8}", 0..6),
        )
            .prop_map(|(task_name, cmd, env, probes, files)| ActionManifest {
                schema_version: ACTION_SCHEMA_VERSION,
                task_name,
                mode: TaskMode::Check,
                cmd,
                rel_cwd: ".".to_owned(),
                outputs: Vec::new(),
                platform: PlatformFingerprint {
                    os: "linux".to_owned(),
                    arch: "aarch64".to_owned(),
                    host_id: None,
                    libc: None,
                },
                sensitive_env_keys: env.keys().take(1).cloned().collect(),
                env,
                probes,
                inputs: files
                    .into_iter()
                    .map(|(path, blake3)| InputFileDigest {
                        path,
                        mode: 0o644,
                        blake3,
                    })
                    .collect(),
            })
    }

    proptest! {
        #[test]
        fn key_is_stable_under_input_permutation(
            manifest in arb_manifest(),
            seed in any::<u64>(),
        ) {
            let mut permuted = manifest.clone();
            let len = permuted.inputs.len();
            if len > 1 {
                let shift = usize::try_from(seed % u64::try_from(len).unwrap()).unwrap();
                permuted.inputs.rotate_left(shift);
            }
            prop_assert_eq!(manifest.compute_key(), permuted.compute_key());
        }

        #[test]
        fn diff_is_empty_exactly_when_nothing_observable_changed(a in arb_manifest(), b in arb_manifest()) {
            if diff_manifests(&a, &b).is_empty() {
                prop_assert_eq!(a.compute_key(), b.compute_key());
            }
            if a.compute_key() != b.compute_key() {
                prop_assert!(!diff_manifests(&a, &b).is_empty());
            }
        }

        #[test]
        fn diff_never_leaks_sensitive_values(
            mut left in arb_manifest(),
            secret_l in "SECRET-L-[a-z0-9]{6}",
            secret_r in "SECRET-R-[a-z0-9]{6}",
        ) {
            left.env.insert("TOKEN".to_owned(), secret_l.clone());
            left.sensitive_env_keys.insert("TOKEN".to_owned());
            let mut right = left.clone();
            right.env.insert("TOKEN".to_owned(), secret_r.clone());
            right.inputs.clear();
            let diffs = diff_manifests(&left, &right);
            let rendered = format!("{diffs:?}");
            prop_assert!(!rendered.contains(&secret_l) && !rendered.contains(&secret_r));
            let redacted = format!("{:?}", right.redacted_for_diagnose());
            prop_assert!(!redacted.contains(&secret_r));
            let token_reported = diffs.iter().any(|d| matches!(d, ManifestDiff::EnvChanged { key, .. } if key == "TOKEN"));
            prop_assert!(token_reported);
        }
    }
}
