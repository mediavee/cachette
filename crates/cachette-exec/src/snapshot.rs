//! Input resolution, the independent snapshot a cacheable task runs on, and the action key.
//!
//! The key is computed from the snapshot, never from the live worktree: whatever happens to the
//! worktree while the command runs (including an `A -> B -> A` edit), the command and the key
//! describe the same bytes.
//!
//! Inputs are resolved by walking the worktree rather than through `git ls-files`. That is a
//! superset of the Git view (modified, untracked and submodule files are all found) and it never
//! drops a declared file because `.gitignore` mentions it, which would be a silent false green.

use std::collections::BTreeMap;
use std::env::consts::{ARCH, OS};
use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use cachette_core::action::{
    ACTION_SCHEMA_VERSION, ActionManifest, InputFileDigest, PlatformFingerprint,
};
use cachette_core::config::{CrossHostSharing, HostConfig, TaskConfig};
use cachette_core::key::{ContentHash, validate_rel_path};
use cachette_core::protocol::JobSpec;
use globset::{GlobBuilder, GlobMatcher};

use crate::error::ExecError;
use crate::fsutil::remove_any;

/// Mode recorded for a symlink input, whose digest is the hash of its target.
const SYMLINK_MODE: u32 = 0o120_777;

/// Normalises a validated relative path: no `.`, no empty segments, `.` for the root.
pub(crate) fn normalize_rel(path: &str) -> String {
    let parts: Vec<&str> = path
        .split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
        .collect();
    if parts.is_empty() {
        ".".to_owned()
    } else {
        parts.join("/")
    }
}

/// Joins a normalised relative path to a base, treating `.` as the base itself.
pub(crate) fn join_rel(base: &Path, rel: &str) -> PathBuf {
    if rel == "." {
        base.to_path_buf()
    } else {
        base.join(rel)
    }
}

struct InputPattern {
    matcher: GlobMatcher,
    prefix: PathBuf,
}

fn compile_patterns(patterns: &[String]) -> Result<Vec<InputPattern>, ExecError> {
    patterns
        .iter()
        .map(|pattern| {
            validate_rel_path(pattern)?;
            let normalized = normalize_rel(pattern);
            let glob = GlobBuilder::new(&normalized)
                .literal_separator(true)
                .build()
                .map_err(|e| ExecError::InvalidJob(format!("input {pattern:?}: {e}")))?;
            let prefix: PathBuf = normalized
                .split('/')
                .take_while(|c| !c.contains(['*', '?', '[', ']', '{', '}']) && *c != ".")
                .collect();
            Ok(InputPattern {
                matcher: glob.compile_matcher(),
                prefix,
            })
        })
        .collect()
}

fn matches_any(patterns: &[InputPattern], rel: &str) -> bool {
    // A pattern naming a directory (or matching one) covers everything below it.
    let mut end = 0;
    loop {
        end = rel[end..].find('/').map_or(rel.len(), |i| end + i);
        if patterns.iter().any(|p| p.matcher.is_match(&rel[..end])) {
            return true;
        }
        if end == rel.len() {
            return false;
        }
        end += 1;
    }
}

fn rel_str(path: &Path) -> Result<String, ExecError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| ExecError::UnsafeInput {
            path: path.to_string_lossy().into_owned(),
            reason: "path is not valid UTF-8",
        })
}

/// Lists the regular files and symlinks of the worktree that match `patterns`, sorted.
///
/// Directories named `.git` (in any case) are never entered: they are repository metadata.
pub fn resolve_inputs(root: &Path, patterns: &[String]) -> Result<Vec<String>, ExecError> {
    let compiled = compile_patterns(patterns)?;
    let mut roots: Vec<&Path> = compiled.iter().map(|p| p.prefix.as_path()).collect();
    roots.sort_unstable();
    roots.dedup();
    let mut kept: Vec<&Path> = Vec::new();
    for candidate in roots {
        if !kept.iter().any(|k| candidate.starts_with(k)) {
            kept.push(candidate);
        }
    }
    let mut found = Vec::new();
    for start in kept {
        walk(root, start, &compiled, &mut found)?;
    }
    found.sort_unstable();
    found.dedup();
    Ok(found)
}

fn walk(
    root: &Path,
    rel: &Path,
    patterns: &[InputPattern],
    found: &mut Vec<String>,
) -> Result<(), ExecError> {
    let abs = root.join(rel);
    let meta = match fs::symlink_metadata(&abs) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(ExecError::io(&abs)(e)),
    };
    if meta.is_dir() {
        let entries = match fs::read_dir(&abs) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(ExecError::io(&abs)(e)),
        };
        for entry in entries {
            let entry = entry.map_err(ExecError::io(&abs))?;
            let name = entry.file_name();
            if name.to_string_lossy().eq_ignore_ascii_case(".git") {
                continue;
            }
            walk(root, &rel.join(&name), patterns, found)?;
        }
    } else if meta.is_file() || meta.is_symlink() {
        let rel = rel_str(rel)?;
        if matches_any(patterns, &rel) {
            found.push(rel);
        }
    }
    Ok(())
}

/// Checks that a symlink stays inside the tree and returns its target text.
fn checked_link_target(root: &Path, rel: &str) -> Result<PathBuf, ExecError> {
    let unsafe_input = |reason| ExecError::UnsafeInput {
        path: rel.to_owned(),
        reason,
    };
    let target = fs::read_link(root.join(rel)).map_err(ExecError::io(root.join(rel)))?;
    if target.is_absolute() {
        return Err(unsafe_input("absolute symlink"));
    }
    let mut depth = Path::new(rel).components().count().saturating_sub(1);
    for component in target.components() {
        match component {
            Component::ParentDir => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| unsafe_input("symlink escapes the repository"))?;
            }
            Component::Normal(name) => {
                if name.to_string_lossy().eq_ignore_ascii_case(".git") {
                    return Err(unsafe_input("symlink into .git"));
                }
                depth += 1;
            }
            _ => {}
        }
    }
    Ok(target)
}

fn normalized_mode(mode: u32) -> u32 {
    if mode & 0o111 == 0 { 0o644 } else { 0o755 }
}

/// Copies the inputs into `snap_dir` with copy-on-write clones where the filesystem has them.
///
/// The copy never shares an inode with the worktree (no hard links): a later write to the
/// worktree cannot reach the snapshot. Files that vanished since [`resolve_inputs`] are skipped;
/// the returned list names what is really in the snapshot.
pub fn materialize_snapshot(
    root: &Path,
    rels: &[String],
    snap_dir: &Path,
) -> Result<Vec<String>, ExecError> {
    remove_any(snap_dir).map_err(ExecError::io(snap_dir))?;
    fs::create_dir_all(snap_dir).map_err(ExecError::io(snap_dir))?;
    let mut placed = Vec::with_capacity(rels.len());
    for rel in rels {
        let (src, dst) = (root.join(rel), snap_dir.join(rel));
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).map_err(ExecError::io(parent))?;
        }
        let meta = match fs::symlink_metadata(&src) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(ExecError::io(&src)(e)),
        };
        if meta.is_symlink() {
            let target = checked_link_target(root, rel)?;
            symlink(&target, &dst).map_err(ExecError::io(&dst))?;
        } else if meta.is_file() {
            match reflink_copy::reflink_or_copy(&src, &dst) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(ExecError::io(&src)(e)),
            }
            let mode = normalized_mode(
                fs::metadata(&dst)
                    .map_err(ExecError::io(&dst))?
                    .permissions()
                    .mode(),
            );
            fs::set_permissions(&dst, fs::Permissions::from_mode(mode))
                .map_err(ExecError::io(&dst))?;
        } else {
            continue;
        }
        placed.push(rel.clone());
    }
    Ok(placed)
}

/// Hashes `rels` under `dir`; files that vanished are left out.
pub fn digest_inputs(dir: &Path, rels: &[String]) -> Result<Vec<InputFileDigest>, ExecError> {
    let mut digests = Vec::with_capacity(rels.len());
    for rel in rels {
        let path = dir.join(rel);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(ExecError::io(&path)(e)),
        };
        let (mode, blake3) = if meta.is_symlink() {
            let target = fs::read_link(&path).map_err(ExecError::io(&path))?;
            (
                SYMLINK_MODE,
                blake3::hash(target.as_os_str().as_encoded_bytes())
                    .to_hex()
                    .to_string(),
            )
        } else if meta.is_file() {
            let mut hasher = blake3::Hasher::new();
            let mut file = fs::File::open(&path).map_err(ExecError::io(&path))?;
            hasher
                .update_reader(&mut file)
                .map_err(ExecError::io(&path))?;
            (
                normalized_mode(meta.permissions().mode()),
                hasher.finalize().to_hex().to_string(),
            )
        } else {
            continue;
        };
        digests.push(InputFileDigest {
            path: rel.clone(),
            mode,
            blake3,
        });
    }
    Ok(digests)
}

fn libc_flavour() -> &'static str {
    if cfg!(target_env = "musl") {
        "musl"
    } else if cfg!(target_env = "gnu") {
        "gnu"
    } else {
        "native"
    }
}

/// The environment hashed into the action key: declared `env` and `sensitive_env`.
pub fn strict_env(
    task: &TaskConfig,
    resolved: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    task.env
        .iter()
        .chain(&task.sensitive_env)
        .filter_map(|name| {
            resolved
                .get(name)
                .map(|value| (name.clone(), value.clone()))
        })
        .collect()
}

/// The environment a cacheable task executes with: hashed variables plus `passthrough_env`.
pub fn execution_env(
    task: &TaskConfig,
    resolved: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    task.env
        .iter()
        .chain(&task.sensitive_env)
        .chain(&task.passthrough_env)
        .filter_map(|name| {
            resolved
                .get(name)
                .map(|value| (name.clone(), value.clone()))
        })
        .collect()
}

/// Assembles the canonical manifest of a job from its input digests and probe outputs.
pub fn build_manifest(
    host: &HostConfig,
    spec: &JobSpec,
    inputs: Vec<InputFileDigest>,
    probes: BTreeMap<String, String>,
) -> ActionManifest {
    let task = &spec.task;
    let shared = task.cross_host == CrossHostSharing::Enabled;
    ActionManifest {
        schema_version: ACTION_SCHEMA_VERSION,
        task_name: spec.task_name.clone(),
        mode: task.mode,
        cmd: task.cmd.clone(),
        rel_cwd: normalize_rel(&task.cwd),
        outputs: task.outputs.iter().map(|o| normalize_rel(o)).collect(),
        platform: PlatformFingerprint {
            os: OS.to_owned(),
            arch: ARCH.to_owned(),
            host_id: (!shared).then(|| host.host_id.clone()),
            libc: shared.then(|| libc_flavour().to_owned()),
        },
        env: strict_env(task, &spec.env),
        sensitive_env_keys: task.sensitive_env.iter().cloned().collect(),
        probes,
        inputs,
    }
}

/// The key of a manifest with its probe outputs ignored.
///
/// Comparable between the live worktree (probes would cost a process each) and a snapshot.
pub fn fingerprint(manifest: &ActionManifest) -> ContentHash {
    let mut bare = manifest.clone();
    bare.probes.clear();
    bare.compute_key()
}

/// The worktree as it is right now: its fingerprint and the input files behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveInputs {
    /// Comparable to [`PreparedAction::fingerprint`].
    pub fingerprint: ContentHash,
    /// The resolved inputs, relative to the worktree, sorted.
    pub files: Vec<String>,
}

/// Hashes the inputs of the worktree as they are right now.
pub fn live_inputs(host: &HostConfig, spec: &JobSpec) -> Result<LiveInputs, ExecError> {
    let files = resolve_inputs(&spec.repo_root, &spec.task.inputs)?;
    let digests = digest_inputs(&spec.repo_root, &files)?;
    Ok(LiveInputs {
        fingerprint: fingerprint(&build_manifest(host, spec, digests, BTreeMap::new())),
        files,
    })
}

/// The fingerprint of the worktree as it is right now.
pub fn live_fingerprint(host: &HostConfig, spec: &JobSpec) -> Result<ContentHash, ExecError> {
    live_inputs(host, spec).map(|live| live.fingerprint)
}

fn run_probes(
    task: &TaskConfig,
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ExecError> {
    let mut outputs = BTreeMap::new();
    for (name, argv) in &task.probes {
        let probe_err = |message: String| ExecError::Probe {
            name: name.clone(),
            message,
        };
        let (program, args) = argv
            .split_first()
            .ok_or_else(|| probe_err("empty command".to_owned()))?;
        let out = Command::new(program)
            .args(args)
            .current_dir(cwd)
            .env_clear()
            .envs(env)
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|e| probe_err(e.to_string()))?;
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        // Tools like `java -version` print their version banner to stderr instead of stdout.
        let mut text = match (stdout.is_empty(), stderr.is_empty()) {
            (false, true) => stdout,
            (true, false) => stderr,
            (true, true) => String::new(),
            (false, false) => format!("{stdout}\n{stderr}"),
        };
        if !out.status.success() {
            text = format!("exit={}\n{text}", out.status.code().unwrap_or(-1));
        }
        outputs.insert(name.clone(), text);
    }
    Ok(outputs)
}

/// A snapshot ready to run on, with the key computed from it.
#[derive(Debug, Clone)]
pub struct PreparedAction {
    /// The canonical manifest of the snapshot.
    pub manifest: ActionManifest,
    /// The action key of `manifest`.
    pub key: ContentHash,
    /// The key of the manifest without probes.
    pub fingerprint: ContentHash,
    /// Working directory of the command inside the snapshot.
    pub cwd: PathBuf,
    /// The only environment variables the command receives.
    pub env: BTreeMap<String, String>,
}

/// Materialises the snapshot of a job in `snap_dir` and computes its manifest and key.
pub fn prepare_snapshot(
    host: &HostConfig,
    spec: &JobSpec,
    snap_dir: &Path,
) -> Result<PreparedAction, ExecError> {
    let rels = resolve_inputs(&spec.repo_root, &spec.task.inputs)?;
    let placed = materialize_snapshot(&spec.repo_root, &rels, snap_dir)?;
    let inputs = digest_inputs(snap_dir, &placed)?;
    let cwd = join_rel(snap_dir, &normalize_rel(&spec.task.cwd));
    fs::create_dir_all(&cwd).map_err(ExecError::io(&cwd))?;
    let env = execution_env(&spec.task, &spec.env);
    let probes = run_probes(&spec.task, &cwd, &env)?;
    let manifest = build_manifest(host, spec, inputs, probes);
    Ok(PreparedAction {
        key: manifest.compute_key(),
        fingerprint: fingerprint(&manifest),
        manifest,
        cwd,
        env,
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use cachette_core::config::TaskMode;

    use super::*;

    fn write(root: &Path, rel: &str, content: &str) {
        let path = root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn spec(root: &Path, inputs: &[&str]) -> JobSpec {
        JobSpec {
            task_name: "t".to_owned(),
            task: TaskConfig {
                mode: TaskMode::Check,
                cmd: vec!["true".to_owned()],
                inputs: inputs.iter().map(|s| (*s).to_owned()).collect(),
                ..TaskConfig::default()
            },
            repo_root: root.to_path_buf(),
            env: BTreeMap::new(),
            lineage: None,
            no_cache: false,
            watch_head: false,
            server_url: None,
            token_file: None,
        }
    }

    #[test]
    fn resolves_globs_directories_and_skips_git() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "src/a.rs", "a");
        write(root, "src/deep/b.rs", "b");
        write(root, "src/deep/c.txt", "c");
        write(root, "src/.git/config", "hidden");
        write(root, "docs/readme.md", "r");
        let rels = resolve_inputs(root, &["src/**/*.rs".to_owned(), "docs".to_owned()]).unwrap();
        assert_eq!(rels, ["docs/readme.md", "src/a.rs", "src/deep/b.rs"]);
        let all = resolve_inputs(root, &["src".to_owned()]).unwrap();
        assert!(all.contains(&"src/deep/c.txt".to_owned()));
        assert!(!all.iter().any(|p| p.contains(".git")));
    }

    #[test]
    fn snapshot_never_shares_an_inode_and_keeps_the_executable_bit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wt");
        write(&root, "src/run.sh", "echo hi");
        fs::set_permissions(root.join("src/run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
        write(&root, "src/data.txt", "A");
        let snap = dir.path().join("snap");
        let rels = resolve_inputs(&root, &["src".to_owned()]).unwrap();
        let placed = materialize_snapshot(&root, &rels, &snap).unwrap();
        assert_eq!(placed.len(), 2);
        let live = fs::metadata(root.join("src/data.txt")).unwrap();
        let copy = fs::metadata(snap.join("src/data.txt")).unwrap();
        assert_ne!((live.dev(), live.ino()), (copy.dev(), copy.ino()));
        assert_eq!(copy.nlink(), 1);
        assert_eq!(
            fs::metadata(snap.join("src/run.sh"))
                .unwrap()
                .permissions()
                .mode()
                & 0o111,
            0o111
        );
        fs::write(root.join("src/data.txt"), "B").unwrap();
        assert_eq!(fs::read_to_string(snap.join("src/data.txt")).unwrap(), "A");
    }

    #[test]
    fn unsafe_symlinks_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "src/a.txt", "a");
        symlink("/etc/passwd", root.join("src/abs")).unwrap();
        let rels = resolve_inputs(root, &["src".to_owned()]).unwrap();
        let err = materialize_snapshot(root, &rels, &root.join("snap")).unwrap_err();
        assert!(matches!(err, ExecError::UnsafeInput { .. }), "{err}");
        fs::remove_file(root.join("src/abs")).unwrap();
        symlink("../../outside", root.join("src/up")).unwrap();
        let rels = resolve_inputs(root, &["src".to_owned()]).unwrap();
        assert!(materialize_snapshot(root, &rels, &root.join("snap")).is_err());
    }

    #[test]
    fn key_follows_content_env_and_host() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wt");
        write(&root, "src/a.txt", "A");
        let host = HostConfig::default_detected();
        let mut job = spec(&root, &["src"]);
        job.task.env = vec!["MODE".to_owned()];
        job.env = BTreeMap::from([
            ("MODE".to_owned(), "x".to_owned()),
            ("LEAK".to_owned(), "y".to_owned()),
        ]);
        let first = prepare_snapshot(&host, &job, &dir.path().join("s1")).unwrap();
        assert_eq!(first.env.keys().collect::<Vec<_>>(), ["MODE"]);
        let again = prepare_snapshot(&host, &job, &dir.path().join("s2")).unwrap();
        assert_eq!(first.key, again.key);
        assert_eq!(first.fingerprint, live_fingerprint(&host, &job).unwrap());
        job.env.insert("MODE".to_owned(), "z".to_owned());
        assert_ne!(
            first.key,
            prepare_snapshot(&host, &job, &dir.path().join("s3"))
                .unwrap()
                .key
        );
        job.env.insert("MODE".to_owned(), "x".to_owned());
        write(&root, "src/a.txt", "B");
        assert_ne!(
            first.key,
            prepare_snapshot(&host, &job, &dir.path().join("s4"))
                .unwrap()
                .key
        );
        assert_eq!(
            first.manifest.platform.host_id.as_deref(),
            Some(host.host_id.as_str())
        );
    }

    #[test]
    fn passthrough_env_reaches_command_without_changing_key() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wt");
        write(&root, "src/a.txt", "A");
        let host = HostConfig::default_detected();
        let mut job = spec(&root, &["src"]);
        job.task.env = vec!["RUSTFLAGS".to_owned()];
        job.task.passthrough_env = vec!["HOME".to_owned(), "CARGO_HOME".to_owned()];
        job.env = BTreeMap::from([
            ("RUSTFLAGS".to_owned(), "-Dwarnings".to_owned()),
            ("HOME".to_owned(), "/Users/alice".to_owned()),
            ("CARGO_HOME".to_owned(), "/Users/alice/.cargo".to_owned()),
            ("UNDECLARED".to_owned(), "ignored".to_owned()),
        ]);
        let alice = prepare_snapshot(&host, &job, &dir.path().join("s1")).unwrap();
        assert_eq!(
            alice.env.keys().collect::<Vec<_>>(),
            ["CARGO_HOME", "HOME", "RUSTFLAGS"]
        );
        assert_eq!(alice.manifest.env.keys().collect::<Vec<_>>(), ["RUSTFLAGS"]);

        job.env.insert("HOME".to_owned(), "/home/runner".to_owned());
        job.env
            .insert("CARGO_HOME".to_owned(), "/home/runner/.cargo".to_owned());
        let ci = prepare_snapshot(&host, &job, &dir.path().join("s2")).unwrap();
        assert_eq!(alice.key, ci.key);
        assert_eq!(alice.fingerprint, ci.fingerprint);
        assert_eq!(ci.env["HOME"], "/home/runner");
    }
}
