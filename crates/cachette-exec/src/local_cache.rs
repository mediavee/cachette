//! The autonomous local action cache: files only, no database.
//!
//! ```text
//! <state_dir>/actions/<key_hex>/{verdict.json, manifest.json, outputs.tar.zst}
//! <state_dir>/history.json      durations per task, for shortest-job-first and ETA
//! <state_dir>/flakes.json       actions that produced two different verdicts
//! <state_dir>/recent/<task>.json  last manifests per task, for `cachette diagnose`
//! ```
//!
//! `<state_dir>/actions/.cache.lock` is a kernel `flock`: every mutation (store, eviction, flake
//! mark, history) holds it exclusively and every lookup holds it shared, so concurrent
//! guardians never see an entry half written or half evicted.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use cachette_core::action::{ActionManifest, ActionVerdict, ManifestDiff, diff_manifests};
use cachette_core::key::ContentHash;
use cachette_core::protocol::FlakeEvent;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::{
    FileLock, now_epoch_ms, read_json, read_json_opt, remove_any, write_json_atomic,
    write_json_durable,
};
use crate::layout::StateLayout;

const HISTORY_PER_TASK: usize = 16;
const RECENT_PER_TASK: usize = 8;
const MAX_FLAKES: usize = 1_000;

/// A cached action as stored on disk.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// The recorded verdict.
    pub verdict: ActionVerdict,
    /// The manifest the key was computed from, with sensitive values replaced by digests.
    pub manifest: ActionManifest,
    /// The outputs archive of a `build`.
    pub outputs: Option<PathBuf>,
}

/// An action remembered for `cachette diagnose`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecentAction {
    /// The action key.
    pub key: ContentHash,
    /// Unix time it was recorded, in milliseconds.
    pub recorded_epoch_ms: u64,
    /// The manifest, with sensitive values replaced by digests.
    pub manifest: ActionManifest,
}

/// What [`LocalCache::put`] stores.
#[derive(Debug)]
pub struct NewEntry<'a> {
    /// The verdict to record.
    pub verdict: &'a ActionVerdict,
    /// The manifest of the action.
    pub manifest: &'a ActionManifest,
    /// The outputs archive to move into the entry, for a `build`.
    pub outputs: Option<&'a Path>,
}

/// The local cache of one state directory.
#[derive(Debug, Clone)]
pub struct LocalCache {
    layout: StateLayout,
    max_bytes: u64,
}

/// Replaces sensitive values by a digest: unreadable, yet different whenever the value is.
fn scrub(manifest: &ActionManifest) -> ActionManifest {
    let mut scrubbed = manifest.clone();
    for key in &manifest.sensitive_env_keys {
        if let Some(value) = scrubbed.env.get_mut(key) {
            let digest = blake3::hash(value.as_bytes()).to_hex();
            *value = format!("<digest:{}>", &digest.as_str()[..16]);
        }
    }
    scrubbed
}

impl LocalCache {
    /// Opens the cache, creating its directories.
    pub fn open(layout: &StateLayout, max_bytes: u64) -> Result<Self, ExecError> {
        for dir in [layout.actions_dir(), layout.root().join("recent")] {
            fs::create_dir_all(&dir).map_err(ExecError::io(&dir))?;
        }
        Ok(Self {
            layout: layout.clone(),
            max_bytes,
        })
    }

    fn lock_path(&self) -> PathBuf {
        self.layout.actions_dir().join(".cache.lock")
    }

    fn lock(&self) -> Result<FileLock, ExecError> {
        FileLock::acquire(&self.lock_path())
    }

    fn lock_shared(&self) -> Result<FileLock, ExecError> {
        FileLock::acquire_shared(&self.lock_path())
    }

    /// Directory of one action.
    pub fn entry_dir(&self, key: &ContentHash) -> PathBuf {
        self.layout.actions_dir().join(key.to_hex())
    }

    /// Looks an action up and marks it recently used. Flaky entries are returned too: the
    /// caller decides whether to trust them.
    pub fn lookup(&self, key: &ContentHash) -> Result<Option<CacheEntry>, ExecError> {
        let _guard = self.lock_shared()?;
        let dir = self.entry_dir(key);
        let Some(verdict) = read_json_opt::<ActionVerdict>(&dir.join("verdict.json"))? else {
            return Ok(None);
        };
        if verdict.action_key != *key {
            return Ok(None);
        }
        let Some(manifest) = read_json_opt::<ActionManifest>(&dir.join("manifest.json"))? else {
            return Ok(None);
        };
        let outputs = dir.join("outputs.tar.zst");
        if let Ok(file) = OpenOptions::new()
            .write(true)
            .open(dir.join("verdict.json"))
        {
            let _ = file.set_modified(SystemTime::now());
        }
        Ok(Some(CacheEntry {
            verdict,
            manifest,
            outputs: outputs.is_file().then_some(outputs),
        }))
    }

    /// Stores an action, replacing any previous entry for the key, then evicts the least
    /// recently used entries until the cache fits its size cap.
    pub fn put(&self, entry: &NewEntry<'_>) -> Result<(), ExecError> {
        let _guard = self.lock()?;
        let key = entry.verdict.action_key;
        let staging = self
            .layout
            .actions_dir()
            .join(format!(".tmp-{}", Uuid::now_v7().simple()));
        fs::create_dir_all(&staging).map_err(ExecError::io(&staging))?;
        let stored = (|| {
            write_json_durable(&staging.join("verdict.json"), entry.verdict)?;
            write_json_durable(&staging.join("manifest.json"), &scrub(entry.manifest))?;
            if let Some(archive) = entry.outputs {
                let dest = staging.join("outputs.tar.zst");
                if fs::rename(archive, &dest).is_err() {
                    fs::copy(archive, &dest).map_err(ExecError::io(&dest))?;
                }
            }
            let final_dir = self.entry_dir(&key);
            if fs::symlink_metadata(&final_dir).is_ok_and(|meta| meta.is_dir()) {
                replace_entry_files(&staging, &final_dir)
            } else {
                remove_any(&final_dir).map_err(ExecError::io(&final_dir))?;
                fs::rename(&staging, &final_dir).map_err(ExecError::io(&final_dir))
            }
        })();
        if stored.is_err() {
            let _ = remove_any(&staging);
        }
        stored?;
        self.record_recent_locked(entry.manifest, key)?;
        self.evict_locked(&key)
    }

    fn evict_locked(&self, keep: &ContentHash) -> Result<(), ExecError> {
        let actions = self.layout.actions_dir();
        let mut entries: Vec<(SystemTime, u64, PathBuf)> = Vec::new();
        for item in fs::read_dir(&actions)
            .map_err(ExecError::io(&actions))?
            .flatten()
        {
            let path = item.path();
            if item.file_name().to_string_lossy().starts_with('.') || !path.is_dir() {
                continue;
            }
            let used = fs::metadata(path.join("verdict.json"))
                .and_then(|m| m.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            entries.push((used, dir_size(&path), path));
        }
        let mut total: u64 = entries.iter().map(|(_, size, _)| *size).sum();
        entries.sort_by_key(|(used, _, _)| *used);
        let keep_dir = self.entry_dir(keep);
        for (_, size, path) in entries {
            if total <= self.max_bytes {
                break;
            }
            if path == keep_dir {
                continue;
            }
            remove_any(&path).map_err(ExecError::io(&path))?;
            total = total.saturating_sub(size);
        }
        Ok(())
    }

    /// Drops an entry, for instance one whose archive was rejected.
    pub fn remove(&self, key: &ContentHash) -> Result<(), ExecError> {
        let _guard = self.lock()?;
        let dir = self.entry_dir(key);
        remove_any(&dir).map_err(ExecError::io(&dir))
    }

    /// Total size of the cached actions, in bytes.
    pub fn size_bytes(&self) -> u64 {
        dir_size(&self.layout.actions_dir())
    }

    /// Marks an entry flaky so it is no longer served, and records the divergence.
    pub fn mark_flaky(&self, event: &FlakeEvent) -> Result<(), ExecError> {
        let _guard = self.lock()?;
        let verdict_path = self.entry_dir(&event.action_key).join("verdict.json");
        if let Some(mut verdict) = read_json_opt::<ActionVerdict>(&verdict_path)? {
            verdict.is_flaky = true;
            write_json_atomic(&verdict_path, &verdict)?;
        }
        let path = self.layout.root().join("flakes.json");
        let mut flakes: Vec<FlakeEvent> = read_json_opt(&path)?.unwrap_or_default();
        flakes.push(event.clone());
        let excess = flakes.len().saturating_sub(MAX_FLAKES);
        flakes.drain(..excess);
        write_json_atomic(&path, &flakes)
    }

    /// Every flake observed on this host, oldest first.
    pub fn flakes(&self) -> Result<Vec<FlakeEvent>, ExecError> {
        Ok(read_json_opt(&self.layout.root().join("flakes.json"))?.unwrap_or_default())
    }

    /// Remembers how long a task took, for scheduling and ETA.
    pub fn record_duration(&self, task: &str, duration_ms: u64) -> Result<(), ExecError> {
        let _guard = self.lock()?;
        let path = self.layout.root().join("history.json");
        let mut history: BTreeMap<String, Vec<u64>> = read_json_opt(&path)?.unwrap_or_default();
        let runs = history.entry(task.to_owned()).or_default();
        runs.push(duration_ms);
        let excess = runs.len().saturating_sub(HISTORY_PER_TASK);
        runs.drain(..excess);
        write_json_atomic(&path, &history)
    }

    /// The median duration of every task that has run, in milliseconds.
    pub fn median_durations(&self) -> BTreeMap<String, u64> {
        let history: BTreeMap<String, Vec<u64>> =
            read_json_opt(&self.layout.root().join("history.json"))
                .ok()
                .flatten()
                .unwrap_or_default();
        history
            .into_iter()
            .filter_map(|(task, mut runs)| {
                runs.sort_unstable();
                runs.get(runs.len() / 2)
                    .copied()
                    .map(|median| (task, median))
            })
            .collect()
    }

    fn record_recent_locked(
        &self,
        manifest: &ActionManifest,
        key: ContentHash,
    ) -> Result<(), ExecError> {
        let path = self.recent_path(&manifest.task_name);
        let mut recent: Vec<RecentAction> = read_json_opt(&path)?.unwrap_or_default();
        recent.retain(|r| r.key != key);
        recent.push(RecentAction {
            key,
            recorded_epoch_ms: now_epoch_ms(),
            manifest: scrub(manifest),
        });
        let excess = recent.len().saturating_sub(RECENT_PER_TASK);
        recent.drain(..excess);
        write_json_atomic(&path, &recent)
    }

    /// Remembers the manifest of an action that ran, even a failed one that is never cached.
    pub fn record_recent(
        &self,
        manifest: &ActionManifest,
        key: ContentHash,
    ) -> Result<(), ExecError> {
        let _guard = self.lock()?;
        self.record_recent_locked(manifest, key)
    }

    fn recent_path(&self, task: &str) -> PathBuf {
        let safe: String = task
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.layout
            .root()
            .join("recent")
            .join(format!("{safe}.json"))
    }

    /// The last actions of a task, oldest first.
    pub fn recent_actions(&self, task: &str) -> Result<Vec<RecentAction>, ExecError> {
        Ok(read_json_opt(&self.recent_path(task))?.unwrap_or_default())
    }

    /// Compares the two most recent actions of a task: the first thing that differs explains
    /// a cache miss. `None` when fewer than two actions are known.
    pub fn diagnose_latest(&self, task: &str) -> Result<Option<Vec<ManifestDiff>>, ExecError> {
        let recent = self.recent_actions(task)?;
        let [.., previous, latest] = recent.as_slice() else {
            return Ok(None);
        };
        Ok(Some(diff_manifests(&previous.manifest, &latest.manifest)))
    }

    /// Reads a verdict without touching its recency.
    pub fn peek_verdict(&self, key: &ContentHash) -> Result<ActionVerdict, ExecError> {
        read_json(&self.entry_dir(key).join("verdict.json"))
    }
}

/// Replaces the files of an existing entry one by one, then drops the staging directory.
///
/// Swapping the directory would leave a moment when the entry does not exist, and a guardian that
/// looked the archive up just before would find it gone. A file renamed over another never
/// leaves its path empty, and a reader that already opened the old one keeps reading it. The
/// verdict goes last: it is what makes the entry visible to a lookup.
fn replace_entry_files(staging: &Path, final_dir: &Path) -> Result<(), ExecError> {
    let outputs = final_dir.join("outputs.tar.zst");
    if staging.join("outputs.tar.zst").exists() {
        fs::rename(staging.join("outputs.tar.zst"), &outputs).map_err(ExecError::io(&outputs))?;
    } else {
        remove_any(&outputs).map_err(ExecError::io(&outputs))?;
    }
    for name in ["manifest.json", "verdict.json"] {
        let dest = final_dir.join(name);
        fs::rename(staging.join(name), &dest).map_err(ExecError::io(&dest))?;
    }
    remove_any(staging).map_err(ExecError::io(staging))
}

fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => dir_size(&entry.path()),
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(_) => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use cachette_core::action::{ACTION_SCHEMA_VERSION, PlatformFingerprint};
    use cachette_core::config::TaskMode;

    use super::*;

    fn manifest(task: &str, secret: &str) -> ActionManifest {
        ActionManifest {
            schema_version: ACTION_SCHEMA_VERSION,
            task_name: task.to_owned(),
            mode: TaskMode::Check,
            cmd: vec!["true".to_owned()],
            rel_cwd: ".".to_owned(),
            outputs: Vec::new(),
            platform: PlatformFingerprint {
                os: "linux".to_owned(),
                arch: "x86_64".to_owned(),
                host_id: None,
                libc: None,
            },
            env: BTreeMap::from([("TOKEN".to_owned(), secret.to_owned())]),
            sensitive_env_keys: BTreeSet::from(["TOKEN".to_owned()]),
            probes: BTreeMap::new(),
            inputs: Vec::new(),
        }
    }

    fn verdict(key: ContentHash) -> ActionVerdict {
        ActionVerdict {
            action_key: key,
            exit_code: 0,
            duration_ms: 5,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            outputs_hash: None,
            produced_by_host: "h".to_owned(),
            created_at_epoch_s: 1,
            is_flaky: false,
        }
    }

    fn put(cache: &LocalCache, secret: &str, payload: usize) -> ContentHash {
        let m = manifest("t", secret);
        let key = m.compute_key();
        let archive = cache.layout.root().join(format!("{secret}.bin"));
        fs::write(&archive, vec![0_u8; payload]).unwrap();
        cache
            .put(&NewEntry {
                verdict: &verdict(key),
                manifest: &m,
                outputs: Some(&archive),
            })
            .unwrap();
        key
    }

    #[test]
    fn stores_scrubs_secrets_and_evicts_least_recently_used() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StateLayout::new(dir.path());
        let cache = LocalCache::open(&layout, 25_000).unwrap();
        let (a, b) = (
            put(&cache, "alpha-secret", 10_000),
            put(&cache, "beta-secret", 10_000),
        );
        let hit = cache.lookup(&a).unwrap().unwrap();
        assert!(hit.outputs.is_some());
        assert!(!format!("{:?}", hit.manifest).contains("alpha-secret"));
        std::thread::sleep(std::time::Duration::from_millis(20));
        cache.lookup(&a).unwrap();
        let c = put(&cache, "gamma-secret", 10_000);
        assert!(
            cache.lookup(&b).unwrap().is_none(),
            "least recently used goes first"
        );
        assert!(cache.lookup(&a).unwrap().is_some());
        assert!(cache.lookup(&c).unwrap().is_some());
        assert!(cache.size_bytes() <= 25_000);
    }

    #[test]
    fn rewriting_an_entry_never_swaps_its_directory() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::open(&StateLayout::new(dir.path()), u64::MAX).unwrap();
        let key = put(&cache, "same-key", 100);
        let entry_dir = cache.entry_dir(&key);
        let before = fs::metadata(&entry_dir).unwrap().ino();
        let archive = cache.lookup(&key).unwrap().unwrap().outputs.unwrap();
        let mut open_archive = fs::File::open(&archive).unwrap();

        put(&cache, "same-key", 200);
        // A swapped directory has a gap during which the path a guardian just looked up is gone.
        assert_eq!(fs::metadata(&entry_dir).unwrap().ino(), before);
        assert_eq!(fs::metadata(&archive).unwrap().len(), 200);
        // A reader that already opened the archive keeps reading the one it opened.
        let mut old = Vec::new();
        std::io::Read::read_to_end(&mut open_archive, &mut old).unwrap();
        assert_eq!(old.len(), 100);
        assert!(cache.lookup(&key).unwrap().is_some());
    }

    #[test]
    fn a_looked_up_archive_never_vanishes_while_the_entry_is_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::open(&StateLayout::new(dir.path()), u64::MAX).unwrap();
        let key = put(&cache, "same-key", 20_000);
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let mut opened = 0_u32;
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Some(path) = cache.lookup(&key).unwrap().and_then(|e| e.outputs) {
                        // A guardian opens the archive a moment after the lookup.
                        fs::File::open(&path).expect("the archive vanished after the lookup");
                        opened += 1;
                    }
                }
                opened
            });
            for _ in 0..150 {
                put(&cache, "same-key", 20_000);
            }
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(reader.join().unwrap() > 0, "the reader never saw the entry");
        });
        assert!(cache.lookup(&key).unwrap().is_some());
    }

    #[test]
    fn history_flakes_and_diagnose() {
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::open(&StateLayout::new(dir.path()), u64::MAX).unwrap();
        for ms in [30, 10, 20] {
            cache.record_duration("build", ms).unwrap();
        }
        assert_eq!(cache.median_durations()["build"], 20);

        let key = put(&cache, "one-secret", 1);
        cache
            .mark_flaky(&FlakeEvent {
                action_key: key,
                task_name: "t".to_owned(),
                host_id: "h".to_owned(),
                first_exit_code: 0,
                second_exit_code: 1,
                observed_at_epoch_s: 2,
            })
            .unwrap();
        assert!(cache.lookup(&key).unwrap().unwrap().verdict.is_flaky);
        assert_eq!(cache.flakes().unwrap().len(), 1);

        put(&cache, "two-secret", 1);
        let diffs = cache.diagnose_latest("t").unwrap().unwrap();
        assert!(matches!(&diffs[..], [ManifestDiff::EnvChanged { key, .. }] if key == "TOKEN"));
        let shown = format!("{diffs:?}");
        assert!(!shown.contains("one-secret") && !shown.contains("two-secret"));
    }
}
