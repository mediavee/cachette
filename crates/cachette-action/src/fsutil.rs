//! Small filesystem helpers shared by the runner, output restoration, and local cache.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rustix::fs::{FlockOperation, flock};
use rustix::io::Errno;
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::error::ActionError;

pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Writes `value` next to `path` and renames it into place, so readers never see a torn file.
pub(crate) fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), ActionError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(ActionError::json(path))?;
    write_atomic(path, &bytes, SyncMode::Atomic)
}

/// Like [`write_json_atomic`], plus `sync_all` before rename for persistent local cache entries.
pub(crate) fn write_json_durable<T: Serialize>(path: &Path, value: &T) -> Result<(), ActionError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(ActionError::json(path))?;
    write_atomic(path, &bytes, SyncMode::Durable)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SyncMode {
    Atomic,
    Durable,
}

fn write_atomic(path: &Path, bytes: &[u8], sync: SyncMode) -> Result<(), ActionError> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
    let tmp = dir.join(format!(".{name}.tmp-{}", Uuid::now_v7().simple()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .open(&tmp)?;
        file.write_all(bytes)?;
        if sync == SyncMode::Durable {
            file.sync_all()?;
        }
        fs::rename(&tmp, path)
    })();
    result.map_err(|e| {
        let _ = fs::remove_file(&tmp);
        ActionError::Io {
            path: path.to_path_buf(),
            source: e,
        }
    })
}

pub(crate) fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, ActionError> {
    let bytes = fs::read(path).map_err(ActionError::io(path))?;
    serde_json::from_slice(&bytes).map_err(ActionError::json(path))
}

/// Like [`read_json`], but a missing file is `None`.
pub(crate) fn read_json_opt<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, ActionError> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(ActionError::json(path)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ActionError::Io {
            path: path.to_path_buf(),
            source: e,
        }),
    }
}

/// A kernel `flock` held for the lifetime of the value; closing the descriptor releases it.
#[derive(Debug)]
pub(crate) struct FileLock {
    _file: File,
}

fn open_lock_file(path: &Path) -> Result<File, ActionError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(ActionError::io(path))
}

/// Result of a non-blocking lock attempt (used in tests).
#[cfg(test)]
#[derive(Debug)]
pub(crate) enum LockAttempt {
    Acquired(#[expect(dead_code, reason = "keeps the flock held while tested")] FileLock),
    Busy,
}

impl FileLock {
    /// Takes the exclusive lock without waiting.
    #[cfg(test)]
    pub(crate) fn try_acquire(path: &Path) -> Result<LockAttempt, ActionError> {
        let file = open_lock_file(path)?;
        loop {
            match flock(&file, FlockOperation::NonBlockingLockExclusive) {
                Ok(()) => return Ok(LockAttempt::Acquired(Self { _file: file })),
                Err(Errno::WOULDBLOCK) => return Ok(LockAttempt::Busy),
                Err(Errno::INTR) => {}
                Err(e) => {
                    return Err(ActionError::Io {
                        path: path.to_path_buf(),
                        source: io::Error::from(e),
                    });
                }
            }
        }
    }

    /// Waits until the exclusive lock is free.
    pub(crate) fn acquire(path: &Path) -> Result<Self, ActionError> {
        Self::acquire_as(path, FlockOperation::LockExclusive)
    }

    /// Waits until no writer holds the lock; other shared holders do not block.
    pub(crate) fn acquire_shared(path: &Path) -> Result<Self, ActionError> {
        Self::acquire_as(path, FlockOperation::LockShared)
    }

    fn acquire_as(path: &Path, operation: FlockOperation) -> Result<Self, ActionError> {
        let file = open_lock_file(path)?;
        loop {
            match flock(&file, operation) {
                Ok(()) => return Ok(Self { _file: file }),
                Err(Errno::INTR) => {}
                Err(e) => {
                    return Err(ActionError::Io {
                        path: path.to_path_buf(),
                        source: io::Error::from(e),
                    });
                }
            }
        }
    }
}

/// Removes a file, a symlink or a whole directory tree; a missing path is fine.
///
/// Directories that a build made read-only (Go module caches) are made writable first.
pub(crate) fn remove_any(path: &Path) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !meta.is_dir() {
        return fs::remove_file(path);
    }
    if fs::remove_dir_all(path).is_ok() {
        return Ok(());
    }
    make_dirs_writable(path);
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn make_dirs_writable(dir: &Path) {
    let Ok(meta) = fs::symlink_metadata(dir) else {
        return;
    };
    if !meta.is_dir() {
        return;
    }
    let mut perms = meta.permissions();
    perms.set_mode(perms.mode() | 0o700);
    let _ = fs::set_permissions(dir, perms);
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            make_dirs_writable(&entry.path());
        }
    }
}
