//! Small filesystem helpers shared by the guardian, the daemon and the caches.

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

use crate::error::ExecError;

pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Writes `value` next to `path` and renames it into place, so readers never see a torn file.
///
/// Uses POSIX atomic rename without `fsync`: suitable for ephemeral supervisor state (`job.json`,
/// `meta.json`, `exit.json`, duration stats) that only needs cross-process visibility on a live OS.
pub(crate) fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), ExecError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(ExecError::json(path))?;
    write_bytes_atomic(path, &bytes)
}

/// Like [`write_json_atomic`], plus `sync_all` before rename for persistent local cache entries.
pub(crate) fn write_json_durable<T: Serialize>(path: &Path, value: &T) -> Result<(), ExecError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(ExecError::json(path))?;
    write_atomic_with_mode(path, &bytes, 0o666, SyncMode::Durable)
}

/// Like [`write_json_atomic`], for a file that may hold secrets: readable by its owner only.
pub(crate) fn write_json_private<T: Serialize>(path: &Path, value: &T) -> Result<(), ExecError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(ExecError::json(path))?;
    write_atomic_with_mode(path, &bytes, 0o600, SyncMode::Atomic)
}

pub(crate) fn write_bytes_atomic(path: &Path, bytes: &[u8]) -> Result<(), ExecError> {
    write_atomic_with_mode(path, bytes, 0o666, SyncMode::Atomic)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SyncMode {
    Atomic,
    Durable,
}

fn write_atomic_with_mode(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    sync: SyncMode,
) -> Result<(), ExecError> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
    let tmp = dir.join(format!(".{name}.tmp-{}", Uuid::now_v7().simple()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)?;
        file.write_all(bytes)?;
        if sync == SyncMode::Durable {
            file.sync_all()?;
        }
        fs::rename(&tmp, path)
    })();
    result.map_err(|e| {
        let _ = fs::remove_file(&tmp);
        ExecError::Io {
            path: path.to_path_buf(),
            source: e,
        }
    })
}

pub(crate) fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, ExecError> {
    let bytes = fs::read(path).map_err(ExecError::io(path))?;
    serde_json::from_slice(&bytes).map_err(ExecError::json(path))
}

/// Like [`read_json`], but a missing file is `None`.
pub(crate) fn read_json_opt<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, ExecError> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(ExecError::json(path)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ExecError::Io {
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

/// The result of a non-blocking lock attempt.
#[derive(Debug)]
pub(crate) enum LockAttempt {
    Acquired(FileLock),
    Busy,
}

fn open_lock_file(path: &Path) -> Result<File, ExecError> {
    // `File` descriptors are `O_CLOEXEC` in Rust, so spawned commands never inherit the lock.
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(ExecError::io(path))
}

fn errno_to_io(errno: Errno) -> io::Error {
    io::Error::from(errno)
}

impl FileLock {
    /// Takes the lock without waiting.
    pub(crate) fn try_acquire(path: &Path) -> Result<LockAttempt, ExecError> {
        let file = open_lock_file(path)?;
        loop {
            match flock(&file, FlockOperation::NonBlockingLockExclusive) {
                Ok(()) => return Ok(LockAttempt::Acquired(Self { _file: file })),
                Err(Errno::WOULDBLOCK) => return Ok(LockAttempt::Busy),
                Err(Errno::INTR) => {}
                Err(e) => {
                    return Err(ExecError::Io {
                        path: path.to_path_buf(),
                        source: errno_to_io(e),
                    });
                }
            }
        }
    }

    /// Waits until the lock is free.
    pub(crate) fn acquire(path: &Path) -> Result<Self, ExecError> {
        Self::acquire_as(path, FlockOperation::LockExclusive)
    }

    /// Waits until no writer holds the lock; other shared holders do not block.
    pub(crate) fn acquire_shared(path: &Path) -> Result<Self, ExecError> {
        Self::acquire_as(path, FlockOperation::LockShared)
    }

    fn acquire_as(path: &Path, operation: FlockOperation) -> Result<Self, ExecError> {
        let file = open_lock_file(path)?;
        loop {
            match flock(&file, operation) {
                Ok(()) => return Ok(Self { _file: file }),
                Err(Errno::INTR) => {}
                Err(e) => {
                    return Err(ExecError::Io {
                        path: path.to_path_buf(),
                        source: errno_to_io(e),
                    });
                }
            }
        }
    }

    /// Whether another descriptor holds the lock. A missing lock file counts as free.
    pub(crate) fn is_held(path: &Path) -> Result<bool, ExecError> {
        if !path.exists() {
            return Ok(false);
        }
        Ok(matches!(Self::try_acquire(path)?, LockAttempt::Busy))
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

/// Reads at most the last `max` bytes of a file as text; a missing file is empty.
pub(crate) fn tail_of(path: &Path, max: u64) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut file) = File::open(path) else {
        return String::new();
    };
    let len = file.metadata().map_or(0, |m| m.len());
    if file.seek(SeekFrom::Start(len.saturating_sub(max))).is_err() {
        return String::new();
    }
    let mut bytes = Vec::new();
    if file.take(max).read_to_end(&mut bytes).is_err() {
        return String::new();
    }
    String::from_utf8_lossy(&bytes).into_owned()
}
