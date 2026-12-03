//! Archiving the declared outputs of a `build` and restoring them into a worktree.
//!
//! Extraction treats the archive as hostile: it may come from a shared cache. Every entry must
//! lie under a declared output root, no path may contain `..` or be absolute, no entry may sit
//! below a symlink, and every symlink must resolve inside its own root. Anything else rejects
//! the whole archive before the worktree is touched.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink};
use std::path::{Component, Path, PathBuf};

use cachette_core::key::{ContentHash, validate_output_roots};
use tar::{Archive, Builder, EntryType, Header};
use uuid::Uuid;

use crate::error::ExecError;
use crate::fsutil::{FileLock, remove_any};
use crate::layout::StateLayout;
use crate::snapshot::normalize_rel;

const ZSTD_LEVEL: i32 = 3;

/// The exclusive right to modify the output roots of one worktree.
///
/// Held for the whole materialisation: cleaning the perimeters, extracting into a staging
/// directory and renaming it into place. Dropping it releases the kernel lock.
#[derive(Debug)]
pub struct WorktreeLock {
    _lock: FileLock,
}

impl WorktreeLock {
    /// Waits for the lock of `repo_root`.
    pub fn acquire(layout: &StateLayout, repo_root: &Path) -> Result<Self, ExecError> {
        let path = layout.worktree_lock(repo_root);
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).map_err(ExecError::io(dir))?;
        }
        Ok(Self {
            _lock: FileLock::acquire(&path)?,
        })
    }
}

fn unusable(path: &str, reason: &'static str) -> ExecError {
    ExecError::UnusableOutput {
        path: path.to_owned(),
        reason,
    }
}

fn unsafe_entry(entry: &str, reason: &'static str) -> ExecError {
    ExecError::UnsafeArchive {
        entry: entry.to_owned(),
        reason,
    }
}

fn file_mode(mode: u32) -> u32 {
    if mode & 0o111 == 0 { 0o644 } else { 0o755 }
}

/// Whether a symlink target stays inside its output root.
///
/// `..` may only lead the target, so the position after each step is known exactly without
/// resolving other links; `depth` is how far below the root the link's directory is.
fn link_stays_inside(target: &Path, depth: usize) -> Result<(), &'static str> {
    if target.as_os_str().is_empty() {
        return Err("empty symlink target");
    }
    let mut remaining = depth;
    let mut seen_normal = false;
    for component in target.components() {
        match component {
            Component::ParentDir if seen_normal => return Err("`..` after a path segment"),
            Component::ParentDir => {
                remaining = remaining
                    .checked_sub(1)
                    .ok_or("symlink leaves its output root")?;
            }
            Component::Normal(name) => {
                if name.to_string_lossy().eq_ignore_ascii_case(".git") {
                    return Err("symlink into .git");
                }
                seen_normal = true;
            }
            Component::CurDir => {}
            Component::RootDir | Component::Prefix(_) => return Err("absolute symlink target"),
        }
    }
    Ok(())
}

fn components_of(rel: &str) -> Vec<String> {
    normalize_rel(rel)
        .split('/')
        .filter(|c| *c != ".")
        .map(str::to_owned)
        .collect()
}

/// Archives `outputs` (repository-relative roots) found under `base` into `dest`.
///
/// The archive is deterministic: sorted entries, no owners, no timestamps. Returns the hash of
/// the compressed file.
pub fn archive_outputs(
    base: &Path,
    outputs: &[String],
    dest: &Path,
) -> Result<ContentHash, ExecError> {
    validate_output_roots(outputs, &[])?;
    let file = File::create(dest).map_err(ExecError::io(dest))?;
    let encoder =
        zstd::Encoder::new(BufWriter::new(file), ZSTD_LEVEL).map_err(ExecError::io(dest))?;
    let mut builder = Builder::new(encoder);
    builder.mode(tar::HeaderMode::Deterministic);
    let mut roots: Vec<String> = outputs.iter().map(|o| normalize_rel(o)).collect();
    roots.sort_unstable();
    for root in &roots {
        let abs = base.join(root);
        match fs::symlink_metadata(&abs) {
            Ok(meta) if meta.is_dir() || meta.is_file() => {}
            Ok(_) => return Err(unusable(root, "must be a directory or a regular file")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(unusable(root, "the task did not produce it"));
            }
            Err(e) => return Err(ExecError::io(&abs)(e)),
        }
        append_tree(&mut builder, base, root, 0, dest)?;
    }
    let encoder = builder.into_inner().map_err(ExecError::io(dest))?;
    let mut writer = encoder.finish().map_err(ExecError::io(dest))?;
    io::Write::flush(&mut writer).map_err(ExecError::io(dest))?;
    drop(writer);
    hash_file(dest)
}

fn header(kind: EntryType, mode: u32) -> Header {
    let mut header = Header::new_gnu();
    header.set_entry_type(kind);
    header.set_mode(mode);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header
}

fn append_tree(
    builder: &mut Builder<zstd::Encoder<'_, BufWriter<File>>>,
    base: &Path,
    rel: &str,
    depth: usize,
    dest: &Path,
) -> Result<(), ExecError> {
    let abs = base.join(rel);
    let meta = fs::symlink_metadata(&abs).map_err(ExecError::io(&abs))?;
    let io_err = ExecError::io(dest);
    if meta.is_symlink() {
        let target = fs::read_link(&abs).map_err(ExecError::io(&abs))?;
        link_stays_inside(&target, depth.saturating_sub(1))
            .map_err(|reason| unusable(rel, reason))?;
        let mut h = header(EntryType::Symlink, 0o777);
        h.set_size(0);
        builder.append_link(&mut h, rel, &target).map_err(io_err)?;
    } else if meta.is_dir() {
        let mut h = header(EntryType::Directory, 0o755);
        h.set_size(0);
        builder
            .append_data(&mut h, rel, io::empty())
            .map_err(io_err)?;
        let mut names: Vec<String> = Vec::new();
        for entry in fs::read_dir(&abs).map_err(ExecError::io(&abs))? {
            let name = entry.map_err(ExecError::io(&abs))?.file_name();
            names.push(
                name.into_string()
                    .map_err(|_| unusable(rel, "file name is not valid UTF-8"))?,
            );
        }
        names.sort_unstable();
        for name in names {
            append_tree(builder, base, &format!("{rel}/{name}"), depth + 1, dest)?;
        }
    } else if meta.is_file() {
        let mut h = header(EntryType::Regular, file_mode(meta.permissions().mode()));
        h.set_size(meta.len());
        let file = File::open(&abs).map_err(ExecError::io(&abs))?;
        builder.append_data(&mut h, rel, file).map_err(io_err)?;
    } else {
        return Err(unusable(rel, "contains a special file"));
    }
    Ok(())
}

/// Hash of a file's bytes.
pub fn hash_file(path: &Path) -> Result<ContentHash, ExecError> {
    let mut hasher = blake3::Hasher::new();
    let mut file = File::open(path).map_err(ExecError::io(path))?;
    hasher
        .update_reader(&mut file)
        .map_err(ExecError::io(path))?;
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

struct Staging {
    root_components: Vec<String>,
    final_path: PathBuf,
    temp: PathBuf,
    present: bool,
}

/// Replaces the declared output roots of a worktree with the content of `archive`.
///
/// The archive is extracted next to each root first; only when all of it was accepted are the
/// old roots moved aside and the new ones renamed in. A rejected archive leaves the worktree
/// exactly as it was. `_lock` proves the caller holds the worktree's write lock.
pub fn restore_outputs(
    _lock: &WorktreeLock,
    archive: &Path,
    repo_root: &Path,
    outputs: &[String],
) -> Result<(), ExecError> {
    validate_output_roots(outputs, &[])?;
    let mut stagings = Vec::new();
    for output in outputs {
        let components = components_of(output);
        let final_path = repo_root.join(components.join("/"));
        let parent = final_path.parent().unwrap_or(repo_root);
        ensure_real_dirs(repo_root, parent)?;
        let name = components.last().map_or("out", String::as_str);
        stagings.push(Staging {
            temp: parent.join(format!(".{name}.cachette-new-{}", Uuid::now_v7().simple())),
            root_components: components,
            final_path,
            present: false,
        });
    }
    let extracted = extract_archive(archive, &mut stagings);
    if let Err(e) = extracted {
        for staging in &stagings {
            let _ = remove_any(&staging.temp);
        }
        return Err(e);
    }
    if let Some(missing) = stagings.iter().find(|s| !s.present) {
        let name = missing.root_components.join("/");
        for staging in &stagings {
            let _ = remove_any(&staging.temp);
        }
        return Err(unsafe_entry(
            &name,
            "the archive lacks a declared output root",
        ));
    }
    for staging in &stagings {
        swap_into_place(staging)?;
    }
    Ok(())
}

/// Creates the missing directories between the worktree and `dir`, refusing symlinks.
fn ensure_real_dirs(repo_root: &Path, dir: &Path) -> Result<(), ExecError> {
    let relative = dir.strip_prefix(repo_root).unwrap_or(Path::new(""));
    let mut current = repo_root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(unusable(
                    &current.to_string_lossy(),
                    "an ancestor of an output root is a symlink or a file",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&current).map_err(ExecError::io(&current))?;
            }
            Err(e) => return Err(ExecError::io(&current)(e)),
        }
    }
    Ok(())
}

fn swap_into_place(staging: &Staging) -> Result<(), ExecError> {
    let parent = staging.final_path.parent().unwrap_or(Path::new("."));
    let name = staging.root_components.last().map_or("out", String::as_str);
    let old = parent.join(format!(".{name}.cachette-old-{}", Uuid::now_v7().simple()));
    let had_old = match fs::rename(&staging.final_path, &old) {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => {
            let _ = remove_any(&staging.temp);
            return Err(ExecError::io(&staging.final_path)(e));
        }
    };
    if let Err(e) = fs::rename(&staging.temp, &staging.final_path) {
        if had_old {
            let _ = fs::rename(&old, &staging.final_path);
        }
        let _ = remove_any(&staging.temp);
        return Err(ExecError::io(&staging.final_path)(e));
    }
    if had_old {
        remove_any(&old).map_err(ExecError::io(&old))?;
    }
    Ok(())
}

fn extract_archive(archive: &Path, stagings: &mut [Staging]) -> Result<(), ExecError> {
    let file = File::open(archive).map_err(ExecError::io(archive))?;
    let decoder = zstd::Decoder::new(BufReader::new(file)).map_err(ExecError::io(archive))?;
    let mut tar = Archive::new(decoder);
    let mut symlinks: HashSet<Vec<String>> = HashSet::new();
    for entry in tar.entries().map_err(ExecError::io(archive))? {
        let mut entry = entry.map_err(ExecError::io(archive))?;
        let kind = entry.header().entry_type();
        if matches!(kind, EntryType::XGlobalHeader | EntryType::XHeader) {
            continue;
        }
        let raw = entry.path().map_err(ExecError::io(archive))?.into_owned();
        let shown = raw.to_string_lossy().into_owned();
        let components = entry_components(&raw, &shown)?;
        let (index, rest) = locate_root(stagings, &components)
            .ok_or_else(|| unsafe_entry(&shown, "outside the declared output roots"))?;
        if (1..=components.len())
            .take(components.len().saturating_sub(1))
            .any(|n| symlinks.contains(&components[..n]))
        {
            return Err(unsafe_entry(&shown, "traverses a symlink"));
        }
        stagings[index].present = true;
        let target = rest
            .iter()
            .fold(stagings[index].temp.clone(), |p, c| p.join(c));
        match kind {
            EntryType::Directory => {
                fs::create_dir_all(&target).map_err(ExecError::io(&target))?;
                fs::set_permissions(&target, fs::Permissions::from_mode(0o755))
                    .map_err(ExecError::io(&target))?;
            }
            EntryType::Regular | EntryType::Continuous => {
                if rest.is_empty() {
                    return Err(unsafe_entry(&shown, "an output root must be a directory"));
                }
                let mode = file_mode(entry.header().mode().map_err(ExecError::io(archive))?);
                write_file(&target, mode, &mut entry, &shown)?;
            }
            EntryType::Symlink => {
                if rest.is_empty() {
                    return Err(unsafe_entry(&shown, "an output root cannot be a symlink"));
                }
                let link = entry
                    .link_name()
                    .map_err(ExecError::io(archive))?
                    .ok_or_else(|| unsafe_entry(&shown, "symlink without a target"))?
                    .into_owned();
                link_stays_inside(&link, rest.len().saturating_sub(1))
                    .map_err(|reason| unsafe_entry(&shown, reason))?;
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent).map_err(ExecError::io(parent))?;
                }
                symlink(&link, &target).map_err(|e| {
                    if e.kind() == io::ErrorKind::AlreadyExists {
                        unsafe_entry(&shown, "duplicate entry")
                    } else {
                        ExecError::io(&target)(e)
                    }
                })?;
                symlinks.insert(components);
            }
            _ => return Err(unsafe_entry(&shown, "entry type is not allowed")),
        }
    }
    Ok(())
}

fn write_file(
    target: &Path,
    mode: u32,
    source: &mut impl Read,
    shown: &str,
) -> Result<(), ExecError> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).map_err(ExecError::io(parent))?;
    }
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(target)
        .map_err(|e| {
            if e.kind() == io::ErrorKind::AlreadyExists {
                unsafe_entry(shown, "duplicate entry")
            } else {
                ExecError::io(target)(e)
            }
        })?;
    io::copy(source, &mut file).map_err(ExecError::io(target))?;
    // The process umask may have narrowed `mode`; the archive is authoritative.
    fs::set_permissions(target, fs::Permissions::from_mode(mode)).map_err(ExecError::io(target))?;
    Ok(())
}

fn entry_components(raw: &Path, shown: &str) -> Result<Vec<String>, ExecError> {
    let mut components = Vec::new();
    for component in raw.components() {
        match component {
            Component::Normal(name) => {
                let name = name
                    .to_str()
                    .ok_or_else(|| unsafe_entry(shown, "path is not valid UTF-8"))?;
                if name.eq_ignore_ascii_case(".git") {
                    return Err(unsafe_entry(shown, "path goes through .git"));
                }
                components.push(name.to_owned());
            }
            Component::CurDir => {}
            Component::ParentDir => return Err(unsafe_entry(shown, "path contains `..`")),
            Component::RootDir | Component::Prefix(_) => {
                return Err(unsafe_entry(shown, "absolute path"));
            }
        }
    }
    if shown.contains('\0') || shown.contains('\\') || components.is_empty() {
        return Err(unsafe_entry(shown, "malformed path"));
    }
    Ok(components)
}

fn locate_root(stagings: &[Staging], components: &[String]) -> Option<(usize, Vec<String>)> {
    stagings.iter().enumerate().find_map(|(index, staging)| {
        components
            .strip_prefix(staging.root_components.as_slice())
            .map(|rest| (index, rest.to_vec()))
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    type RawEntry<'a> = (&'a str, EntryType, &'a str, &'a str);

    fn layout(dir: &Path) -> StateLayout {
        StateLayout::new(dir.join("state"))
    }

    fn make_tree(base: &Path) {
        fs::create_dir_all(base.join("dist/sub")).unwrap();
        fs::write(base.join("dist/a.txt"), "alpha").unwrap();
        fs::write(base.join("dist/sub/run.sh"), "#!/bin/sh").unwrap();
        fs::set_permissions(
            base.join("dist/sub/run.sh"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        symlink("a.txt", base.join("dist/link")).unwrap();
    }

    /// Writes a tar.zst whose entries are given verbatim, bypassing the builder's path checks.
    fn raw_archive(dest: &Path, entries: &[RawEntry<'_>]) {
        let encoder = zstd::Encoder::new(File::create(dest).unwrap(), 1).unwrap();
        let mut builder = Builder::new(encoder);
        for (path, kind, link, data) in entries {
            let mut h = Header::new_gnu();
            h.set_entry_type(*kind);
            h.set_mode(0o644);
            h.set_size(u64::try_from(data.len()).unwrap());
            {
                let gnu = h.as_gnu_mut().unwrap();
                gnu.name[..path.len()].copy_from_slice(path.as_bytes());
                gnu.linkname[..link.len()].copy_from_slice(link.as_bytes());
            }
            h.set_cksum();
            builder.append(&h, data.as_bytes()).unwrap();
        }
        builder
            .into_inner()
            .unwrap()
            .finish()
            .unwrap()
            .flush()
            .unwrap();
    }

    #[test]
    fn roundtrip_preserves_modes_symlinks_and_replaces_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("snap"), dir.path().join("wt"));
        make_tree(&src);
        fs::create_dir_all(dst.join("dist")).unwrap();
        fs::write(dst.join("dist/stale.txt"), "old").unwrap();
        let archive = dir.path().join("out.tar.zst");
        let outputs = vec!["dist".to_owned()];
        let hash = archive_outputs(&src, &outputs, &archive).unwrap();
        assert_eq!(hash, hash_file(&archive).unwrap());
        let archive2 = dir.path().join("out2.tar.zst");
        assert_eq!(
            archive_outputs(&src, &outputs, &archive2).unwrap(),
            hash,
            "deterministic"
        );

        let lock = WorktreeLock::acquire(&layout(dir.path()), &dst).unwrap();
        restore_outputs(&lock, &archive, &dst, &outputs).unwrap();
        assert!(!dst.join("dist/stale.txt").exists(), "perimeter is cleaned");
        assert_eq!(fs::read_to_string(dst.join("dist/a.txt")).unwrap(), "alpha");
        assert_eq!(
            fs::metadata(dst.join("dist/sub/run.sh"))
                .unwrap()
                .permissions()
                .mode()
                & 0o111,
            0o111
        );
        assert_eq!(
            fs::read_link(dst.join("dist/link")).unwrap(),
            Path::new("a.txt")
        );
        let leftovers: Vec<_> = fs::read_dir(&dst).unwrap().flatten().collect();
        assert_eq!(leftovers.len(), 1, "no staging or backup left behind");
    }

    #[test]
    fn hostile_archives_are_rejected_and_leave_the_worktree_alone() {
        let dir = tempfile::tempdir().unwrap();
        let wt = dir.path().join("wt");
        fs::create_dir_all(wt.join("dist")).unwrap();
        fs::create_dir_all(wt.join(".git/hooks")).unwrap();
        fs::write(wt.join("dist/keep.txt"), "keep").unwrap();
        let lock = WorktreeLock::acquire(&layout(dir.path()), &wt).unwrap();
        let outputs = vec!["dist".to_owned()];
        let file = EntryType::Regular;
        let dir_entry = ("dist/", EntryType::Directory, "", "");
        let cases: Vec<(&str, Vec<RawEntry<'_>>)> = vec![
            (
                "parent dir",
                vec![dir_entry, ("dist/../.git/hooks/pwn", file, "", "x")],
            ),
            (
                "leading parent dir",
                vec![("../.git/hooks/pwn", file, "", "x")],
            ),
            ("absolute", vec![("/tmp/pwn", file, "", "x")]),
            (
                "outside roots",
                vec![dir_entry, (".git/hooks/pwn", file, "", "x")],
            ),
            ("other path", vec![dir_entry, ("other/x", file, "", "x")]),
            (
                "symlink out",
                vec![
                    dir_entry,
                    ("dist/l", EntryType::Symlink, "../.git/hooks", ""),
                ],
            ),
            (
                "symlink absolute",
                vec![dir_entry, ("dist/l", EntryType::Symlink, "/etc", "")],
            ),
            (
                "symlink dotdot after name",
                vec![dir_entry, ("dist/m", EntryType::Symlink, "d/../../x", "")],
            ),
            (
                "write through symlink",
                vec![
                    dir_entry,
                    ("dist/d", EntryType::Directory, "", ""),
                    ("dist/d/l", EntryType::Symlink, "..", ""),
                    ("dist/d/l/pwn", file, "", "x"),
                ],
            ),
            (
                "hardlink",
                vec![dir_entry, ("dist/h", EntryType::Link, "../.git/config", "")],
            ),
            ("fifo", vec![dir_entry, ("dist/f", EntryType::Fifo, "", "")]),
            (
                "duplicate",
                vec![
                    dir_entry,
                    ("dist/a", file, "", "1"),
                    ("dist/a", file, "", "2"),
                ],
            ),
            (
                "missing root",
                vec![("elsewhere/", EntryType::Directory, "", "")],
            ),
        ];
        for (name, entries) in cases {
            let archive = dir.path().join("evil.tar.zst");
            raw_archive(&archive, &entries);
            let result = restore_outputs(&lock, &archive, &wt, &outputs);
            assert!(result.is_err(), "{name} must be rejected");
            assert_eq!(
                fs::read_to_string(wt.join("dist/keep.txt")).unwrap(),
                "keep",
                "{name}"
            );
            assert!(!wt.join(".git/hooks/pwn").exists(), "{name}");
            assert_eq!(
                fs::read_dir(wt.join(".git/hooks")).unwrap().count(),
                0,
                "{name}"
            );
            let names: Vec<_> = fs::read_dir(&wt)
                .unwrap()
                .flatten()
                .map(|e| e.file_name())
                .collect();
            assert_eq!(names.len(), 2, "{name}: staging cleaned up, got {names:?}");
        }
    }

    #[test]
    fn archiving_refuses_symlinks_that_leave_the_root() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("dist")).unwrap();
        symlink("../secret", dir.path().join("dist/l")).unwrap();
        let err = archive_outputs(
            dir.path(),
            &["dist".to_owned()],
            &dir.path().join("o.tar.zst"),
        )
        .unwrap_err();
        assert!(matches!(err, ExecError::UnusableOutput { .. }), "{err}");
        let err = archive_outputs(
            dir.path(),
            &["nope".to_owned()],
            &dir.path().join("o.tar.zst"),
        )
        .unwrap_err();
        assert!(matches!(err, ExecError::UnusableOutput { .. }), "{err}");
    }

    #[test]
    fn ancestor_symlink_of_a_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let wt = dir.path().join("wt");
        fs::create_dir_all(wt.join(".git/hooks")).unwrap();
        symlink(".git/hooks", wt.join("build")).unwrap();
        let src = dir.path().join("snap");
        fs::create_dir_all(src.join("build/out")).unwrap();
        fs::write(src.join("build/out/x"), "x").unwrap();
        let outputs = vec!["build/out".to_owned()];
        let archive = dir.path().join("o.tar.zst");
        archive_outputs(&src, &outputs, &archive).unwrap();
        let lock = WorktreeLock::acquire(&layout(dir.path()), &wt).unwrap();
        assert!(restore_outputs(&lock, &archive, &wt, &outputs).is_err());
        assert_eq!(fs::read_dir(wt.join(".git/hooks")).unwrap().count(), 0);
    }

    #[test]
    fn the_worktree_lock_serialises_writers() {
        let dir = tempfile::tempdir().unwrap();
        let state = layout(dir.path());
        let wt = dir.path().join("wt");
        let first = WorktreeLock::acquire(&state, &wt).unwrap();
        let path = state.worktree_lock(&wt);
        assert!(matches!(
            FileLock::try_acquire(&path).unwrap(),
            crate::fsutil::LockAttempt::Busy
        ));
        drop(first);
        // Another test thread may be between `fork` and `exec` with a copy of the descriptor,
        // which keeps the lock for a few microseconds: poll instead of asserting at once.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !matches!(
            FileLock::try_acquire(&path).unwrap(),
            crate::fsutil::LockAttempt::Acquired(_)
        ) {
            assert!(std::time::Instant::now() < deadline, "lock never released");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
}
