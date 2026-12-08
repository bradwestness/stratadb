//! Single-file framed I/O, directory `fsync`, cross-process locking, and tree helpers
//! for [`super::FilesystemObjectStore`].

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;
use strata_substrate::{ByteRange, ObjectPath, StoreError, VersionToken};
use uuid::Uuid;

/// 8-byte file header magic for framed filesystem objects (`magic || token_len || token || body`).
pub(super) const OBJECT_MAGIC: &[u8; 8] = b"STFS0001";
const HEADER_FIXED_LEN: usize = 12;
const MAX_TOKEN_LEN: usize = 1024;
/// Suffix containing `@` (disallowed by `ObjectPath::parse`) so object files never collide with
/// directory prefixes such as `"a"` vs `"a/b"`.
pub(super) const OBJECT_SUFFIX: &str = "@obj";
pub(super) const LOCK_FILE_NAME: &str = ".store.lock";

/// Decoded header metadata for a single-file framed object.
#[derive(Debug)]
pub(super) struct ObjectHeader {
    pub(super) token: VersionToken,
    pub(super) header_len: u64,
    pub(super) payload_len: u64,
}

/// Shared reader lock holding both the OS advisory lock and the in-process read lock.
///
/// Field declaration order guarantees the OS lock file is closed before the in-process guard drops.
pub(super) struct SharedLockGuard<'a> {
    _file: File,
    _rw: RwLockReadGuard<'a, ()>,
}

/// Exclusive writer lock holding both the OS advisory lock and the in-process write lock.
///
/// Field declaration order guarantees the OS lock file is closed before the in-process guard drops.
pub(super) struct ExclusiveLockGuard<'a> {
    _file: File,
    _rw: RwLockWriteGuard<'a, ()>,
}

pub(super) fn lock_shared<'a>(
    in_process: &'a RwLock<()>,
    lock_path: &Path,
) -> Result<SharedLockGuard<'a>, StoreError> {
    let rw = in_process
        .read()
        .map_err(|e| StoreError::Unavailable(format!("store read lock poisoned: {e}")))?;
    let file = open_lock_file(lock_path)?;
    file.lock_shared()
        .map_err(|e| StoreError::Unavailable(format!("acquire shared store lock: {e}")))?;
    Ok(SharedLockGuard {
        _file: file,
        _rw: rw,
    })
}

pub(super) fn lock_exclusive<'a>(
    in_process: &'a RwLock<()>,
    lock_path: &Path,
) -> Result<ExclusiveLockGuard<'a>, StoreError> {
    let rw = in_process
        .write()
        .map_err(|e| StoreError::Unavailable(format!("store write lock poisoned: {e}")))?;
    let file = open_lock_file(lock_path)?;
    file.lock()
        .map_err(|e| StoreError::Unavailable(format!("acquire exclusive store lock: {e}")))?;
    Ok(ExclusiveLockGuard {
        _file: file,
        _rw: rw,
    })
}

pub(super) fn open_lock_file(lock_path: &Path) -> Result<File, StoreError> {
    OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| StoreError::Unavailable(format!("open store lock file: {e}")))
}

/// Persists directory metadata after directory creation, atomic renames, or unlinks.
pub(super) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Ensures `dir` and any missing ancestors up to `stop_at` exist and are `fsync`ed.
pub(super) fn ensure_subdirs_synced(stop_at: &Path, target_dir: &Path) -> io::Result<()> {
    if target_dir.is_dir() {
        return Ok(());
    }
    let mut missing = Vec::new();
    let mut cur = target_dir;
    while !cur.is_dir() {
        missing.push(cur.to_path_buf());
        if cur == stop_at {
            break;
        }
        let Some(parent) = cur.parent() else {
            break;
        };
        cur = parent;
    }
    let existing_ancestor = cur.to_path_buf();
    for dir in missing.iter().rev() {
        match fs::create_dir(dir) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    for dir in &missing {
        sync_dir(dir)?;
    }
    if existing_ancestor.is_dir() {
        sync_dir(&existing_ancestor)?;
    }
    Ok(())
}

/// Maps a validated [`ObjectPath`] to its on-disk framed object file (`<root>/objects/.../<leaf>@obj`).
pub(super) fn object_file_path(
    objects_root: &Path,
    path: &ObjectPath,
) -> Result<PathBuf, StoreError> {
    // Defense-in-depth re-validation against path traversal.
    ObjectPath::parse(path.as_str()).map_err(|e| StoreError::Invalid(e.to_string()))?;
    let mut out = objects_root.to_path_buf();
    let mut segments = path.as_str().split('/').peekable();
    while let Some(seg) = segments.next() {
        if segments.peek().is_none() {
            out.push(format!("{seg}{OBJECT_SUFFIX}"));
        } else {
            out.push(seg);
        }
    }
    Ok(out)
}

/// Reads and validates only the framed object header without reading the payload bytes.
pub(super) fn read_header(file: &mut File, path: &ObjectPath) -> Result<ObjectHeader, StoreError> {
    let file_len = file
        .metadata()
        .map_err(|e| StoreError::Unavailable(format!("stat object {path}: {e}")))?
        .len();
    let mut fixed = [0_u8; HEADER_FIXED_LEN];
    file.read_exact(&mut fixed)
        .map_err(|e| StoreError::Unavailable(format!("read object header {path}: {e}")))?;
    if &fixed[..8] != OBJECT_MAGIC {
        return Err(StoreError::Unavailable(format!(
            "corrupt object header magic at {path}"
        )));
    }
    let token_len = u32::from_le_bytes([fixed[8], fixed[9], fixed[10], fixed[11]]) as usize;
    if token_len == 0 || token_len > MAX_TOKEN_LEN {
        return Err(StoreError::Unavailable(format!(
            "corrupt object token length {token_len} at {path}"
        )));
    }
    let header_len = (HEADER_FIXED_LEN + token_len) as u64;
    if file_len < header_len {
        return Err(StoreError::Unavailable(format!(
            "truncated object header at {path}"
        )));
    }
    let mut tok_bytes = vec![0_u8; token_len];
    file.read_exact(&mut tok_bytes)
        .map_err(|e| StoreError::Unavailable(format!("read object token {path}: {e}")))?;
    let token_str = String::from_utf8(tok_bytes).map_err(|e| {
        StoreError::Unavailable(format!("corrupt object token UTF-8 at {path}: {e}"))
    })?;
    Ok(ObjectHeader {
        token: VersionToken::new(token_str),
        header_len,
        payload_len: file_len - header_len,
    })
}

/// Reads either the full payload or only the requested clipped byte range (`OS5`).
///
/// Assumes `file` is positioned right after the header (as left by [`read_header`]).
pub(super) fn read_payload_range(
    file: &mut File,
    path: &ObjectPath,
    header: &ObjectHeader,
    range: Option<ByteRange>,
) -> Result<Bytes, StoreError> {
    let (start, end) = match range {
        None => (0, header.payload_len),
        Some(r) => (
            r.start.min(header.payload_len),
            r.end.min(header.payload_len),
        ),
    };
    if start >= end {
        return Ok(Bytes::new());
    }
    if start > 0 {
        let offset = header
            .header_len
            .checked_add(start)
            .ok_or_else(|| StoreError::Invalid("byte range offset overflow".to_owned()))?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| StoreError::Unavailable(format!("seek object {path}: {e}")))?;
    }
    let to_read = usize::try_from(end - start)
        .map_err(|_| StoreError::Invalid("requested byte range exceeds memory limit".to_owned()))?;
    let mut buf = vec![0_u8; to_read];
    file.read_exact(&mut buf)
        .map_err(|e| StoreError::Unavailable(format!("read object payload {path}: {e}")))?;
    Ok(Bytes::from(buf))
}

/// Atomically writes a single framed `(token, body)` object file and `fsync`s its parent directory.
pub(super) fn write_framed_atomic(
    objects_root: &Path,
    tmp_root: &Path,
    target: &Path,
    token: &VersionToken,
    body: &[u8],
) -> Result<(), StoreError> {
    let tok_bytes = token.as_str().as_bytes();
    if tok_bytes.is_empty() || tok_bytes.len() > MAX_TOKEN_LEN {
        return Err(StoreError::Invalid(
            "version token length out of bounds".to_owned(),
        ));
    }
    let tok_len = u32::try_from(tok_bytes.len())
        .map_err(|_| StoreError::Invalid("version token length overflow".to_owned()))?;

    let parent = target
        .parent()
        .ok_or_else(|| StoreError::Invalid("target object path has no parent".to_owned()))?;
    ensure_subdirs_synced(objects_root, parent)
        .map_err(|e| StoreError::Unavailable(format!("create parent dir: {e}")))?;

    let tmp_path = tmp_root.join(format!("{}.tmp", Uuid::new_v4().simple()));
    let mut tmp = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|e| StoreError::Unavailable(format!("create temp file: {e}")))?;
    let write_res = tmp
        .write_all(OBJECT_MAGIC)
        .and_then(|()| tmp.write_all(&tok_len.to_le_bytes()))
        .and_then(|()| tmp.write_all(tok_bytes))
        .and_then(|()| tmp.write_all(body))
        .and_then(|()| tmp.sync_data());
    if let Err(err) = write_res {
        drop(tmp);
        let _ = fs::remove_file(&tmp_path);
        return Err(StoreError::Unavailable(format!("write temp file: {err}")));
    }
    drop(tmp);

    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(StoreError::Unavailable(format!("atomic rename: {err}")));
    }

    sync_dir(parent)
        .map_err(|e| StoreError::Indeterminate(format!("sync parent dir after rename: {e}")))
}

/// Best-effort cleanup of empty parent directories below `objects_root` after a delete.
pub(super) fn prune_empty_parents(objects_root: &Path, start: &Path) {
    let mut cur = start;
    while cur != objects_root && cur.starts_with(objects_root) {
        if fs::remove_dir(cur).is_ok()
            && let Some(parent) = cur.parent()
        {
            let _ = sync_dir(parent);
            cur = parent;
            continue;
        }
        break;
    }
}

/// Reclaims stale staging files in `tmp_root` (caller must hold an exclusive store lock).
pub(super) fn sweep_tmp_dir(tmp_root: &Path) -> io::Result<()> {
    let mut removed_any = false;
    for entry in fs::read_dir(tmp_root)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            match fs::remove_file(entry.path()) {
                Ok(()) => removed_any = true,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
    }
    if removed_any {
        sync_dir(tmp_root)?;
    }
    Ok(())
}

/// Walks `dir` (which must be `objects_root` or a subdirectory of it) collecting framed object files.
pub(super) fn walk_objects(
    objects_root: &Path,
    dir: &Path,
    out: &mut Vec<(ObjectPath, PathBuf)>,
) -> Result<(), StoreError> {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(StoreError::Unavailable(format!(
                "read dir {}: {e}",
                dir.display()
            )));
        }
    };
    for entry in entries {
        let entry = entry.map_err(|e| StoreError::Unavailable(format!("dir entry: {e}")))?;
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| StoreError::Unavailable(format!("entry file type: {e}")))?;
        if ft.is_dir() {
            walk_objects(objects_root, &path, out)?;
        } else if ft.is_file() {
            let rel = path
                .strip_prefix(objects_root)
                .map_err(|e| StoreError::Unavailable(format!("strip prefix: {e}")))?;
            let normalized = rel.to_string_lossy().replace('\\', "/");
            let Some(trimmed) = normalized.strip_suffix(OBJECT_SUFFIX) else {
                continue;
            };
            let obj_path = ObjectPath::parse(trimmed)
                .map_err(|e| StoreError::Invalid(format!("unexpected file path: {e}")))?;
            out.push((obj_path, path));
        }
    }
    Ok(())
}
