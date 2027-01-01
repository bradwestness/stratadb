//! Pure filesystem I/O, streaming SHA-256 hashing, staged atomic publishing,
//! directory `fsync`, and symlink-safe directory listing helpers for [`super::RawFilesystemExportStore`].

use std::ffi::OsStr;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind, Read, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use strata_substrate::{
    ByteRange, ChildObjectPage, ChildObjectPageBuilder, ObjectMeta, ObjectPath, StoreError,
    VersionToken, WallTime,
};
use uuid::Uuid;

pub(super) const INTERNAL_PREFIX: &str = ".strata-export";
const HASH_BUF_LEN: usize = 64 * 1024;
const MAX_EXPORT_DIR_DEPTH: usize = 32;
const MAX_EXPORT_LIST_ENTRIES: usize = 100_000;

/// Opens a regular file without following symlinks and verifies that the open file descriptor
/// still matches the pre-open `symlink_metadata` identity (preventing TOCTOU symlink swaps).
pub(super) fn open_regular_file_checked(path: &Path) -> io::Result<File> {
    let lstat = fs::symlink_metadata(path)?;
    if lstat.file_type().is_symlink() || !lstat.file_type().is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "refusing to open non-regular or symlink path: {}",
                path.display()
            ),
        ));
    }
    let file = File::open(path)?;
    let fstat = file.metadata()?;
    if !fstat.file_type().is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("opened path is not a regular file: {}", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if lstat.dev() != fstat.dev() || lstat.ino() != fstat.ino() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("TOCTOU file swap detected on {}", path.display()),
            ));
        }
    }
    Ok(file)
}

#[derive(Clone, Copy)]
pub(super) enum LockMode {
    Shared,
    Exclusive,
}

pub(super) fn try_open_and_lock(
    lock_path: &Path,
    mode: LockMode,
) -> Result<Option<File>, StoreError> {
    ensure_lock_file_not_symlink(lock_path).map_err(|e| {
        if e.kind() == ErrorKind::InvalidInput {
            StoreError::Invalid(e.to_string())
        } else {
            StoreError::Unavailable(e.to_string())
        }
    })?;
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| StoreError::Unavailable(format!("open store lock: {e}")))?;
    let res = match mode {
        LockMode::Shared => file.try_lock_shared(),
        LockMode::Exclusive => file.try_lock(),
    };
    match res {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(StoreError::Unavailable(format!("lock store: {e}"))),
    }
}

pub(super) fn is_internal_name(name: &OsStr) -> bool {
    name.to_string_lossy().starts_with(INTERNAL_PREFIX)
}

pub(super) fn ensure_lock_file_not_symlink(lock_path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(lock_path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "store lock file must not be a symlink: {}",
                lock_path.display()
            ),
        )),
        Ok(meta) if !meta.file_type().is_file() => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "store lock path is not a regular file: {}",
                lock_path.display()
            ),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(super) fn stage_temp_file(parent: &Path, body: &[u8]) -> Result<PathBuf, StoreError> {
    let tmp = parent.join(format!("{INTERNAL_PREFIX}-{}.tmp", Uuid::new_v4().simple()));
    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        file.write_all(body)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(StoreError::Unavailable(e.to_string()));
    }
    Ok(tmp)
}

pub(super) fn publish_create(tmp: &Path, dest: &Path, path: &ObjectPath) -> Result<(), StoreError> {
    publish_create_with(tmp, dest, path, |src, dst| fs::hard_link(src, dst))
}

pub(super) fn publish_create_with(
    tmp: &Path,
    dest: &Path,
    path: &ObjectPath,
    link: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> Result<(), StoreError> {
    match link(tmp, dest) {
        Ok(()) => {
            let _ = fs::remove_file(tmp);
            Ok(())
        }
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(tmp);
            Err(StoreError::AlreadyExists(path.clone()))
        }
        Err(e) if e.kind() == ErrorKind::Unsupported => publish_create_fallback(tmp, dest, path),
        Err(e) => {
            let _ = fs::remove_file(tmp);
            Err(StoreError::Unavailable(e.to_string()))
        }
    }
}

fn publish_create_fallback(tmp: &Path, dest: &Path, path: &ObjectPath) -> Result<(), StoreError> {
    // Caller holds the cross-process exclusive store lock.
    match fs::symlink_metadata(dest) {
        Ok(_) => {
            let _ = fs::remove_file(tmp);
            Err(StoreError::AlreadyExists(path.clone()))
        }
        Err(meta_err) if meta_err.kind() == ErrorKind::NotFound => publish_replace(tmp, dest),
        Err(meta_err) => {
            let _ = fs::remove_file(tmp);
            Err(StoreError::Unavailable(meta_err.to_string()))
        }
    }
}

pub(super) fn publish_replace(tmp: &Path, dest: &Path) -> Result<(), StoreError> {
    fs::rename(tmp, dest).map_err(|e| {
        let _ = fs::remove_file(tmp);
        StoreError::Unavailable(e.to_string())
    })
}

pub(super) fn open_dir_if_present(dir: &Path) -> Result<Option<fs::ReadDir>, StoreError> {
    match fs::symlink_metadata(dir) {
        Ok(m) if m.file_type().is_dir() => {}
        Ok(_) => return Ok(None),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StoreError::Unavailable(e.to_string())),
    }
    match fs::read_dir(dir) {
        Ok(rd) => Ok(Some(rd)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(StoreError::Unavailable(e.to_string())),
    }
}

pub(super) fn list_direct_child_page(
    dir: &Path,
    prefix: &ObjectPath,
    continuation: Option<&str>,
    limit: NonZeroUsize,
) -> Result<ChildObjectPage, StoreError> {
    let mut builder = ChildObjectPageBuilder::new(prefix, continuation, limit)?;
    let Some(entries) = open_dir_if_present(dir)? else {
        return Ok(builder.finish());
    };
    for entry in entries {
        if let Some(name) = regular_child_file_name(entry)?
            && let Ok(child) = prefix.child(&name)
        {
            builder.push(child);
        }
    }
    Ok(builder.finish())
}

fn regular_child_file_name(entry: io::Result<fs::DirEntry>) -> Result<Option<String>, StoreError> {
    let entry = entry.map_err(|e| StoreError::Unavailable(e.to_string()))?;
    let name = entry.file_name();
    if is_internal_name(&name) {
        return Ok(None);
    }
    let ft = match entry.file_type() {
        Ok(ft) => ft,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StoreError::Unavailable(e.to_string())),
    };
    if !ft.is_file() {
        return Ok(None);
    }
    Ok(name.to_str().map(str::to_owned))
}

pub(super) fn collect_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<ObjectMeta>,
) -> Result<(), StoreError> {
    collect_files_bounded(root, dir, out, 0)
}

fn collect_files_bounded(
    root: &Path,
    dir: &Path,
    out: &mut Vec<ObjectMeta>,
    depth: usize,
) -> Result<(), StoreError> {
    if depth > MAX_EXPORT_DIR_DEPTH {
        return Err(StoreError::Invalid(format!(
            "export directory nesting exceeds maximum depth of {MAX_EXPORT_DIR_DEPTH}"
        )));
    }
    let Some(entries) = open_dir_if_present(dir)? else {
        return Ok(());
    };
    for entry in entries {
        collect_entry(root, entry, out, depth)?;
    }
    Ok(())
}

fn collect_entry(
    root: &Path,
    entry: io::Result<fs::DirEntry>,
    out: &mut Vec<ObjectMeta>,
    depth: usize,
) -> Result<(), StoreError> {
    let entry = entry.map_err(|e| StoreError::Unavailable(e.to_string()))?;
    if is_internal_name(&entry.file_name()) {
        return Ok(());
    }
    let ft = match entry.file_type() {
        Ok(ft) => ft,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(StoreError::Unavailable(e.to_string())),
    };
    if ft.is_symlink() {
        return Ok(());
    }
    let path = entry.path();
    if ft.is_dir() {
        return collect_files_bounded(root, &path, out, depth + 1);
    }
    if ft.is_file() {
        if out.len() >= MAX_EXPORT_LIST_ENTRIES {
            return Err(StoreError::Invalid(format!(
                "export directory exceeds {MAX_EXPORT_LIST_ENTRIES} files"
            )));
        }
        if let Some(meta) = object_meta_for_file(root, &path)? {
            out.push(meta);
        }
    }
    Ok(())
}

fn object_meta_for_file(root: &Path, path: &Path) -> Result<Option<ObjectMeta>, StoreError> {
    let Ok(rel) = path.strip_prefix(root) else {
        return Ok(None);
    };
    let Ok(obj_path) = ObjectPath::parse(rel.to_string_lossy().replace('\\', "/")) else {
        return Ok(None);
    };
    let (size, token) = match hash_file(path) {
        Ok(pair) => pair,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StoreError::Unavailable(e.to_string())),
    };
    Ok(Some(ObjectMeta {
        path: obj_path,
        size,
        token,
        server_time: Some(now_wall_time()),
    }))
}

pub(super) fn read_and_hash_range(
    file: &mut File,
    range: Option<&ByteRange>,
) -> io::Result<(Bytes, VersionToken)> {
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; HASH_BUF_LEN];
    let mut out = Vec::new();
    let mut offset = 0_u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        hasher.update(chunk);
        append_range_slice(&mut out, chunk, offset, range);
        offset = offset.saturating_add(n as u64);
    }
    Ok((Bytes::from(out), finish_sha256(hasher)))
}

fn append_range_slice(out: &mut Vec<u8>, chunk: &[u8], offset: u64, range: Option<&ByteRange>) {
    let Some(r) = range else {
        out.extend_from_slice(chunk);
        return;
    };
    if r.start >= r.end {
        return;
    }
    let chunk_end = offset.saturating_add(chunk.len() as u64);
    let copy_start = r.start.max(offset);
    let copy_end = r.end.min(chunk_end);
    if copy_start < copy_end {
        let s = usize::try_from(copy_start - offset).unwrap_or(0);
        let e = usize::try_from(copy_end - offset).unwrap_or(chunk.len());
        out.extend_from_slice(&chunk[s..e]);
    }
}

pub(super) fn hash_file(path: &Path) -> io::Result<(u64, VersionToken)> {
    let mut file = open_regular_file_checked(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; HASH_BUF_LEN];
    let mut total = 0_u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((total, finish_sha256(hasher)))
}

pub(super) fn content_token(bytes: &[u8]) -> VersionToken {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    finish_sha256(hasher)
}

fn finish_sha256(hasher: Sha256) -> VersionToken {
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(&mut hex, "{b:02x}");
    }
    VersionToken::new(hex)
}

pub(super) fn sync_created_dirs(
    abs_root: &Path,
    existing_ancestor: Option<&Path>,
) -> io::Result<()> {
    for dir in abs_root.ancestors() {
        sync_dir(dir)?;
        if existing_ancestor.is_some_and(|anc| anc == dir) {
            break;
        }
    }
    Ok(())
}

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

pub(super) fn now_wall_time() -> WallTime {
    let us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    WallTime(u64::try_from(us).unwrap_or(u64::MAX))
}

pub(super) fn map_io_err(path: &ObjectPath, err: &io::Error) -> StoreError {
    if err.kind() == ErrorKind::NotFound {
        StoreError::NotFound(path.clone())
    } else {
        StoreError::Unavailable(err.to_string())
    }
}
