//! Single-file framed I/O, directory `fsync`, and tree helpers
//! for [`super::FilesystemObjectStore`].

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use strata_substrate::{
    ByteRange, ChildObjectPage, ChildObjectPageBuilder, ObjectPath, StoreError, VersionToken,
};
use uuid::Uuid;

use super::reads::ReadMode;

/// 8-byte file header magic for framed filesystem objects (`magic || token_len || token || body`).
pub(super) const OBJECT_MAGIC: &[u8; 8] = b"STFS0001";
const HEADER_FIXED_LEN: usize = 12;
const MAX_TOKEN_LEN: usize = 1024;
/// Suffix containing `@` (disallowed by `ObjectPath::parse`) so object files never collide with
/// directory prefixes such as `"a"` vs `"a/b"`.
pub(super) const OBJECT_SUFFIX: &str = "@obj";

/// Decoded header metadata for a single-file framed object.
#[derive(Debug)]
pub(super) struct ObjectHeader {
    pub(super) token: VersionToken,
    pub(super) header_len: u64,
    pub(super) payload_len: u64,
}

/// Persists directory metadata after directory creation, atomic renames, or unlinks.
#[cfg(unix)]
pub(super) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
pub(super) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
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

pub(super) fn open_object(
    file: &Path,
    path: &ObjectPath,
    mode: ReadMode,
) -> Result<File, StoreError> {
    File::open(file).map_err(|err| match err.kind() {
        io::ErrorKind::NotFound => StoreError::NotFound(path.clone()),
        _ => mode.object_error(path, "open object", &err),
    })
}

/// Checks that a synced path still links the immutable version that was opened.
#[cfg(unix)]
pub(super) fn verify_object_link(
    file: &File,
    file_path: &Path,
    path: &ObjectPath,
    mode: ReadMode,
) -> Result<(), StoreError> {
    use std::os::unix::fs::MetadataExt;

    let stat_error = |err: io::Error| match err.kind() {
        io::ErrorKind::NotFound => StoreError::NotFound(path.clone()),
        _ => mode.object_error(path, "stat object", &err),
    };
    let opened = file.metadata().map_err(stat_error)?;
    let linked = fs::metadata(file_path).map_err(stat_error)?;
    if (opened.dev(), opened.ino()) != (linked.dev(), linked.ino()) {
        return Err(StoreError::Unavailable(format!(
            "object {path} changed while confirming directory durability"
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn verify_object_link(
    _file: &File,
    _file_path: &Path,
    _path: &ObjectPath,
    _mode: ReadMode,
) -> Result<(), StoreError> {
    Err(StoreError::Invalid(
        "filesystem object store requires Unix directory sync support".to_owned(),
    ))
}

/// Reads and validates only the framed object header without reading the payload bytes.
pub(super) fn read_header(
    file: &mut File,
    path: &ObjectPath,
    mode: ReadMode,
) -> Result<ObjectHeader, StoreError> {
    let corrupt = |reason| StoreError::Corrupt {
        path: path.clone(),
        reason,
    };
    let file_len = file
        .metadata()
        .map_err(|err| mode.object_error(path, "stat object", &err))?
        .len();
    let mut fixed = [0_u8; HEADER_FIXED_LEN];
    read_header_part(file, path, &mut fixed, mode)?;
    if &fixed[..8] != OBJECT_MAGIC {
        return Err(corrupt("invalid header magic".into()));
    }
    let token_len = u32::from_le_bytes([fixed[8], fixed[9], fixed[10], fixed[11]]) as usize;
    if token_len == 0 || token_len > MAX_TOKEN_LEN {
        return Err(corrupt(format!("invalid token length {token_len}")));
    }
    let header_len = (HEADER_FIXED_LEN + token_len) as u64;
    if file_len < header_len {
        return Err(corrupt("truncated header".into()));
    }
    let mut tok_bytes = vec![0_u8; token_len];
    read_header_part(file, path, &mut tok_bytes, mode)?;
    let token_str =
        String::from_utf8(tok_bytes).map_err(|e| corrupt(format!("invalid token UTF-8: {e}")))?;
    Ok(ObjectHeader {
        token: VersionToken::new(token_str),
        header_len,
        payload_len: file_len - header_len,
    })
}

fn read_header_part(
    file: &mut File,
    path: &ObjectPath,
    bytes: &mut [u8],
    mode: ReadMode,
) -> Result<(), StoreError> {
    file.read_exact(bytes).map_err(|err| {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            StoreError::Corrupt {
                path: path.clone(),
                reason: "truncated header".into(),
            }
        } else {
            mode.object_error(path, "read object header", &err)
        }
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
    mode: ReadMode,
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
            .map_err(|err| mode.object_error(path, "seek object", &err))?;
    }
    let to_read = usize::try_from(end - start)
        .map_err(|_| StoreError::Invalid("requested byte range exceeds memory limit".to_owned()))?;
    let mut buf = vec![0_u8; to_read];
    file.read_exact(&mut buf)
        .map_err(|err| mode.object_error(path, "read object payload", &err))?;
    Ok(Bytes::from(buf))
}

/// Syncs and renames a single framed `(token, body)` object file.
/// The caller must sync the destination directory before confirming durability.
pub(super) fn write_framed_atomic(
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
    fs::create_dir_all(parent)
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

    Ok(())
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
#[cfg(unix)]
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

pub(super) fn child_prefixes(
    objects_root: &Path,
    prefix: &ObjectPath,
) -> Result<Vec<ObjectPath>, StoreError> {
    let directory = objects_root.join(prefix.as_str());
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(StoreError::Unavailable(format!(
                "read dir {}: {err}",
                directory.display()
            )));
        }
    };
    let mut children = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| StoreError::Unavailable(format!("dir entry: {err}")))?;
        let kind = entry
            .file_type()
            .map_err(|err| StoreError::Unavailable(format!("entry file type: {err}")))?;
        if kind.is_dir() {
            let child = prefix
                .child(&entry.file_name().to_string_lossy())
                .map_err(|err| StoreError::Invalid(err.to_string()))?;
            children.push(child);
        }
    }
    children.sort();
    Ok(children)
}

pub(super) fn child_object_page(
    dir: &Path,
    prefix: &ObjectPath,
    continuation: Option<&str>,
    limit: NonZeroUsize,
    check_cancelled: &dyn Fn() -> io::Result<()>,
) -> Result<ChildObjectPage, StoreError> {
    let mut page = ChildObjectPageBuilder::new(prefix, continuation, limit)?;
    let mut entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(page.finish()),
        Err(err) => {
            return Err(StoreError::Unavailable(format!(
                "read dir {}: {err}",
                dir.display()
            )));
        }
    };
    loop {
        check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
        let Some(entry) = entries.next() else {
            break;
        };
        check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
        if let Some(path) = child_object_path(prefix, entry)? {
            page.push(path);
        }
    }
    Ok(page.finish())
}

pub(super) fn child_object_path(
    prefix: &ObjectPath,
    entry: io::Result<fs::DirEntry>,
) -> Result<Option<ObjectPath>, StoreError> {
    let entry = entry.map_err(|err| StoreError::Unavailable(format!("dir entry: {err}")))?;
    let kind = entry
        .file_type()
        .map_err(|err| StoreError::Unavailable(format!("entry file type: {err}")))?;
    let file_name = entry.file_name();
    let Some(name) = file_name
        .to_str()
        .and_then(|name| name.strip_suffix(OBJECT_SUFFIX))
        .filter(|_| kind.is_file())
    else {
        return Ok(None);
    };
    prefix
        .child(name)
        .map(Some)
        .map_err(|err| StoreError::Invalid(err.to_string()))
}

/// Visits framed object files below `dir`, which must be inside `objects_root`.
pub(super) fn walk_objects(
    objects_root: &Path,
    dir: &Path,
    check_cancelled: &dyn Fn() -> io::Result<()>,
    visit: &mut impl FnMut(ObjectPath, &Path) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
    let mut entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(StoreError::Unavailable(format!(
                "read dir {}: {e}",
                dir.display()
            )));
        }
    };
    loop {
        check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
        let Some(entry) = entries.next() else {
            return Ok(());
        };
        let entry = entry.map_err(|e| StoreError::Unavailable(format!("dir entry: {e}")))?;
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| StoreError::Unavailable(format!("entry file type: {e}")))?;
        if ft.is_dir() {
            walk_objects(objects_root, &path, check_cancelled, visit)?;
        } else if ft.is_file()
            && let Some(obj_path) = listed_object_path(objects_root, &path)?
        {
            visit(obj_path, &path)?;
        }
    }
}

fn listed_object_path(objects_root: &Path, path: &Path) -> Result<Option<ObjectPath>, StoreError> {
    let rel = path
        .strip_prefix(objects_root)
        .map_err(|e| StoreError::Unavailable(format!("strip prefix: {e}")))?;
    let normalized = rel.to_string_lossy().replace('\\', "/");
    normalized
        .strip_suffix(OBJECT_SUFFIX)
        .map(|name| {
            ObjectPath::parse(name)
                .map_err(|e| StoreError::Invalid(format!("unexpected file path: {e}")))
        })
        .transpose()
}
