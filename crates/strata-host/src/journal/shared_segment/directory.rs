//! Pins the journal namespace while publishing or recovering shared segments.

use std::fs::{self, File, Metadata};
use std::io;
use std::num::NonZeroU64;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use strata_substrate::LogError;

#[cfg(target_os = "linux")]
use crate::journal::segment_io::{DIR_LOCK_FILE, try_lock_directory};
use crate::journal::segment_names::parse_segment_id;

use super::header::read_header;
use super::{open_segment_file, segment_path};

pub(super) struct LockedDirectory {
    pinned: PinnedDirectory,
    _lock: File,
}

/// Pins a journal namespace for readers that may outlive the writer.
pub(super) struct PinnedDirectory {
    original: PathBuf,
    anchored: PathBuf,
    directory: File,
}

impl LockedDirectory {
    #[cfg(target_os = "linux")]
    pub(super) fn open(path: &Path) -> Result<Self, LogError> {
        let directory = File::from(
            rustix::fs::open(
                path,
                rustix::fs::OFlags::RDONLY
                    | rustix::fs::OFlags::DIRECTORY
                    | rustix::fs::OFlags::CLOEXEC,
                rustix::fs::Mode::empty(),
            )
            .map_err(|err| journal_io(path, &err.into()))?,
        );
        let anchored = descriptor_path(&directory);
        let lock = open_lock(&directory, &anchored, path)?;
        let journal = Self {
            pinned: PinnedDirectory {
                original: path.to_owned(),
                anchored,
                directory,
            },
            _lock: lock,
        };
        journal.verify_path()?;
        Ok(journal)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn open(_path: &Path) -> Result<Self, LogError> {
        Err(unsupported())
    }

    pub(super) fn path(&self) -> &Path {
        self.pinned.path()
    }

    pub(super) fn original_path(&self) -> &Path {
        &self.pinned.original
    }

    pub(super) fn pinned(&self) -> &PinnedDirectory {
        &self.pinned
    }

    pub(super) fn pin_reader(&self) -> Result<PinnedDirectory, LogError> {
        #[cfg(target_os = "linux")]
        {
            let directory = self.pin()?;
            Ok(PinnedDirectory {
                original: self.original_path().to_owned(),
                anchored: descriptor_path(&directory),
                directory,
            })
        }
        #[cfg(not(target_os = "linux"))]
        Err(unsupported())
    }

    pub(super) fn pin(&self) -> Result<File, LogError> {
        self.pinned
            .directory
            .try_clone()
            .map_err(|err| journal_io(self.original_path(), &err))
    }

    pub(super) fn matches(&self, other: &File) -> Result<bool, LogError> {
        let metadata = other
            .metadata()
            .map_err(|err| journal_io(self.original_path(), &err))?;
        self.pinned.matches_metadata(&metadata)
    }

    pub(super) fn verify_path(&self) -> Result<(), LogError> {
        self.pinned.verify_path()
    }

    pub(super) fn require_shared_segments(&self, cut: Option<NonZeroU64>) -> Result<(), LogError> {
        self.visit_sequences(cut, |_| {})
    }

    pub(super) fn shared_sequences(
        &self,
        cut: Option<NonZeroU64>,
    ) -> Result<Vec<NonZeroU64>, LogError> {
        let mut sequences = Vec::new();
        self.visit_sequences(cut, |sequence| sequences.push(sequence))?;
        sequences.sort_unstable();
        Ok(sequences)
    }

    fn visit_sequences(
        &self,
        cut: Option<NonZeroU64>,
        mut visit: impl FnMut(NonZeroU64),
    ) -> Result<(), LogError> {
        let entries =
            fs::read_dir(self.path()).map_err(|err| journal_io(self.original_path(), &err))?;
        for entry in entries {
            let entry = entry.map_err(|err| journal_io(self.original_path(), &err))?;
            let Some(sequence) = entry.file_name().to_str().and_then(parse_segment_id) else {
                continue;
            };
            let sequence = NonZeroU64::new(sequence).ok_or_else(|| {
                LogError::Corrupt("zero sequence in shared segment directory".into())
            })?;
            let path = entry.path();
            if path != segment_path(self.path(), sequence) {
                return Err(LogError::Corrupt(format!(
                    "noncanonical shared segment filename {}",
                    self.original_path().join(entry.file_name()).display()
                )));
            }
            if let Some(cut) = cut {
                if sequence < cut {
                    return Err(LogError::Corrupt(format!(
                        "sealed journal sequence {sequence} precedes trim boundary {cut}"
                    )));
                }
                // Only the exact canonical name committed for unlink is exempt
                // from header validation, even if its bytes are now unreadable.
                if sequence == cut {
                    continue;
                }
            }
            let mut file = open_segment_file(&path)?;
            read_header(&mut file, sequence)?;
            visit(sequence);
        }
        Ok(())
    }

    pub(super) fn link(&self, file: &File, sequence: NonZeroU64) -> Result<(), LogError> {
        self.link_name(file, &super::segment_name(sequence))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn link_name(&self, file: &File, name: &str) -> Result<(), LogError> {
        use rustix::fs::{AtFlags, CWD, linkat};

        // procfs follows the open descriptor without the capability required by AT_EMPTY_PATH.
        linkat(
            CWD,
            descriptor_path(file),
            &self.pinned.directory,
            name,
            AtFlags::SYMLINK_FOLLOW,
        )
        .map_err(|err| {
            LogError::Io(format!(
                "publish shared segment {}: {err}",
                self.original_path().join(name).display()
            ))
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn link_name(&self, _file: &File, _name: &str) -> Result<(), LogError> {
        Err(unsupported())
    }
}

impl PinnedDirectory {
    pub(super) fn path(&self) -> &Path {
        &self.anchored
    }

    pub(super) fn verify_path(&self) -> Result<(), LogError> {
        let current =
            fs::metadata(&self.original).map_err(|err| journal_io(&self.original, &err))?;
        if !self.matches_metadata(&current)? {
            return Err(LogError::Corrupt(
                "shared journal directory was replaced".into(),
            ));
        }
        Ok(())
    }

    fn matches_metadata(&self, metadata: &Metadata) -> Result<bool, LogError> {
        let original = self
            .directory
            .metadata()
            .map_err(|err| journal_io(&self.original, &err))?;
        Ok(same_inode(&original, metadata))
    }
}

#[cfg(target_os = "linux")]
fn open_lock(directory: &File, anchored: &Path, original: &Path) -> Result<File, LogError> {
    use rustix::fs::{Mode, OFlags, openat};
    use rustix::io::Errno;

    let named = anchored.join(DIR_LOCK_FILE);
    let configured = original.join(DIR_LOCK_FILE);
    let inspect = || match fs::symlink_metadata(&named) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(invalid_lock(&configured)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(journal_io(&configured, &err)),
    };

    // Avoid opening malformed entries such as devices. The open flags and inode
    // check also cover a name that changes during acquisition.
    inspect()?;
    let flags =
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match openat(directory, DIR_LOCK_FILE, flags, Mode::from_raw_mode(0o666)) {
        Ok(fd) => File::from(fd),
        Err(Errno::LOOP | Errno::ISDIR) => return Err(invalid_lock(&configured)),
        Err(err) => return Err(journal_io(&configured, &err.into())),
    };
    let locked = file
        .metadata()
        .map_err(|err| journal_io(&configured, &err))?;
    if !locked.is_file() {
        return Err(invalid_lock(&configured));
    }
    try_lock_directory(&file, original)?;
    if !inspect()?.is_some_and(|current| same_inode(&locked, &current)) {
        return Err(invalid_lock(&configured));
    }
    Ok(file)
}

#[cfg(target_os = "linux")]
fn invalid_lock(path: &Path) -> LogError {
    LogError::Corrupt(format!(
        "shared journal lock must name its regular file at {}",
        path.display()
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn descriptor_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn unsupported() -> LogError {
    LogError::Io(
        "durable sealed segment I/O requires Linux descriptor-bound directory operations".into(),
    )
}

pub(super) fn same_inode(a: &Metadata, b: &Metadata) -> bool {
    #[cfg(unix)]
    {
        (a.dev(), a.ino()) == (b.dev(), b.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = (a, b);
        false
    }
}

pub(super) fn same_file_version(a: &Metadata, b: &Metadata) -> bool {
    #[cfg(unix)]
    {
        b.is_file()
            && same_inode(a, b)
            && a.len() == b.len()
            && (a.mtime(), a.mtime_nsec(), a.ctime(), a.ctime_nsec())
                == (b.mtime(), b.mtime_nsec(), b.ctime(), b.ctime_nsec())
    }
    #[cfg(not(unix))]
    {
        let _ = (a, b);
        false
    }
}

fn journal_io(path: &Path, err: &io::Error) -> LogError {
    LogError::Io(format!("access shared journal {}: {err}", path.display()))
}
