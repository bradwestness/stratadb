//! Owns the private staging name used under the journal directory lock.

#[cfg(target_os = "linux")]
use std::fs::DirBuilder;
use std::fs::{self, File};
use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use strata_substrate::LogError;

#[cfg(target_os = "linux")]
use super::directory::descriptor_path;
use super::directory::same_inode;

const NAME: &str = ".shared-journal-staging";
#[cfg(target_os = "linux")]
const SEGMENT_NAME: &str = "segment";

#[derive(Debug)]
pub(super) struct Staging {
    directory: File,
    staged: PathBuf,
}

impl Staging {
    #[cfg(target_os = "linux")]
    pub(super) fn open(journal: &Path) -> Result<Self, LogError> {
        use rustix::fs::{Mode, OFlags, open};
        use rustix::io::Errno;

        let named = journal.join(NAME);
        match DirBuilder::new().mode(0o700).create(&named) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(staging_io(&named, &err)),
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = match open(&named, flags, Mode::empty()) {
            Ok(fd) => File::from(fd),
            Err(Errno::NOTDIR | Errno::LOOP) => return Err(invalid_directory(&named)),
            Err(err) => return Err(staging_io(&named, &err.into())),
        };
        let metadata = directory
            .metadata()
            .map_err(|err| staging_io(&named, &err))?;
        if metadata.mode() & 0o077 != 0 {
            return Err(invalid_directory(&named));
        }
        let staged = descriptor_path(&directory).join(SEGMENT_NAME);
        Ok(Self { directory, staged })
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn open(_journal: &Path) -> Result<Self, LogError> {
        Err(super::directory::unsupported())
    }

    pub(super) fn path(&self) -> &Path {
        &self.staged
    }

    pub(super) fn verify_path(&self, journal: &Path) -> Result<(), LogError> {
        let named = journal.join(NAME);
        let pinned = self
            .directory
            .metadata()
            .map_err(|err| staging_io(&named, &err))?;
        let current = fs::symlink_metadata(&named).map_err(|err| staging_io(&named, &err))?;
        if !current.is_dir() || !same_inode(&pinned, &current) {
            return Err(invalid_directory(&named));
        }
        Ok(())
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn named_segment(journal: &Path) -> PathBuf {
        journal.join(NAME).join(SEGMENT_NAME)
    }

    pub(super) fn reconcile(&self) -> Result<(), LogError> {
        let staged = self.path();
        match fs::remove_file(staged) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(staging_io(staged, &err)),
        }
        // Retry the sync even if an earlier attempt already removed the name.
        self.directory
            .sync_all()
            .map_err(|err| staging_io(staged, &err))
    }
}

fn invalid_directory(path: &Path) -> LogError {
    LogError::Corrupt(format!(
        "expected a private staging directory at {}",
        path.display()
    ))
}

fn staging_io(path: &Path, error: &io::Error) -> LogError {
    LogError::Io(format!(
        "reconcile sealed segment staging at {}: {error}",
        path.display()
    ))
}
