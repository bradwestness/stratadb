//! Owns the private staging name used under the journal directory lock.

#[cfg(target_os = "linux")]
use std::fs::DirBuilder;
use std::fs::{self, File, Metadata};
use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use strata_substrate::LogError;

use crate::journal::segment_io::sync_dir;

#[cfg(target_os = "linux")]
use super::directory::descriptor_path;
use super::directory::{LockedDirectory, same_file_version, same_inode};

const NAME: &str = ".shared-journal-staging";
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

    /// Installs a previously synced staging inode and durably publishes its new name.
    /// The filesystem must provide crash-atomic rename across these directories so
    /// replacement preserves a readable marker at the destination across a crash.
    pub(super) fn replace(
        &self,
        journal: &LockedDirectory,
        file: &File,
        destination: &Path,
    ) -> Result<Metadata, LogError> {
        let destination_dir = destination
            .parent()
            .ok_or_else(|| changed_file(destination))?;
        journal.verify_path()?;
        self.verify_path(journal.path())?;
        let staged = file
            .metadata()
            .map_err(|err| staging_io(self.path(), &err))?;
        verify_file(self.path(), &staged)?;
        fs::rename(self.path(), destination).map_err(|err| staging_io(destination, &err))?;
        let published = file
            .metadata()
            .map_err(|err| staging_io(destination, &err))?;
        // Rename changes ctime. Check identity and length against the staged file first.
        if staged.len() != published.len() {
            return Err(changed_file(destination));
        }
        self.sync()?;
        sync_dir(destination_dir)?;
        verify_file(destination, &published)?;
        journal.verify_path()?;
        Ok(published)
    }

    pub(super) fn named_segment(journal: &Path) -> PathBuf {
        journal.join(NAME).join(SEGMENT_NAME)
    }

    pub(super) fn reconcile(&self, journal: &LockedDirectory) -> Result<(), LogError> {
        let configured = || Self::named_segment(journal.original_path());
        match fs::remove_file(self.path()) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) if err.kind() == io::ErrorKind::IsADirectory => {
                return Err(LogError::Corrupt(format!(
                    "unexpected directory at shared journal staging entry {}",
                    configured().display()
                )));
            }
            Err(err) => return Err(staging_io(&configured(), &err)),
        }
        // Retry the sync even if an earlier attempt already removed the name.
        self.sync()
    }

    fn sync(&self) -> Result<(), LogError> {
        self.directory
            .sync_all()
            .map_err(|err| staging_io(self.path(), &err))
    }
}

fn verify_file(path: &Path, expected: &Metadata) -> Result<(), LogError> {
    let current = fs::symlink_metadata(path).map_err(|err| staging_io(path, &err))?;
    if !same_file_version(expected, &current) {
        return Err(changed_file(path));
    }
    Ok(())
}

fn changed_file(path: &Path) -> LogError {
    LogError::Corrupt(format!("shared journal file changed at {}", path.display()))
}

fn invalid_directory(path: &Path) -> LogError {
    LogError::Corrupt(format!(
        "expected a private staging directory at {}",
        path.display()
    ))
}

fn staging_io(path: &Path, error: &io::Error) -> LogError {
    LogError::Io(format!(
        "shared journal staging at {}: {error}",
        path.display()
    ))
}
