//! Pins a journal before persisting the paths needed to reach it.

#[cfg(target_os = "linux")]
mod moves;

#[cfg(target_os = "linux")]
use std::cell::Cell;
#[cfg(target_os = "linux")]
use std::cmp::Reverse;
#[cfg(target_os = "linux")]
use std::collections::BTreeMap;
#[cfg(target_os = "linux")]
use std::fs::{self, File, Metadata};
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;

use strata_substrate::LogError;

#[cfg(target_os = "linux")]
use crate::directory_ancestry::resolve_with;

use super::directory::LockedDirectory;
#[cfg(target_os = "linux")]
use super::directory::same_inode;
#[cfg(target_os = "linux")]
use moves::AncestryMoves;

pub(super) struct Ancestry {
    #[cfg(target_os = "linux")]
    configured: PathBuf,
    #[cfg(target_os = "linux")]
    target: PathBuf,
    #[cfg(target_os = "linux")]
    entries: BTreeMap<PathBuf, Entry>,
    #[cfg(target_os = "linux")]
    moves: AncestryMoves,
    #[cfg(target_os = "linux")]
    verification_failed: Cell<bool>,
}

#[cfg(target_os = "linux")]
enum Entry {
    Directory(File),
    Alias {
        file: File,
        metadata: Metadata,
        target: PathBuf,
    },
}

#[cfg(target_os = "linux")]
impl Entry {
    fn pin(path: &Path, metadata: &Metadata, link: Option<&Path>) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, open};

        let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC;
        if let Some(target) = link {
            let file = File::from(open(path, flags | OFlags::PATH, Mode::empty())?);
            let pinned = file.metadata()?;
            let entry = Self::Alias {
                file,
                metadata: metadata.clone(),
                target: target.to_owned(),
            };
            entry.verify(&pinned, link)?;
            return Ok(entry);
        }
        let file = File::from(open(
            path,
            flags | OFlags::RDONLY | OFlags::DIRECTORY,
            Mode::empty(),
        )?);
        let entry = Self::Directory(file);
        entry.verify(metadata, link)?;
        Ok(entry)
    }

    fn file(&self) -> &File {
        match self {
            Self::Directory(file) | Self::Alias { file, .. } => file,
        }
    }

    fn verify_name(&self, path: &Path) -> io::Result<()> {
        let current = fs::symlink_metadata(path)?;
        let link = current
            .is_symlink()
            .then(|| fs::read_link(path))
            .transpose()?;
        self.verify(&current, link.as_deref())
    }

    fn verify(&self, current: &Metadata, link: Option<&Path>) -> io::Result<()> {
        let matches = match (self, link) {
            (Self::Directory(file), None) => {
                current.is_dir() && same_inode(&file.metadata()?, current)
            }
            (
                Self::Alias {
                    metadata, target, ..
                },
                Some(link),
            ) => {
                current.is_symlink()
                    && same_inode(metadata, current)
                    && change_time(metadata) == change_time(current)
                    && target == link
            }
            _ => false,
        };
        if matches { Ok(()) } else { Err(changed()) }
    }
}

impl Ancestry {
    #[cfg(target_os = "linux")]
    fn capture(journal: &LockedDirectory) -> Result<Self, LogError> {
        Self::capture_with(journal, |_| Ok(()))
    }

    #[cfg(target_os = "linux")]
    fn capture_with(
        journal: &LockedDirectory,
        mut before_watch: impl FnMut(&Path) -> io::Result<()>,
    ) -> Result<Self, LogError> {
        use std::collections::btree_map;

        let configured = journal.original_path();
        let mut moves = AncestryMoves::new().map_err(|error| provision_io(configured, &error))?;
        let mut entries = BTreeMap::<PathBuf, Entry>::new();
        let target = resolve_with(configured, |path, metadata, link| {
            match entries.entry(path.to_owned()) {
                btree_map::Entry::Occupied(entry) => entry.get().verify(metadata, link)?,
                btree_map::Entry::Vacant(entry) => {
                    let pinned = Entry::pin(path, metadata, link)?;
                    if let Some(parent) = path.parent() {
                        before_watch(path)?;
                        moves.watch(
                            pinned.file(),
                            parent,
                            matches!(pinned, Entry::Alias { .. }),
                        )?;
                        // A move before registration can go unreported. Establish
                        // that the watched name is present before the initial sync.
                        pinned.verify_name(path)?;
                    }
                    entry.insert(pinned);
                }
            }
            Ok(())
        })
        .map_err(|error| provision_io(configured, &error))?;
        let Some(Entry::Directory(file)) = entries.get(&target) else {
            return Err(provision_io(configured, &changed()));
        };
        if !journal.matches(file)? {
            return Err(provision_io(configured, &changed()));
        }
        Ok(Self {
            configured: configured.to_owned(),
            target,
            entries,
            moves,
            verification_failed: Cell::new(false),
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn verify(&self) -> Result<(), LogError> {
        self.verify_with(|| self.verify_resolution(), sync_directory)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn verify(&self) -> Result<(), LogError> {
        Err(super::directory::unsupported())
    }

    #[cfg(target_os = "linux")]
    fn verify_resolution(&self) -> io::Result<()> {
        let target = resolve_with(&self.configured, |path, metadata, link| {
            self.entries
                .get(path)
                .ok_or_else(changed)?
                .verify(metadata, link)
        })?;
        if target != self.target {
            return Err(changed());
        }
        self.entries
            .get(&target)
            .ok_or_else(changed)?
            .verify(&fs::metadata(&self.configured)?, None)
    }

    #[cfg(target_os = "linux")]
    fn verify_with(
        &self,
        mut verify_resolution: impl FnMut() -> io::Result<()>,
        mut sync: impl FnMut(&Path, &File) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        // A failed pass may already have consumed events without syncing their parents.
        if self.verification_failed.replace(true) {
            return Err(provision_io(&self.configured, &changed()));
        }
        self.verify_synced(&mut verify_resolution, &mut sync)?;
        self.verification_failed.set(false);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn verify_synced(
        &self,
        verify_resolution: &mut impl FnMut() -> io::Result<()>,
        mut sync: impl FnMut(&Path, &File) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        for pass in 0..=8 {
            verify_resolution().map_err(|error| provision_io(&self.configured, &error))?;
            // Read after path validation to catch moves that raced with resolution.
            let parents = self
                .moves
                .read_parents()
                .map_err(|error| provision_io(&self.configured, &error))?;
            if parents.is_empty() {
                return Ok(());
            }
            if pass == 8 {
                break;
            }
            // The move may have happened after its path was checked. Validate
            // the restored names before syncing, then check for further moves.
            verify_resolution().map_err(|error| provision_io(&self.configured, &error))?;
            for parent in parents.into_iter().rev() {
                let Some(Entry::Directory(file)) = self.entries.get(parent) else {
                    return Err(provision_io(&self.configured, &changed()));
                };
                sync(parent, file)?;
            }
        }
        Err(provision_io(&self.configured, &changed()))
    }

    #[cfg(target_os = "linux")]
    fn sync(
        &self,
        mut sync: impl FnMut(&Path, &File) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let mut dirs: Vec<_> = self
            .entries
            .iter()
            .filter_map(|(path, entry)| match entry {
                Entry::Directory(file) => Some((path, file)),
                Entry::Alias { .. } => None,
            })
            .collect();
        // A prior open or external provisioning may have left any of these entries visible.
        dirs.sort_by_key(|(dir, _)| Reverse(dir.components().count()));
        for (dir, file) in dirs {
            sync(dir, file)?;
        }
        self.verify_with(|| self.verify_resolution(), sync)
    }
}

#[cfg(target_os = "linux")]
pub(super) fn provision(path: &Path) -> Result<(LockedDirectory, Ancestry), LogError> {
    provision_with_sync(path, sync_directory)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn provision(_path: &Path) -> Result<(LockedDirectory, Ancestry), LogError> {
    Err(super::directory::unsupported())
}

#[cfg(target_os = "linux")]
fn provision_with_sync(
    path: &Path,
    sync: impl FnMut(&Path, &File) -> Result<(), LogError>,
) -> Result<(LockedDirectory, Ancestry), LogError> {
    let configured = std::path::absolute(path).map_err(|error| provision_io(path, &error))?;
    fs::create_dir_all(&configured).map_err(|error| provision_io(&configured, &error))?;
    let journal = LockedDirectory::open(&configured)?;
    let ancestry = Ancestry::capture(&journal)?;
    ancestry.sync(sync)?;
    Ok((journal, ancestry))
}

#[cfg(target_os = "linux")]
fn sync_directory(path: &Path, file: &File) -> Result<(), LogError> {
    file.sync_all().map_err(|error| provision_io(path, &error))
}

#[cfg(target_os = "linux")]
fn change_time(metadata: &Metadata) -> (i64, i64) {
    (metadata.ctime(), metadata.ctime_nsec())
}

#[cfg(target_os = "linux")]
fn changed() -> io::Error {
    io::Error::other("journal directory ancestry changed during startup")
}

#[cfg(target_os = "linux")]
fn provision_io(path: &Path, error: &io::Error) -> LogError {
    LogError::Io(format!(
        "provision journal directory {}: {error}",
        path.display()
    ))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
