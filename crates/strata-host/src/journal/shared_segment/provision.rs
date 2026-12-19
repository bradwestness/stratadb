//! Pins a journal before persisting the paths needed to reach it.

#[cfg(target_os = "linux")]
use std::cmp::Reverse;
#[cfg(target_os = "linux")]
use std::collections::{BTreeMap, BTreeSet};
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

pub(super) struct Ancestry {
    #[cfg(target_os = "linux")]
    configured: PathBuf,
    #[cfg(target_os = "linux")]
    target: PathBuf,
    #[cfg(target_os = "linux")]
    entries: BTreeMap<PathBuf, Entry>,
}

#[cfg(target_os = "linux")]
enum Entry {
    Directory { file: File, change_time: ChangeTime },
    Alias { metadata: Metadata, target: PathBuf },
}

#[cfg(target_os = "linux")]
type ChangeTime = (i64, i64);

#[cfg(target_os = "linux")]
impl Entry {
    fn pin(path: &Path, metadata: &Metadata, link: Option<&Path>) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, open};

        if let Some(target) = link {
            return Ok(Self::Alias {
                metadata: metadata.clone(),
                target: target.to_owned(),
            });
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = File::from(open(path, flags, Mode::empty())?);
        let entry = Self::Directory {
            file,
            change_time: change_time(metadata),
        };
        entry.verify(metadata, link)?;
        Ok(entry)
    }

    fn verify(&self, current: &Metadata, link: Option<&Path>) -> io::Result<()> {
        let matches = match (self, link) {
            (Self::Directory { file, .. }, None) => {
                current.is_dir() && same_inode(&file.metadata()?, current)
            }
            (Self::Alias { metadata, target }, Some(link)) => {
                same_inode(metadata, current)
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
        use std::collections::btree_map;

        let configured = journal.original_path();
        let mut entries = BTreeMap::<PathBuf, Entry>::new();
        let target = resolve_with(configured, |path, metadata, link| {
            match entries.entry(path.to_owned()) {
                btree_map::Entry::Occupied(entry) => entry.get().verify(metadata, link)?,
                btree_map::Entry::Vacant(entry) => {
                    entry.insert(Entry::pin(path, metadata, link)?);
                }
            }
            Ok(())
        })
        .map_err(|error| provision_io(configured, &error))?;
        let Some(Entry::Directory { file, .. }) = entries.get(&target) else {
            return Err(provision_io(configured, &changed()));
        };
        if !journal.matches(file)? {
            return Err(provision_io(configured, &changed()));
        }
        Ok(Self {
            configured: configured.to_owned(),
            target,
            entries,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn verify(&self) -> Result<(), LogError> {
        self.verify_synced(sync_directory)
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
    fn verify_synced(
        &self,
        mut sync: impl FnMut(&Path, &File) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let mut previous = self.directory_versions(false)?;
        for _ in 0..8 {
            self.verify_resolution()
                .map_err(|error| provision_io(&self.configured, &error))?;
            let current = self.directory_versions(true)?;
            let parents: BTreeSet<_> = current
                .iter()
                .filter(|(path, version)| previous.get(*path) != Some(*version))
                .filter_map(|(path, _)| path.parent())
                .collect();
            if parents.is_empty() {
                return Ok(());
            }
            // A rename away and back changes ctime while preserving the inode.
            // Re-sync the parent of each changed directory, then recheck using
            // the versions observed before that sync.
            for parent in parents.into_iter().rev() {
                let Some(Entry::Directory { file, .. }) = self.entries.get(parent) else {
                    return Err(provision_io(&self.configured, &changed()));
                };
                sync(parent, file)?;
            }
            previous = current;
        }
        Err(provision_io(&self.configured, &changed()))
    }

    #[cfg(target_os = "linux")]
    fn directory_versions(&self, resample: bool) -> Result<BTreeMap<&Path, ChangeTime>, LogError> {
        self.entries
            .iter()
            .filter_map(|(path, entry)| {
                let Entry::Directory {
                    file,
                    change_time: initial,
                } = entry
                else {
                    return None;
                };
                let version = if resample {
                    file.metadata().map(|metadata| change_time(&metadata))
                } else {
                    Ok(*initial)
                };
                Some(version.map(|version| (path.as_path(), version)))
            })
            .collect::<io::Result<_>>()
            .map_err(|error| provision_io(&self.configured, &error))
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
                Entry::Directory { file, .. } => Some((path, file)),
                Entry::Alias { .. } => None,
            })
            .collect();
        // A prior open or external provisioning may have left any of these entries visible.
        dirs.sort_by_key(|(dir, _)| Reverse(dir.components().count()));
        for (dir, file) in dirs {
            sync(dir, file)?;
        }
        self.verify_synced(sync)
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
fn change_time(metadata: &Metadata) -> ChangeTime {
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
mod tests {
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::super::node::NodeJournal;
    use super::*;

    #[test]
    fn retry_through_symlinks_syncs_target_and_alias_ancestry() {
        let dir = TempDir::new().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let volume = base.join("volume");
        let node = volume.join("nodes/node-a");
        let target = node.join("journal");
        let aliases = base.join("config/aliases");
        let relay = base.join("links/relay");
        for path in [&node, &aliases, &relay] {
            fs::create_dir_all(path).unwrap();
        }
        let alias = aliases.join("journal");
        symlink("../../links/relay/target", &alias).unwrap();
        symlink(&target, relay.join("target")).unwrap();

        let interrupted = provision_with_sync(&target, |path, file| {
            if path == node {
                return Err(LogError::Io("injected journal parent sync failure".into()));
            }
            sync_directory(path, file)
        });
        assert!(matches!(interrupted, Err(LogError::Io(message))
            if message.contains("injected journal parent sync failure")));
        assert!(target.is_dir());

        let mut synced = Vec::new();
        let (reopened, _) = provision_with_sync(&alias, |path, file| {
            sync_directory(path, file)?;
            synced.push(path.to_owned());
            Ok(())
        })
        .unwrap();
        assert_eq!(reopened.original_path(), alias);
        for path in [
            target,
            node,
            volume.join("nodes"),
            volume,
            aliases,
            relay,
            base.join("config"),
            base.join("links"),
            base,
        ] {
            assert!(synced.contains(&path), "missed sync of {}", path.display());
        }
    }

    #[test]
    fn retargeting_at_the_sync_boundary_rejects_startup() {
        let dir = TempDir::new().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let original = base.join("volume-a/journal");
        let replacement = base.join("volume-b/journal");
        let alias = base.join("journal");
        fs::create_dir_all(&original).unwrap();
        symlink(&original, &alias).unwrap();

        let result = provision_with_sync(&alias, |path, file| {
            sync_directory(path, file)?;
            if path == Path::new("/") {
                fs::create_dir_all(&replacement).unwrap();
                replace_alias(&base, &alias, &replacement);
            }
            Ok(())
        });
        assert!(matches!(result, Err(LogError::Io(message))
            if message.contains(alias.to_str().unwrap()) && message.contains("ancestry changed")));
        assert!(original.join(".journal.lock").is_file());
        assert!(!replacement.join(".journal.lock").exists());
        assert!(provision(&alias).is_ok());
    }

    #[test]
    fn moving_an_alias_ancestor_away_and_back_resyncs_its_parent() {
        let dir = TempDir::new().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let aliases = base.join("aliases");
        let moved = base.join("moved");
        let alias = aliases.join("journal");
        let target = base.join("volume/journal");
        fs::create_dir(&aliases).unwrap();
        fs::create_dir_all(&target).unwrap();
        symlink(&target, &alias).unwrap();

        let mut parent_syncs = 0;
        provision_with_sync(&alias, |path, file| {
            sync_directory(path, file)?;
            if path == base {
                parent_syncs += 1;
                if parent_syncs == 1 {
                    fs::rename(&aliases, &moved).unwrap();
                    sync_directory(path, file)?;
                    fs::rename(&moved, &aliases).unwrap();
                }
            }
            Ok(())
        })
        .unwrap();
        assert!(
            parent_syncs >= 2,
            "the restored directory name was not synced"
        );
    }

    #[test]
    fn replacing_an_ancestor_of_the_locked_directory_rejects_startup() {
        let dir = TempDir::new().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let parent = base.join("volume");
        let target = parent.join("journal");
        fs::create_dir_all(&target).unwrap();
        let (journal, ancestry) = provision(&target).unwrap();

        let moved = base.join("old-volume");
        fs::rename(&parent, &moved).unwrap();
        fs::create_dir(&parent).unwrap();
        fs::rename(moved.join("journal"), &target).unwrap();
        journal.verify_path().unwrap();

        assert!(matches!(ancestry.verify(), Err(LogError::Io(message))
            if message.contains(target.to_str().unwrap()) && message.contains("ancestry changed")));
    }

    #[test]
    fn changing_the_alias_chain_to_the_same_journal_prevents_binding() {
        let dir = TempDir::new().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let target = base.join("volume/journal");
        let alias = base.join("journal");
        fs::create_dir_all(&target).unwrap();
        symlink(&target, &alias).unwrap();
        let (journal, ancestry) = provision(&alias).unwrap();

        let relay = base.join("relay");
        symlink(&target, &relay).unwrap();
        replace_alias(&base, &alias, &relay);
        journal.verify_path().unwrap();

        let result = NodeJournal::open_bound(journal, &ancestry, 1024, 0, "p0");
        assert!(matches!(result, Err(LogError::Io(message))
            if message.contains(alias.to_str().unwrap()) && message.contains("ancestry changed")));
        assert!(!target.join("partition-00000000000000000000.id").exists());
        let (journal, ancestry) = provision(&alias).unwrap();
        assert!(NodeJournal::open_bound(journal, &ancestry, 1024, 0, "p0").is_ok());
    }

    fn replace_alias(base: &Path, alias: &Path, target: &Path) {
        let staged = base.join("staged-alias");
        symlink(target, &staged).unwrap();
        fs::rename(staged, alias).unwrap();
    }
}
