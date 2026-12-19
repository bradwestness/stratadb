//! Tracks local Linux renames of pinned ancestry entries during startup.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};

use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::io::Errno;

use super::super::directory::descriptor_path;

pub(super) struct AncestryMoves {
    fd: OwnedFd,
    parents: BTreeMap<i32, BTreeSet<PathBuf>>,
}

impl AncestryMoves {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self {
            fd: inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK)?,
            parents: BTreeMap::new(),
        })
    }

    pub(super) fn watch(&mut self, entry: &File, parent: &Path, alias: bool) -> io::Result<()> {
        let flags = WatchFlags::MOVE_SELF | WatchFlags::DELETE_SELF;
        let flags = if alias {
            // Unlink can report a link count change while the descriptor pins the inode.
            flags | WatchFlags::ATTRIB
        } else {
            flags | WatchFlags::ONLYDIR
        };
        // Follow the procfs magic link to the pinned inode. An O_PATH descriptor
        // opened with O_NOFOLLOW refers to the symlink itself.
        let watch = inotify::add_watch(&self.fd, descriptor_path(entry), flags)?;
        // Multiple paths (for example through bind mounts) can share a watch.
        self.parents
            .entry(watch)
            .or_default()
            .insert(parent.to_owned());
        Ok(())
    }

    pub(super) fn read_parents(&self) -> io::Result<BTreeSet<&Path>> {
        let mut buf = [MaybeUninit::uninit(); 4096];
        let mut reader = inotify::Reader::new(&self.fd, &mut buf);
        let mut parents = BTreeSet::new();
        loop {
            let event = match reader.next() {
                Ok(event) => event,
                Err(Errno::AGAIN) => return Ok(parents),
                Err(error) => return Err(error.into()),
            };
            let flags = event.events().difference(ReadFlags::ISDIR);
            if flags == ReadFlags::ATTRIB {
                return Err(io::Error::other(
                    "journal symlink metadata changed during startup",
                ));
            }
            // Overflow, removal, and unmount mean we can no longer prove that
            // we saw every watched move. Abort this startup.
            if flags != ReadFlags::MOVE_SELF {
                return Err(io::Error::other(format!(
                    "journal directory move watch lost events or coverage ({:?})",
                    event.events()
                )));
            }
            let watched = self
                .parents
                .get(&event.wd())
                .ok_or_else(|| io::Error::other("unknown journal directory move watch"))?;
            parents.extend(watched.iter().map(PathBuf::as_path));
            // Bound each pass even if another process continuously moves a directory.
            if reader.is_buffer_empty() {
                return Ok(parents);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn losing_a_watch_fails_verification() {
        let dir = tempfile::tempdir().unwrap();
        let mut moves = AncestryMoves::new().unwrap();
        moves
            .watch(&File::open(dir.path()).unwrap(), Path::new("/"), false)
            .unwrap();
        let (&watch, _) = moves.parents.first_key_value().unwrap();
        inotify::remove_watch(&moves.fd, watch).unwrap();
        let error = moves.read_parents().unwrap_err();
        assert!(error.to_string().contains("lost events or coverage"));
    }

    #[test]
    fn unlinking_a_pinned_symlink_reports_the_link_count_change() {
        use rustix::fs::{Mode, OFlags, open};
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let alias = dir.path().join("alias");
        symlink("target", &alias).unwrap();
        let pinned =
            File::from(open(&alias, OFlags::PATH | OFlags::NOFOLLOW, Mode::empty()).unwrap());
        let mut moves = AncestryMoves::new().unwrap();
        moves.watch(&pinned, dir.path(), true).unwrap();
        std::fs::remove_file(alias).unwrap();
        let error = moves.read_parents().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("journal symlink metadata changed")
        );
    }
}
