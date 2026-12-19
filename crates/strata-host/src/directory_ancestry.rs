//! Resolves absolute directory paths for durable filesystem provisioning.

use std::collections::BTreeSet;
use std::fs::{self, Metadata};
use std::io;
use std::path::{Component, Path, PathBuf};

/// Collects physical directories needed to reach a path, including parents of symlinks.
pub(crate) fn resolve(path: &Path) -> io::Result<(PathBuf, Vec<PathBuf>)> {
    let mut dirs = Vec::new();
    let mut seen = BTreeSet::new();
    let target = resolve_with(path, |path, _, link| {
        if link.is_none() && seen.insert(path.to_owned()) {
            dirs.push(path.to_owned());
        }
        Ok(())
    })?;
    Ok((target, dirs))
}

/// Observes each directory and symlink (with its target) during resolution.
pub(crate) fn resolve_with(
    path: &Path,
    mut visit: impl FnMut(&Path, &Metadata, Option<&Path>) -> io::Result<()>,
) -> io::Result<PathBuf> {
    let root = PathBuf::from("/");
    visit(&root, &fs::symlink_metadata(&root)?, None)?;
    let mut resolution = Resolution {
        current: root,
        remaining_links: 40,
    };
    resolution.walk(path, &mut visit)?;
    Ok(resolution.current)
}

struct Resolution {
    current: PathBuf,
    remaining_links: usize,
}

impl Resolution {
    fn walk(
        &mut self,
        path: &Path,
        visit: &mut impl FnMut(&Path, &Metadata, Option<&Path>) -> io::Result<()>,
    ) -> io::Result<()> {
        for component in path.components() {
            match component {
                Component::RootDir => self.current = PathBuf::from("/"),
                Component::ParentDir => {
                    self.current.pop();
                }
                Component::Normal(name) => self.enter(name, visit)?,
                _ => {}
            }
        }
        Ok(())
    }

    fn enter(
        &mut self,
        name: &std::ffi::OsStr,
        visit: &mut impl FnMut(&Path, &Metadata, Option<&Path>) -> io::Result<()>,
    ) -> io::Result<()> {
        let next = self.current.join(name);
        let metadata = fs::symlink_metadata(&next)?;
        if metadata.is_symlink() {
            self.remaining_links = self
                .remaining_links
                .checked_sub(1)
                .ok_or_else(|| io::Error::other("too many symlinks in directory path"))?;
            let link = fs::read_link(&next)?;
            visit(&next, &metadata, Some(&link))?;
            return self.walk(&link, visit);
        }
        if !metadata.is_dir() {
            return Err(io::Error::from(io::ErrorKind::NotADirectory));
        }
        visit(&next, &metadata, None)?;
        self.current = next;
        Ok(())
    }
}
