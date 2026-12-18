use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use strata_substrate::StoreError;

pub(super) struct StoreDirectories {
    pub(super) root: PathBuf,
    pub(super) objects: PathBuf,
    pub(super) staging: PathBuf,
    pub(super) sync_paths: Vec<PathBuf>,
}

impl StoreDirectories {
    pub(super) fn create(root: PathBuf) -> Result<Self, StoreError> {
        let root = std::path::absolute(root)
            .map_err(|e| StoreError::Unavailable(format!("resolve filesystem store root: {e}")))?;
        let (root, root_dirs) = create_and_resolve(&root)?;
        let (objects, objects_dirs) = create_and_resolve(&root.join("objects"))?;
        let (staging, staging_dirs) = create_and_resolve(&root.join("tmp"))?;

        let mut sync_paths = [objects_dirs, staging_dirs, root_dirs].concat();
        let mut seen = BTreeSet::new();
        sync_paths.retain(|path| seen.insert(path.clone()));
        // Persist children before their physical parents, including parents of aliases.
        sync_paths.sort_by_key(|path| Reverse(path.components().count()));

        Ok(Self {
            root,
            objects,
            staging,
            sync_paths,
        })
    }
}

fn create_and_resolve(path: &Path) -> Result<(PathBuf, Vec<PathBuf>), StoreError> {
    fs::create_dir_all(path)
        .and_then(|()| resolve(path))
        .map_err(|e| {
            StoreError::Unavailable(format!("init store directory {}: {e}", path.display()))
        })
}

/// Collects physical directories needed to reach a path, including parents of symlinks.
fn resolve(root: &Path) -> io::Result<(PathBuf, Vec<PathBuf>)> {
    struct Resolution {
        current: PathBuf,
        dirs: Vec<PathBuf>,
        seen: BTreeSet<PathBuf>,
        remaining_links: usize,
    }

    impl Resolution {
        fn walk(&mut self, path: &Path) -> io::Result<()> {
            for component in path.components() {
                match component {
                    Component::RootDir => self.current = PathBuf::from("/"),
                    Component::ParentDir => {
                        self.current.pop();
                    }
                    Component::Normal(name) => self.enter(name)?,
                    _ => {}
                }
            }
            Ok(())
        }

        fn enter(&mut self, name: &std::ffi::OsStr) -> io::Result<()> {
            let next = self.current.join(name);
            let file_type = fs::symlink_metadata(&next)?.file_type();
            if file_type.is_symlink() {
                self.remaining_links = self.remaining_links.checked_sub(1).ok_or_else(|| {
                    io::Error::other("too many symlinks in filesystem store path")
                })?;
                return self.walk(&fs::read_link(next)?);
            }
            if !file_type.is_dir() {
                return Err(io::Error::from(io::ErrorKind::NotADirectory));
            }
            if self.seen.insert(next.clone()) {
                self.dirs.push(next.clone());
            }
            self.current = next;
            Ok(())
        }
    }

    let mut resolution = Resolution {
        current: PathBuf::from("/"),
        dirs: vec![PathBuf::from("/")],
        seen: BTreeSet::new(),
        remaining_links: 40,
    };
    resolution.walk(root)?;
    Ok((resolution.current, resolution.dirs))
}
