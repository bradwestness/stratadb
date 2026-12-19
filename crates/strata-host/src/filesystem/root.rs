use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use strata_substrate::StoreError;

use crate::directory_ancestry::resolve;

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
