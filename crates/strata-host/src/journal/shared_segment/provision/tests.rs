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
fn unrelated_activity_at_adjacent_levels_does_not_force_parent_resync() {
    let dir = TempDir::new().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let parent = base.join("node");
    let journal = parent.join("journal");
    fs::create_dir_all(&journal).unwrap();
    let outer_scratch = base.join("scratch");
    let inner_scratch = parent.join("scratch");
    fs::create_dir(&outer_scratch).unwrap();
    let mut parent_syncs = 0;

    provision_with_sync(&journal, |path, file| {
        sync_directory(path, file)?;
        if path == base {
            parent_syncs += 1;
            fs::rename(&outer_scratch, &inner_scratch).unwrap();
            fs::rename(&inner_scratch, &outer_scratch).unwrap();
            for scratch in [base.join("outer-file"), parent.join("inner-file")] {
                File::create(&scratch).unwrap();
                fs::remove_file(&scratch).unwrap();
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(parent_syncs, 1);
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
            if parent_syncs <= 2 {
                fs::rename(&aliases, &moved).unwrap();
                sync_directory(path, file)?;
                fs::rename(&moved, &aliases).unwrap();
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(parent_syncs, 3, "each restored name needs a parent sync");
}

#[test]
fn moving_a_traversed_directory_before_watch_registration_rejects_capture() {
    let dir = TempDir::new().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let scratch = base.join("scratch");
    let moved = base.join("moved");
    let alias = base.join("journal");
    fs::create_dir(&scratch).unwrap();
    fs::create_dir_all(base.join("volume/journal")).unwrap();
    symlink("scratch/../volume/journal", &alias).unwrap();
    let journal = LockedDirectory::open(&alias).unwrap();
    let parent = File::open(&base).unwrap();

    let result = Ancestry::capture_with(&journal, |path| {
        if path == scratch {
            fs::rename(&scratch, &moved)?;
            parent.sync_all()?;
        }
        Ok(())
    });

    assert!(moved.is_dir());
    assert!(matches!(result, Err(LogError::Io(message))
        if message.contains(alias.to_str().unwrap()) && message.contains("os error 2")));
    fs::rename(moved, scratch).unwrap();
    assert!(Ancestry::capture(&journal).is_ok());
}

#[test]
fn moving_an_alias_ancestor_after_resolution_resyncs_its_parent() {
    let dir = TempDir::new().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let aliases = base.join("aliases");
    let moved = base.join("moved");
    let alias = aliases.join("journal");
    let target = base.join("volume/journal");
    fs::create_dir(&aliases).unwrap();
    fs::create_dir_all(&target).unwrap();
    symlink(&target, &alias).unwrap();
    let (_journal, ancestry) = provision(&alias).unwrap();
    let parent = File::open(&base).unwrap();

    let mut moved_once = false;
    let mut synced = Vec::new();
    ancestry
        .verify_with(
            || {
                ancestry.verify_resolution()?;
                if !moved_once {
                    moved_once = true;
                    fs::rename(&aliases, &moved)?;
                    parent.sync_all()?;
                    fs::rename(&moved, &aliases)?;
                }
                Ok(())
            },
            |path, file| {
                synced.push(path.to_owned());
                sync_directory(path, file)
            },
        )
        .unwrap();
    assert_eq!(synced, [base]);
}

#[test]
fn moving_the_symlink_after_resolution_requires_a_parent_sync_or_rejects_startup() {
    let dir = TempDir::new().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let alias = base.join("alias");
    let moved = base.join("moved");
    let target = base.join("volume/journal");
    fs::create_dir_all(&target).unwrap();
    symlink(&target, &alias).unwrap();
    let (_journal, ancestry) = provision(&alias).unwrap();
    let parent = File::open(&base).unwrap();

    let mut moved_once = false;
    let mut synced = Vec::new();
    let result = ancestry.verify_with(
        || {
            ancestry.verify_resolution()?;
            if !moved_once {
                moved_once = true;
                fs::rename(&alias, &moved)?;
                parent.sync_all()?;
                fs::rename(&moved, &alias)?;
            }
            Ok(())
        },
        |path, file| {
            synced.push(path.to_owned());
            sync_directory(path, file)
        },
    );
    assert!(moved_once);
    match result {
        Ok(()) => assert_eq!(synced, [base]),
        Err(LogError::Io(message)) => assert!(message.contains("ancestry changed"), "{message}"),
        Err(error) => panic!("unexpected startup failure: {error}"),
    }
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
