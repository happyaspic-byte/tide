//! Regression tests for disk → index consistency. No timing or watcher assumptions.
use std::path::Path;

use tide_core::config::NodeConfig;
use tide_node::{Node, NodeHandle};

async fn start(root: &Path) -> NodeHandle {
    Node::start(NodeConfig {
        data_dir: root.join("state"),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        watch: false,
        tailscale_discovery: false,
        ..Default::default()
    })
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn same_length_replacement_with_preserved_mtime_is_indexed_even_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("document");
    std::fs::write(&path, b"AAAA").unwrap();
    let a = start(root).await;
    let folder = a.node.add_folder(&dir, None).await.unwrap();
    let original = a.node.list_files(&folder.id).unwrap().remove(0);
    a.stop().await;
    let stamp = path.metadata().unwrap().modified().unwrap();
    let replacement = root.join("replacement");
    std::fs::write(&replacement, b"BBBB").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_modified(stamp)
        .unwrap();
    std::fs::rename(replacement, path).unwrap();
    let b = start(root).await;
    let current = b.node.list_files(&folder.id).unwrap().remove(0);
    assert_ne!(current.file_hash, original.file_hash);
    assert_eq!(current.version, 2);
    assert_eq!(
        b.node.list_history(&folder.id, "document").unwrap()[0].file_hash,
        original.file_hash
    );
    b.stop().await;
}

#[tokio::test]
async fn one_new_path_cannot_exempt_a_group_of_identical_deletions() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    std::fs::create_dir(&dir).unwrap();
    for i in 0..8 {
        std::fs::write(dir.join(i.to_string()), b"same").unwrap();
    }
    let a = start(root).await;
    let f = a.node.add_folder(&dir, None).await.unwrap();
    std::fs::rename(dir.join("0"), dir.join("renamed")).unwrap();
    for i in 1..8 {
        std::fs::remove_file(dir.join(i.to_string())).unwrap();
    }
    let scan = a.node.rescan_folder(&f.id).await.unwrap();
    assert_eq!(scan.held_deletions, 7);
    assert_eq!(scan.removed, 1);
    assert_eq!(a.node.rescan_folder(&f.id).await.unwrap().held_deletions, 7);
    a.stop().await;
}

#[tokio::test]
async fn failed_index_update_does_not_publish_partial_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let a = start(root).await;
    let dir = root.join("files");
    let f = a.node.add_folder(&dir, None).await.unwrap();
    std::fs::write(dir.join("a"), b"first").unwrap();
    std::fs::write(dir.join("b"), b"second").unwrap();
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TRIGGER fail_second BEFORE INSERT ON journal
        WHEN NEW.path='b' BEGIN SELECT RAISE(ABORT,'test write error'); END;",
        )
        .unwrap();
    assert!(a.node.rescan_folder(&f.id).await.is_err());
    assert!(a.node.list_files(&f.id).unwrap().is_empty());
    assert_eq!(db.journal_count(&f.id).unwrap(), 0);
    db.conn().execute_batch("DROP TRIGGER fail_second").unwrap();
    assert_eq!(a.node.rescan_folder(&f.id).await.unwrap().added, 2);
    a.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_directory_does_not_turn_an_indexed_file_into_a_deletion() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let sub = dir.join("nested");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("document"), b"keep").unwrap();
    let a = start(root).await;
    let f = a.node.add_folder(&dir, None).await.unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    let unreadable = std::fs::read_dir(&sub).is_err(); // root may still read it
    let result = a.node.rescan_folder(&f.id).await;
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o700)).unwrap();
    if unreadable {
        assert!(result.is_err());
    }
    assert_eq!(a.node.list_files(&f.id).unwrap().len(), 1);
    assert!(a.node.list_tombstones(&f.id).unwrap().is_empty());
    a.stop().await;
}

#[tokio::test]
async fn confirmation_is_bound_to_all_paths_even_beyond_the_preview() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    std::fs::create_dir(&dir).unwrap();
    for i in 0..30 {
        std::fs::write(dir.join(format!("{i:02}")), format!("content {i}")).unwrap();
    }
    let n = start(root).await;
    let f = n.node.add_folder(&dir, None).await.unwrap();
    for i in 0..22 {
        std::fs::remove_file(dir.join(format!("{i:02}"))).unwrap();
    }
    assert_eq!(
        n.node.rescan_folder(&f.id).await.unwrap().held_deletions,
        22
    );
    // Same count and same first 20 paths as the preview, different last path.
    std::fs::write(dir.join("21"), b"content 21").unwrap();
    std::fs::remove_file(dir.join("25")).unwrap();
    assert!(n.node.confirm_mass_delete(&f.id).await.is_err());
    assert!(n.node.list_tombstones(&f.id).unwrap().is_empty());
    assert_eq!(
        n.node.status().folders[0]
            .pending_mass_delete
            .as_ref()
            .unwrap()
            .count,
        22
    );
    assert_eq!(n.node.confirm_mass_delete(&f.id).await.unwrap().removed, 22);
    assert!(n
        .node
        .list_files(&f.id)
        .unwrap()
        .iter()
        .any(|e| e.path == "21"));
    n.stop().await;
}

#[tokio::test]
async fn immediate_shutdown_is_visible_before_background_tasks_subscribe() {
    let tmp = tempfile::tempdir().unwrap();
    let n = start(tmp.path()).await;
    let node = n.node.clone();
    n.stop().await;
    assert!(node.is_shutting_down());
}

#[tokio::test]
async fn only_one_node_may_mutate_the_data_directory_at_a_time() {
    let tmp = tempfile::tempdir().unwrap();
    let first = start(tmp.path()).await;
    let id = first.node.device_id();
    let second = Node::start(first.node.config().clone()).await;
    assert!(
        second.is_err(),
        "two writers accepted for the same chunk store"
    );
    first.stop().await;
    let reopened = start(tmp.path()).await;
    assert_eq!(reopened.node.device_id(), id);
    reopened.stop().await;
}

#[tokio::test]
async fn optional_maintenance_collects_old_orphans_between_restarts() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let n = start(root).await;
    let f = n.node.add_folder(&root.join("docs"), None).await.unwrap();
    let store = n.node.chunk_store(&f.id);
    let hash = tide_core::crypto::blake3_hex(b"old");
    store.put_plaintext(&hash, b"old", &f.folder_key).unwrap();
    let path = store.root().join(&hash[..2]).join(&hash);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(86400))
        .unwrap();
    n.stop().await;
    let normal = start(root).await;
    let mut config = serde_json::to_value(normal.node.config()).unwrap();
    normal.stop().await;
    assert!(path.is_file(), "maintenance must be opt-in");
    config["gc_interval_hours"] = serde_json::json!(24);
    let n = Node::start(serde_json::from_value(config).unwrap())
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while path.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("opt-in startup collection");
    n.stop().await;
}

#[tokio::test]
async fn startup_recovers_interrupted_delete_and_keeps_both_replacement_versions() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let node = start(root).await;
    let f = node.node.add_folder(&dir, None).await.unwrap();
    for name in ["deleted", "edited"] {
        std::fs::write(dir.join(name), b"old").unwrap();
    }
    node.node.rescan_folder(&f.id).await.unwrap();
    node.stop().await;
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    for (id, name, backup, trash) in [
        (1, "deleted", "11111111111111111111111111111111.blob", true),
        (2, "edited", ".tide.tmp.2222222222222222", false),
    ] {
        let dest = if trash {
            root.join("state/trash")
        } else {
            dir.clone()
        };
        std::fs::rename(dir.join(name), dest.join(backup)).unwrap();
        let record =
            serde_json::json!({"folder": f.id, "path": name, "backup": backup, "trash": trash});
        db.set_meta(&format!("file-op:{id:032x}"), &record.to_string())
            .unwrap();
    }
    std::fs::write(dir.join("edited"), b"later").unwrap();
    for _ in 0..2 {
        let n = start(root).await;
        assert_eq!(std::fs::read(dir.join("deleted")).unwrap(), b"old");
        assert_eq!(std::fs::read(dir.join("edited")).unwrap(), b"later");
        assert_eq!(
            std::fs::read(dir.join(format!("tide-recovered-{:032x}", 2))).unwrap(),
            b"old"
        );
        assert_eq!(n.node.list_files(&f.id).unwrap().len(), 3);
        for id in [1, 2] {
            assert!(db
                .get_meta(&format!("file-op:{id:032x}"))
                .unwrap()
                .is_none());
        }
        n.stop().await;
    }
}

#[tokio::test]
async fn failed_history_restore_keeps_current_file_and_cleans_staging() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let n = start(root).await;
    let f = n.node.add_folder(&dir, None).await.unwrap();
    let path = dir.join("note");
    for content in ["first", "current"] {
        std::fs::write(&path, content).unwrap();
        n.node.rescan_folder(&f.id).await.unwrap();
    }
    let version = n.node.list_history(&f.id, "note").unwrap().remove(0);
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    let chunk = db
        .get_manifest(&version.file_hash)
        .unwrap()
        .unwrap()
        .chunks
        .remove(0);
    let cached = n
        .node
        .chunk_store(&f.id)
        .root()
        .join(&chunk[..2])
        .join(chunk);
    let valid = std::fs::read(&cached).unwrap();
    std::fs::write(&cached, b"corrupted").unwrap();
    assert!(n
        .node
        .restore_version(&f.id, "note", version.id)
        .await
        .is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "current");
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        1,
        "leaked staging file"
    );
    std::fs::write(cached, valid).unwrap();
    db.conn().execute_batch("CREATE TRIGGER fail_restore BEFORE UPDATE ON files BEGIN SELECT RAISE(ABORT,'simulated DB failure'); END;").unwrap();
    assert!(n
        .node
        .restore_version(&f.id, "note", version.id)
        .await
        .is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "current");
    assert_eq!(n.node.list_history(&f.id, "note").unwrap().len(), 1);
    db.conn()
        .execute_batch("DROP TRIGGER fail_restore;")
        .unwrap();
    std::fs::write(&path, b"unindexed").unwrap();
    db.conn().execute_batch("CREATE TRIGGER fail_copy BEFORE INSERT ON files BEGIN SELECT RAISE(ABORT,'cannot record conflict'); END;").unwrap();
    assert!(n
        .node
        .restore_version(&f.id, "note", version.id)
        .await
        .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"unindexed");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    db.conn().execute_batch("DROP TRIGGER fail_copy;").unwrap();
    let alias = root.join("editor");
    std::fs::hard_link(&path, &alias).unwrap();
    n.node
        .restore_version(&f.id, "note", version.id)
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "first");
    std::fs::write(alias, b"later edit").unwrap();
    assert!(std::fs::read_dir(&dir)
        .unwrap()
        .any(|item| std::fs::read(item.unwrap().path()).unwrap() == b"unindexed"));
    n.stop().await;
}

#[tokio::test]
async fn trash_restore_preserves_held_revision_through_gc() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let n = start(root).await;
    let f = n.node.add_folder(&dir, None).await.unwrap();
    let path = dir.join("note");
    std::fs::write(&path, b"latest").unwrap();
    std::fs::write(dir.join("other"), b"other").unwrap();
    n.node.rescan_folder(&f.id).await.unwrap();
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    let latest = db.get_entry(&f.id, "note").unwrap().unwrap();
    let chunk = db
        .get_manifest(&latest.file_hash)
        .unwrap()
        .unwrap()
        .chunks
        .remove(0);
    let cached = n
        .node
        .chunk_store(&f.id)
        .root()
        .join(&chunk[..2])
        .join(&chunk);
    std::fs::File::open(cached)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    std::fs::remove_file(dir.join("other")).unwrap();
    n.node.rescan_folder(&f.id).await.unwrap();
    assert!(n.node.status().folders[0].pending_mass_delete.is_some());
    let m = tide_core::chunker::manifest_from_bytes(b"older", f.chunk_size as usize);
    std::fs::write(root.join("state/trash/older.blob"), b"older").unwrap();
    let id = db
        .add_trash(&f.id, "note", "older.blob", m.size, &m.file_hash, "peer")
        .unwrap();
    n.node.restore_trash(id).await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"older");
    n.node.collect_garbage(&f.id, true).await.unwrap();
    let version = n
        .node
        .list_history(&f.id, "note")
        .unwrap()
        .into_iter()
        .find(|v| v.file_hash == latest.file_hash)
        .unwrap();
    n.node
        .restore_version(&f.id, "note", version.id)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"latest");
    n.stop().await;
}

#[tokio::test]
async fn restore_checks_trash_bytes_and_rebuilds_missing_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let n = start(root).await;
    let f = n.node.add_folder(&dir, None).await.unwrap();
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    let manifest = tide_core::chunker::manifest_from_bytes(b"saved", f.chunk_size as usize);
    db.put_manifest(&manifest).unwrap();
    let id = db
        .add_trash(
            &f.id,
            "note",
            "saved.blob",
            manifest.size,
            &manifest.file_hash,
            "other",
        )
        .unwrap();
    let blob = root.join("state/trash/saved.blob");
    std::fs::write(&blob, b"wrong").unwrap();
    assert!(
        n.node.restore_trash(id).await.is_err(),
        "corrupt trash blob accepted"
    );
    assert!(!dir.join("note").exists());
    assert!(blob.is_file());
    assert_eq!(n.node.list_trash().unwrap().len(), 1);

    std::fs::write(&blob, b"saved").unwrap();
    db.conn()
        .execute(
            "DELETE FROM manifests WHERE file_hash=?1",
            [&manifest.file_hash],
        )
        .unwrap();
    db.conn().execute_batch("CREATE TRIGGER fail_restore BEFORE DELETE ON trash BEGIN SELECT RAISE(ABORT,'simulated DB failure'); END;").unwrap();
    assert!(n.node.restore_trash(id).await.is_err());
    assert!(!dir.join("note").exists());
    assert!(blob.is_file());
    assert!(n.node.list_files(&f.id).unwrap().is_empty());
    db.conn()
        .execute_batch("DROP TRIGGER fail_restore;")
        .unwrap();
    let restored = n.node.restore_trash(id).await.unwrap();
    assert_eq!(restored.file_hash, manifest.file_hash);
    assert_eq!(std::fs::read(dir.join("note")).unwrap(), b"saved");
    assert!(n
        .node
        .chunk_store(&f.id)
        .has_verified(&manifest.chunks[0], &f.folder_key)
        .unwrap());
    assert!(db.get_manifest(&manifest.file_hash).unwrap().is_some());
    assert!(n.node.list_trash().unwrap().is_empty());
    assert!(!blob.exists());
    n.stop().await;
}

#[tokio::test]
async fn startup_cleans_only_staging_files_recorded_for_interrupted_downloads() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let node = start(root).await;
    let f = node.node.add_folder(&dir, None).await.unwrap();
    node.stop().await;
    let nested = dir.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let known = nested.join(".tide.tmp.1234567890abcdef");
    let unknown = nested.join(".tide.tmp.9999999999999999");
    for path in [&known, &unknown] {
        std::fs::write(path, b"incomplete").unwrap();
    }
    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    let m = tide_core::chunker::manifest_from_bytes(b"content", 16384);
    let mut pending = serde_json::to_value(&m).unwrap();
    pending["staging_id"] = "1234567890abcdef".into();
    db.put_partial(&f.id, "nested/record", &pending.to_string())
        .unwrap();
    db.put_partial(&f.id, "legacy", &serde_json::to_string(&m).unwrap())
        .unwrap();
    let node = start(root).await;
    assert!(!known.exists(), "incomplete file survived restart");
    assert_eq!(std::fs::read(unknown).unwrap(), b"incomplete");
    assert_eq!(node.node.list_partials(&f.id).unwrap().len(), 2);
    assert_eq!(
        node.node
            .collect_garbage(&f.id, false)
            .await
            .unwrap()
            .referenced_chunks,
        1
    );
    node.stop().await;
}

#[tokio::test]
async fn startup_processes_partials_before_reading_a_corrupt_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("files");
    let node = start(root).await;
    let f = node.node.add_folder(&dir, None).await.unwrap();
    node.stop().await;

    let db = tide_core::db::Db::open(&root.join("state/tide.db")).unwrap();
    let m = tide_core::chunker::manifest_from_bytes(b"content", 16384);
    let mut pending = serde_json::to_value(&m).unwrap();
    pending["staging_id"] = "0123456789abcdef".into();
    let json = pending.to_string();
    let staged = dir.join(".tide.tmp.0123456789abcdef");
    std::fs::write(&staged, b"incomplete").unwrap();
    db.put_partial(&f.id, "a", &json).unwrap();
    // Fail at row decoding, not JSON parsing. Even a two-row batch would
    // encounter this error before removing the first staging file.
    pending["staging_id"] = "fedcba9876543210".into();
    let second = dir.join(".tide.tmp.fedcba9876543210");
    std::fs::write(&second, b"pending").unwrap();
    db.put_partial(&f.id, "b", &pending.to_string()).unwrap();
    db.conn()
        .execute_batch("UPDATE partials SET manifest_json = X'FF' WHERE path = 'b'")
        .unwrap();
    let node = start(root).await;
    assert!(!staged.exists());
    assert_eq!(std::fs::read(&second).unwrap(), b"pending");
    assert_eq!(db.get_partial(&f.id, "a").unwrap(), Some(json));
    node.stop().await;

    // A retry must advance past the already removed file and legacy rows.
    let legacy = serde_json::to_string(&m).unwrap();
    for i in 0..256 {
        db.put_partial(&f.id, &format!("a/{i}"), &legacy).unwrap();
    }
    db.put_partial(&f.id, "b", &pending.to_string()).unwrap();
    let node = start(root).await;
    assert!(!second.exists());
    assert_eq!(
        db.get_partial(&f.id, "b").unwrap(),
        Some(pending.to_string())
    );
    node.stop().await;
}

#[tokio::test]
async fn state_directory_cannot_be_indexed_as_user_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let n = start(root).await;
    assert!(n.node.add_folder(&root.join("state"), None).await.is_err());
    assert!(n.node.add_folder(root, None).await.is_err());
    assert!(n.node.list_folders().unwrap().is_empty());
    n.stop().await;
}

#[tokio::test]
async fn failed_preserving_join_rolls_back_local_names_and_folder_registration() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let a = start(&root.join("a")).await;
    let b = start(&root.join("b")).await;
    let f = a.node.add_folder(&root.join("shared"), None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, Some(600), true).unwrap();
    let dir = root.join("local");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("note"), b"local").unwrap();
    let db = tide_core::db::Db::open(&root.join("b/state/tide.db")).unwrap();
    db.conn().execute_batch("CREATE TRIGGER reject_peer BEFORE INSERT ON folder_peers BEGIN SELECT RAISE(ABORT,'simulated DB failure'); END;").unwrap();
    assert!(b
        .node
        .join_folder_with_options(&invite.link, &dir, None, true)
        .await
        .is_err());
    assert_eq!(std::fs::read(dir.join("note")).unwrap(), b"local");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    assert!(b.node.list_folders().unwrap().is_empty());
    db.conn()
        .execute_batch("DROP TRIGGER reject_peer;")
        .unwrap();
    // An existing folder must not be renamed out from under its watcher.
    b.node.add_folder(&dir, None).await.unwrap();
    assert!(b
        .node
        .join_folder_with_options(&invite.link, &dir, None, true)
        .await
        .is_err());
    assert_eq!(std::fs::read(dir.join("note")).unwrap(), b"local");
    assert_eq!(b.node.list_folders().unwrap().len(), 1);
    b.stop().await;
    a.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn an_incomplete_join_walk_cannot_skip_unrepresentable_local_files() {
    use std::os::unix::ffi::OsStringExt;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let a = start(&root.join("a")).await;
    let b = start(&root.join("b")).await;
    let f = a.node.add_folder(&root.join("shared"), None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, Some(600), true).unwrap();
    let dir = root.join("local");
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join(std::ffi::OsString::from_vec(vec![b'x', 0xff]));
    std::fs::write(&path, b"preserve this").unwrap();
    assert!(b
        .node
        .join_folder_with_options(&invite.link, &dir, None, true)
        .await
        .is_err());
    assert_eq!(std::fs::read(path).unwrap(), b"preserve this");
    assert!(b.node.list_folders().unwrap().is_empty());
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watcher_recovers_a_folder_missing_at_startup() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("share");
    let n = start(root).await;
    let mut cfg = n.node.config().clone();
    cfg.watch = true;
    let folder = n.node.add_folder(&dir, None).await.unwrap();
    std::fs::write(dir.join("original"), b"first").unwrap();
    n.node.rescan_folder(&folder.id).await.unwrap();
    n.stop().await;
    let offline = root.join("offline");
    std::fs::rename(&dir, &offline).unwrap();
    let n = Node::start(cfg).await.unwrap();
    assert_eq!(n.node.list_files(&folder.id).unwrap().len(), 1);
    assert!(n.node.list_tombstones(&folder.id).unwrap().is_empty());
    std::fs::write(offline.join("during-downtime"), b"second").unwrap();
    std::fs::rename(&offline, &dir).unwrap();
    for (count, timeout) in [(2, 6), (3, 3)] {
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout);
        while n.node.list_files(&folder.id).unwrap().len() != count {
            assert!(
                tokio::time::Instant::now() < until,
                "watcher did not recover to observe {count} files"
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        }
        if count == 2 {
            std::fs::write(dir.join("after-recovery"), b"third").unwrap();
        }
    }
    assert!(n.node.status().stats.incremental_scans > 0);
    n.stop().await;
}
