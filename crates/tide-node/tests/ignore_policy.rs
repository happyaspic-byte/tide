use std::{fs, path::Path, sync::Barrier, time::Duration};
use tide_core::{config::NodeConfig, db::Db};
use tide_node::{Node, NodeHandle};

async fn start(root: &Path, name: &str) -> NodeHandle {
    Node::start(NodeConfig {
        data_dir: root.join(name),
        device_name: Some(name.into()),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        watch: false,
        tailscale_discovery: false,
        sync_tick_ms: 40,
        ..Default::default()
    })
    .await
    .unwrap()
}

async fn wait_for(path: &Path, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(8), async {
        while fs::read(path).as_deref().ok() != Some(expected) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing expected content: {}", path.display()));
}

#[tokio::test]
async fn local_unselected_policy_replays_skips_after_edit_and_removal() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start(root, "a").await;
    let b = start(root, "b").await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let inv = a
        .node
        .create_invite(&f.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &dst, None).await.unwrap();
    b.node
        .set_folder_options(&f.id, Some(vec!["docs".into()]), None)
        .unwrap();
    let policy = dst.join(".tideignore");
    fs::write(&policy, "first\nsecond\n").unwrap();
    // Incoming data can use these rules before the next local scan.
    fs::create_dir(src.join("docs")).unwrap();
    for name in ["docs/first", "docs/second", "docs/z-marker", "outside"] {
        fs::write(src.join(name), name).unwrap();
    }
    a.node.rescan_folder(&f.id).await.unwrap();
    wait_for(&dst.join("docs/z-marker"), b"docs/z-marker").await;
    assert!(!dst.join("docs/first").exists());
    assert!(!dst.join("docs/second").exists());
    let sessions = b.node.status().stats.sessions_total;

    // Only the receiver changes. No new source entry can advance its cursor.
    fs::write(&policy, "[bad").unwrap();
    assert!(b.node.rescan_folder(&f.id).await.is_err());
    fs::write(&policy, "third\nsecond\n").unwrap();
    b.node.rescan_folder(&f.id).await.unwrap();
    wait_for(&dst.join("docs/first"), b"docs/first").await;
    assert!(!dst.join("docs/second").exists());
    let db = Db::open(&root.join("b/tide.db")).unwrap();
    assert!(db.get_entry(&f.id, ".tideignore").unwrap().is_none());

    fs::remove_file(&policy).unwrap();
    b.node.rescan_folder(&f.id).await.unwrap();
    wait_for(&dst.join("docs/second"), b"docs/second").await;
    assert!(!dst.join("outside").exists());
    assert!(db.get_entry(&f.id, ".tideignore").unwrap().is_none());
    assert_eq!(b.node.status().stats.sessions_total, sessions);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn remote_ignore_change_replays_earlier_skips_on_live_session() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start(root, "a").await;
    let b = start(root, "b").await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let inv = a
        .node
        .create_invite(&f.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &dst, None).await.unwrap();
    // With watchers disabled only the receiver sees this local policy. The
    // marker proves its cursor passed the skipped entry before the edit.
    fs::write(dst.join(".tideignore"), "old\n").unwrap();
    fs::write(src.join("old"), "unchanged").unwrap();
    fs::write(src.join("z-marker"), "seen").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    wait_for(&dst.join("z-marker"), b"seen").await;
    assert!(!dst.join("old").exists());
    let sessions = b.node.status().stats.sessions_total;
    fs::write(src.join(".tideignore"), "later\n").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    wait_for(&dst.join("old"), b"unchanged").await;

    // The receiver now has an indexed policy. A tombstone should also
    // release previously skipped files without reconnecting.
    let db = Db::open(&root.join("a/tide.db")).unwrap();
    let mut later = db.get_entry(&f.id, "old").unwrap().unwrap();
    later.path = "later".into();
    fs::write(src.join("later"), "unchanged").unwrap();
    db.upsert_entry(&f.id, &later).unwrap();
    let mut marker = db.get_entry(&f.id, "z-marker").unwrap().unwrap();
    marker.path = "z-marker2".into();
    fs::write(src.join("z-marker2"), "seen").unwrap();
    db.upsert_entry(&f.id, &marker).unwrap();
    a.node.bump_epoch();
    wait_for(&dst.join("z-marker2"), b"seen").await;
    assert!(!dst.join("later").exists());
    // Publish only the policy tombstone. A scan could also refresh later's
    // injected row, which would mask a missing replay.
    let mut policy = db.get_entry(&f.id, ".tideignore").unwrap().unwrap();
    fs::remove_file(src.join(".tideignore")).unwrap();
    policy.deleted = true;
    policy.version += 1;
    policy.file_hash.clear();
    policy.size = 0;
    db.upsert_entry(&f.id, &policy).unwrap();
    a.node.bump_epoch();
    wait_for(&dst.join("later"), b"unchanged").await;
    assert!(!dst.join(".tideignore").exists());
    assert_eq!(b.node.status().stats.sessions_total, sessions);
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn remote_policy_precedes_other_entries_even_late_in_page() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start(root, "a").await;
    let b = start(root, "b").await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    // Model a peer with a stale index: a valid file manifest under a path
    // now excluded by the policy in the same page, before the 32-file split.
    fs::write(src.join("seed"), "private").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let db = Db::open(&root.join("a/tide.db")).unwrap();
    let mut entry = db.get_entry(&f.id, "seed").unwrap().unwrap();
    fs::write(src.join(".tideignore"), "private*\n").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let policy = db.get_entry(&f.id, ".tideignore").unwrap().unwrap();
    for i in 0..33 {
        entry.path = format!("private-{i}");
        db.upsert_entry(&f.id, &entry).unwrap();
    }
    db.delete_entry_row(&f.id, ".tideignore").unwrap();
    db.upsert_entry(&f.id, &policy).unwrap();
    entry.path = "z-marker".into();
    db.upsert_entry(&f.id, &entry).unwrap();
    let inv = a
        .node
        .create_invite(&f.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &dst, None).await.unwrap();
    wait_for(&dst.join("z-marker"), b"private").await;
    assert_eq!(fs::read(dst.join(".tideignore")).unwrap(), b"private*\n");
    for i in 0..33 {
        assert!(!dst.join(format!("private-{i}")).exists());
    }
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn resumed_index_applies_next_page_policy_before_first_page_delete() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start(root, "a").await;
    let b = start(root, "b").await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    fs::write(src.join("x"), "keep me").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let inv = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&inv.link, &dst, None).await.unwrap();
    wait_for(&dst.join("x"), b"keep me").await;
    let db = Db::open(&root.join("a/tide.db")).unwrap();
    let peer = b.node.device_id();
    tokio::time::timeout(Duration::from_secs(8), async {
        while db.index_receipt(&f.id, &peer, true).unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    b.stop().await;

    // Fill the first 512 changes after the receipt: x, 510 unrelated
    // tombstones and a live marker. Only then publish the new policy.
    fs::remove_file(src.join("x")).unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let mut gone = db.get_entry(&f.id, "x").unwrap().unwrap();
    assert!(gone.deleted);
    let tx = db.conn().unchecked_transaction().unwrap();
    for i in 0..510 {
        gone.path = format!("gone-{i}");
        db.upsert_entry(&f.id, &gone).unwrap();
    }
    tx.commit().unwrap();
    fs::write(src.join("marker"), "arrived").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    fs::write(src.join(".tideignore"), "x\n").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();

    let b = start(root, "b").await;
    wait_for(&dst.join(".tideignore"), b"x\n").await;
    wait_for(&dst.join("marker"), b"arrived").await;
    assert_eq!(fs::read(dst.join("x")).unwrap(), b"keep me");
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn concurrent_option_patches_preserve_both_fields() {
    let tmp = tempfile::tempdir().unwrap();
    let a = start(tmp.path(), "a").await;
    let f = a
        .node
        .add_folder(&tmp.path().join("src"), None)
        .await
        .unwrap();
    let barrier = Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            barrier.wait();
            a.node
                .set_folder_options(&f.id, Some(vec!["docs".into()]), None)
                .unwrap();
        });
        barrier.wait();
        a.node
            .set_folder_options(&f.id, None, Some(vec!["*.tmp".into()]))
            .unwrap();
    });
    let saved = a.node.require_folder(&f.id).unwrap();
    assert_eq!(saved.selected_subpaths, ["docs"]);
    assert_eq!(saved.excludes, ["*.tmp"]);
    a.stop().await;
}

#[tokio::test]
async fn invalid_rules_never_publish_partial_selection_or_index() {
    let tmp = tempfile::tempdir().unwrap();
    let a = start(tmp.path(), "a").await;
    let dir = tmp.path().join("src");
    let f = a.node.add_folder(&dir, None).await.unwrap();
    let policy = dir.join(".tideignore");
    fs::write(dir.join("secret"), "private").unwrap();
    let other = tmp.path().join("bad-policy");
    fs::create_dir(&other).unwrap();
    fs::write(other.join(".tideignore"), "[bad").unwrap();
    assert!(a.node.add_folder(&other, None).await.is_err());
    assert!(a
        .node
        .list_folders()
        .unwrap()
        .iter()
        .all(|folder| folder.id == f.id));
    for invalid in [b"*.tmp\n[bad".as_slice(), b"\xff"] {
        fs::write(&policy, invalid).unwrap();
        let err = a.node.rescan_folder(&f.id).await.unwrap_err();
        assert!(err.to_string().contains(".tideignore"));
        assert!(a.node.list_files(&f.id).unwrap().is_empty());
    }
    fs::remove_file(&policy).unwrap();
    fs::create_dir(&policy).unwrap();
    assert!(a.node.rescan_folder(&f.id).await.is_err());
    fs::remove_dir(&policy).unwrap();
    assert!(a
        .node
        .set_folder_options(&f.id, Some(vec!["docs".into()]), Some(vec!["[z-a]".into()]))
        .is_err());
    let saved = a.node.require_folder(&f.id).unwrap();
    assert!(saved.selected_subpaths.is_empty() && saved.excludes.is_empty());
    let db = Db::open(&tmp.path().join("a/tide.db")).unwrap();
    db.set_folder_options(&f.id, &[], &["[bad".into()]).unwrap();
    let err = a.node.rescan_folder(&f.id).await.unwrap_err();
    assert!(err.to_string().contains("excludes"));
    assert!(a.node.list_files(&f.id).unwrap().is_empty());
    a.stop().await;
}
