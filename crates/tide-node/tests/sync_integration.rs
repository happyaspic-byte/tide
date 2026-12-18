//! Two-node integration tests with real TCP + TLS sessions on loopback.
//!
//! Covers: create/modify/delete propagation, restart catch-up, conflict copies,
//! invite one-time/expiry, read-only sharing with write approval, history and
//! trash restore, selective sync (.tideignore + device excludes), chunk resume.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tide_core::chunker;
use tide_core::config::NodeConfig;
use tide_node::{Node, NodeHandle};

fn test_config(data_dir: &Path, name: &str) -> NodeConfig {
    NodeConfig {
        data_dir: data_dir.to_path_buf(),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        advertise_addr: None,
        device_name: Some(name.to_string()),
        chunk_size: 16 * 1024,
        sync_tick_ms: 40,
        dial_interval_ms: 60,
        tailscale_discovery: false,
        watch: true,
        connect_timeout_ms: 1500,
        ..Default::default()
    }
}

fn init_logs() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
    });
}

async fn start_node(data_dir: &Path, name: &str) -> NodeHandle {
    init_logs();
    Node::start(test_config(data_dir, name))
        .await
        .expect("start node")
}

async fn wait_until<F: FnMut() -> bool>(timeout_ms: u64, mut cond: F) -> bool {
    let start = Instant::now();
    loop {
        if cond() {
            return true;
        }
        if start.elapsed() >= Duration::from_millis(timeout_ms) {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

fn read(p: &Path) -> Vec<u8> {
    std::fs::read(p).unwrap_or_default()
}

fn list_names(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        out.push(e.file_name().to_string_lossy().to_string());
    }
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_nodes_create_modify_delete_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    let fa = a.node.add_folder(&a_dir, Some("Docs")).await.unwrap();
    std::fs::write(a_dir.join("hello.txt"), b"hello from A").unwrap();
    let s = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(s.added, 1);

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), true)
        .unwrap();
    let fb = b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert_eq!(fb.id, fa.id);

    // 1) create on A → arrives on B
    assert!(
        wait_until(8000, || read(&b_dir.join("hello.txt")) == b"hello from A").await,
        "hello.txt should sync to B"
    );

    // 2) create on B → arrives on A (bidirectional)
    std::fs::write(b_dir.join("from_b.txt"), b"created on B").unwrap();
    assert!(
        wait_until(8000, || read(&a_dir.join("from_b.txt")) == b"created on B").await,
        "from_b.txt should sync to A"
    );

    // 3) modify on A → arrives on B
    std::fs::write(a_dir.join("hello.txt"), b"hello v2 from A").unwrap();
    assert!(
        wait_until(8000, || read(&b_dir.join("hello.txt"))
            == b"hello v2 from A")
        .await,
        "modification should sync to B"
    );

    // 4) delete on B → removed on A, preserved in A's trash
    std::fs::remove_file(b_dir.join("from_b.txt")).unwrap();
    assert!(
        wait_until(8000, || !a_dir.join("from_b.txt").exists()).await,
        "deletion should propagate to A"
    );
    assert!(
        wait_until(3000, || a
            .node
            .list_trash()
            .unwrap()
            .iter()
            .any(|t| t.orig_path == "from_b.txt"))
        .await,
        "deleted file should be in A's trash"
    );

    // 5) restore from trash on A → returns on both sides
    let tid = a
        .node
        .list_trash()
        .unwrap()
        .into_iter()
        .find(|t| t.orig_path == "from_b.txt")
        .unwrap()
        .id;
    a.node.restore_trash(tid).await.unwrap();
    assert!(
        wait_until(8000, || read(&b_dir.join("from_b.txt")) == b"created on B").await,
        "restored file should sync back to B"
    );

    // 6) restart B → catches up on changes made while offline
    b.stop().await;
    std::fs::write(a_dir.join("while_offline.txt"), b"added while B was down").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!b_dir.join("while_offline.txt").exists());

    let b2 = Node::start(test_config(&tmp.path().join("node-b"), "node-b"))
        .await
        .unwrap();
    assert!(
        wait_until(10000, || read(&b_dir.join("while_offline.txt"))
            == b"added while B was down")
        .await,
        "restarted B should catch up"
    );
    // And B's existing state survived the restart.
    assert!(b_dir.join("hello.txt").exists());
    assert_eq!(b2.node.list_folders().unwrap().len(), 1);

    a.stop().await;
    b2.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflict_creates_copy_on_both_sides() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    let fa = a.node.add_folder(&a_dir, Some("Docs")).await.unwrap();
    std::fs::write(a_dir.join("doc.txt"), b"base").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    let fb = b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(
        wait_until(8000, || read(&b_dir.join("doc.txt")) == b"base").await,
        "base file should sync"
    );

    // Disconnect by stopping B, then edit the same file on both sides.
    b.stop().await;
    std::fs::write(a_dir.join("doc.txt"), b"change from A").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    std::fs::write(b_dir.join("doc.txt"), b"change from B").unwrap();

    let b2 = Node::start(test_config(&tmp.path().join("node-b"), "node-b"))
        .await
        .unwrap();
    // rescan picks up the offline change on B
    b2.node.rescan_folder(&fb.id).await.unwrap();

    assert!(
        wait_until(15000, || list_names(&a_dir).len() == 2
            && list_names(&b_dir).len() == 2)
        .await,
        "both sides should end up with original + conflict copy: a={:?} b={:?}",
        list_names(&a_dir),
        list_names(&b_dir)
    );

    let a_names = list_names(&a_dir);
    let b_names = list_names(&b_dir);
    let conflict_name_a = a_names
        .iter()
        .find(|n| n.contains("충돌 -"))
        .expect("conflict copy name on A");
    let conflict_name_b = b_names
        .iter()
        .find(|n| n.contains("충돌 -"))
        .expect("conflict copy name on B");
    assert_eq!(conflict_name_a, conflict_name_b);

    // Winner is decided by (version, device_id) — both are version 2 here.
    let winner_is_a = a.node.device_id() > b2.node.device_id();
    let winner_content: &[u8] = b"change from A"; // placeholder, replaced below
    let _ = winner_content;
    let (win, lose) = if winner_is_a {
        (b"change from A".as_slice(), b"change from B".as_slice())
    } else {
        (b"change from B".as_slice(), b"change from A".as_slice())
    };
    let loser_name = if winner_is_a { "node-b" } else { "node-a" };

    assert_eq!(read(&a_dir.join("doc.txt")), win, "winner content on A");
    assert_eq!(read(&b_dir.join("doc.txt")), win, "winner content on B");
    assert_eq!(read(&a_dir.join(conflict_name_a)), lose);
    assert_eq!(read(&b_dir.join(conflict_name_b)), lose);
    assert!(
        conflict_name_a.contains(&format!("충돌 - {loser_name}")),
        "conflict name should carry loser device name: {conflict_name_a}"
    );
    // History recorded the conflict on both sides.
    let ha = a.node.list_history(&fa.id, "doc.txt").unwrap();
    let hb = b2.node.list_history(&fb.id, "doc.txt").unwrap();
    assert!(ha.iter().any(|v| v.reason == "conflict"));
    assert!(hb.iter().any(|v| v.reason == "conflict"));

    // Also check the conflict resolution produced no extra churn.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(list_names(&a_dir).len(), 2);
    assert_eq!(list_names(&b_dir).len(), 2);

    a.stop().await;
    b2.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_one_time_expiry_and_readonly_approval() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let c_dir = tmp.path().join("c-files");
    let d_dir = tmp.path().join("d-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;
    let c = start_node(&tmp.path().join("node-c"), "node-c").await;
    let d = start_node(&tmp.path().join("node-d"), "node-d").await;

    let fa = a.node.add_folder(&a_dir, Some("Docs")).await.unwrap();
    std::fs::write(a_dir.join("initial.txt"), b"initial").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();

    // Expired invite is rejected when joining.
    let inv_exp = a
        .node
        .create_invite(&fa.id, false, Some(-10), true)
        .unwrap();
    let err = b
        .node
        .join_folder(&inv_exp.link, &b_dir, None)
        .await
        .unwrap_err();
    assert!(
        format!("{err}").contains("expired") || matches!(err, tide_core::TideError::InviteExpired),
        "expected expired error, got {err}"
    );
    assert!(b.node.list_folders().unwrap().is_empty());

    // One-time invite: B joins OK.
    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), true)
        .unwrap();
    let fb = b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert_eq!(fb.id, fa.id);
    assert!(wait_until(8000, || read(&b_dir.join("initial.txt")) == b"initial").await);

    // Second redemption of the same one-time link is rejected (C).
    let err = c
        .node
        .join_folder(&inv.link, &c_dir, None)
        .await
        .unwrap_err();
    assert!(
        format!("{err}").contains("used") || matches!(err, tide_core::TideError::InviteUsed),
        "expected used error, got {err}"
    );
    assert!(c.node.list_folders().unwrap().is_empty());

    // Read-only share: D joins with read-only key.
    let inv_ro = a
        .node
        .create_invite(&fa.id, true, Some(600), false)
        .unwrap();
    let fd = d
        .node
        .join_folder(&inv_ro.link, &d_dir, None)
        .await
        .unwrap();
    assert!(fd.read_only);
    assert!(wait_until(8000, || read(&d_dir.join("initial.txt")) == b"initial").await);

    // D edits locally → creates a write request on A, and does NOT sync yet.
    std::fs::write(d_dir.join("ro_new.txt"), b"needs approval").unwrap();
    assert!(
        wait_until(8000, || a
            .node
            .list_write_requests(Some(&fa.id), Some("pending"))
            .unwrap()
            .iter()
            .any(|w| w.path == "ro_new.txt"))
        .await,
        "owner should see a pending write request"
    );
    // Owner changes still flow to the read-only peer.
    std::fs::write(a_dir.join("owner_note.txt"), b"from owner").unwrap();
    assert!(
        wait_until(8000, || read(&d_dir.join("owner_note.txt"))
            == b"from owner")
        .await,
        "owner changes reach read-only peer"
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        !a_dir.join("ro_new.txt").exists(),
        "read-only peer's change must not sync before approval"
    );

    // Approve → change syncs to A and D becomes writable.
    let req = a
        .node
        .list_write_requests(Some(&fa.id), Some("pending"))
        .unwrap()
        .into_iter()
        .find(|w| w.path == "ro_new.txt")
        .unwrap();
    a.node.decide_write_request(&fa.id, &req.id, true).unwrap();
    assert!(
        wait_until(10000, || read(&a_dir.join("ro_new.txt"))
            == b"needs approval")
        .await,
        "after approval the change should sync to the owner"
    );
    assert!(
        wait_until(4000, || !d
            .node
            .get_folder(&fd.id)
            .unwrap()
            .unwrap()
            .read_only)
        .await,
        "approved peer's folder becomes writable"
    );

    // Reject path: create a second read-only peer? Use B with its new invite.
    let inv_ro2 = a
        .node
        .create_invite(&fa.id, true, Some(600), false)
        .unwrap();
    // B already has the folder; check reject on a fresh node (reuse C).
    let fc = c
        .node
        .join_folder(&inv_ro2.link, &c_dir, None)
        .await
        .unwrap();
    assert!(fc.read_only);
    assert!(wait_until(8000, || c_dir.join("initial.txt").exists()).await);
    std::fs::write(c_dir.join("ro_denied.txt"), b"should be denied").unwrap();
    assert!(
        wait_until(8000, || a
            .node
            .list_write_requests(Some(&fa.id), Some("pending"))
            .unwrap()
            .iter()
            .any(|w| w.path == "ro_denied.txt"))
        .await
    );
    let req2 = a
        .node
        .list_write_requests(Some(&fa.id), Some("pending"))
        .unwrap()
        .into_iter()
        .find(|w| w.path == "ro_denied.txt")
        .unwrap();
    a.node
        .decide_write_request(&fa.id, &req2.id, false)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!a_dir.join("ro_denied.txt").exists());
    assert!(c.node.get_folder(&fc.id).unwrap().unwrap().read_only);

    // Revoked invite is rejected.
    let inv_rev = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    a.node.revoke_invite(&inv_rev.invite_id).unwrap();
    let fresh_dir = tmp.path().join("e-files");
    let e = start_node(&tmp.path().join("node-e"), "node-e").await;
    let err = e
        .node
        .join_folder(&inv_rev.link, &fresh_dir, None)
        .await
        .unwrap_err();
    assert!(
        format!("{err}").contains("revoked") || matches!(err, tide_core::TideError::InviteRevoked),
        "expected revoked error, got {err}"
    );

    a.stop().await;
    b.stop().await;
    c.stop().await;
    d.stop().await;
    e.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_restore_and_selective_sync() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    let fa = a.node.add_folder(&a_dir, Some("Docs")).await.unwrap();
    std::fs::write(a_dir.join(".tideignore"), b"*.tmp\nsecret/\n").unwrap();
    std::fs::write(a_dir.join("keep.txt"), b"v1").unwrap();
    std::fs::write(a_dir.join("skip.tmp"), b"ignored").unwrap();
    std::fs::create_dir_all(a_dir.join("secret")).unwrap();
    std::fs::write(a_dir.join("secret").join("key.txt"), b"secret").unwrap();
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.added, 2, "only .tideignore and keep.txt are indexed");

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    let fb = b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("keep.txt")) == b"v1").await);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!b_dir.join("skip.tmp").exists(), "*.tmp must not sync");
    assert!(!b_dir.join("secret").exists(), "secret/ must not sync");
    assert!(
        b_dir.join(".tideignore").exists(),
        ".tideignore itself syncs"
    );

    // Two modifications → history on B has previous versions.
    std::fs::write(a_dir.join("keep.txt"), b"v2").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("keep.txt")) == b"v2").await);
    std::fs::write(a_dir.join("keep.txt"), b"v3").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("keep.txt")) == b"v3").await);

    let hist = b.node.list_history(&fb.id, "keep.txt").unwrap();
    assert!(hist.len() >= 2, "history should have v1 and v2: {hist:?}");
    let oldest = hist.last().unwrap();
    assert_eq!(oldest.reason, "remote_update");
    // Restore v1 on B → file becomes v1 and syncs back to A.
    b.node
        .restore_version(&fb.id, "keep.txt", oldest.id)
        .await
        .unwrap();
    assert_eq!(read(&b_dir.join("keep.txt")), b"v1");
    assert!(
        wait_until(8000, || read(&a_dir.join("keep.txt")) == b"v1").await,
        "restored version should sync to A"
    );

    // Device-local excludes (selective sync for this device).
    b.node
        .set_folder_options(&fb.id, None, Some(vec!["local_only*".to_string()]))
        .unwrap();
    std::fs::write(a_dir.join("local_only.bin"), b"not for B").unwrap();
    std::fs::write(a_dir.join("normal.txt"), b"for everyone").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("normal.txt")) == b"for everyone").await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !b_dir.join("local_only.bin").exists(),
        "device-local exclude must not be downloaded to B"
    );
    assert!(a_dir.join("local_only.bin").exists());

    // Subfolder selection on the owner side limits what a rescan picks up.
    let c_dir = tmp.path().join("c-files");
    let c = start_node(&tmp.path().join("node-c"), "node-c").await;
    let fc = c.node.add_folder(&c_dir, Some("Sel")).await.unwrap();
    std::fs::create_dir_all(c_dir.join("docs")).unwrap();
    std::fs::write(c_dir.join("docs").join("a.txt"), b"in docs").unwrap();
    std::fs::write(c_dir.join("top.txt"), b"top level").unwrap();
    c.node
        .set_folder_options(&fc.id, Some(vec!["docs".to_string()]), None)
        .unwrap();
    let st = c.node.rescan_folder(&fc.id).await.unwrap();
    assert_eq!(st.added, 1);
    let inv_c = c
        .node
        .create_invite(&fc.id, false, Some(600), false)
        .unwrap();
    let c2_dir = tmp.path().join("c2-files");
    let c2 = start_node(&tmp.path().join("node-c2"), "node-c2").await;
    c2.node
        .join_folder(&inv_c.link, &c2_dir, None)
        .await
        .unwrap();
    assert!(
        wait_until(8000, || read(&c2_dir.join("docs").join("a.txt"))
            == b"in docs")
        .await
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !c2_dir.join("top.txt").exists(),
        "unselected subpath stays out"
    );

    a.stop().await;
    b.stop().await;
    c.stop().await;
    c2.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunk_level_resume_after_partial_data() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    let fa = a.node.add_folder(&a_dir, Some("Big")).await.unwrap();
    // 200 KiB → 13 chunks of 16 KiB.
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(a_dir.join("big.bin"), &data).unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();

    // Simulate an interrupted earlier download on B: pre-place half of the
    // encrypted chunks in B's chunk store.
    let manifest = chunker::manifest_from_bytes(&data, 16 * 1024);
    let total = manifest.chunks.len();
    assert!(total >= 12);
    let a_chunks = tmp
        .path()
        .join("node-a")
        .join("folders")
        .join(&fa.id)
        .join("chunks");
    let b_chunks: PathBuf = tmp
        .path()
        .join("node-b")
        .join("folders")
        .join(&fa.id)
        .join("chunks");
    let mut preseeded = 0usize;
    for h in manifest.chunks.iter().take(total / 2) {
        let src = a_chunks.join(&h[..2]).join(h);
        let dst = b_chunks.join(&h[..2]).join(h);
        std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
        std::fs::copy(&src, &dst).unwrap();
        preseeded += 1;
    }

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(
        wait_until(15000, || read(&b_dir.join("big.bin")) == data).await,
        "file should arrive intact after chunk-level resume"
    );
    let served = a.node.status().stats.chunks_served;
    assert!(
        (served as usize) <= total - preseeded + 1,
        "only missing chunks should be served: served={served}, total={total}, preseeded={preseeded}"
    );
    assert!(served > 0, "some chunks must have been transferred");

    // Transfers list is empty after completion.
    assert!(wait_until(3000, || a.node.status().transfers.is_empty()).await);
    assert!(b.node.status().transfers.is_empty());

    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resilio_folder_adoption_and_invite_masking() {
    use tide_core::invite::InvitePayload;
    use tide_core::mask::mask_invite_link;

    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("legacy-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    // A Resilio Sync folder: `.sync/` metadata, an IgnoreList, an Archive and
    // an old-style conflict file left over from Resilio.
    std::fs::create_dir_all(a_dir.join(".sync").join("Archive")).unwrap();
    std::fs::write(a_dir.join(".sync").join("ID"), b"resilio-id").unwrap();
    std::fs::write(a_dir.join(".sync").join("IgnoreList"), b"*.bak\nsecret/\n").unwrap();
    std::fs::write(a_dir.join(".sync").join("Archive").join("old.txt"), b"old").unwrap();
    std::fs::write(a_dir.join("notes.txt"), b"hello").unwrap();
    std::fs::write(a_dir.join("data.bak"), b"backup").unwrap();
    std::fs::create_dir_all(a_dir.join("secret")).unwrap();
    std::fs::write(a_dir.join("secret").join("x.txt"), b"secret").unwrap();
    std::fs::write(a_dir.join("legacy.Conflict"), b"old conflict copy").unwrap();

    // 1) Adding the folder adopts it: IgnoreList -> .tideignore once, .sync/ ignored.
    let fa = a.node.add_folder(&a_dir, Some("Legacy")).await.unwrap();
    let tideignore = std::fs::read_to_string(a_dir.join(".tideignore")).unwrap();
    assert!(tideignore.contains("*.bak"), "tideignore: {tideignore}");
    assert!(tideignore.contains("secret/"), "tideignore: {tideignore}");

    let indexed: Vec<String> = a
        .node
        .list_files(&fa.id)
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    assert!(indexed.contains(&"notes.txt".to_string()));
    assert!(indexed.contains(&".tideignore".to_string()));
    // Existing *.Conflict files are ordinary files and are kept.
    assert!(indexed.contains(&"legacy.Conflict".to_string()));
    // Resilio metadata and ignored patterns are not indexed.
    assert!(!indexed.iter().any(|p| p.starts_with(".sync")));
    assert!(!indexed.contains(&"data.bak".to_string()));
    assert!(!indexed.contains(&"secret/x.txt".to_string()));
    // Resilio metadata files are untouched.
    assert_eq!(
        std::fs::read(a_dir.join(".sync").join("ID")).unwrap(),
        b"resilio-id"
    );
    assert!(a_dir.join(".sync").join("Archive").join("old.txt").exists());
    // Adoption is recorded as an event and runs once.
    let evs = a.node.list_events(0, 200).unwrap();
    assert!(evs.iter().any(|e| e.kind == "resilio_adopted"));
    let import_events = evs.iter().filter(|e| e.kind == "resilio_adopted").count();
    a.node.rescan_folder(&fa.id).await.unwrap();
    let evs2 = a.node.list_events(0, 200).unwrap();
    assert_eq!(
        evs2.iter().filter(|e| e.kind == "resilio_adopted").count(),
        import_events
    );

    // 2) Share the adopted folder: `.sync/` never syncs, `*.Conflict` does.
    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("notes.txt")) == b"hello").await);
    assert!(
        wait_until(8000, || read(&b_dir.join("legacy.Conflict"))
            == b"old conflict copy")
        .await,
        "existing *.Conflict file syncs as a normal file"
    );
    assert!(wait_until(8000, || b_dir.join(".tideignore").exists()).await);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!b_dir.join(".sync").exists(), ".sync must never be synced");
    assert!(!b_dir.join("data.bak").exists());
    assert!(!b_dir.join("secret").exists());

    // 3) Invite links are password-grade: never in events, logs, or status.
    let payload = InvitePayload::decode(&inv.link).unwrap();
    let key_b64 = payload.key_b64.clone();
    let token = payload.token.clone();
    let all_events = a.node.list_events(0, 1000).unwrap();
    for e in &all_events {
        assert!(
            !e.message.contains("tide://invite/"),
            "event leaks link: {}",
            e.message
        );
        assert!(
            !e.message.contains(&token),
            "event leaks token: {}",
            e.message
        );
        assert!(
            !e.message.contains(&key_b64),
            "event leaks key: {}",
            e.message
        );
    }
    let masked = mask_invite_link(&inv.link);
    assert!(!masked.contains(&token) && !masked.contains(&key_b64));
    let status_json = serde_json::to_string(&a.node.status()).unwrap();
    assert!(!status_json.contains("tide://invite/"));
    assert!(!status_json.contains(&key_b64));
    let invites_json = serde_json::to_string(&a.node.list_invites(&fa.id).unwrap()).unwrap();
    assert!(!invites_json.contains(&token));
    assert!(!invites_json.contains(&key_b64));
    assert!(!invites_json.contains("token_hash"));

    a.stop().await;
    b.stop().await;
}
