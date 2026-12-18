//! Two-node integration tests with real TCP + TLS sessions on loopback.
//!
//! Covers: create/modify/delete propagation, restart catch-up, conflict copies,
//! invite one-time/expiry, read-only sharing with write approval, history and
//! trash restore, selective sync (.tideignore + device excludes), chunk resume.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tide_core::chunker;
use tide_core::config::NodeConfig;
use tide_core::store::ChunkStore;
use tide_net::protocol::Wire;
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

fn test_config_ex(data_dir: &Path, name: &str, watch: bool, tick_ms: u64) -> NodeConfig {
    let mut c = test_config(data_dir, name);
    c.watch = watch;
    c.sync_tick_ms = tick_ms;
    c
}

async fn start_node_ex(data_dir: &Path, name: &str, watch: bool, tick_ms: u64) -> NodeHandle {
    init_logs();
    Node::start(test_config_ex(data_dir, name, watch, tick_ms))
        .await
        .expect("start node")
}

fn list_names_recursive(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if let Ok(rel) = p.strip_prefix(root) {
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out.sort();
    out
}

fn chunk_file(data_dir: &Path, folder_id: &str, hash: &str) -> PathBuf {
    data_dir
        .join("folders")
        .join(folder_id)
        .join("chunks")
        .join(&hash[..2])
        .join(hash)
}

// ---------- A1: initial-join protection ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_refuses_non_empty_folder_and_preserves_when_opted_in() {
    let tmp = tempfile::tempdir().unwrap();
    let owner_dir = tmp.path().join("owner-files");
    let join_dir = tmp.path().join("join-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    // Owner folder with its own content.
    let fa = a.node.add_folder(&owner_dir, Some("Shared")).await.unwrap();
    std::fs::write(owner_dir.join("doc.txt"), b"from owner").unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();

    // The joining device already has files in the target folder.
    std::fs::create_dir_all(join_dir.join("sub")).unwrap();
    std::fs::write(join_dir.join("doc.txt"), b"local precious").unwrap();
    std::fs::write(join_dir.join("note.txt"), b"local note").unwrap();
    std::fs::write(join_dir.join("sub").join("deep.txt"), b"local deep").unwrap();

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();

    // Default: a non-empty local folder is refused and nothing is added/changed.
    let err = b
        .node
        .join_folder(&inv.link, &join_dir, None)
        .await
        .unwrap_err();
    assert!(
        format!("{err}").contains("비어 있지 않"),
        "expected non-empty refusal, got: {err}"
    );
    assert!(
        b.node.list_folders().unwrap().is_empty(),
        "folder must not be added when the join is refused"
    );
    assert_eq!(read(&join_dir.join("doc.txt")), b"local precious");
    assert_eq!(read(&join_dir.join("note.txt")), b"local note");
    assert_eq!(read(&join_dir.join("sub").join("deep.txt")), b"local deep");
    let evs = b.node.list_events(0, 200).unwrap();
    assert!(
        evs.iter().any(|e| e.kind == "join_refused"),
        "refusal must be recorded as an event"
    );

    // A preserve-existing join that the inviter refuses (revoked link) rolls the
    // renames back so the existing local files keep their original names.
    let inv_rev = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    a.node.revoke_invite(&inv_rev.invite_id).unwrap();
    let err = b
        .node
        .join_folder_with_options(&inv_rev.link, &join_dir, None, true)
        .await
        .unwrap_err();
    assert!(
        format!("{err}").contains("revoked") || matches!(err, tide_core::TideError::InviteRevoked),
        "expected revoked invite error, got: {err}"
    );
    assert!(
        b.node.list_folders().unwrap().is_empty(),
        "refused join must not add the folder"
    );
    assert_eq!(read(&join_dir.join("doc.txt")), b"local precious");
    assert_eq!(read(&join_dir.join("note.txt")), b"local note");
    assert!(!join_dir.join("doc (충돌 - node-b).txt").exists());
    assert!(b
        .node
        .list_events(0, 200)
        .unwrap()
        .iter()
        .any(|e| e.kind == "join_preserve_rolled_back"));

    // Opt-in: existing local files are preserved as conflict copies, join proceeds.
    let fb = b
        .node
        .join_folder_with_options(&inv.link, &join_dir, None, true)
        .await
        .unwrap();
    assert_eq!(fb.id, fa.id);

    // Owner's file arrives at the original path (not overwritten by local copy).
    assert!(
        wait_until(10000, || read(&join_dir.join("doc.txt")) == b"from owner").await,
        "owner's doc.txt should arrive: {:?}",
        list_names_recursive(&join_dir)
    );
    assert_eq!(read(&owner_dir.join("doc.txt")), b"from owner");

    let local_names = list_names_recursive(&join_dir);
    for expected in [
        "doc (충돌 - node-b).txt",
        "note (충돌 - node-b).txt",
        "sub/deep (충돌 - node-b).txt",
    ] {
        assert!(
            local_names.iter().any(|n| n == expected),
            "preserved copy missing on joining device: {expected} in {local_names:?}"
        );
    }
    assert_eq!(
        read(&join_dir.join("doc (충돌 - node-b).txt")),
        b"local precious"
    );
    assert_eq!(
        read(&join_dir.join("note (충돌 - node-b).txt")),
        b"local note"
    );
    assert_eq!(
        read(&join_dir.join("sub").join("deep (충돌 - node-b).txt")),
        b"local deep"
    );

    // Both sets are preserved on the owner side too (conflict copies sync up).
    assert!(
        wait_until(10000, || {
            let n = list_names_recursive(&owner_dir);
            n.iter().any(|p| p == "note (충돌 - node-b).txt")
                && n.iter().any(|p| p == "sub/deep (충돌 - node-b).txt")
        })
        .await,
        "preserved copies should sync to the owner: {:?}",
        list_names_recursive(&owner_dir)
    );
    assert_eq!(
        read(&owner_dir.join("doc (충돌 - node-b).txt")),
        b"local precious"
    );
    let evs = b.node.list_events(0, 200).unwrap();
    assert!(evs.iter().any(|e| e.kind == "join_preserved_existing"));

    a.stop().await;
    b.stop().await;
}

// ---------- A2: mass-delete guard ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mass_delete_guard_holds_until_confirmed() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    // watch=false so only explicit rescans run and the test is deterministic.
    let a = start_node_ex(&tmp.path().join("node-a"), "node-a", false, 40).await;
    let b = start_node_ex(&tmp.path().join("node-b"), "node-b", false, 40).await;

    let fa = a.node.add_folder(&a_dir, Some("Bulk")).await.unwrap();
    for i in 0..35u32 {
        std::fs::write(a_dir.join(format!("f{i:02}.txt")), format!("content-{i}")).unwrap();
    }
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.added, 35);

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    let fb = b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(
        wait_until(15000, || list_names(&b_dir).len() == 35).await,
        "initial sync should deliver 35 files, got {}",
        list_names(&b_dir).len()
    );

    // (1) Ratio rule only: 10 of 35 deleted = 28.6% > 25%, count 10 <= 20.
    for i in 0..10u32 {
        std::fs::remove_file(a_dir.join(format!("f{i:02}.txt"))).unwrap();
    }
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.removed, 0, "deletions must be held, not propagated");
    assert_eq!(st.held_deletions, 10);
    assert_eq!(
        a.node.list_files(&fa.id).unwrap().len(),
        35,
        "held deletions stay active in the index"
    );
    let status = a.node.status();
    let pf = status.folders.iter().find(|f| f.id == fa.id).unwrap();
    let hold = pf
        .pending_mass_delete
        .as_ref()
        .expect("pending mass delete should be exposed by the status API");
    assert_eq!(hold.count, 10);
    assert_eq!(hold.indexed_files, 35);
    assert!(hold.reason.contains("비율 상한"), "reason: {}", hold.reason);
    assert_eq!(hold.sample_paths.len(), 10);
    let evs = a.node.list_events(0, 500).unwrap();
    assert!(
        evs.iter().any(|e| e.kind == "mass_delete_held"),
        "hold must be recorded as an event"
    );
    // Peers do not see the held deletions.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(list_names(&b_dir).len(), 35);

    // Confirm via allow_mass_delete → deletions propagate to B (trash on B).
    let st = a.node.rescan_folder_with(&fa.id, true).await.unwrap();
    assert_eq!(st.removed, 10);
    assert_eq!(st.held_deletions, 0);
    assert!(a.node.list_files(&fa.id).unwrap().len() == 25);
    let status = a.node.status();
    let pf = status.folders.iter().find(|f| f.id == fa.id).unwrap();
    assert!(pf.pending_mass_delete.is_none(), "hold must be cleared");
    assert!(a
        .node
        .list_events(0, 500)
        .unwrap()
        .iter()
        .any(|e| e.kind == "mass_delete_confirmed"));
    assert!(
        wait_until(10000, || list_names(&b_dir).len() == 25).await,
        "confirmed deletions should reach B, got {}",
        list_names(&b_dir).len()
    );
    assert!(
        b.node
            .list_trash()
            .unwrap()
            .iter()
            .filter(|t| t.folder_id == fb.id)
            .count()
            >= 10
    );

    // (2) Absolute-count rule: delete 21 of the remaining 25 (> 20).
    for i in 10..31u32 {
        std::fs::remove_file(a_dir.join(format!("f{i:02}.txt"))).unwrap();
    }
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.removed, 0);
    assert_eq!(st.held_deletions, 21);
    let hold = a
        .node
        .status()
        .folders
        .into_iter()
        .find(|f| f.id == fa.id)
        .unwrap()
        .pending_mass_delete
        .unwrap();
    assert!(hold.reason.contains("절대 상한"), "reason: {}", hold.reason);
    // Confirm through the dedicated node API (same as CLI confirm-deletes / API).
    let st = a.node.confirm_mass_delete(&fa.id).await.unwrap();
    assert_eq!(st.removed, 21);
    assert!(wait_until(10000, || list_names(&b_dir).len() == 4).await);

    // (3) Renames are hash-based moves, not mass deletions: 4 files renamed at once
    // (100% of the index) propagate normally without confirmation.
    let remaining = list_names(&a_dir);
    assert_eq!(remaining.len(), 4);
    for old in &remaining {
        std::fs::rename(a_dir.join(old), a_dir.join(format!("renamed-{old}"))).unwrap();
    }
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.held_deletions, 0, "renames must not trip the guard");
    assert_eq!(st.removed, 4);
    assert_eq!(st.added, 4);
    assert!(a
        .node
        .status()
        .folders
        .into_iter()
        .find(|f| f.id == fa.id)
        .unwrap()
        .pending_mass_delete
        .is_none());
    assert!(
        wait_until(10000, || {
            let n = list_names(&b_dir);
            n.len() == 4 && n.iter().all(|x| x.starts_with("renamed-"))
        })
        .await,
        "renames should propagate: {:?}",
        list_names(&b_dir)
    );

    // (4) If files come back, the held state clears itself (e.g. mount restored).
    let current = list_names(&a_dir);
    for name in current.iter().take(3) {
        std::fs::remove_file(a_dir.join(name)).unwrap();
    }
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.held_deletions, 3, "3 of 4 is 75% > 25% and >= 2 files");
    for name in current.iter().take(3) {
        std::fs::write(a_dir.join(name), b"restored content").unwrap();
    }
    // restore original contents isn't needed for the guard; any disk presence clears it
    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.held_deletions, 0);
    assert!(a
        .node
        .status()
        .folders
        .into_iter()
        .find(|f| f.id == fa.id)
        .unwrap()
        .pending_mass_delete
        .is_none());
    assert!(a
        .node
        .list_events(0, 500)
        .unwrap()
        .iter()
        .any(|e| e.kind == "mass_delete_cleared"));

    a.stop().await;
    b.stop().await;
}

// ---------- A3: default ignores (NAS metadata) ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_ignores_keep_nas_metadata_out_of_sync() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let a = start_node(&tmp.path().join("node-a"), "node-a").await;
    let b = start_node(&tmp.path().join("node-b"), "node-b").await;

    let fa = a.node.add_folder(&a_dir, Some("NAS")).await.unwrap();
    std::fs::create_dir_all(a_dir.join("@eaDir").join("2026")).unwrap();
    std::fs::create_dir_all(a_dir.join("#recycle")).unwrap();
    std::fs::create_dir_all(a_dir.join("#snapshot")).unwrap();
    std::fs::create_dir_all(a_dir.join(".@__thumb")).unwrap();
    std::fs::write(
        a_dir.join("@eaDir").join("2026").join("thumb.jpg"),
        b"thumb",
    )
    .unwrap();
    std::fs::write(a_dir.join("#recycle").join("old.txt"), b"recycled").unwrap();
    std::fs::write(a_dir.join("#snapshot").join("snap"), b"snap").unwrap();
    std::fs::write(a_dir.join(".@__thumb").join("t.jpg"), b"t").unwrap();
    std::fs::write(a_dir.join(".DS_Store"), b"ds").unwrap();
    std::fs::write(a_dir.join("Thumbs.db"), b"thumbs").unwrap();
    std::fs::write(a_dir.join("desktop.ini"), b"ini").unwrap();
    std::fs::write(a_dir.join("~$report.docx"), b"office temp").unwrap();
    std::fs::write(a_dir.join("keep.txt"), b"real data").unwrap();

    let st = a.node.rescan_folder(&fa.id).await.unwrap();
    assert_eq!(st.added, 1, "only keep.txt should be indexed");
    let indexed: Vec<String> = a
        .node
        .list_files(&fa.id)
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    assert_eq!(indexed, vec!["keep.txt".to_string()]);

    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(wait_until(8000, || read(&b_dir.join("keep.txt")) == b"real data").await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let got = list_names_recursive(&b_dir);
    assert_eq!(
        got,
        vec!["keep.txt".to_string()],
        "NAS metadata must not sync to the peer"
    );

    a.stop().await;
    b.stop().await;
}

// ---------- P1: parallel chunk reception ----------

/// Topology for swarm tests: `owner` has the folder and two members `peer-a`
/// and `peer-b` each joined through their own invite from the owner. The owner
/// therefore has two connected peer sessions sharing the folder, and both
/// members hold chunk stores. Members tick slowly (60s) and watch is off; the
/// test triggers their Entries exchange explicitly with `ChangeNotify` from
/// the owner (`broadcast_wire`), so timing is deterministic.
async fn start_swarm_trio(
    tmp: &Path,
) -> (
    NodeHandle,
    NodeHandle,
    NodeHandle,
    PathBuf,
    PathBuf,
    PathBuf,
) {
    let owner_dir = tmp.join("owner-files");
    let a_dir = tmp.join("a-files");
    let b_dir = tmp.join("b-files");
    let owner = start_node_ex(&tmp.join("node-owner"), "owner", false, 40).await;
    let a = start_node_ex(&tmp.join("node-a"), "peer-a", false, 60_000).await;
    let b = start_node_ex(&tmp.join("node-b"), "peer-b", false, 60_000).await;
    let fo = owner
        .node
        .add_folder(&owner_dir, Some("Swarm"))
        .await
        .unwrap();
    let inv_a = owner
        .node
        .create_invite(&fo.id, false, Some(600), false)
        .unwrap();
    a.node.join_folder(&inv_a.link, &a_dir, None).await.unwrap();
    let inv_b = owner
        .node
        .create_invite(&fo.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv_b.link, &b_dir, None).await.unwrap();
    assert!(
        wait_until(8000, || owner
            .node
            .status()
            .peers
            .iter()
            .filter(|p| p.connected)
            .count()
            == 2)
        .await,
        "owner should have both peer sessions connected: {:?}",
        owner.node.status().peers
    );
    // Let the initial Entries exchange settle before the test triggers changes.
    tokio::time::sleep(Duration::from_millis(300)).await;
    (owner, a, b, owner_dir, a_dir, b_dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_recv_splits_chunks_across_two_peers_with_resume() {
    let tmp = tempfile::tempdir().unwrap();
    let (owner, a, b, owner_dir, a_dir, b_dir) = start_swarm_trio(tmp.path()).await;
    let fo = owner.node.list_folders().unwrap()[0].clone();
    let fa = a.node.list_folders().unwrap()[0].clone();
    let fb = b.node.list_folders().unwrap()[0].clone();
    assert_eq!(fa.id, fo.id);
    assert_eq!(fb.id, fo.id);

    // 200,000 bytes / 16 KiB chunks = 13 chunks. Both peers hold identical
    // content (different file names), so either peer can serve any chunk.
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let manifest = chunker::manifest_from_bytes(&data, 16 * 1024);
    let total = manifest.chunks.len();
    assert!(total >= 12);

    // Simulate an interrupted earlier download: half of the chunks are already
    // in the owner's chunk store and must not be requested again (resume).
    let preseeded = total / 2;
    let owner_chunks = ChunkStore::new(
        tmp.path()
            .join("node-owner")
            .join("folders")
            .join(&fo.id)
            .join("chunks"),
    );
    for (h, plain) in manifest
        .chunks
        .iter()
        .take(preseeded)
        .zip(data.chunks(16 * 1024))
    {
        owner_chunks
            .put_plaintext(h, plain, &fo.folder_key)
            .unwrap();
    }

    std::fs::write(a_dir.join("alpha.bin"), &data).unwrap();
    std::fs::write(b_dir.join("beta.bin"), &data).unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    b.node.rescan_folder(&fb.id).await.unwrap();
    // Trigger the members' Entries exchange now that both stores are ready.
    owner
        .node
        .broadcast_wire(Wire::ChangeNotify { folder_id: None });

    // The owner applies one file first and pulls its missing chunks from both
    // peers in parallel.
    assert!(
        wait_until(15000, || read(&owner_dir.join("alpha.bin")) == data
            && read(&owner_dir.join("beta.bin")) == data)
        .await,
        "both files should arrive intact"
    );
    let served_a = a.node.status().stats.chunks_served;
    let served_b = b.node.status().stats.chunks_served;
    let missing = (total - preseeded) as u64;
    assert!(
        served_a > 0 && served_b > 0,
        "chunks should be split across both peers: a={served_a}, b={served_b}, missing={missing}"
    );
    assert_eq!(
        served_a + served_b,
        missing,
        "only the missing chunks should be requested (resume): a={served_a}, b={served_b}, missing={missing}"
    );
    assert!(wait_until(3000, || owner.node.status().transfers.is_empty()).await);

    owner.stop().await;
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_recv_rejects_corrupt_chunk_and_retries_other_peer() {
    let tmp = tempfile::tempdir().unwrap();
    let (owner, a, b, owner_dir, a_dir, b_dir) = start_swarm_trio(tmp.path()).await;
    let fa = a.node.list_folders().unwrap()[0].clone();
    let fb = b.node.list_folders().unwrap()[0].clone();

    let data: Vec<u8> = (0..130_000u32).map(|i| (i % 249) as u8).collect();
    let manifest = chunker::manifest_from_bytes(&data, 16 * 1024);
    let total = manifest.chunks.len();
    assert!(total >= 8);

    // Peer A's file is the one the owner must download. Peer B has the same
    // content's chunks in its store (from a file it created and then removed),
    // so B can serve every chunk while its index entry is only a tombstone.
    std::fs::write(b_dir.join("scratch.bin"), &data).unwrap();
    b.node.rescan_folder(&fb.id).await.unwrap();
    std::fs::remove_file(b_dir.join("scratch.bin")).unwrap();
    b.node.rescan_folder(&fb.id).await.unwrap();
    // Deleting 1 file is not a mass delete (guard not tripped).
    assert!(b
        .node
        .status()
        .folders
        .iter()
        .all(|f| f.pending_mass_delete.is_none()));

    // Pre-place corrupt chunk blobs (invalid AEAD tag) in peer A's store.
    // Scanning skips writing a chunk that already exists, so A keeps serving
    // corrupt bytes: the owner must reject them, drop peer A, and finish the
    // download from peer B.
    for (h, plain) in manifest.chunks.iter().zip(data.chunks(16 * 1024)) {
        let mut blob = fa.folder_key.encrypt_chunk(plain, h).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        let p = chunk_file(&tmp.path().join("node-a"), &fa.id, h);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, blob).unwrap();
    }
    std::fs::write(a_dir.join("alpha.bin"), &data).unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    // Trigger the members' Entries exchange now that both stores are ready.
    owner
        .node
        .broadcast_wire(Wire::ChangeNotify { folder_id: None });

    assert!(
        wait_until(15000, || read(&owner_dir.join("alpha.bin")) == data).await,
        "owner should recover the file via the other peer"
    );
    let served_a = a.node.status().stats.chunks_served;
    let served_b = b.node.status().stats.chunks_served;
    assert!(
        served_a > 0,
        "corrupt peer should have been asked at least once"
    );
    assert_eq!(
        served_b, total as u64,
        "all chunks should be retried on the healthy peer: served_b={served_b}, total={total}"
    );
    assert_eq!(owner.node.status().stats.chunks_received, total as u64);
    let evs = owner.node.list_events(0, 500).unwrap();
    assert!(
        evs.iter()
            .any(|e| e.kind == "swarm_peer_dropped" && e.message.contains("peer-a")),
        "dropping the corrupt peer must be recorded as an event: {evs:?}"
    );
    assert!(wait_until(3000, || owner.node.status().transfers.is_empty()).await);

    owner.stop().await;
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_fallback_when_swarm_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");
    let mut cfg_a = test_config(&tmp.path().join("node-a"), "node-a");
    cfg_a.swarm_max_peers = 1; // 0/1 selects the legacy sequential path
    let a = Node::start(cfg_a).await.unwrap();
    let mut cfg_b = test_config(&tmp.path().join("node-b"), "node-b");
    cfg_b.swarm_chunks_per_peer = 1;
    let b = Node::start(cfg_b).await.unwrap();

    let fa = a.node.add_folder(&a_dir, Some("Seq")).await.unwrap();
    let data: Vec<u8> = (0..100_000u32).map(|i| (i % 241) as u8).collect();
    std::fs::write(a_dir.join("big.bin"), &data).unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    let inv = a
        .node
        .create_invite(&fa.id, false, Some(600), false)
        .unwrap();
    b.node.join_folder(&inv.link, &b_dir, None).await.unwrap();
    assert!(
        wait_until(12000, || read(&b_dir.join("big.bin")) == data).await,
        "sequential path should still transfer the file"
    );
    assert!(wait_until(3000, || a.node.status().transfers.is_empty()).await);

    a.stop().await;
    b.stop().await;
}
