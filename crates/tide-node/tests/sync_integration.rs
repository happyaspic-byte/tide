//! Multi-node integration tests with real TCP + TLS sessions on loopback.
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

    // During atomic placement the directory can contain doc.txt and a
    // .tide.tmp.* file. Wait for both published names, then check bytes below.
    let published = |dir: &Path| {
        let names = list_names(dir);
        names.len() == 2
            && names.iter().any(|n| n == "doc.txt")
            && names.iter().any(|n| n.contains("충돌 -"))
    };
    assert!(
        wait_until(15000, || published(&a_dir) && published(&b_dir)).await,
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
    // Publication can precede the peer's history transaction.
    assert!(
        wait_until(8000, || {
            [&a, &b2].iter().all(|peer| {
                peer.node
                    .list_history(&fa.id, "doc.txt")
                    .unwrap()
                    .iter()
                    .any(|v| v.reason == "conflict")
            })
        })
        .await,
        "both replicas must record conflict history"
    );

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

    let copies = [
        ("doc (충돌 - node-b).txt", b"local precious".as_slice()),
        ("note (충돌 - node-b).txt", b"local note".as_slice()),
        ("sub/deep (충돌 - node-b).txt", b"local deep".as_slice()),
    ];
    for (file, expected) in copies {
        assert_eq!(read(&join_dir.join(file)), expected, "{file}");
    }

    // Independent files can finish in any order. In particular, the two
    // shorter downloads say nothing about the third one's publication.
    assert!(
        wait_until(10000, || copies
            .iter()
            .all(|(file, expected)| read(&owner_dir.join(file)) == *expected))
        .await,
        "preserved bytes should arrive for every copy: {:?}",
        list_names_recursive(&owner_dir)
    );
    assert_eq!(read(&owner_dir.join("doc.txt")), b"from owner");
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
        wait_until(15000, || (0..35u32)
            .all(
                |i| read(&b_dir.join(format!("f{i:02}.txt"))) == format!("content-{i}").as_bytes()
            ))
        .await,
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

    std::fs::write(a_dir.join("alpha.bin"), &data).unwrap();
    a.node.rescan_folder(&fa.id).await.unwrap();
    // Simulate on-disk damage *after* scanning. A fresh scan now repairs
    // corrupt cache entries. The receiver must still verify every response
    // and finish the download via B when A serves a damaged chunk.
    for (h, plain) in manifest.chunks.iter().zip(data.chunks(16 * 1024)) {
        let mut blob = fa.folder_key.encrypt_chunk(plain, h).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        let p = chunk_file(&tmp.path().join("node-a"), &fa.id, h);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, blob).unwrap();
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_conflict_download_keeps_original_until_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = root.join("source");
    let dest = root.join("dest");
    let a = start_node_ex(&root.join("a"), "A", false, 40).await;
    let b = start_node_ex(&root.join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&source, None).await.unwrap();
    std::fs::write(source.join("note"), b"base").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dest, None).await.unwrap();
    assert!(wait_until(8000, || read(&dest.join("note")) == b"base").await);
    b.stop().await;
    std::fs::write(dest.join("note"), b"my offline edit").unwrap();
    // Two revisions on A so A wins independently of random device IDs.
    for data in ["first draft", "published"] {
        std::fs::write(source.join("note"), data).unwrap();
        a.node.rescan_folder(&f.id).await.unwrap();
    }
    std::fs::write(source.join("zzz"), b"independent").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let hash = &chunker::manifest_from_bytes(b"published", 16384).chunks[0];
    let path = chunk_file(&root.join("a"), &f.id, hash);
    let blob = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let b = start_node_ex(&root.join("b"), "B", false, 40).await;
    assert!(
        wait_until(8000, || b.node.status().recent_events.iter().any(
            |event| event.kind == "error" && event.folder_id.as_ref() == Some(&f.id)
        ))
        .await
    );
    assert_eq!(read(&dest.join("note")), b"my offline edit");
    assert!(
        wait_until(2000, || read(&dest.join("zzz")) == b"independent").await,
        "one unavailable chunk must not block other files on this page"
    );
    assert_eq!(list_names(&dest), ["note", "zzz"]);
    assert!(b.node.status().transfers.is_empty());
    assert_eq!(b.node.list_partials(&f.id).unwrap().len(), 1);

    std::fs::write(&path, blob).unwrap();
    assert!(wait_until(8000, || read(&dest.join("note")) == b"published").await);
    let names = list_names(&dest);
    assert_eq!(names.len(), 3);
    let copy = names.iter().find(|name| name.contains("충돌 - B")).unwrap();
    assert_eq!(read(&dest.join(copy)), b"my offline edit");
    assert!(wait_until(5000, || read(&source.join(copy)) == b"my offline edit").await);
    assert!(b.node.list_partials(&f.id).unwrap().is_empty());
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incoming_update_preserves_unscanned_local_edit() {
    let tmp = tempfile::tempdir().unwrap();
    let (source, dest) = (tmp.path().join("source"), tmp.path().join("dest"));
    let a = start_node_ex(&tmp.path().join("a"), "A", false, 40).await;
    let b = start_node_ex(&tmp.path().join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&source, None).await.unwrap();
    std::fs::write(source.join("note"), b"base").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dest, None).await.unwrap();
    assert!(
        wait_until(8000, || a.node.list_files(&f.id).unwrap()[0]
            .locally_unchanged())
        .await
    );
    // Local edit between watcher scans, with the same size and mtime.
    let path = dest.join("note");
    let timestamp = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, b"mine").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(timestamp)
        .unwrap();
    std::fs::write(source.join("note"), b"theirs").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let both = |dir: &Path| {
        let contents: Vec<_> = list_names(dir)
            .iter()
            .filter(|name| !tide_core::ignore::is_temp_name(name))
            .map(|name| read(&dir.join(name)))
            .collect();
        contents.len() == 2
            && contents.contains(&b"mine".to_vec())
            && contents.contains(&b"theirs".to_vec())
    };
    assert!(
        wait_until(6000, || both(&dest) && both(&source)).await,
        "both edits must survive: a={:?} b={:?}",
        list_names(&source),
        list_names(&dest)
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_to_file_clears_only_synced_scaffolding() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    let children = ["x/child", "x/a/b/leaf", "x/c/leaf", "other/file"];
    for path in children {
        let file = src.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, path).unwrap();
    }
    let a = start_node_ex(&tmp.path().join("a"), "A", false, 40).await;
    let b = start_node_ex(&tmp.path().join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dst, None).await.unwrap();
    assert!(
        wait_until(8000, || {
            children.iter().all(|p| read(&dst.join(p)) == p.as_bytes())
                && a.node
                    .list_files(&f.id)
                    .unwrap()
                    .iter()
                    .all(|e| e.locally_unchanged())
        })
        .await
    );

    std::fs::remove_dir_all(src.join("x")).unwrap();
    std::fs::remove_file(src.join("other/file")).unwrap();
    std::fs::write(src.join("x"), b"replacement").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(a.node.status().folders[0].pending_mass_delete.is_some());
    a.node.confirm_mass_delete(&f.id).await.unwrap();
    assert!(
        wait_until(8000, || read(&dst.join("x")) == b"replacement"
            && b.node.list_trash().unwrap().len() == children.len()
            && b.node
                .list_files(&f.id)
                .unwrap()
                .iter()
                .any(|e| e.path == "x"))
        .await
    );
    assert!(dst.join("other").is_dir());
    let files = b.node.list_files(&f.id).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, "x");
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_to_file_retries_without_removing_local_obstructions() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    std::fs::create_dir_all(src.join("x/nested")).unwrap();
    std::fs::write(src.join("x/nested/child"), b"child").unwrap();
    let a = start_node_ex(&tmp.path().join("a"), "A", false, 40).await;
    let b = start_node_ex(&tmp.path().join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dst, None).await.unwrap();
    assert!(
        wait_until(8000, || read(&dst.join("x/nested/child")) == b"child"
            && a.node.list_files(&f.id).unwrap()[0].locally_unchanged())
        .await
    );

    let local = dst.join("x/nested/local");
    let empty = dst.join("x/untracked");
    std::fs::write(&local, b"keep").unwrap();
    std::fs::create_dir(&empty).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(tmp.path(), dst.join("x/link")).unwrap();
    std::fs::remove_dir_all(src.join("x")).unwrap();
    std::fs::write(src.join("x"), b"replacement").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(
        wait_until(8000, || b.node.list_trash().unwrap().len() == 1
            && b.node
                .status()
                .recent_events
                .iter()
                .any(|e| e.kind == "error" && e.message.contains("(x)")))
        .await
    );
    assert_eq!(read(&local), b"keep");
    assert!(empty.is_dir());
    #[cfg(unix)]
    {
        assert_eq!(std::fs::read_link(dst.join("x/link")).unwrap(), tmp.path());
        std::fs::remove_file(dst.join("x/link")).unwrap();
    }
    std::fs::remove_file(local).unwrap();
    std::fs::remove_dir(empty).unwrap();
    assert!(wait_until(8000, || read(&dst.join("x")) == b"replacement").await);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_replaced_by_directory_spanning_two_full_index_pages() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    std::fs::create_dir(&src).unwrap();
    let x = src.join("x");
    std::fs::write(&x, b"original").unwrap();
    let a = start_node_ex(&tmp.path().join("a"), "A", false, 40).await;
    let b = start_node_ex(&tmp.path().join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dst, None).await.unwrap();
    assert!(
        wait_until(8000, || read(&dst.join("x")) == b"original"
            && a.node.list_files(&f.id).unwrap()[0].locally_unchanged())
        .await
    );

    std::fs::remove_file(&x).unwrap();
    std::fs::create_dir(&x).unwrap();
    for i in 0..1024 {
        std::fs::write(x.join(format!("{i:04}")), b"child").unwrap();
    }
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(
        wait_until(20000, || b.node.status().folders[0].files == 1024
            && dst.join("x").is_dir())
        .await
    );
    for i in 0..1024 {
        assert_eq!(read(&dst.join(format!("x/{i:04}"))), b"child");
    }
    // One original file, one tombstone and two full pages of children. No replay.
    assert_eq!(a.node.status().stats.index_entries_sent, 1026);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paged_sync_sends_only_changed_entries_and_replays_on_reselection() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    std::fs::create_dir(&src).unwrap();
    // Cross two page boundaries and include repeated chunks.
    for i in 0..1030 {
        std::fs::write(src.join(format!("{i:04}")), b"test").unwrap();
    }
    let a = start_node_ex(&tmp.path().join("a"), "A", false, 40).await;
    let b = start_node_ex(&tmp.path().join("b"), "B", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dst, None).await.unwrap();
    assert!(
        wait_until(20000, || b.node.status().folders[0].files == 1030
            && a.node
                .list_files(&f.id)
                .unwrap()
                .iter()
                .all(|e| e.locally_unchanged()))
        .await
    );
    assert_eq!(read(&dst.join("1029")), b"test");
    let metrics = || serde_json::to_value(a.node.status().stats).unwrap();
    let first = metrics();
    assert_eq!(first["index_entries_sent"], 1030);
    assert!(first["index_batches_sent"].as_u64().unwrap() >= 3);
    tokio::time::sleep(Duration::from_millis(1250)).await;
    assert_eq!(metrics()["index_entries_sent"], 1030, "idle replay");
    std::fs::write(src.join("0100"), b"just one edit").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(wait_until(8000, || read(&dst.join("0100")) == b"just one edit").await);
    assert_eq!(metrics()["index_entries_sent"], 1031);
    std::fs::remove_file(src.join("1000")).unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(wait_until(8000, || !dst.join("1000").exists()).await);
    assert_eq!(metrics()["index_entries_sent"], 1032);
    b.node
        .set_folder_options(&f.id, None, Some(vec!["skipped".into()]))
        .unwrap();
    std::fs::write(src.join("skipped"), b"later").unwrap();
    std::fs::write(src.join("zzz"), b"after").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(wait_until(8000, || read(&dst.join("zzz")) == b"after").await);
    assert!(!dst.join("skipped").exists());
    b.node
        .set_folder_options(&f.id, None, Some(vec![]))
        .unwrap();
    assert!(wait_until(8000, || read(&dst.join("skipped")) == b"later").await);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watcher_reads_only_touched_files_but_reconciles_directory_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("docs");
    std::fs::create_dir_all(dir.join("old")).unwrap();
    for i in 0..64 {
        std::fs::write(dir.join("old").join(i.to_string()), b"data").unwrap();
    }
    let n = start_node(&tmp.path().join("node"), "watcher").await;
    let f = n.node.add_folder(&dir, None).await.unwrap();
    let examined = || {
        serde_json::to_value(n.node.status().stats).unwrap()["files_examined"]
            .as_u64()
            .unwrap()
    };
    let before = examined();
    std::fs::write(dir.join("old/12"), b"new data").unwrap();
    assert!(
        wait_until(4000, || !n
            .node
            .list_history(&f.id, "old/12")
            .unwrap()
            .is_empty())
        .await
    );
    assert_eq!(examined() - before, 1);
    std::fs::rename(dir.join("old"), dir.join("new")).unwrap();
    assert!(
        wait_until(8000, || n
            .node
            .list_files(&f.id)
            .unwrap()
            .iter()
            .filter(|e| e.path.starts_with("new/"))
            .count()
            == 64)
        .await
    );
    assert!(n.node.status().folders[0].pending_mass_delete.is_none());
    std::fs::write(dir.join(".tideignore"), b"new/12\n").unwrap();
    assert!(
        wait_until(4000, || !n
            .node
            .list_files(&f.id)
            .unwrap()
            .iter()
            .any(|e| e.path == "new/12"))
        .await
    );
    assert!(dir.join("new/12").exists());
    assert!(!n
        .node
        .list_tombstones(&f.id)
        .unwrap()
        .iter()
        .any(|e| e.path == "new/12"));
    n.node.remove_folder(&f.id).await.unwrap();
    let end = examined();
    std::fs::write(dir.join("more"), b"not tracked").unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(examined(), end);
    n.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_repairs_a_damaged_local_chunk_and_keeps_received_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start_node_ex(&root.join("a"), "a", false, 40).await;
    let mut cfg = test_config_ex(&root.join("b"), "b", false, 40);
    cfg.chunk_size = 32 * 1024;
    let b = Node::start(cfg).await.unwrap();
    let f = a.node.add_folder(&src, None).await.unwrap();
    let bytes: Vec<_> = (0..50000).map(|i| (i % 253) as u8).collect();
    let manifest = chunker::manifest_from_bytes(&bytes, 16 * 1024);
    let damaged = chunk_file(&root.join("b"), &f.id, &manifest.chunks[0]);
    std::fs::create_dir_all(damaged.parent().unwrap()).unwrap();
    std::fs::write(&damaged, b"interrupted local write").unwrap();
    std::fs::write(src.join("large.bin"), &bytes).unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let link = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&link.link, &dst, None).await.unwrap();
    assert!(wait_until(5000, || read(&dst.join("large.bin")) == bytes).await);
    let scan = b.node.rescan_folder(&f.id).await.unwrap();
    assert_eq!(scan.unchanged, 1);
    assert_eq!(
        b.node.list_files(&f.id).unwrap()[0].file_hash,
        manifest.file_hash
    );
    assert_eq!(
        b.node.status().stats.chunks_received,
        manifest.chunks.len() as u64
    );
    // Rechecking after a metadata-only change must reuse the boundaries of
    // the received file, even when the local default chunk size differs.
    std::fs::File::open(dst.join("large.bin"))
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1234))
        .unwrap();
    let scan = b.node.rescan_folder(&f.id).await.unwrap();
    assert_eq!(scan.unchanged, 1);
    assert_eq!(b.node.list_files(&f.id).unwrap()[0].version, 1);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_edit_survives_two_updates_already_synced_to_a_third_node() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst, replica) = (root.join("src"), root.join("dst"), root.join("replica"));
    let a = start_node_ex(&root.join("a"), "a", false, 40).await;
    let b_cfg = test_config_ex(&root.join("b"), "b", false, 40);
    let b = Node::start(b_cfg.clone()).await.unwrap();
    let c = start_node_ex(&root.join("c"), "c", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    std::fs::write(src.join("shared"), b"base").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let link = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&link.link, &dst, None).await.unwrap();
    c.node
        .join_folder(&link.link, &replica, None)
        .await
        .unwrap();
    assert!(
        wait_until(5000, || read(&dst.join("shared")) == b"base"
            && read(&replica.join("shared")) == b"base")
        .await
    );
    b.stop().await;
    std::fs::write(dst.join("shared"), b"offline work").unwrap();
    for bytes in [b"update two".as_slice(), b"update three".as_slice()] {
        std::fs::write(src.join("shared"), bytes).unwrap();
        a.node.rescan_folder(&f.id).await.unwrap();
        assert!(
            wait_until(5000, || read(&replica.join("shared")) == bytes
                && a.node.list_files(&f.id).unwrap()[0].locally_unchanged())
            .await
        );
    }
    let b = Node::start(b_cfg).await.unwrap();
    assert!(
        wait_until(5000, || [&src, &dst, &replica].iter().all(|dir| {
            read(&dir.join("shared")) == b"update three"
                && list_names(dir)
                    .iter()
                    .any(|n| n.contains("충돌 - b") && read(&dir.join(n)) == b"offline work")
        }))
        .await,
        "all three replicas must keep both versions"
    );
    for dir in [&src, &dst, &replica] {
        assert_eq!(list_names(dir).len(), 2);
    }
    b.stop().await;
    c.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn third_peer_ack_cannot_hide_losing_branch_from_two_offline_edits() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst, replica) = (root.join("src"), root.join("dst"), root.join("replica"));
    let mut cfg = test_config_ex(&root.join("a"), "a", false, 40);
    let a = Node::start(cfg.clone()).await.unwrap();
    cfg.listen = a.node.listen_addr().unwrap().to_string();
    let b_cfg = test_config_ex(&root.join("b"), "b", false, 40);
    let c_cfg = test_config_ex(&root.join("c"), "c", false, 40);
    let b = Node::start(b_cfg.clone()).await.unwrap();
    let c = Node::start(c_cfg.clone()).await.unwrap();
    let f = a.node.add_folder(&src, None).await.unwrap();
    std::fs::write(src.join("shared"), b"base").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let link = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&link.link, &dst, None).await.unwrap();
    c.node
        .join_folder(&link.link, &replica, None)
        .await
        .unwrap();
    let synced = |peer: &NodeHandle, version| {
        peer.node
            .list_files(&f.id)
            .unwrap()
            .iter()
            .any(|e| e.path == "shared" && e.version == version && e.locally_unchanged())
    };
    assert!(wait_until(5000, || synced(&b, 1) && synced(&c, 1)).await);
    b.stop().await;
    std::fs::write(src.join("shared"), b"A branch").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(wait_until(5000, || synced(&a, 2) && synced(&c, 2)).await);
    c.stop().await;
    a.stop().await;

    // Keep both other listeners down until B has indexed both changes.
    let b = Node::start(b_cfg.clone()).await.unwrap();
    for bytes in [b"B edit".as_slice(), b"B winner".as_slice()] {
        std::fs::write(dst.join("shared"), bytes).unwrap();
        b.node.rescan_folder(&f.id).await.unwrap();
    }
    assert_eq!(b.node.list_files(&f.id).unwrap()[0].version, 3);
    b.stop().await;
    let a = Node::start(cfg).await.unwrap();
    let b = Node::start(b_cfg).await.unwrap();
    let preserved = |dir: &Path| {
        read(&dir.join("shared")) == b"B winner"
            && read(&dir.join("shared (충돌 - a)")) == b"A branch"
    };
    assert!(wait_until(8000, || preserved(&src) && preserved(&dst)).await);
    let c = Node::start(c_cfg).await.unwrap();
    assert!(wait_until(8000, || preserved(&replica)).await);
    for dir in [&src, &dst, &replica] {
        assert_eq!(list_names(dir).len(), 2);
    }
    b.stop().await;
    c.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_offline_writers_preserve_edits_and_converge_after_reconnect() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let hub = start_node_ex(&root.join("hub"), "hub", false, 40).await;
    let source = root.join("source");
    let folder = hub.node.add_folder(&source, None).await.unwrap();
    let paths = ["draft", "delete-wins", "edit-wins", "obsolete"];
    let base = b"common ancestor";
    for path in paths {
        std::fs::write(source.join(path), base).unwrap();
    }
    hub.node.rescan_folder(&folder.id).await.unwrap();
    let invite = hub
        .node
        .create_invite(&folder.id, false, None, false)
        .unwrap();

    // All writers fork the same v1. Keep the hub online at its original address.
    let mut writers = Vec::new();
    for name in ["red", "green", "blue"] {
        let cfg = test_config_ex(&root.join(name), name, false, 40);
        let peer = Node::start(cfg.clone()).await.unwrap();
        let dir = root.join(format!("{name}-files"));
        peer.node
            .join_folder(&invite.link, &dir, None)
            .await
            .unwrap();
        assert!(
            wait_until(8000, || paths.iter().all(|p| read(&dir.join(p)) == base)
                && peer.node.list_files(&folder.id).unwrap().len() == paths.len())
            .await,
            "{name} did not receive the common base"
        );
        writers.push((peer.node.device_id(), name, cfg, dir));
        peer.stop().await;
    }

    // All edits are v2. Assign roles by the tie-breaker, not random identity order.
    writers.sort_by(|a, b| b.0.cmp(&a.0));
    let (_, winner, first_cfg, first) = &writers[0];
    let (_, second, second_cfg, middle) = &writers[1];
    let (_, last, last_cfg, late) = &writers[2];
    for (_, name, _, dir) in &writers {
        std::fs::write(dir.join("draft"), name.as_bytes()).unwrap();
    }
    std::fs::remove_file(first.join("delete-wins")).unwrap();
    std::fs::write(first.join("edit-wins"), b"kept edit").unwrap();
    std::fs::remove_file(first.join("obsolete")).unwrap();
    std::fs::remove_file(middle.join("edit-wins")).unwrap();
    std::fs::write(late.join("delete-wins"), b"rescued edit").unwrap();

    // Publish the winning branch before reconnecting either losing writer.
    let high = Node::start(first_cfg.clone()).await.unwrap();
    // Two of four files vanished while offline. Approve the held deletion
    // explicitly instead of disabling the production guard for this test.
    assert!(high.node.status().folders[0].pending_mass_delete.is_some());
    high.node.confirm_mass_delete(&folder.id).await.unwrap();
    let deleted = |peer: &NodeHandle| {
        let gone = peer.node.list_tombstones(&folder.id).unwrap();
        gone.len() == 2
            && ["delete-wins", "obsolete"].iter().all(|path| {
                gone.iter().any(|e| {
                    e.path == *path && e.deleted && e.version == 2 && e.device_id == writers[0].0
                })
            })
    };
    assert!(
        wait_until(8000, || deleted(&hub)
            && read(&source.join("draft")) == winner.as_bytes()
            && read(&source.join("edit-wins")) == b"kept edit")
        .await,
        "hub did not receive the winning branch"
    );
    let mid = Node::start(second_cfg.clone()).await.unwrap();
    let second_copy = format!("draft (충돌 - {second})");
    assert!(
        wait_until(8000, || read(&source.join(&second_copy))
            == second.as_bytes()
            && read(&middle.join("edit-wins")) == b"kept edit")
        .await,
        "second writer must preserve its draft and accept the winning edit"
    );

    let last_copy = format!("draft (충돌 - {last})");
    let rescued = format!("delete-wins (충돌 - {last})");
    let expected: [(&str, &[u8]); 5] = [
        ("draft", winner.as_bytes()),
        (&second_copy, second.as_bytes()),
        (&last_copy, last.as_bytes()),
        ("edit-wins", b"kept edit"),
        (&rescued, b"rescued edit"),
    ];
    for reconnect in [false, true] {
        // A new file proves that the second session exchanged indexes rather
        // than merely observing the previous session's files on disk.
        if reconnect {
            std::fs::write(late.join("receipt"), b"back online").unwrap();
        }
        let low = Node::start(last_cfg.clone()).await.unwrap();
        let replicas = [
            (&hub, &source),
            (&high, first),
            (&mid, middle),
            (&low, late),
        ];
        assert!(
            wait_until(10000, || replicas.iter().all(|(peer, dir)| {
                deleted(peer)
                    && list_names(dir).len() == expected.len() + usize::from(reconnect)
                    && expected
                        .iter()
                        .all(|(p, bytes)| read(&dir.join(p)) == *bytes)
                    && (!reconnect || read(&dir.join("receipt")) == b"back online")
            }))
            .await,
            "replicas diverged (reconnect={reconnect}): {:?}",
            replicas.map(|(_, dir)| list_names(dir))
        );
        low.stop().await;
    }
    mid.stop().await;
    high.stop().await;
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_delete_can_retry_after_database_failure_without_losing_trash() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start_node_ex(&root.join("a"), "a", false, 40).await;
    let b = start_node_ex(&root.join("b"), "b", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    std::fs::write(src.join("note"), b"survive").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let link = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&link.link, &dst, None).await.unwrap();
    assert!(
        wait_until(5000, || read(&dst.join("note")) == b"survive"
            && a.node.list_files(&f.id).unwrap()[0].locally_unchanged())
        .await
    );
    let db = tide_core::db::Db::open(&root.join("b/tide.db")).unwrap();
    db.conn().execute_batch("CREATE TRIGGER fail_trash BEFORE INSERT ON trash BEGIN SELECT RAISE(ABORT,'cannot record trash'); END;").unwrap();
    std::fs::remove_file(src.join("note")).unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(
        wait_until(5000, || b
            .node
            .status()
            .recent_events
            .iter()
            .any(
                |e| e.kind == "error" && e.message.contains("cannot record trash")
            ))
        .await
    );
    assert_eq!(read(&dst.join("note")), b"survive");
    assert_eq!(b.node.list_files(&f.id).unwrap().len(), 1);
    assert!(b.node.list_trash().unwrap().is_empty());
    assert_eq!(std::fs::read_dir(root.join("b/trash")).unwrap().count(), 0);
    let alias = root.join("editor");
    std::fs::hard_link(dst.join("note"), &alias).unwrap();
    db.conn().execute_batch("DROP TRIGGER fail_trash;").unwrap();
    assert!(
        wait_until(5000, || !dst.join("note").exists()
            && b.node.list_trash().unwrap().len() == 1)
        .await
    );
    let trash_id = b.node.list_trash().unwrap()[0].id;
    std::fs::write(alias, b"changed").unwrap();
    b.node.restore_trash(trash_id).await.unwrap();
    assert!(wait_until(5000, || read(&src.join("note")) == b"survive").await);
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_invitations_to_same_peer_resume_after_restart_and_clear_on_success() {
    use tide_core::invite::InvitePayload;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut owner_config = test_config_ex(&root.join("a"), "a", false, 40);
    let a = Node::start(owner_config.clone()).await.unwrap();
    owner_config.listen = a.node.listen_addr().unwrap().to_string();
    let mut invites = Vec::new();
    for name in ["first", "second", "cancelled"] {
        let src = root.join(name);
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("record"), name).unwrap();
        let f = a.node.add_folder(&src, None).await.unwrap();
        invites.push(a.node.create_invite(&f.id, false, Some(600), true).unwrap());
    }
    a.stop().await;
    let b_cfg = test_config_ex(&root.join("b"), "b", false, 40);
    let b = Node::start(b_cfg.clone()).await.unwrap();
    for (i, invite) in invites.iter().enumerate() {
        b.node
            .join_folder(&invite.link, &root.join(format!("copy-{i}")), None)
            .await
            .unwrap();
    }
    b.node.remove_folder(&invites[2].folder_id).await.unwrap();
    b.stop().await;
    let db = tide_core::db::Db::open(&root.join("b/tide.db")).unwrap();
    for invite in &invites {
        let p = InvitePayload::decode(&invite.link).unwrap();
        let bytes = std::fs::read(root.join("b/tide.db")).unwrap();
        assert!(!bytes
            .windows(p.token.len())
            .any(|v| v == p.token.as_bytes()));
    }
    let a = Node::start(owner_config).await.unwrap();
    let b = Node::start(b_cfg).await.unwrap();
    assert!(
        wait_until(7000, || read(&root.join("copy-0/record")) == b"first"
            && read(&root.join("copy-1/record")) == b"second")
        .await,
        "both joins should resume without prompting again"
    );
    assert!(!root.join("copy-2/record").exists());
    assert!(a.node.list_invites(&invites[2].folder_id).unwrap()[0]
        .used_at
        .is_none());
    for invite in &invites {
        assert!(db
            .get_meta(&format!("pending_join:{}", invite.folder_id))
            .unwrap()
            .is_none());
    }
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_read_only_requests_and_decisions_survive_reconnects() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = root.join("source");
    let dest = root.join("dest");
    let client = root.join("b");
    let a = start_node_ex(&root.join("a"), "owner", false, 40).await;
    let b = start_node_ex(&client, "reader", false, 40).await;
    let f = a.node.add_folder(&source, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, true, None, false).unwrap();
    b.node.join_folder(&invite.link, &dest, None).await.unwrap();
    b.stop().await;

    // Startup discovers this change before the dial loop starts.
    let pending = |n: &Node| n.list_write_requests(Some(&f.id), Some("pending")).unwrap();
    std::fs::write(dest.join("draft"), b"private").unwrap();
    let b = start_node_ex(&client, "reader", false, 40).await;
    assert_eq!(pending(&b.node).len(), 1);
    assert!(
        wait_until(5000, || pending(&a.node).len() == 1).await,
        "the owner must receive an offline request after reconnect"
    );
    assert!(!source.join("draft").exists());
    b.stop().await;

    let id = pending(&a.node)[0].id.clone();
    let decision = a.node.decide_write_request(&f.id, &id, false).unwrap();
    assert_eq!(decision.state, "rejected");
    let b = start_node_ex(&client, "reader", false, 40).await;
    assert!(wait_until(5000, || pending(&b.node).is_empty()).await);
    assert!(b.node.get_folder(&f.id).unwrap().unwrap().read_only);
    assert!(!source.join("draft").exists());
    b.stop().await;

    // A burst crosses a page boundary. One approval grants folder-wide
    // access, so the other outstanding requests no longer need decisions.
    for i in 0..70 {
        std::fs::write(dest.join(format!("note-{i}")), b"approved later").unwrap();
    }
    let b = start_node_ex(&client, "reader", false, 40).await;
    assert!(wait_until(8000, || pending(&a.node).len() == 70).await);
    assert!(list_names(&source).is_empty());
    b.stop().await;
    let id = pending(&a.node)[0].id.clone();
    let decision = a.node.decide_write_request(&f.id, &id, true).unwrap();
    assert_eq!(decision.state, "approved");
    assert!(pending(&a.node).is_empty());
    let b = start_node_ex(&client, "reader", false, 40).await;
    assert!(
        wait_until(8000, || read(&source.join("note-69")) == b"approved later"
            && (0..70).all(|i| source.join(format!("note-{i}")).is_file()))
        .await
    );
    assert!(pending(&b.node).is_empty());
    assert!(pending(&a.node).is_empty());
    assert!(!b.node.get_folder(&f.id).unwrap().unwrap().read_only);
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_supersedes_partial_even_before_the_first_file_arrives() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = root.join("source");
    let dest = root.join("dest");
    let a = start_node_ex(&root.join("a"), "sender", false, 40).await;
    let b = start_node_ex(&root.join("b"), "receiver", false, 40).await;
    let f = a.node.add_folder(&source, None).await.unwrap();
    std::fs::write(source.join("draft"), b"not yet available").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let m = chunker::manifest_from_bytes(b"not yet available", 16384);
    std::fs::remove_file(chunk_file(&root.join("a"), &f.id, &m.chunks[0])).unwrap();
    let invite = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&invite.link, &dest, None).await.unwrap();
    assert!(wait_until(6000, || !b.node.list_partials(&f.id).unwrap().is_empty()).await);
    assert!(!dest.join("draft").exists());
    std::fs::write(dest.join("draft"), b"new local work").unwrap();
    std::fs::remove_file(source.join("draft")).unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    assert!(
        wait_until(4000, || b.node.list_partials(&f.id).unwrap().is_empty()).await,
        "a superseded download must not remain a permanent GC root"
    );
    let entries = b.node.list_tombstones(&f.id).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].deleted && entries[0].version == 2);
    assert_eq!(read(&dest.join("draft")), b"new local work");
    assert!(b.node.list_trash().unwrap().is_empty());
    // The new local file is a recreation after v2 and must win against
    // both the old v1 index and the remote tombstone.
    b.node.rescan_folder(&f.id).await.unwrap();
    assert!(wait_until(5000, || read(&source.join("draft")) == b"new local work").await);
    assert_eq!(list_names(&dest), ["draft"]);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_the_initial_join_releases_the_address_for_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut owner = test_config_ex(&root.join("owner"), "owner", false, 40);
    let a = Node::start(owner.clone()).await.unwrap();
    owner.listen = a.node.listen_addr().unwrap().to_string();
    let src = root.join("src");
    let dest = root.join("dest");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("note"), b"after cancellation").unwrap();
    let f = a.node.add_folder(&src, None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, true).unwrap();
    a.stop().await;

    // Simulate the owner accepting TCP but not yet responding to the
    // handshake when the caller (for example an HTTP client) disconnects.
    let slow = tokio::net::TcpListener::bind(&owner.listen).await.unwrap();
    let b = start_node_ex(&root.join("reader"), "reader", false, 40).await;
    tokio::select! {
        accepted = slow.accept() => drop(accepted.unwrap()),
        res = b.node.join_folder(&invite.link, &dest, None) => panic!("early return: {res:?}"),
        _ = tokio::time::sleep(Duration::from_secs(4)) => panic!("no initial connection"),
    }
    drop(slow);
    assert!(b.node.status().folders[0].pending_join);
    let a = Node::start(owner).await.unwrap();
    assert!(
        wait_until(5000, || read(&dest.join("note")) == b"after cancellation").await,
        "a cancelled caller must not prevent the background dial loop from retrying"
    );
    assert!(!b.node.status().folders[0].pending_join);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_removal_ends_the_live_share_and_preserves_local_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (src, dst) = (root.join("src"), root.join("dst"));
    let a = start_node_ex(&root.join("a"), "a", false, 40).await;
    let b = start_node_ex(&root.join("b"), "b", false, 40).await;
    let f = a.node.add_folder(&src, None).await.unwrap();
    std::fs::write(src.join("before"), b"kept").unwrap();
    a.node.rescan_folder(&f.id).await.unwrap();
    let link = a.node.create_invite(&f.id, false, None, false).unwrap();
    b.node.join_folder(&link.link, &dst, None).await.unwrap();
    assert!(wait_until(5000, || read(&dst.join("before")) == b"kept").await);
    b.node.remove_peer(&a.node.device_id()).unwrap();
    assert!(
        wait_until(2500, || a.node.status().peers.iter().all(|p| !p.connected)).await,
        "removing the peer should also stop the active connection"
    );
    std::fs::write(dst.join("after"), b"local only").unwrap();
    b.node.rescan_folder(&f.id).await.unwrap();
    // Allow multiple dial attempts after the previous session's cooldown.
    let new_session = a.node.status().stats.sessions_total;
    assert!(
        !wait_until(1700, || a.node.status().stats.sessions_total > new_session
            || src.join("after").exists()
            || !b.node.list_peers().unwrap().is_empty())
        .await
    );
    assert_eq!(read(&dst.join("before")), b"kept");
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_time_invite_survives_failed_peer_registration() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let a = start_node_ex(&root.join("a"), "a", false, 40).await;
    let b = start_node_ex(&root.join("b"), "b", false, 40).await;
    let f = a.node.add_folder(&root.join("src"), None).await.unwrap();
    let invite = a.node.create_invite(&f.id, false, None, true).unwrap();
    let db = tide_core::db::Db::open(&root.join("a/tide.db")).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TRIGGER fail_grant BEFORE INSERT ON folder_peers
        BEGIN SELECT RAISE(ABORT,'cannot record grant'); END;",
        )
        .unwrap();
    let dest = root.join("dest");
    b.node
        .join_folder(&invite.link, &dest, None)
        .await
        .unwrap_err();
    assert!(
        a.node.list_invites(&f.id).unwrap()[0].used_at.is_none(),
        "a failed grant must not consume a one-time invitation"
    );
    db.conn().execute_batch("DROP TRIGGER fail_grant;").unwrap();
    b.node.join_folder(&invite.link, &dest, None).await.unwrap();
    assert!(a.node.list_invites(&f.id).unwrap()[0].used_at.is_some());
    a.stop().await;
    b.stop().await;
}
