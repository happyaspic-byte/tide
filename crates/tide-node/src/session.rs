//! Established peer session: reader/writer tasks, request/response plumbing,
//! and the per-connection sync loop (index exchange + apply).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tide_core::db::WriteRequest as DbWriteRequest;
use tide_core::error::{Result, TideError};
use tide_core::now_ms;
use tide_net::protocol::{
    read_frame, write_frame, EntryWire, Wire, WireWriteDecision, WireWriteRequest,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};

use crate::node::{Node, SessionCmd, SessionRegistryEntry};
use crate::sync::apply_remote_entries;

pub(crate) struct EstablishedInfo {
    pub peer_id: String,
    pub peer_name: String,
    pub shared_folders: Vec<String>,
    pub dialer_id: String,
    pub responder_id: String,
    pub peer_listen_addr: Option<String>,
}

/// Request/response helper over the session's writer + pending map.
pub(crate) struct SessionIo {
    tx: mpsc::Sender<Wire>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Wire>>>>,
    next_req: AtomicU64,
}

impl SessionIo {
    pub(crate) async fn request(&self, build: impl FnOnce(u64) -> Wire) -> Result<Wire> {
        let req_id = self.next_req.fetch_add(1, Ordering::SeqCst) + 1;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(req_id, tx);
        if self.tx.send(build(req_id)).await.is_err() {
            self.pending.lock().unwrap().remove(&req_id);
            return Err(TideError::protocol("session writer closed"));
        }
        match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(w)) => Ok(w),
            Ok(Err(_)) => Err(TideError::protocol(
                "session closed while waiting for response",
            )),
            Err(_) => {
                self.pending.lock().unwrap().remove(&req_id);
                Err(TideError::protocol("request timed out"))
            }
        }
    }
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) async fn run_established<S>(
    node: Node,
    stream: S,
    info: EstablishedInfo,
    dial_addr: Option<String>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let conn_id = node.next_conn_id();
    let (write_tx, mut write_rx) = mpsc::channel::<Wire>(256);
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<SessionCmd>(64);
    let canonical = info.dialer_id < info.responder_id;
    let connected_addr = dial_addr.clone().or(info.peer_listen_addr.clone());

    let entry = SessionRegistryEntry {
        conn_id,
        peer_id: info.peer_id.clone(),
        peer_name: info.peer_name.clone(),
        canonical,
        cmd_tx,
        write_tx: write_tx.clone(),
        connected_addr: connected_addr.clone(),
        shared_folders: info.shared_folders.clone(),
    };
    if !node.register_session(entry) {
        tracing::debug!(
            "duplicate non-canonical session for {} rejected",
            info.peer_id
        );
        if let Some(a) = &dial_addr {
            crate::runtime::set_dial_cooldown(&node, a);
        }
        return;
    }
    {
        let db = node.inner.db.lock().unwrap();
        let _ = db.touch_peer(&info.peer_id, now_ms());
    }
    tracing::debug!(
        "session established with {} (conn {}, canonical={}, addr={:?})",
        info.peer_name,
        conn_id,
        canonical,
        connected_addr
    );
    node.add_event(
        None,
        "peer_connected",
        &format!(
            "피어 연결: {} ({})",
            info.peer_name,
            &info.peer_id[..info.peer_id.len().min(12)]
        ),
    );
    node.inner
        .stats
        .sessions_total
        .fetch_add(1, Ordering::SeqCst);

    let (mut read_half, mut write_half) = tokio::io::split(stream);
    let writer = tokio::spawn(async move {
        while let Some(msg) = write_rx.recv().await {
            if let Err(e) = write_frame(&mut write_half, &msg).await {
                tracing::debug!("session write: {e}");
                break;
            }
        }
    });

    let shared: HashSet<String> = info.shared_folders.iter().cloned().collect();
    let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Wire>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let (event_tx, mut event_rx) = mpsc::channel::<Wire>(256);

    let reader = {
        let node = node.clone();
        let peer_id = info.peer_id.clone();
        let shared = shared.clone();
        let pending = pending.clone();
        let wtx = write_tx.clone();
        tokio::spawn(async move {
            loop {
                match read_frame(&mut read_half).await {
                    Ok(Some(msg)) => match msg {
                        Wire::Manifest { req_id, .. } | Wire::Chunk { req_id, .. } => {
                            let local = pending.lock().unwrap().remove(&req_id);
                            let tx = local.or_else(|| {
                                node.inner
                                    .pending_requests
                                    .lock()
                                    .unwrap()
                                    .remove(&req_id)
                                    .map(|(_, tx)| tx)
                            });
                            if let Some(tx) = tx {
                                let _ = tx.send(msg);
                            }
                        }
                        Wire::NeedManifest {
                            req_id,
                            folder_id,
                            file_hash,
                        } => {
                            let manifest = if shared.contains(&folder_id) && is_hex64(&file_hash) {
                                node.get_manifest(&file_hash).ok().flatten()
                            } else {
                                None
                            };
                            if wtx.send(Wire::Manifest { req_id, manifest }).await.is_err() {
                                break;
                            }
                        }
                        Wire::NeedChunk {
                            req_id,
                            folder_id,
                            chunk_hash,
                        } => {
                            let mut data = None;
                            if shared.contains(&folder_id) && is_hex64(&chunk_hash) {
                                let store = node.chunk_store(&folder_id);
                                if let Ok(Some(blob)) = store.get_encrypted(&chunk_hash) {
                                    node.inner
                                        .stats
                                        .chunks_served
                                        .fetch_add(1, Ordering::SeqCst);
                                    node.inner
                                        .stats
                                        .bytes_served
                                        .fetch_add(blob.len() as u64, Ordering::SeqCst);
                                    data = Some(blob);
                                }
                            }
                            if wtx.send(Wire::Chunk { req_id, data }).await.is_err() {
                                break;
                            }
                        }
                        Wire::Ping => {
                            if wtx.send(Wire::Pong).await.is_err() {
                                break;
                            }
                        }
                        Wire::Pong => {}
                        other => {
                            if event_tx.send(other).await.is_err() {
                                break;
                            }
                        }
                    },
                    Ok(None) => break,
                    Err(e) => {
                        tracing::debug!("session {peer_id} read: {e}");
                        break;
                    }
                }
            }
        })
    };

    let io = SessionIo {
        tx: write_tx.clone(),
        pending: pending.clone(),
        next_req: AtomicU64::new(0),
    };
    let mut shutdown = node.shutdown_receiver();
    let tick_ms = node.config().sync_tick_ms.max(20);
    let tick = Duration::from_millis(tick_ms);
    let periodic = Duration::from_millis((tick_ms * 8).max(1000));
    let mut send_now = true;
    let mut last_sent_epoch = u64::MAX;
    let mut last_sent_at = tokio::time::Instant::now() - periodic;
    let mut shared_sorted: Vec<String> = shared.iter().cloned().collect();
    shared_sorted.sort();

    // Re-send approved write decisions so a reconnecting read-only peer learns about approval.
    {
        let decisions: Vec<Wire> = {
            let db = node.inner.db.lock().unwrap();
            let mut out = Vec::new();
            for fid in &shared_sorted {
                if let Ok(reqs) = db.list_write_requests(Some(fid), Some("approved")) {
                    for r in reqs {
                        if r.device_id == info.peer_id {
                            out.push(Wire::WriteDecision(WireWriteDecision {
                                id: r.id,
                                folder_id: fid.clone(),
                                approved: true,
                            }));
                        }
                    }
                }
            }
            out
        };
        for w in decisions {
            let _ = write_tx.send(w).await;
        }
    }

    'outer: loop {
        if node.is_shutting_down() {
            break;
        }
        let epoch = node.epoch();
        let due = last_sent_at.elapsed() >= periodic;
        if send_now || epoch != last_sent_epoch || due {
            for fid in &shared_sorted {
                if node.get_folder(fid).ok().flatten().is_none() {
                    continue;
                }
                let entries: Vec<EntryWire> = {
                    let db = node.inner.db.lock().unwrap();
                    db.list_entries(fid)
                        .unwrap_or_default()
                        .iter()
                        .map(EntryWire::from)
                        .collect()
                };
                if write_tx
                    .send(Wire::Entries {
                        folder_id: fid.clone(),
                        entries,
                    })
                    .await
                    .is_err()
                {
                    break 'outer;
                }
            }
            last_sent_epoch = epoch;
            last_sent_at = tokio::time::Instant::now();
            send_now = false;
        }

        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            cmd = cmd_rx.recv() => match cmd {
                None => break,
                Some(SessionCmd::Shutdown) => break,
                Some(SessionCmd::SendWire(w)) => {
                    if write_tx.send(w).await.is_err() { break; }
                }
            },
            ev = event_rx.recv() => match ev {
                None => break,
                Some(msg) => match msg {
                    Wire::Entries { folder_id, entries } => {
                        // Check the peer's ACL dynamically (approval can arrive mid-session).
                        let peer_ro = {
                            let db = node.inner.db.lock().unwrap();
                            db.folder_peer_access(&folder_id, &info.peer_id)
                                .ok()
                                .flatten()
                                .unwrap_or(true)
                        };
                        match apply_remote_entries(&node, &io, &info.peer_id, &info.peer_name, peer_ro, &folder_id, entries).await {
                            Ok(stats) => {
                                if stats.changed > 0 { send_now = true; }
                            }
                            Err(e) => {
                                tracing::warn!("apply remote entries: {e}");
                                node.add_event(Some(&folder_id), "error", &format!("원격 변경 적용 실패: {e}"));
                            }
                        }
                    }
                    Wire::ChangeNotify { .. } => { send_now = true; }
                    Wire::WriteRequest(w) => handle_write_request(&node, &info, w),
                    Wire::WriteDecision(d) => {
                        if handle_write_decision(&node, d) { send_now = true; }
                    }
                    other => tracing::debug!("unhandled wire message: {other:?}"),
                }
            },
            _ = tokio::time::sleep(tick) => {}
        }
    }

    if node.unregister_session(&info.peer_id, conn_id) {
        // Fail any cross-session (swarm) requests still waiting on this peer so
        // the download drops it and continues with the remaining peers.
        node.fail_pending_requests_for(&info.peer_id);
    }
    writer.abort();
    reader.abort();
    {
        let db = node.inner.db.lock().unwrap();
        let _ = db.touch_peer(&info.peer_id, now_ms());
    }
    node.add_event(
        None,
        "peer_disconnected",
        &format!("피어 연결 해제: {}", info.peer_name),
    );
    if let Some(a) = &dial_addr {
        crate::runtime::set_dial_cooldown(&node, a);
    }
}

fn handle_write_request(node: &Node, info: &EstablishedInfo, w: WireWriteRequest) {
    let Some(folder) = node.get_folder(&w.folder_id).ok().flatten() else {
        return;
    };
    if folder.read_only {
        return;
    }
    if !info.shared_folders.contains(&w.folder_id) {
        return;
    }
    if tide_core::paths::validate_rel_path(&w.path).is_err() {
        return;
    }
    let req = DbWriteRequest {
        id: w.id,
        folder_id: w.folder_id.clone(),
        device_id: info.peer_id.clone(),
        device_name: info.peer_name.clone(),
        path: w.path,
        state: "pending".to_string(),
        created_at: now_ms(),
        decided_at: None,
    };
    let db = node.inner.db.lock().unwrap();
    if db.get_write_request(&req.id).ok().flatten().is_none() {
        if let Err(e) = db.insert_write_request(&req) {
            tracing::warn!("insert write request: {e}");
            return;
        }
        let _ = db.add_event(
            Some(&req.folder_id),
            "write_request",
            &format!(
                "읽기전용 피어({}) 쓰기 승인 요청: {}",
                req.device_name, req.path
            ),
        );
    }
}

fn handle_write_decision(node: &Node, d: WireWriteDecision) -> bool {
    let db = node.inner.db.lock().unwrap();
    let _ = db.set_write_request_state(&d.id, if d.approved { "approved" } else { "rejected" });
    if d.approved {
        let _ = db.set_folder_read_only(&d.folder_id, false);
        let _ = db.add_event(
            Some(&d.folder_id),
            "write_approved",
            "쓰기 권한 승인됨 — 이 폴더가 읽기/쓰기로 전환되었습니다",
        );
        drop(db);
        node.bump_epoch();
        true
    } else {
        let _ = db.add_event(
            Some(&d.folder_id),
            "write_rejected",
            "쓰기 요청이 거부되었습니다",
        );
        false
    }
}
