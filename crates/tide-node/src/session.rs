//! Established peer session: reader/writer tasks, request/response plumbing,
//! and the per-connection sync loop (index exchange + apply).

use std::collections::{HashMap, HashSet, VecDeque};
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

use crate::node::{Node, SessionRegistryEntry};
use crate::sync::apply_remote_entries;

pub(crate) struct EstablishedInfo {
    pub peer_id: String,
    pub peer_name: String,
    pub shared_folders: Vec<String>,
    pub dialer_id: String,
    pub responder_id: String,
    pub peer_listen_addr: Option<String>,
}

/// All requests, including parallel downloads initiated from another session,
/// use the same per-connection response map. A replacement session for the
/// same peer cannot receive or cancel requests belonging to the old socket.
pub(crate) struct SessionIo {
    pub(crate) tx: mpsc::Sender<Wire>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Wire>>>,
    next_req: AtomicU64,
}

impl SessionIo {
    pub(crate) async fn request(&self, build: impl FnOnce(u64) -> Wire) -> Result<Wire> {
        self.request_with_timeout(Duration::from_secs(30), build)
            .await
    }

    pub(crate) async fn request_with_timeout(
        &self,
        timeout: Duration,
        build: impl FnOnce(u64) -> Wire,
    ) -> Result<Wire> {
        let id = self.next_req.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        // Caller cancellation (e.g. swarm retry) must also free the slot.
        struct Guard<'a>(&'a SessionIo, u64);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.pending.lock().unwrap().remove(&self.1);
            }
        }
        let _guard = Guard(self, id);
        let msg = build(id);
        tokio::time::timeout(timeout, async {
            self.tx.send(msg).await.map_err(|_| TideError::protocol("session writer closed"))?;
            tokio::select! {
                result = rx => result.map_err(|_| TideError::protocol("session closed while waiting for response")),
                _ = self.tx.closed() => Err(TideError::protocol("session writer closed")),
            }
        }).await.map_err(|_| TideError::protocol("request timed out"))?
    }
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

// Well below the 16 MiB v1 frame limit even at the 4096-byte path limit.
// Keep at most one page outstanding. New peers process the Ping *after*
// applying the page. Old peers already understand both Entries and Ping.
const INDEX_PAGE: usize = 512;

struct FolderCursor {
    id: String,
    files: i64,
    writes: i64,
}

struct OutgoingIndex {
    cursors: VecDeque<FolderCursor>,
    awaiting_pong: bool,
}

impl OutgoingIndex {
    fn new(folders: &[String]) -> Self {
        Self {
            cursors: folders
                .iter()
                .map(|f| FolderCursor {
                    id: f.clone(),
                    files: 0,
                    writes: 0,
                })
                .collect(),
            awaiting_pong: false,
        }
    }

    fn replay(&mut self, folder: Option<&str>) {
        for cursor in &mut self.cursors {
            if folder.is_none() || folder == Some(cursor.id.as_str()) {
                cursor.files = 0;
            }
        }
    }

    async fn send_next(&mut self, node: &Node, peer: &str, tx: &mpsc::Sender<Wire>) -> Result<()> {
        // Round robin: a large initial folder cannot starve another folder.
        for _ in 0..self.cursors.len() {
            self.cursors.rotate_left(1);
            let cursor = self.cursors.front_mut().unwrap();
            // Bound control messages too, so simultaneous offline edits
            // cannot fill both peers' reader queues before either can drain.
            let ((writes_end, writes), (end, page)) = {
                let db = node.inner.db.lock().unwrap();
                let Some(folder) = db.get_folder(&cursor.id)? else {
                    continue;
                };
                let writes =
                    db.write_page(&cursor.id, &node.device_id(), peer, cursor.writes, 64)?;
                let files = if folder.read_only {
                    (cursor.files, Vec::new())
                } else {
                    db.index_page(&cursor.id, cursor.files, INDEX_PAGE)?
                };
                (writes, files)
            };
            if writes.is_empty() && page.is_empty() {
                continue;
            }
            for r in writes {
                let msg = if r.state == "pending" {
                    Wire::WriteRequest(WireWriteRequest {
                        id: r.id,
                        folder_id: r.folder_id,
                        path: r.path,
                        device_id: r.device_id,
                        device_name: r.device_name,
                        ts: r.created_at / 1000,
                    })
                } else {
                    Wire::WriteDecision(WireWriteDecision {
                        id: r.id,
                        folder_id: r.folder_id,
                        approved: r.state == "approved",
                    })
                };
                tx.send(msg)
                    .await
                    .map_err(|_| TideError::protocol("session writer closed"))?;
            }
            cursor.writes = writes_end;
            if !page.is_empty() {
                let entries = page.iter().map(EntryWire::from).collect();
                tx.send(Wire::Entries {
                    folder_id: cursor.id.clone(),
                    entries,
                })
                .await
                .map_err(|_| TideError::protocol("session writer closed"))?;
                cursor.files = end;
                node.inner
                    .stats
                    .index_entries_sent
                    .fetch_add(page.len() as u64, Ordering::Relaxed);
                node.inner
                    .stats
                    .index_batches_sent
                    .fetch_add(1, Ordering::Relaxed);
            }
            tx.send(Wire::Ping)
                .await
                .map_err(|_| TideError::protocol("session writer closed"))?;
            self.awaiting_pong = true;
            break;
        }
        Ok(())
    }
}

/// Retry failed paths without retransmitting the whole folder or holding
/// up later entries. A newer update for a path supersedes an old retry.
#[derive(Default)]
struct Retries {
    entries: HashMap<String, HashMap<String, EntryWire>>,
    rounds: u32,
}

impl Retries {
    async fn apply(
        &mut self,
        node: &Node,
        io: &SessionIo,
        peer: &EstablishedInfo,
        folder: String,
        entries: Vec<EntryWire>,
    ) -> Result<()> {
        let mut pending = self.entries.remove(&folder).unwrap_or_default();
        for entry in &entries {
            pending.remove(&entry.path);
        }
        let failed =
            apply_remote_entries(node, io, &peer.peer_id, &peer.peer_name, &folder, entries)
                .await?;
        for entry in failed {
            pending.insert(entry.path.clone(), entry);
        }
        // Restart and replay rather than retain an unbounded failed index.
        if pending.len() > INDEX_PAGE {
            return Err(TideError::protocol("too many pending file retries"));
        }
        if !pending.is_empty() {
            self.entries.insert(folder, pending);
        }
        Ok(())
    }

    async fn retry(&mut self, node: &Node, io: &SessionIo, peer: &EstablishedInfo) -> Result<()> {
        for (folder, paths) in std::mem::take(&mut self.entries) {
            self.apply(node, io, peer, folder, paths.into_values().collect())
                .await?;
        }
        self.rounds = if self.entries.is_empty() {
            0
        } else {
            (self.rounds + 1).min(4)
        };
        Ok(())
    }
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
    let (cancel, cancelled) = oneshot::channel();
    let io = Arc::new(SessionIo {
        tx: write_tx.clone(),
        pending: Mutex::new(HashMap::new()),
        next_req: AtomicU64::new(0),
    });
    let canonical = info.dialer_id < info.responder_id;
    let connected_addr = dial_addr.clone().or(info.peer_listen_addr.clone());

    let entry = SessionRegistryEntry {
        conn_id,
        peer_id: info.peer_id.clone(),
        peer_name: info.peer_name.clone(),
        canonical,
        _cancel_on_drop: cancel,
        io: io.clone(),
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
    // Dropping a JoinHandle detaches its task. A JoinSet also cancels both
    // halves if a slow session is aborted during shutdown.
    let mut transport = tokio::task::JoinSet::new();
    transport.spawn(async move {
        while let Some(msg) = write_rx.recv().await {
            if let Err(e) = write_frame(&mut write_half, &msg).await {
                tracing::debug!("session write: {e}");
                break;
            }
        }
    });

    let shared: HashSet<String> = info.shared_folders.iter().cloned().collect();
    let (event_tx, mut event_rx) = mpsc::channel::<Wire>(256);

    {
        let node = node.clone();
        let peer_id = info.peer_id.clone();
        let shared = shared.clone();
        let io = io.clone();
        let wtx = write_tx.clone();
        transport.spawn(async move {
            loop {
                match read_frame(&mut read_half).await {
                    Ok(Some(msg)) => match msg {
                        Wire::Manifest { req_id, .. } | Wire::Chunk { req_id, .. } => {
                            let tx = io.pending.lock().unwrap().remove(&req_id);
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
        });
    }

    // Supervise the entire sync future. In particular a pending manifest or
    // chunk must release the folder lock immediately on EOF, replacement or
    // shutdown, even when no more frames can arrive.
    let mut shutdown = node.shutdown_receiver();
    tokio::select! {
        biased;
        _ = shutdown.changed() => {}
        _ = cancelled => {}
        _ = transport.join_next() => {}
        _ = sync_loop(&node, &info, &io, &shared, &mut event_rx) => {}
    }
    node.unregister_session(&info.peer_id, conn_id);
    transport.shutdown().await;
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

async fn sync_loop(
    node: &Node,
    info: &EstablishedInfo,
    io: &SessionIo,
    shared: &HashSet<String>,
    event_rx: &mut mpsc::Receiver<Wire>,
) {
    let write_tx = &io.tx;
    let tick_ms = node.config().sync_tick_ms.max(20);
    let tick = Duration::from_millis(tick_ms);
    let periodic = Duration::from_millis((tick_ms * 8).max(1000));
    let mut send_now = true;
    let mut last_sent_epoch = u64::MAX;
    let mut last_check = tokio::time::Instant::now();
    let mut retries = Retries::default();
    let mut shared_sorted: Vec<String> = shared.iter().cloned().collect();
    shared_sorted.sort();
    let mut outgoing = OutgoingIndex::new(&shared_sorted);

    loop {
        if node.is_shutting_down() {
            break;
        }
        let epoch = node.epoch();
        // Normally only an epoch change needs a query. Also check cursors
        // periodically to cover a missed wakeup without replaying old rows.
        if last_check.elapsed() >= periodic.saturating_mul(1 << retries.rounds) {
            last_check = tokio::time::Instant::now();
            send_now = true;
            if let Err(e) = retries.retry(node, io, info).await {
                node.add_event(None, "error", &format!("재시도 실패, 재연결합니다: {e}"));
                break;
            }
        }
        if !outgoing.awaiting_pong && (send_now || epoch != last_sent_epoch) {
            if let Err(e) = outgoing.send_next(node, &info.peer_id, write_tx).await {
                tracing::warn!("send index: {e}");
                break;
            }
            last_sent_epoch = epoch;
            send_now = false;
        }

        tokio::select! {
            ev = event_rx.recv() => match ev {
                None => break,
                Some(msg) => match msg {
                    Wire::Ping => {
                        if write_tx.send(Wire::Pong).await.is_err() { break; }
                    }
                    Wire::Pong => {
                        outgoing.awaiting_pong = false;
                        send_now = true;
                    }
                    Wire::Entries { folder_id, entries } if shared.contains(&folder_id) => {
                        if let Err(e) = retries.apply(node, io, info, folder_id, entries).await {
                            node.add_event(None, "error", &format!("색인 적용 실패, 재연결합니다: {e}"));
                            break;
                        }
                    }
                    Wire::ChangeNotify { folder_id } => {
                        outgoing.replay(folder_id.as_deref());
                        send_now = true;
                    }
                    Wire::WriteRequest(w) if shared.contains(&w.folder_id) => {
                        if let Err(e) = handle_write_request(node, info, w) {
                            tracing::warn!("queue write request: {e}");
                            break;
                        }
                    }
                    Wire::WriteDecision(d) if shared.contains(&d.folder_id) => {
                        match handle_write_decision(node, &info.peer_id, &d) {
                            Ok(true) => {
                                outgoing.replay(Some(&d.folder_id));
                                send_now = true;
                            }
                            Ok(false) => {}
                            Err(e) => {
                                tracing::warn!("apply write decision: {e}");
                                break;
                            }
                        }
                    }
                    other => tracing::debug!("unhandled wire message: {other:?}"),
                }
            },
            _ = tokio::time::sleep(tick) => {}
        }
    }
}

fn handle_write_request(node: &Node, info: &EstablishedInfo, w: WireWriteRequest) -> Result<()> {
    if tide_core::paths::validate_rel_path(&w.path).is_err() {
        return Ok(());
    }
    let db = node.inner.db.lock().unwrap();
    if db.folder_peer_access(&w.folder_id, &info.peer_id)? != Some(true)
        || !db.get_folder(&w.folder_id)?.is_some_and(|f| !f.read_only)
        || db.get_write_request(&w.id)?.is_some()
    {
        return Ok(());
    }
    let req = DbWriteRequest {
        id: w.id,
        folder_id: w.folder_id,
        device_id: info.peer_id.clone(),
        device_name: info.peer_name.clone(),
        path: w.path,
        state: "pending".to_string(),
        created_at: now_ms(),
        decided_at: None,
    };
    let tx = db.conn().unchecked_transaction()?;
    db.insert_write_request(&req)?;
    db.add_event(
        Some(&req.folder_id),
        "write_request",
        &format!(
            "읽기전용 피어({}) 쓰기 승인 요청: {}",
            req.device_name, req.path
        ),
    )?;
    tx.commit()?;
    Ok(())
}

fn handle_write_decision(node: &Node, peer: &str, d: &WireWriteDecision) -> Result<bool> {
    let db = node.inner.db.lock().unwrap();
    let Some(req) = db.get_write_request(&d.id)? else {
        return Ok(false);
    };
    if req.folder_id != d.folder_id
        || req.device_id != node.device_id()
        || req.state != "pending"
        || db.folder_peer_access(&d.folder_id, peer)? != Some(false)
    {
        return Ok(false);
    }
    let tx = db.conn().unchecked_transaction()?;
    db.set_write_request_state(&d.id, if d.approved { "approved" } else { "rejected" })?;
    if d.approved {
        db.set_folder_read_only(&d.folder_id, false)?;
        db.approve_pending_writes(&d.folder_id, &req.device_id)?;
        db.add_event(
            Some(&d.folder_id),
            "write_approved",
            "쓰기 권한 승인됨 — 이 폴더가 읽기/쓰기로 전환되었습니다",
        )?;
    } else {
        db.add_event(
            Some(&d.folder_id),
            "write_rejected",
            "쓰기 요청이 거부되었습니다",
        )?;
    }
    tx.commit()?;
    if d.approved {
        node.bump_epoch();
    }
    Ok(d.approved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tide_core::{chunker, config::NodeConfig};
    use tokio::time::timeout;

    async fn fixture() -> (tempfile::TempDir, crate::NodeHandle, tide_core::db::Folder) {
        let root = tempfile::tempdir().unwrap();
        let h = Node::start(NodeConfig {
            data_dir: root.path().join("state"),
            listen: "127.0.0.1:0".into(),
            api_listen: None,
            watch: false,
            swarm_chunks_per_peer: 2,
            tailscale_discovery: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let f = h
            .node
            .add_folder(&root.path().join("files"), None)
            .await
            .unwrap();
        h.node
            .inner
            .db
            .lock()
            .unwrap()
            .upsert_folder_peer(&f.id, "peer", "peer", false)
            .unwrap();
        (root, h, f)
    }

    fn connect(node: &Node, id: &str) -> (tokio::task::JoinHandle<()>, tokio::io::DuplexStream) {
        let (stream, peer) = tokio::io::duplex(16384);
        let session = tokio::spawn(run_established(
            node.clone(),
            stream,
            EstablishedInfo {
                peer_id: "peer".into(),
                peer_name: "peer".into(),
                shared_folders: vec![id.to_owned()],
                dialer_id: "peer".into(),
                responder_id: node.device_id(),
                peer_listen_addr: None,
            },
            None,
        ));
        (session, peer)
    }

    #[tokio::test]
    async fn small_file_requests_are_pipelined_within_the_peer_limit() {
        let (_root, h, f) = fixture().await;
        let (session, mut peer) = connect(&h.node, &f.id);
        let entries = (0..3)
            .map(|n| {
                let m = chunker::manifest_from_bytes(&[n; 4096], 16384);
                EntryWire {
                    path: n.to_string(),
                    file_hash: m.file_hash,
                    size: m.size,
                    mtime_ms: 1,
                    version: 1,
                    device_id: "peer".into(),
                    deleted: false,
                    synced_hash: None,
                }
            })
            .collect();
        write_frame(
            &mut peer,
            &Wire::Entries {
                folder_id: f.id.clone(),
                entries,
            },
        )
        .await
        .unwrap();
        let mut ids = HashSet::new();
        // Delay all responses. Exactly two independent requests should
        // start, without exceeding the configured per-peer limit.
        for _ in 0..2 {
            let msg = timeout(Duration::from_secs(1), read_frame(&mut peer))
                .await
                .expect("session serialized independent files")
                .unwrap();
            let Some(Wire::NeedManifest { req_id, .. }) = msg else {
                panic!("unexpected request")
            };
            assert!(ids.insert(req_id));
        }
        assert!(timeout(Duration::from_millis(50), read_frame(&mut peer))
            .await
            .is_err());
        drop(peer);
        timeout(Duration::from_secs(1), session)
            .await
            .unwrap()
            .unwrap();
        h.stop().await;
    }

    #[tokio::test]
    async fn disconnect_interrupts_pending_file_and_releases_folder() {
        let (_root, h, f) = fixture().await;
        let m = chunker::manifest_from_bytes(b"pending", 16384);
        for drop_before_manifest in [true, false] {
            let (session, mut peer) = connect(&h.node, &f.id);
            write_frame(
                &mut peer,
                &Wire::Entries {
                    folder_id: f.id.clone(),
                    entries: vec![EntryWire {
                        path: "pending".into(),
                        file_hash: m.file_hash.clone(),
                        size: m.size,
                        mtime_ms: 1,
                        version: 1,
                        device_id: "peer".into(),
                        deleted: false,
                        synced_hash: None,
                    }],
                },
            )
            .await
            .unwrap();
            let Wire::NeedManifest { req_id, .. } =
                timeout(Duration::from_secs(2), read_frame(&mut peer))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            else {
                panic!("session did not request the manifest");
            };
            if !drop_before_manifest {
                write_frame(
                    &mut peer,
                    &Wire::Manifest {
                        req_id,
                        manifest: Some(m.clone()),
                    },
                )
                .await
                .unwrap();
                assert!(matches!(
                    timeout(Duration::from_secs(2), read_frame(&mut peer))
                        .await
                        .unwrap()
                        .unwrap(),
                    Some(Wire::NeedChunk { .. })
                ));
            }
            drop(peer);
            timeout(Duration::from_secs(2), session)
                .await
                .expect("disconnect should cancel pending requests")
                .unwrap();
            timeout(Duration::from_secs(2), h.node.rescan_folder(&f.id))
                .await
                .expect("scan lock leaked")
                .unwrap();
            assert!(h.node.status().transfers.is_empty());
            assert!(h.node.list_files(&f.id).unwrap().is_empty());
        }
        h.stop().await;
    }
}
