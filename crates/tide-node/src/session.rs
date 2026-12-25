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
    needs_manifest_pages, read_frame, write_frame, EntryWire, ManifestPage, Wire,
    WireWriteDecision, WireWriteRequest,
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
    checked: bool,
    prefix: Option<[u8; 32]>,
}

// The front cursor cannot rotate until its barrier returns. Probing does
// not move the cursor: only an exact response can skip the stored prefix.
struct Barrier {
    token: [u8; 32],
    resume_at: Option<i64>,
}

struct OutgoingIndex {
    cursors: VecDeque<FolderCursor>,
    awaiting_pong: bool,
    barrier: Option<Barrier>,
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
                    checked: false,
                    prefix: None,
                })
                .collect(),
            awaiting_pong: false,
            barrier: None,
        }
    }

    fn replay(&mut self, folder: Option<&str>) {
        for cursor in &mut self.cursors {
            if folder.is_none() || folder == Some(cursor.id.as_str()) {
                cursor.files = 0;
                cursor.checked = true;
                cursor.prefix = None;
            }
        }
    }

    fn ack(&mut self, node: &Node, peer: &str, reply: Option<[u8; 32]>) {
        self.awaiting_pong = false;
        let Some(barrier) = self.barrier.take() else {
            return;
        };
        let cursor = self.cursors.front_mut().unwrap();
        // A replay request during the wait clears the pending token.
        if cursor.prefix != Some(barrier.token) || reply != cursor.prefix {
            cursor.prefix = None;
            return;
        }
        if let Some(end) = barrier.resume_at {
            cursor.files = end;
        } else if let Err(e) = node.inner.db.lock().unwrap().save_index_receipt(
            &cursor.id,
            peer,
            cursor.files,
            &barrier.token,
        ) {
            tracing::warn!("save index receipt: {e}");
        }
    }

    async fn send_next(&mut self, node: &Node, peer: &str, tx: &mpsc::Sender<Wire>) -> Result<()> {
        // Round robin: a large initial folder cannot starve another folder.
        for _ in 0..self.cursors.len() {
            self.cursors.rotate_left(1);
            let cursor = self.cursors.front_mut().unwrap();
            if !cursor.checked {
                cursor.checked = true;
                let receipt = node
                    .inner
                    .db
                    .lock()
                    .unwrap()
                    .index_receipt(&cursor.id, peer, true);
                if let Ok(Some((end, token))) = receipt {
                    cursor.prefix = Some(token);
                    self.barrier = Some(Barrier {
                        token,
                        resume_at: Some(end),
                    });
                    tx.send(Wire::IndexPing {
                        folder_id: cursor.id.clone(),
                        previous: Some(token),
                        next: None,
                    })
                    .await
                    .map_err(|_| TideError::protocol("session writer closed"))?;
                    self.awaiting_pong = true;
                    break;
                }
            }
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
                    // A newer policy can sit beyond this page, even on resume.
                    // Read it under the same lock and reserve a wire slot, but
                    // advance the receipt only through the ordinary seq range.
                    let policy = db.get_entry(&cursor.id, ".tideignore")?;
                    let limit = INDEX_PAGE - usize::from(policy.is_some());
                    let (end, mut page) = db.index_page(&cursor.id, cursor.files, limit)?;
                    if let Some(policy) = policy.filter(|_| !page.is_empty()) {
                        page.retain(|entry| entry.path != policy.path);
                        page.insert(0, policy);
                    }
                    (end, page)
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
            let mut ping = Wire::Ping;
            if !page.is_empty() {
                // Never checkpoint past a failed or unconfirmed earlier page.
                if cursor.files == 0 || cursor.prefix.is_some() {
                    let token = rand::random();
                    ping = Wire::IndexPing {
                        folder_id: cursor.id.clone(),
                        previous: cursor.prefix,
                        next: Some(token),
                    };
                    cursor.prefix = Some(token);
                    self.barrier = Some(Barrier {
                        token,
                        resume_at: None,
                    });
                }
                let count = page.len();
                let entries = page.into_iter().map(EntryWire::from).collect();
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
                    .fetch_add(count as u64, Ordering::Relaxed);
                node.inner
                    .stats
                    .index_batches_sent
                    .fetch_add(1, Ordering::Relaxed);
            }
            tx.send(ping)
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
    overflow: HashMap<String, tokio::time::Instant>,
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
        // Older senders can put the blocking delete after many failed pages.
        // Drain them before requesting replay; reconnecting or immediately
        // rewinding would keep the sender from ever reaching the delete.
        if pending.len() + failed.len() > INDEX_PAGE || self.overflow.contains_key(&folder) {
            self.overflow.insert(folder, tokio::time::Instant::now());
            return Ok(());
        }
        for entry in failed {
            pending.insert(entry.path.clone(), entry);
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
        let had_overflow = !self.overflow.is_empty();
        for (folder, last_page) in std::mem::take(&mut self.overflow) {
            if last_page.elapsed() < Duration::from_secs(1) {
                self.overflow.insert(folder, last_page);
                continue;
            }
            io.tx
                .send(Wire::ChangeNotify {
                    folder_id: Some(folder),
                })
                .await
                .map_err(|_| TideError::protocol("session writer closed"))?;
        }
        self.rounds = if self.entries.is_empty() && !had_overflow {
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
            // Keep one snapshot, not one full database decode per continuation.
            let mut snapshot: Option<tide_core::chunker::Manifest> = None;
            loop {
                match read_frame(&mut read_half).await {
                    Ok(Some(msg)) => match msg {
                        Wire::Manifest { req_id, .. }
                        | Wire::ManifestPage { req_id, .. }
                        | Wire::Chunk { req_id, .. } => {
                            let tx = io.pending.lock().unwrap().remove(&req_id);
                            if let Some(tx) = tx {
                                let _ = tx.send(msg);
                            }
                        }
                        Wire::NeedManifest { req_id, ref folder_id, ref file_hash }
                        | Wire::NeedManifestPage { req_id, ref folder_id, ref file_hash, .. } => {
                            let offset = match msg {
                                Wire::NeedManifestPage { offset, .. } => Some(offset),
                                _ => None,
                            };
                            let mut response = Wire::Manifest { req_id, manifest: None };
                            if shared.contains(folder_id) && is_hex64(file_hash) {
                                if snapshot.as_ref().map(|m| &m.file_hash) != Some(file_hash) {
                                    snapshot = node.get_manifest(file_hash).ok().flatten();
                                }
                                if let Some(m) = snapshot.as_ref().filter(|m| &m.file_hash == file_hash) {
                                    if offset.unwrap_or(0) == 0 && !needs_manifest_pages(m) {
                                        response = Wire::Manifest { req_id, manifest: snapshot.take() };
                                    } else if let Some(offset) = offset {
                                        if let Ok(page) = ManifestPage::new(m, offset) {
                                            if page.is_last() {
                                                snapshot = None;
                                            }
                                            response = Wire::ManifestPage { req_id, page };
                                        }
                                    } else {
                                        // None is the only negative response a v1 reader understands.
                                        node.add_event(Some(folder_id), "error", &format!(
                                            "상대 장치 {peer_id}에서 대용량 파일 목록 분할 전송을 지원하지 않습니다. 장치를 업데이트하세요: {file_hash}"
                                        ));
                                    }
                                }
                            }
                            if wtx.send(response).await.is_err() {
                                break;
                            }
                        }
                        Wire::NeedChunk {
                            req_id,
                            folder_id,
                            chunk_hash,
                        } => {
                             if shared.contains(&folder_id) && is_hex64(&chunk_hash) {
                                 // Bound reads, buffered blobs and paced sends together. Never
                                 // wait here: a reply to our own download may be the next frame.
                                 if let Ok(slot) = node.inner.upload_slots.clone().try_acquire_owned() {
                                     let node = node.clone();
                                     let tx = wtx.clone();
                                     tokio::spawn(async move {
                                         let _slot = slot;
                                         let store = node.chunk_store(&folder_id);
                                         let read = tokio::task::spawn_blocking(move || {
                                             store.get_encrypted(&chunk_hash)
                                         });
                                         let Ok(Ok(Some(blob))) = read.await else {
                                             let _ = tx.send(Wire::Chunk { req_id, data: None }).await;
                                             return;
                                         };
                                         let bytes = blob.len();
                                         tokio::select! {
                                             _ = tx.closed() => return,
                                             _ = node.inner.bandwidth.upload(node.config(), bytes) => {},
                                         }
                                         if tx.send(Wire::Chunk { req_id, data: Some(blob) }).await.is_ok() {
                                             node.inner.stats.chunks_served.fetch_add(1, Ordering::SeqCst);
                                             node.inner.stats.bytes_served.fetch_add(bytes as u64, Ordering::SeqCst);
                                         }
                                     });
                                     continue;
                                 }
                             }
                             // Use the existing unavailable-chunk retry path. If even the
                             // writer queue is full, let the request deadline trigger retry.
                             match wtx.try_send(Wire::Chunk { req_id, data: None }) {
                                 Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {}
                                 Err(mpsc::error::TrySendError::Closed(_)) => break,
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

// Apply can succeed without writing (selection, access changes, shutdown).
// Verify the actual rows under the same DB lock as the receipt write. A
// skipped or failed page still gets normal flow control, never a checkpoint.
#[derive(Default)]
struct ReceivedPage {
    folder: String,
    rows: Vec<EntryWire>,
}

impl ReceivedPage {
    fn confirm(
        self,
        node: &Node,
        peer: &str,
        folder: &str,
        previous: Option<[u8; 32]>,
        next: Option<[u8; 32]>,
    ) -> Result<Wire> {
        let db = node.inner.db.lock().unwrap();
        if db.folder_peer_access(folder, peer)? != Some(false) {
            return Ok(Wire::Pong);
        }
        if let Some(token) = previous {
            if db.index_receipt(folder, peer, false)? != Some((0, token)) {
                return Ok(Wire::Pong);
            }
            if next.is_none() {
                return Ok(Wire::IndexPong(token));
            }
        }
        let Some(token) = next else {
            return Ok(Wire::Pong);
        };
        if self.folder != folder || self.rows.is_empty() {
            return Ok(Wire::Pong);
        }
        for row in self.rows {
            let Some(local) = db.get_entry(folder, &row.path)? else {
                return Ok(Wire::Pong);
            };
            if local.deleted != row.deleted
                || local.file_hash != row.file_hash
                || (local.version, local.device_id) < (row.version, row.device_id)
            {
                return Ok(Wire::Pong);
            }
        }
        db.save_index_receipt(folder, peer, 0, &token)?;
        Ok(Wire::IndexPong(token))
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
    let mut received = ReceivedPage::default();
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
                        received = ReceivedPage::default();
                        if write_tx.send(Wire::Pong).await.is_err() { break; }
                    }
                    Wire::IndexPing { folder_id, previous, next } => {
                        let page = std::mem::take(&mut received);
                        let reply = if shared.contains(&folder_id)
                            && !retries.entries.contains_key(&folder_id)
                            && !retries.overflow.contains_key(&folder_id)
                        {
                            page.confirm(node, &info.peer_id, &folder_id, previous, next).unwrap_or(Wire::Pong)
                        } else {
                            Wire::Pong
                        };
                        if write_tx.send(reply).await.is_err() { break; }
                    }
                    Wire::Pong | Wire::IndexPong(_) => {
                        let token = if let Wire::IndexPong(t) = msg { Some(t) } else { None };
                        outgoing.ack(node, &info.peer_id, token);
                        send_now = true;
                    }
                    Wire::Entries { folder_id, entries } if shared.contains(&folder_id) => {
                        received = if entries.len() <= INDEX_PAGE {
                            ReceivedPage { folder: folder_id.clone(), rows: entries.clone() }
                        } else {
                            ReceivedPage::default()
                        };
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
        fixture_with_upload_limit(0).await
    }

    async fn fixture_with_upload_limit(
        upload_limit_bps: u64,
    ) -> (tempfile::TempDir, crate::NodeHandle, tide_core::db::Folder) {
        let root = tempfile::tempdir().unwrap();
        let h = Node::start(NodeConfig {
            data_dir: root.path().join("state"),
            listen: "127.0.0.1:0".into(),
            api_listen: None,
            watch: false,
            swarm_chunks_per_peer: 2,
            upload_limit_bps,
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
    async fn index_resume_skips_only_acknowledged_pages_and_replays_on_plain_pong() {
        let (_root, h, f) = fixture().await;
        let node = &h.node;
        let mut gone = tide_core::db::Entry {
            path: String::new(),
            file_hash: String::new(),
            size: 0,
            mtime_ms: 0,
            version: 1,
            device_id: node.device_id(),
            deleted: true,
            synced_hash: None,
            ancestry: Default::default(),
        };
        {
            let db = node.inner.db.lock().unwrap();
            for i in 0..=INDEX_PAGE {
                gone.path = i.to_string();
                db.upsert_entry(&f.id, &gone).unwrap();
            }
        }
        let start = || OutgoingIndex::new(std::slice::from_ref(&f.id));
        let (tx, mut rx) = mpsc::channel(4);
        let mut first = start();
        first.send_next(node, "peer", &tx).await.unwrap();
        assert!(
            matches!(rx.try_recv(), Ok(Wire::Entries { entries, .. }) if entries.len() == INDEX_PAGE)
        );
        let Wire::IndexPing {
            next: Some(token),
            previous: None,
            ..
        } = rx.try_recv().unwrap()
        else {
            panic!("expected first page barrier");
        };
        assert!(node
            .inner
            .db
            .lock()
            .unwrap()
            .index_receipt(&f.id, "peer", true)
            .unwrap()
            .is_none());
        first.ack(node, "peer", Some(token));
        gone.path = "0".into();
        gone.version += 1;
        node.inner
            .db
            .lock()
            .unwrap()
            .upsert_entry(&f.id, &gone)
            .unwrap();
        for accepted in [true, false] {
            let mut reconnect = start();
            reconnect.send_next(node, "peer", &tx).await.unwrap();
            assert!(
                matches!(rx.try_recv(), Ok(Wire::IndexPing { previous: Some(t), next: None, .. }) if t == token)
            );
            reconnect.ack(node, "peer", accepted.then_some(token));
            reconnect.send_next(node, "peer", &tx).await.unwrap();
            let Wire::Entries { entries, .. } = rx.try_recv().unwrap() else {
                panic!("missing replay")
            };
            if accepted {
                assert_eq!(entries.len(), 2);
                assert_eq!(entries[0].path, INDEX_PAGE.to_string());
                assert_eq!(entries[1], EntryWire::from(&gone));
            } else {
                assert_eq!(entries.len(), INDEX_PAGE);
                assert_eq!(entries[0].path, "1");
            }
            // Disconnect before acknowledging this page.
            assert!(matches!(rx.try_recv(), Ok(Wire::IndexPing { .. })));
        }
        h.stop().await;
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
                    ancestry: Default::default(),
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
            let Some(Wire::NeedManifestPage {
                req_id, offset: 0, ..
            }) = msg
            else {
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
    async fn manifest_retry_overflow_still_applies_later_files() {
        let (root, h, f) = fixture().await;
        let (session, mut peer) = connect(&h.node, &f.id);
        let small = chunker::manifest_from_bytes(b"", 16384);
        let entry = EntryWire {
            path: "small".into(),
            file_hash: small.file_hash.clone(),
            size: 0,
            mtime_ms: 1,
            version: 1,
            device_id: "peer".into(),
            deleted: false,
            synced_hash: None,
            ancestry: Default::default(),
        };
        let entries = (0..=INDEX_PAGE)
            .map(|i| EntryWire {
                path: format!("large-{i}"),
                file_hash: format!("{i:064x}"),
                size: 100_u64 << 30,
                ..entry.clone()
            })
            .collect();
        timeout(Duration::from_secs(20), async {
            write_frame(
                &mut peer,
                &Wire::Entries {
                    folder_id: f.id.clone(),
                    entries,
                },
            )
            .await
            .unwrap();
            for _ in 0..=INDEX_PAGE {
                let Some(Wire::NeedManifestPage {
                    req_id, offset: 0, ..
                }) = read_frame(&mut peer).await.unwrap()
                else {
                    panic!("expected manifest request");
                };
                write_frame(
                    &mut peer,
                    &Wire::Manifest {
                        req_id,
                        manifest: None,
                    },
                )
                .await
                .unwrap();
            }
            write_frame(
                &mut peer,
                &Wire::Entries {
                    folder_id: f.id.clone(),
                    entries: vec![entry],
                },
            )
            .await
            .unwrap();
            write_frame(&mut peer, &Wire::Ping).await.unwrap();
            loop {
                match read_frame(&mut peer).await.unwrap() {
                    Some(Wire::NeedManifestPage {
                        req_id, file_hash, ..
                    }) => {
                        assert_eq!(file_hash, small.file_hash);
                        write_frame(
                            &mut peer,
                            &Wire::Manifest {
                                req_id,
                                manifest: Some(small.clone()),
                            },
                        )
                        .await
                        .unwrap();
                    }
                    Some(Wire::Pong) => break,
                    Some(
                        Wire::Entries { .. } | Wire::IndexPing { .. } | Wire::ChangeNotify { .. },
                    ) => {}
                    other => panic!("session lost after retry overflow: {other:?}"),
                }
            }
            assert!(root.path().join("files/small").is_file());
        })
        .await
        .unwrap();
        drop(peer);
        session.await.unwrap();
        h.stop().await;
    }

    #[tokio::test]
    async fn legacy_oversized_manifest_does_not_block_small_or_paged_requests() {
        let (_root, h, f) = fixture().await;
        let chunks = vec!["ab".repeat(32); 234_000];
        let size = chunks.len() as u64 * 1024;
        let large = chunker::Manifest {
            file_hash: chunker::hash_manifest(size, &chunks),
            size,
            chunk_size: 1024,
            chunks,
        };
        let small = chunker::manifest_from_bytes(b"small", 1024);
        assert!(needs_manifest_pages(&large));
        {
            let db = h.node.inner.db.lock().unwrap();
            db.put_manifest(&large).unwrap();
            db.put_manifest(&small).unwrap();
        }
        let (session, mut peer) = connect(&h.node, &f.id);
        for (req_id, m) in [(1, &large), (2, &small)] {
            write_frame(
                &mut peer,
                &Wire::NeedManifest {
                    req_id,
                    folder_id: f.id.clone(),
                    file_hash: m.file_hash.clone(),
                },
            )
            .await
            .unwrap();
            let Some(Wire::Manifest {
                req_id: id,
                manifest,
            }) = read_frame(&mut peer).await.unwrap()
            else {
                panic!("v1 requester received a non-v1 response or EOF");
            };
            assert_eq!(id, req_id);
            assert_eq!(manifest.as_ref(), (req_id == 2).then_some(&small));
        }
        let mut received = chunker::Manifest {
            file_hash: large.file_hash.clone(),
            size,
            chunk_size: 0,
            chunks: Vec::new(),
        };
        loop {
            let offset = received.chunks.len() as u32;
            let req_id = 3 + u64::from(offset);
            write_frame(
                &mut peer,
                &Wire::NeedManifestPage {
                    req_id,
                    folder_id: f.id.clone(),
                    file_hash: large.file_hash.clone(),
                    offset,
                },
            )
            .await
            .unwrap();
            let Some(Wire::ManifestPage { req_id: id, page }) =
                read_frame(&mut peer).await.unwrap()
            else {
                panic!("missing negotiated page");
            };
            assert_eq!(id, req_id);
            if page.append_to(&mut received).unwrap() {
                break;
            }
        }
        assert!(received == large);
        drop(peer);
        session.await.unwrap();
        h.stop().await;
    }

    #[tokio::test]
    async fn interrupted_manifest_pages_retry_without_caching_a_prefix() {
        let (_root, h, f) = fixture().await;
        let chunks = vec!["ab".repeat(32); 16_385];
        let size = chunks.len() as u64 * 1024;
        let m = chunker::Manifest {
            file_hash: chunker::hash_manifest(size, &chunks),
            size,
            chunk_size: 1024,
            chunks,
        };
        for interrupted in [true, false] {
            let (session, mut peer) = connect(&h.node, &f.id);
            write_frame(
                &mut peer,
                &Wire::Entries {
                    folder_id: f.id.clone(),
                    entries: vec![EntryWire {
                        path: "large".into(),
                        file_hash: m.file_hash.clone(),
                        size,
                        mtime_ms: 1,
                        version: 1,
                        device_id: "peer".into(),
                        deleted: false,
                        synced_hash: None,
                        ancestry: Default::default(),
                    }],
                },
            )
            .await
            .unwrap();
            timeout(Duration::from_secs(10), async {
                let Some(Wire::NeedManifestPage {
                    req_id, offset: 0, ..
                }) = read_frame(&mut peer).await.unwrap()
                else {
                    panic!("expected fresh manifest request");
                };
                write_frame(
                    &mut peer,
                    &Wire::ManifestPage {
                        req_id,
                        page: ManifestPage::new(&m, 0).unwrap(),
                    },
                )
                .await
                .unwrap();
                let Some(Wire::NeedManifestPage { req_id, offset, .. }) =
                    read_frame(&mut peer).await.unwrap()
                else {
                    panic!("expected continuation");
                };
                assert_eq!(offset, 16_384);
                assert!(h.node.get_manifest(&m.file_hash).unwrap().is_none());
                if !interrupted {
                    write_frame(
                        &mut peer,
                        &Wire::ManifestPage {
                            req_id,
                            page: ManifestPage::new(&m, offset).unwrap(),
                        },
                    )
                    .await
                    .unwrap();
                    assert!(matches!(
                        read_frame(&mut peer).await.unwrap(),
                        Some(Wire::NeedChunk { .. })
                    ));
                    assert!(h.node.get_manifest(&m.file_hash).unwrap().as_ref() == Some(&m));
                }
            })
            .await
            .unwrap();
            drop(peer);
            timeout(Duration::from_secs(2), session)
                .await
                .unwrap()
                .unwrap();
        }
        h.stop().await;
    }

    #[tokio::test]
    async fn saturated_uploads_do_not_block_reverse_chunk_responses() {
        let (_root, h, f) = fixture_with_upload_limit(1_000_000).await;
        let node = &h.node;
        let store = node.chunk_store(&f.id);
        let hash = chunker::manifest_from_bytes(b"upload", 16384)
            .chunks
            .remove(0);
        store
            .put_plaintext(&hash, b"upload", &f.folder_key)
            .unwrap();
        let blob = store.get_encrypted(&hash).unwrap().unwrap();
        let slots = &node.inner.upload_slots;
        let held = slots
            .try_acquire_many(slots.available_permits() as u32)
            .unwrap();
        let (session, mut peer) = connect(node, &f.id);
        timeout(Duration::from_secs(5), async {
            // Wait for registration before issuing a request through the live session.
            write_frame(&mut peer, &Wire::Ping).await.unwrap();
            assert!(matches!(
                read_frame(&mut peer).await.unwrap(),
                Some(Wire::Pong)
            ));
            let reverse = node.request_from_peer("peer", 2000, |req_id| Wire::NeedChunk {
                req_id,
                folder_id: f.id.clone(),
                chunk_hash: "ab".repeat(32),
            });
            let upload = |req_id| Wire::NeedChunk {
                req_id,
                folder_id: f.id.clone(),
                chunk_hash: hash.clone(),
            };
            let respond = async {
                let Some(Wire::NeedChunk { req_id, .. }) = read_frame(&mut peer).await.unwrap()
                else {
                    panic!("expected reverse request");
                };
                // The reader must pass the busy request to reach this reply.
                write_frame(&mut peer, &upload(41)).await.unwrap();
                write_frame(
                    &mut peer,
                    &Wire::Chunk {
                        req_id,
                        data: Some(vec![7]),
                    },
                )
                .await
                .unwrap();
            };
            let (reply, ()) = tokio::join!(reverse, respond);
            assert!(matches!(reply.unwrap(), Wire::Chunk { data: Some(b), .. } if b == [7]));
            assert!(matches!(
                read_frame(&mut peer).await.unwrap(),
                Some(Wire::Chunk {
                    req_id: 41,
                    data: None
                })
            ));
            assert_eq!(node.inner.stats.chunks_served.load(Ordering::SeqCst), 0);
            drop(held);
            write_frame(&mut peer, &upload(42)).await.unwrap();
            assert!(matches!(
                read_frame(&mut peer).await.unwrap(),
                Some(Wire::Chunk { req_id: 42, data: Some(b) }) if b == blob
            ));
            assert_eq!(node.inner.stats.chunks_served.load(Ordering::SeqCst), 1);
        })
        .await
        .unwrap();
        drop(peer);
        session.await.unwrap();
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
                        ancestry: Default::default(),
                    }],
                },
            )
            .await
            .unwrap();
            let Wire::NeedManifestPage {
                req_id, offset: 0, ..
            } = timeout(Duration::from_secs(2), read_frame(&mut peer))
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
