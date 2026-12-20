//! Applying remote index entries: conflict resolution, chunk download with
//! resume, atomic file placement, deletion to trash, history recording.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use tide_core::chunker::{self, Manifest};
use tide_core::conflict::conflict_path_unique;
use tide_core::db::{Entry, Folder};
use tide_core::error::{Result, TideError};
use tide_core::now_ms;
use tide_net::protocol::{EntryWire, Wire};

use crate::node::{Node, TransferInfo};
use crate::session::SessionIo;
use crate::util::{file_stamp, mtime_ms, random_hex, safe_target_path, set_mtime_ms, StagedFile};

#[allow(clippy::large_enum_variant)]
enum Action {
    None,
    Converge(Entry),
    /// Both sides diverged and the local entry wins the original path; record
    /// the conflict in history/events (the losing peer creates the conflict copy).
    ConflictLocalWin(Entry),
    Apply {
        remote: Entry,
        local_old: Option<Entry>,
        conflict_local: Option<Entry>,
    },
}

fn decide(local: Option<&Entry>, r: &Entry) -> Action {
    match local {
        None => {
            if r.deleted {
                // Even a peer that never completed the first download must
                // remember its deletion. Do not touch any unindexed file
                // that an editor may have created at the same path.
                let mut gone = r.clone();
                gone.file_hash.clear();
                gone.synced_hash = Some(String::new());
                gone.size = 0;
                Action::Converge(gone)
            } else {
                Action::Apply {
                    remote: r.clone(),
                    local_old: None,
                    conflict_local: None,
                }
            }
        }
        Some(l) => {
            if l.file_hash == r.file_hash && l.deleted == r.deleted {
                // Same content/state: converge metadata (version, synced marker).
                let already_synced = l.locally_unchanged()
                    && l.synced_hash.as_deref() == Some(l.file_hash.as_str())
                    && (l.version, l.device_id.as_str()) >= (r.version, r.device_id.as_str());
                if already_synced {
                    return Action::None;
                }
                let mut n = l.clone();
                if (r.version, r.device_id.as_str()) > (l.version, l.device_id.as_str()) {
                    n.version = r.version;
                    n.device_id = r.device_id.clone();
                }
                n.synced_hash = Some(l.file_hash.clone());
                if n == *l {
                    Action::None
                } else {
                    Action::Converge(n)
                }
            } else {
                // A synced marker is local to each replica. B may have already
                // acknowledged C's update while A was offline and editing.
                // Use the same total order on both sides, even in that case.
                let r_wins = (r.version, &r.device_id, &r.file_hash)
                    > (l.version, &l.device_id, &l.file_hash);
                if r_wins {
                    // The same version with different content is a fork. A
                    // newer change based on our exact bytes is a direct edit
                    // even if its acknowledgement never got back to us.
                    let fork = l.version == r.version
                        || (!l.locally_unchanged()
                            && r.synced_hash.as_deref() != Some(l.file_hash.as_str()));
                    Action::Apply {
                        remote: r.clone(),
                        local_old: Some(l.clone()),
                        conflict_local: (fork && !l.deleted).then(|| l.clone()),
                    }
                } else if l.locally_unchanged()
                    || r.locally_unchanged()
                    || l.synced_hash.as_deref() == Some(r.file_hash.as_str())
                {
                    Action::None
                } else {
                    // Local wins; the losing peer creates the conflict copy.
                    Action::ConflictLocalWin(l.clone())
                }
            }
        }
    }
}

fn valid_wire_entry(w: &EntryWire) -> bool {
    if tide_core::paths::validate_rel_path(&w.path).is_err() {
        return false;
    }
    if w.deleted {
        return true;
    }
    w.file_hash.len() == 64
        && w.file_hash.bytes().all(|b| b.is_ascii_hexdigit())
        && w.size <= (1u64 << 48)
}

pub(crate) async fn apply_remote_entries(
    node: &Node,
    io: &SessionIo,
    peer_id: &str,
    peer_name: &str,
    folder_id: &str,
    entries: Vec<EntryWire>,
) -> Result<Vec<EntryWire>> {
    let cfg = node.config();
    let limits = crate::swarm::SwarmLimits {
        max_peers: cfg.swarm_max_peers,
        chunks_per_peer: cfg.swarm_chunks_per_peer,
        max_inflight: cfg.swarm_max_inflight,
        chunk_timeout_ms: cfg.swarm_chunk_timeout_ms,
    };
    let width = if limits.parallel_enabled() {
        limits.chunks_per_peer.min(limits.max_inflight).min(16)
    } else {
        1
    };
    let mut failed = Vec::new();
    // Release the lock between groups so scans and user actions do not
    // wait for a whole index page. Re-read access and selection on retries.
    for group in entries.chunks(32) {
        let _guard = node.lock_scan(folder_id).await;
        let Some(folder) = node.get_folder(folder_id)? else {
            return Ok(Vec::new());
        };
        if node
            .inner
            .db
            .lock()
            .unwrap()
            .folder_peer_access(folder_id, peer_id)?
            != Some(false)
        {
            return Ok(Vec::new());
        }
        let matcher =
            tide_core::ignore::IgnoreMatcher::load(Path::new(&folder.path), &folder.excludes);
        let batch = ReceiveBatch {
            node,
            io,
            peer_id,
            peer_name,
            folder: &folder,
            limits,
            width: width as u32,
            slots: tokio::sync::Semaphore::new(width),
        };
        let mut changed = false;
        let mut remaining = group;
        while !remaining.is_empty() && !node.is_shutting_down() {
            let count = independent_files(remaining, width);
            let (window, rest) = remaining.split_at(count);
            remaining = rest;
            // These futures are owned by the session. Dropping the session
            // cancels the entire window before releasing the folder lock.
            let results =
                futures_util::future::join_all(window.iter().map(|w| batch.apply(w, &matcher)))
                    .await;
            for (w, result) in window.iter().zip(results) {
                match result {
                    Ok(applied) => changed |= applied,
                    Err(e) => {
                        if failed.is_empty() {
                            node.add_event(
                                Some(folder_id),
                                "error",
                                &format!("원격 변경 적용 실패, 다시 시도합니다 ({}): {e}", w.path),
                            );
                        }
                        failed.push(w.clone());
                    }
                }
            }
        }
        if changed {
            node.bump_epoch();
        }
    }
    Ok(failed)
}

/// Only overlap small independent regular files. Preserve order for duplicate
/// paths, deletes and large transfers. Identical files share the first fetch.
fn independent_files(entries: &[EntryWire], width: usize) -> usize {
    let mut count = 0;
    for w in entries.iter().take(width) {
        if w.deleted
            || w.size > chunker::DEFAULT_CHUNK_SIZE as u64
            || entries[..count]
                .iter()
                .any(|prev| prev.path == w.path || prev.file_hash == w.file_hash)
        {
            break;
        }
        count += 1;
    }
    count.max(1)
}

struct ReceiveBatch<'a> {
    node: &'a Node,
    io: &'a SessionIo,
    peer_id: &'a str,
    peer_name: &'a str,
    folder: &'a Folder,
    limits: crate::swarm::SwarmLimits,
    width: u32,
    slots: tokio::sync::Semaphore,
}

impl ReceiveBatch<'_> {
    async fn apply(
        &self,
        w: &EntryWire,
        matcher: &tide_core::ignore::IgnoreMatcher,
    ) -> Result<bool> {
        let (node, folder) = (self.node, self.folder);
        let folder_id = &folder.id;
        if !valid_wire_entry(w) {
            tracing::warn!("ignoring invalid remote entry {:?}", w.path);
            return Ok(false);
        }
        if matcher.is_excluded(&w.path, false, &folder.selected_subpaths) {
            return Ok(false);
        }
        let r = Entry::from(w);
        let local = node
            .inner
            .db
            .lock()
            .unwrap()
            .get_entry(folder_id, &r.path)?;
        match decide(local.as_ref(), &r) {
            Action::None => {}
            Action::Converge(n) => {
                let db = node.inner.db.lock().unwrap();
                if n.deleted {
                    let tx = db.conn().unchecked_transaction()?;
                    db.upsert_entry(folder_id, &n)?;
                    db.delete_partial(folder_id, &n.path)?;
                    tx.commit()?;
                } else {
                    db.upsert_entry(folder_id, &n)?;
                }
                return Ok(
                    local.is_none_or(|l| (l.version, l.device_id) != (n.version, n.device_id))
                );
            }
            Action::ConflictLocalWin(l) => {
                let db = node.inner.db.lock().unwrap();
                let already = db.list_versions(folder_id, &l.path)?.iter().any(|v| {
                    v.reason == "conflict" && v.version == l.version && v.file_hash == l.file_hash
                });
                if !already {
                    db.add_version(folder_id, &l, "conflict", node.config().history_limit)?;
                    db.add_event(
                        Some(folder_id),
                        "conflict",
                        &format!(
                            "충돌 감지 — 로컬 버전 유지, 상대 기기가 충돌 사본을 만듭니다: {}",
                            l.path
                        ),
                    )?;
                }
            }
            Action::Apply {
                remote,
                local_old,
                conflict_local,
            } => {
                // Verify the download before touching any user file.
                let staged = if remote.deleted {
                    None
                } else {
                    Some(stage_download(self, &remote).await?)
                };
                let preserved = preserve_if_needed(
                    node,
                    folder,
                    &remote,
                    local_old.as_ref(),
                    conflict_local.as_ref(),
                )?;
                if let Some(file) = staged {
                    commit_download(node, folder, &remote, local_old.as_ref(), preserved, file)?;
                } else {
                    apply_delete(node, folder, &remote, local_old.as_ref(), preserved)?;
                }
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The scan lock serializes tide writers, but an editor can save while
/// downloading or between notifications. Check the actual bytes before
/// replacing a file, even when size and timestamps still match the index.
pub(crate) fn preserve_if_needed(
    node: &Node,
    folder: &Folder,
    remote: &Entry,
    indexed: Option<&Entry>,
    conflict: Option<&Entry>,
) -> Result<bool> {
    let root = PathBuf::from(&folder.path);
    let src = safe_target_path(&root, &remote.path)?;
    let store = node.chunk_store(&folder.id);
    let (manifest, mtime) = match std::fs::symlink_metadata(&src) {
        Ok(meta) if meta.is_file() => {
            let old = indexed.filter(|e| !e.deleted);
            let old_manifest = old
                .map(|e| node.get_manifest(&e.file_hash))
                .transpose()?
                .flatten();
            let m = chunker::scan_file(
                &src,
                old_manifest
                    .as_ref()
                    .map_or(folder.chunk_size, |m| m.chunk_size) as usize,
                Some((&store, &folder.folder_key)),
            )?;
            if file_stamp(&src.symlink_metadata()?) != file_stamp(&meta) {
                return Err(TideError::input(
                    "file changed while checking for a conflict",
                ));
            }
            if m.file_hash == remote.file_hash
                || (conflict.is_none() && indexed.is_some_and(|old| old.file_hash == m.file_hash))
            {
                return Ok(false);
            }
            (m, crate::util::mtime_ms(&meta))
        }
        Ok(_) => return Err(TideError::input("destination is not a regular file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let Some(old) = conflict else {
                return Ok(false);
            };
            let m = node
                .get_manifest(&old.file_hash)?
                .ok_or_else(|| TideError::corrupt("conflicting file manifest missing"))?;
            (m, old.mtime_ms)
        }
        Err(e) => return Err(e.into()),
    };

    let cpath = {
        let db = node.inner.db.lock().unwrap();
        conflict_path_unique(&remote.path, &node.device_name(), |cand| {
            root.join(cand).exists() || db.get_entry(&folder.id, cand).ok().flatten().is_some()
        })
    };
    let target = safe_target_path(&root, &cpath)?;
    // Link the original inode before replacing its name. Filesystems without
    // hard links and already missing originals use a verified reconstruction.
    if std::fs::hard_link(&src, &target).is_err() {
        let tmp = StagedFile::beside(&target);
        chunker::write_file_from_chunks(&tmp.0, &manifest, |_, h| {
            store.get_plaintext(h, &folder.folder_key)
        })?;
        set_mtime_ms(&tmp.0, mtime);
        if target.try_exists()? {
            return Err(TideError::input("conflict destination already exists"));
        }
        std::fs::rename(&tmp.0, &target)?;
    }

    let copy = Entry {
        path: cpath.clone(),
        file_hash: manifest.file_hash.clone(),
        size: manifest.size,
        mtime_ms: mtime,
        version: 1,
        device_id: node.device_id(),
        deleted: false,
        synced_hash: None,
    };
    let db = node.inner.db.lock().unwrap();
    let tx = db.conn().unchecked_transaction()?;
    db.put_manifest(&manifest)?;
    db.upsert_entry(&folder.id, &copy)?;
    db.add_journal(&folder.id, &cpath, "conflict", Some(&copy.file_hash))?;
    db.add_event(
        Some(&folder.id),
        "conflict",
        &format!("충돌 사본 저장: {} → {cpath}", remote.path),
    )?;
    tx.commit()?;
    Ok(true)
}

async fn fetch_manifest(
    node: &Node,
    io: &SessionIo,
    folder_id: &str,
    file_hash: &str,
    size: u64,
) -> Result<Manifest> {
    if let Some(m) = node.get_manifest(file_hash)? {
        if m.file_hash == file_hash && m.size == size && chunker::validate_manifest(&m).is_ok() {
            return Ok(m);
        }
    }
    let resp = io
        .request(|req_id| Wire::NeedManifest {
            req_id,
            folder_id: folder_id.to_string(),
            file_hash: file_hash.to_string(),
        })
        .await?;
    match resp {
        Wire::Manifest {
            manifest: Some(m), ..
        } => {
            chunker::validate_manifest(&m)?;
            if m.file_hash != file_hash || m.size != size {
                return Err(TideError::corrupt("manifest does not match entry"));
            }
            let db = node.inner.db.lock().unwrap();
            db.put_manifest(&m)?;
            Ok(m)
        }
        Wire::Manifest { manifest: None, .. } => {
            Err(TideError::protocol("peer does not have the manifest"))
        }
        other => Err(TideError::protocol(format!(
            "unexpected response to NeedManifest: {other:?}"
        ))),
    }
}

/// This extends the existing local partial JSON. Old readers still see a
/// manifest, and old rows without a staging ID continue to protect chunks.
#[derive(serde::Serialize, serde::Deserialize)]
struct PartialFile {
    #[serde(flatten)]
    manifest: Manifest,
    #[serde(default)]
    staging_id: Option<String>,
}

pub(crate) fn clean_interrupted_files(node: &Node, folder: &Folder) -> Result<()> {
    let root = Path::new(&folder.path);
    for (path, json) in node.list_partials(&folder.id)? {
        let pending: PartialFile = serde_json::from_str(&json)?;
        let Some(id) = pending.staging_id else {
            continue;
        };
        if id.len() != 16 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TideError::corrupt("invalid partial file id"));
        }
        let file =
            tide_core::paths::join_checked(root, &path)?.with_file_name(format!(".tide.tmp.{id}"));
        // A user's own temporary file must never be swept by prefix. Only a
        // recorded regular file, still inside the original root, is eligible.
        match file.symlink_metadata() {
            Ok(m) if m.is_file() && file.canonicalize()? == file => std::fs::remove_file(file)?,
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

async fn stage_download(batch: &ReceiveBatch<'_>, r: &Entry) -> Result<StagedFile> {
    let (node, io, folder) = (batch.node, batch.io, batch.folder);
    let (peer_name, peer_id) = (batch.peer_name, batch.peer_id);
    let folder_id = &folder.id;
    let staging_id = random_hex(8);
    let partial = PartialFile {
        manifest: fetch_manifest(node, io, folder_id, &r.file_hash, r.size).await?,
        staging_id: Some(staging_id.clone()),
    };
    {
        let json = serde_json::to_string(&partial)?;
        let db = node.inner.db.lock().unwrap();
        db.put_partial(folder_id, &r.path, &json)?;
    }
    let manifest = partial.manifest;
    let store = node.chunk_store(folder_id);
    let total_chunks = manifest.chunks.len();
    let total_bytes = manifest.size;
    let started = now_ms();

    // P1: parallel chunk reception across connected peers sharing this folder.
    // A small file can still contain many chunks on a differently configured
    // peer. Give its swarm the whole window instead of multiplying limits.
    let slots = if total_chunks > 1 { batch.width } else { 1 };
    let _permit = batch
        .slots
        .acquire_many(slots)
        .await
        .expect("batch stays open");
    let limits = batch.limits;
    let swarm_peers = if limits.parallel_enabled() {
        node.swarm_peers_for_folder(folder_id, peer_id, limits.max_peers)
    } else {
        Vec::new()
    };
    let initial_peers = if swarm_peers.is_empty() {
        1
    } else {
        swarm_peers.len().min(limits.max_peers)
    };
    // The parent session can be cancelled while waiting on the network.
    // Keep verified partials on disk, but never leave a live transfer behind.
    struct ActiveTransfer<'a>(&'a Node, &'a str, &'a str);
    impl Drop for ActiveTransfer<'_> {
        fn drop(&mut self) {
            self.0.transfer_remove(self.1, self.2);
        }
    }
    let _active = ActiveTransfer(node, folder_id, &r.path);
    node.transfer_set(TransferInfo {
        folder_id: folder_id.clone(),
        path: r.path.clone(),
        direction: "download".to_string(),
        peer: peer_name.to_string(),
        total_chunks,
        done_chunks: 0,
        total_bytes,
        done_bytes: 0,
        parallel_peers: initial_peers,
        started_ms: started,
        updated_ms: started,
    });

    if !swarm_peers.is_empty() {
        // Swarm path: up to `max_peers` peers, `chunks_per_peer` requests per
        // peer, `max_inflight` total. Each blob is verified before storing;
        // a slow/failed/corrupt peer is dropped and its chunks retried on the
        // remaining peers.
        let node_fetch = node.clone();
        let timeout_ms = limits.chunk_timeout_ms;
        let peers_for_fetch = std::sync::Arc::new(swarm_peers.clone());
        let folder_for_fetch = folder_id.clone();
        let fetch = move |peer_idx: usize, hash: String| {
            let node = node_fetch.clone();
            let peer_id = peers_for_fetch[peer_idx].peer_id.clone();
            let folder_id = folder_for_fetch.clone();
            async move {
                let resp = node
                    .request_from_peer(&peer_id, timeout_ms, |req_id| Wire::NeedChunk {
                        req_id,
                        folder_id: folder_id.clone(),
                        chunk_hash: hash.clone(),
                    })
                    .await?;
                match resp {
                    Wire::Chunk { data: Some(b), .. } => Ok(Some(b)),
                    Wire::Chunk { data: None, .. } => Ok(None),
                    other => Err(TideError::protocol(format!(
                        "unexpected response to NeedChunk: {other:?}"
                    ))),
                }
            }
        };
        let node_cb = node.clone();
        let folder_id_cb = folder_id.clone();
        let path_cb = r.path.clone();
        let chunk_size = manifest.chunk_size as u64;
        let outcome = crate::swarm::fetch_chunks_swarm(
            &manifest,
            &store,
            &folder.folder_key,
            &swarm_peers,
            &limits,
            fetch,
            move |ev| match ev {
                crate::swarm::SwarmEvent::ChunkStored {
                    bytes,
                    done_chunks,
                    active_peers,
                    ..
                } => {
                    node_cb
                        .inner
                        .stats
                        .chunks_received
                        .fetch_add(1, Ordering::SeqCst);
                    node_cb
                        .inner
                        .stats
                        .bytes_received
                        .fetch_add(bytes, Ordering::SeqCst);
                    let done_bytes = (done_chunks as u64 * chunk_size).min(total_bytes);
                    node_cb.transfer_update(&folder_id_cb, &path_cb, done_chunks, done_bytes);
                    node_cb.transfer_set_peers(&folder_id_cb, &path_cb, active_peers);
                }
                crate::swarm::SwarmEvent::PeerDropped {
                    peer_name,
                    reason,
                    active_peers,
                    ..
                } => {
                    node_cb.add_event(
                        Some(&folder_id_cb),
                        "swarm_peer_dropped",
                        &format!(
                            "병렬 수신: 느린/끊긴 피어 제외 — {peer_name} ({reason}); 남은 병렬 피어 {active_peers}개 ({})",
                            path_cb
                        ),
                    );
                    node_cb.transfer_set_peers(&folder_id_cb, &path_cb, active_peers);
                }
                crate::swarm::SwarmEvent::ActivePeers(n) => {
                    node_cb.transfer_set_peers(&folder_id_cb, &path_cb, n);
                }
            },
        )
        .await?;
        tracing::debug!(
            path = %r.path,
            total = outcome.total_chunks,
            peers = outcome.peers_used,
            dropped = outcome.peers_dropped.len(),
            retries = outcome.retries,
            "parallel chunk reception finished"
        );
    } else {
        // Legacy sequential path (swarm limits at 0/1, or no usable peer).
        let mut done_chunks = 0usize;
        for hash in &manifest.chunks {
            if !store.has_verified(hash, &folder.folder_key)? {
                let resp = io
                    .request(|req_id| Wire::NeedChunk {
                        req_id,
                        folder_id: folder_id.clone(),
                        chunk_hash: hash.clone(),
                    })
                    .await?;
                let blob = match resp {
                    Wire::Chunk { data: Some(b), .. } => b,
                    Wire::Chunk { data: None, .. } => {
                        return Err(TideError::protocol(format!(
                            "peer does not have chunk {hash}"
                        )))
                    }
                    other => {
                        return Err(TideError::protocol(format!(
                            "unexpected response to NeedChunk: {other:?}"
                        )))
                    }
                };
                store.put_encrypted_verified(hash, &blob, &folder.folder_key)?;
                node.inner
                    .stats
                    .chunks_received
                    .fetch_add(1, Ordering::SeqCst);
                node.inner
                    .stats
                    .bytes_received
                    .fetch_add(blob.len() as u64, Ordering::SeqCst);
            }
            done_chunks += 1;
            let done_bytes = (done_chunks as u64 * manifest.chunk_size as u64).min(total_bytes);
            node.transfer_update(folder_id, &r.path, done_chunks, done_bytes);
        }
    }

    // Assemble the file in a temp file next to the target, then rename atomically.
    let root = PathBuf::from(&folder.path);
    let target = safe_target_path(&root, &r.path)?;
    let tmp = StagedFile(target.with_file_name(format!(".tide.tmp.{staging_id}")));
    chunker::write_file_from_chunks(&tmp.0, &manifest, |_, h| {
        store.get_plaintext(h, &folder.folder_key)
    })?;
    let want_mtime = if r.mtime_ms > 0 { r.mtime_ms } else { now_ms() };
    set_mtime_ms(&tmp.0, want_mtime);
    Ok(tmp)
}

fn commit_download(
    node: &Node,
    folder: &Folder,
    r: &Entry,
    local_old: Option<&Entry>,
    had_conflict: bool,
    tmp: StagedFile,
) -> Result<()> {
    let folder_id = &folder.id;
    let target = safe_target_path(std::path::Path::new(&folder.path), &r.path)?;
    tmp.install(&target, true, |meta| {
        let disk_mtime = mtime_ms(meta);
        let db = node.inner.db.lock().unwrap();
        let tx = db.conn().unchecked_transaction()?;
        if let Some(o) = local_old {
            if !o.deleted {
                db.add_version(
                    folder_id,
                    o,
                    if had_conflict {
                        "conflict"
                    } else {
                        "remote_update"
                    },
                    node.config().history_limit,
                )?;
            }
        }
        let new_version = local_old
            .map(|o| o.version.max(r.version))
            .unwrap_or(r.version)
            .max(1);
        let entry = Entry {
            path: r.path.clone(),
            file_hash: r.file_hash.clone(),
            size: r.size,
            mtime_ms: disk_mtime,
            version: new_version,
            device_id: r.device_id.clone(),
            deleted: false,
            synced_hash: Some(r.file_hash.clone()),
        };
        db.upsert_entry(folder_id, &entry)?;
        db.set_file_stamp(folder_id, &entry.path, &file_stamp(meta))?;
        db.add_journal(folder_id, &r.path, "remote_put", Some(&r.file_hash))?;
        db.add_event(
            Some(folder_id),
            if local_old.map(|o| !o.deleted).unwrap_or(false) {
                "remote_file_changed"
            } else {
                "remote_file_added"
            },
            &format!("원격 파일 수신: {} ({}바이트)", r.path, r.size),
        )?;
        db.delete_partial(folder_id, &r.path)?;
        tx.commit()?;
        Ok(())
    })
}

fn apply_delete(
    node: &Node,
    folder: &Folder,
    r: &Entry,
    local_old: Option<&Entry>,
    preserved_as_conflict: bool,
) -> Result<()> {
    let root = PathBuf::from(&folder.path);
    let target = safe_target_path(&root, &r.path)?;
    // Do not unlink a user file before the trash record, history and
    // tombstone have been accepted by SQLite. A cross-device copy also
    // completes before we take the DB mutex.
    let mut trashed_blob = None;
    let backup = match std::fs::symlink_metadata(&target) {
        Ok(meta) if meta.is_file() => {
            let staged = if preserved_as_conflict {
                StagedFile::beside(&target)
            } else {
                let name = format!("{}.blob", random_hex(16));
                let path = node.inner.trash_dir.join(&name);
                trashed_blob = Some(name);
                StagedFile(path)
            };
            staged.snapshot(&target)?;
            Some(staged)
        }
        Ok(_) => return Err(TideError::input("destination is not a regular file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };

    let db = node.inner.db.lock().unwrap();
    let tx = db.conn().unchecked_transaction()?;
    if let Some(o) = local_old {
        if !o.deleted {
            db.add_version(
                &folder.id,
                o,
                if preserved_as_conflict {
                    "conflict"
                } else {
                    "remote_delete"
                },
                node.config().history_limit,
            )?;
        }
    }
    if let Some(blob) = &trashed_blob {
        let old = local_old
            .filter(|e| !e.deleted)
            .ok_or_else(|| TideError::input("unindexed file appeared during deletion"))?;
        db.add_trash(
            &folder.id,
            &r.path,
            blob,
            old.size,
            &old.file_hash,
            &r.device_id,
        )?;
    }
    let new_version = local_old
        .map(|o| o.version.max(r.version))
        .unwrap_or(r.version)
        .max(1);
    let entry = Entry {
        path: r.path.clone(),
        file_hash: String::new(),
        size: 0,
        mtime_ms: now_ms(),
        version: new_version,
        device_id: r.device_id.clone(),
        deleted: true,
        synced_hash: Some(String::new()),
    };
    db.upsert_entry(&folder.id, &entry)?;
    db.add_journal(&folder.id, &r.path, "remote_delete", None)?;
    db.add_event(
        Some(&folder.id),
        "remote_file_removed",
        &format!("원격 삭제: {}", r.path),
    )?;
    db.delete_partial(&folder.id, &r.path)?;
    if let Some(backup) = backup {
        std::fs::remove_file(&target)?;
        if let Err(err) = tx.commit() {
            // Restore even when trash and the sync root are on different volumes.
            let undo = StagedFile::beside(&target);
            if let Err(e) = undo
                .snapshot(&backup.0)
                .and_then(|_| undo.install(&target, false, |_| Ok(())))
            {
                let retained = backup.keep();
                tracing::error!(?retained, "could not roll back delete: {e}");
            }
            return Err(err.into());
        }
        if trashed_blob.is_some() {
            backup.keep();
        }
    } else {
        tx.commit()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(path: &str, hash: &str, version: u64, device: &str, synced: Option<&str>) -> Entry {
        Entry {
            path: path.into(),
            file_hash: hash.into(),
            size: 1,
            mtime_ms: 0,
            version,
            device_id: device.into(),
            deleted: false,
            synced_hash: synced.map(|s| s.to_string()),
        }
    }

    #[test]
    fn decision_local_unchanged_applies_remote() {
        let l = e("a", "h1", 1, "A", Some("h1"));
        let r = e("a", "h2", 2, "B", Some("h2"));
        assert!(matches!(decide(Some(&l), &r), Action::Apply { .. }));
    }

    #[test]
    fn decision_remote_unchanged_keeps_local() {
        let l = e("a", "h2", 2, "A", Some("h1"));
        let r = e("a", "h1", 1, "B", Some("h1"));
        assert!(matches!(decide(Some(&l), &r), Action::None));
    }

    #[test]
    fn decision_conflict_loser_side_preserves_copy() {
        let l = e("a", "hA", 2, "A", Some("h0"));
        let r = e("a", "hB", 2, "B", Some("h0"));
        // B > A lexicographically so remote wins → conflict copy of local.
        match decide(Some(&l), &r) {
            Action::Apply {
                conflict_local: Some(c),
                remote,
                ..
            } => {
                assert_eq!(c.file_hash, "hA");
                assert_eq!(remote.file_hash, "hB");
            }
            _ => panic!("expected conflict apply"),
        }
        // Winner side keeps its own entry and records the conflict (the losing
        // peer creates the conflict copy).
        assert!(matches!(decide(Some(&r), &l), Action::ConflictLocalWin(_)));
    }

    #[test]
    fn decision_same_content_converges() {
        let l = e("a", "h1", 1, "A", None);
        let r = e("a", "h1", 2, "B", Some("h1"));
        match decide(Some(&l), &r) {
            Action::Converge(n) => {
                assert_eq!(n.synced_hash.as_deref(), Some("h1"));
                assert_eq!(n.version, 2);
            }
            _ => panic!("expected converge"),
        }
    }

    #[test]
    fn stale_snapshot_does_not_revert_a_newer_synced_file() {
        let newer = e("x", "updated", 3, "A", Some("updated"));
        for marker in [Some("old"), Some("base")] {
            let older = e("x", "old", 2, "B", marker);
            assert!(matches!(decide(Some(&newer), &older), Action::None));
        }
    }

    #[test]
    fn local_tombstone_is_never_copied_as_a_conflicting_file() {
        let mut gone = e("x", "", 2, "A", Some("base"));
        gone.deleted = true;
        let edited = e("x", "edit", 2, "B", Some("base"));
        assert!(matches!(
            decide(Some(&gone), &edited),
            Action::Apply {
                conflict_local: None,
                ..
            }
        ));
    }

    #[test]
    fn acknowledgement_from_third_peer_does_not_hide_a_conflict() {
        for local_marker in [Some("base"), Some("offline")] {
            let l = e("x", "offline", 2, "A", local_marker);
            let r = e(
                "x",
                "already replicated",
                2,
                "B",
                Some("already replicated"),
            );
            assert!(matches!(
                decide(Some(&l), &r),
                Action::Apply {
                    conflict_local: Some(_),
                    ..
                }
            ));
            assert!(!matches!(decide(Some(&r), &l), Action::Apply { .. }));
        }
    }

    #[test]
    fn edit_based_on_our_unacknowledged_file_is_not_a_conflict() {
        let l = e("x", "fresh", 1, "A", None);
        let r = e("x", "edited", 2, "B", Some("fresh"));
        assert!(matches!(
            decide(Some(&l), &r),
            Action::Apply {
                conflict_local: None,
                ..
            }
        ));
    }

    #[test]
    fn wire_entry_validation() {
        let mut w = EntryWire::from(&e("a/b.txt", &"a".repeat(64), 1, "A", None));
        assert!(valid_wire_entry(&w));
        w.path = "../evil".into();
        assert!(!valid_wire_entry(&w));
        let mut w2 = EntryWire::from(&e("a", &"a".repeat(64), 1, "A", None));
        w2.file_hash = "short".into();
        assert!(!valid_wire_entry(&w2));
    }
}
