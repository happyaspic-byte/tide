//! Applying remote index entries: conflict resolution, chunk download with
//! resume, atomic file placement, deletion to trash, history recording.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use tide_core::chunker::{self, Manifest};
use tide_core::conflict::{conflict_path_unique, sanitize_device_name};
use tide_core::db::{Entry, Folder};
use tide_core::error::{Result, TideError};
use tide_core::now_ms;
use tide_net::protocol::{EntryWire, Wire};

use crate::node::{Node, TransferInfo};
use crate::session::SessionIo;
use crate::util::{path_mtime_ms, random_hex, safe_target_path, set_mtime_ms};

#[derive(Clone, Debug, Default)]
pub(crate) struct ApplyStats {
    pub changed: usize,
    pub downloaded: usize,
    pub deleted: usize,
    pub conflicts: usize,
}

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
                Action::None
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
            } else if l.locally_unchanged() {
                // Local untouched since last sync → remote wins.
                Action::Apply {
                    remote: r.clone(),
                    local_old: Some(l.clone()),
                    conflict_local: None,
                }
            } else if r.synced_hash.as_deref() == Some(r.file_hash.as_str()) {
                // Remote untouched, local changed → local wins (peer will pull).
                Action::None
            } else {
                // Both sides changed and diverged → conflict.
                let r_wins = (r.version, r.device_id.as_str()) > (l.version, l.device_id.as_str());
                if r_wins {
                    Action::Apply {
                        remote: r.clone(),
                        local_old: Some(l.clone()),
                        conflict_local: Some(l.clone()),
                    }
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
    peer_read_only: bool,
    folder_id: &str,
    entries: Vec<EntryWire>,
) -> Result<ApplyStats> {
    let Some(folder) = node.get_folder(folder_id)? else {
        return Ok(ApplyStats::default());
    };
    // Read-only peers cannot push changes; ignore their entries entirely.
    if peer_read_only {
        return Ok(ApplyStats::default());
    }

    // Serialize with local scans (watcher / API) for this folder.
    let _guard = node.lock_scan(folder_id).await;

    // Selective sync: paths excluded on this device are never downloaded.
    let matcher = tide_core::ignore::IgnoreMatcher::load(
        std::path::Path::new(&folder.path),
        &folder.excludes,
    );

    let local: HashMap<String, Entry> = {
        let db = node.inner.db.lock().unwrap();
        db.list_entries(folder_id)?
            .into_iter()
            .map(|e| (e.path.clone(), e))
            .collect()
    };

    let mut actions = Vec::new();
    for w in &entries {
        if !valid_wire_entry(w) {
            tracing::warn!("ignoring invalid remote entry {:?}", w.path);
            continue;
        }
        if matcher.is_excluded(&w.path, false, &folder.selected_subpaths) {
            continue;
        }
        let r = Entry::from(w);
        let l = local.get(&r.path);
        actions.push(decide(l, &r));
    }

    let mut stats = ApplyStats::default();
    for action in actions {
        match action {
            Action::None => {}
            Action::Converge(n) => {
                let db = node.inner.db.lock().unwrap();
                db.upsert_entry(folder_id, &n)?;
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
                stats.conflicts += 1;
            }
            Action::Apply {
                remote,
                local_old,
                conflict_local,
            } => {
                if let Some(loser) = &conflict_local {
                    let cpath = create_conflict_copy(node, &folder, loser)?;
                    node.add_event(
                        Some(folder_id),
                        "conflict",
                        &format!(
                            "충돌 사본 저장: {} → {} ({}이(가) 충돌 패배)",
                            loser.path,
                            cpath,
                            sanitize_device_name(&node.device_name())
                        ),
                    );
                    stats.conflicts += 1;
                }
                if remote.deleted {
                    apply_delete(
                        node,
                        &folder,
                        &remote,
                        local_old.as_ref(),
                        conflict_local.is_some(),
                    )?;
                    stats.deleted += 1;
                } else {
                    download_and_apply(
                        node,
                        io,
                        &folder,
                        &remote,
                        local_old.as_ref(),
                        conflict_local.is_some(),
                        peer_name,
                        peer_id,
                    )
                    .await?;
                    stats.downloaded += 1;
                }
                stats.changed += 1;
            }
        }
    }
    if stats.changed > 0 {
        node.bump_epoch();
    }
    Ok(stats)
}

/// Preserve the losing local content as `파일명 (충돌 - 기기명).확장자`.
fn create_conflict_copy(node: &Node, folder: &Folder, loser: &Entry) -> Result<String> {
    let root = PathBuf::from(&folder.path);
    let store = node.chunk_store(&folder.id);
    let db = node.inner.db.lock().unwrap();
    let exists = |cand: &str| -> bool {
        root.join(cand).exists() || db.get_entry(&folder.id, cand).ok().flatten().is_some()
    };
    let cpath = conflict_path_unique(&loser.path, &node.device_name(), exists);
    let target = safe_target_path(&root, &cpath)?;
    let src = root.join(&loser.path);

    let mut moved = false;
    if let Ok(meta) = std::fs::symlink_metadata(&src) {
        if meta.is_file() {
            match std::fs::rename(&src, &target) {
                Ok(()) => moved = true,
                Err(_) => {
                    std::fs::copy(&src, &target)?;
                    std::fs::remove_file(&src)?;
                    moved = true;
                }
            }
        }
    }
    if !moved {
        // Disk file missing: rebuild loser content from the chunk store.
        if let Some(m) = db.get_manifest(&loser.file_hash)? {
            chunker::write_file_from_chunks(&target, &m, |_, h| {
                store.get_plaintext(h, &folder.folder_key)
            })?;
            set_mtime_ms(&target, loser.mtime_ms);
        } else {
            return Err(TideError::Corrupt(format!(
                "cannot preserve conflicting file {}: content unavailable",
                loser.path
            )));
        }
    }
    // Make sure a manifest exists for the conflict copy's content.
    if db.get_manifest(&loser.file_hash)?.is_none() {
        let m = chunker::scan_file(
            &target,
            folder.chunk_size as usize,
            Some((&store, &folder.folder_key)),
        )?;
        db.put_manifest(&m)?;
    }
    let conflict_entry = Entry {
        path: cpath.clone(),
        file_hash: loser.file_hash.clone(),
        size: loser.size,
        mtime_ms: loser.mtime_ms,
        version: 1,
        device_id: node.device_id(),
        deleted: false,
        synced_hash: None,
    };
    db.upsert_entry(&folder.id, &conflict_entry)?;
    db.add_version(&folder.id, loser, "conflict", node.config().history_limit)?;
    db.add_journal(&folder.id, &cpath, "conflict", Some(&loser.file_hash))?;
    Ok(cpath)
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

#[allow(clippy::too_many_arguments)]
async fn download_and_apply(
    node: &Node,
    io: &SessionIo,
    folder: &Folder,
    r: &Entry,
    local_old: Option<&Entry>,
    had_conflict: bool,
    peer_name: &str,
    peer_id: &str,
) -> Result<()> {
    let folder_id = &folder.id;
    let manifest = fetch_manifest(node, io, folder_id, &r.file_hash, r.size).await?;
    {
        let db = node.inner.db.lock().unwrap();
        db.put_partial(folder_id, &r.path, &serde_json::to_string(&manifest)?)?;
    }
    let store = node.chunk_store(folder_id);
    let total_chunks = manifest.chunks.len();
    let total_bytes = manifest.size;
    let started = now_ms();

    // P1: parallel chunk reception across connected peers sharing this folder.
    let cfg = node.config();
    let limits = crate::swarm::SwarmLimits {
        max_peers: cfg.swarm_max_peers,
        chunks_per_peer: cfg.swarm_chunks_per_peer,
        max_inflight: cfg.swarm_max_inflight,
        chunk_timeout_ms: cfg.swarm_chunk_timeout_ms,
    };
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
            if !store.has(hash) {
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
    let tmp = target.with_file_name(format!(".tide.tmp.{}", random_hex(8)));
    if let Err(e) = chunker::write_file_from_chunks(&tmp, &manifest, |_, h| {
        store.get_plaintext(h, &folder.folder_key)
    }) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    let want_mtime = if r.mtime_ms > 0 { r.mtime_ms } else { now_ms() };
    set_mtime_ms(&tmp, want_mtime);
    if let Err(e) = std::fs::rename(&tmp, &target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    let disk_mtime = path_mtime_ms(&target);

    {
        let db = node.inner.db.lock().unwrap();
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
    }
    node.transfer_remove(folder_id, &r.path);
    Ok(())
}

fn apply_delete(
    node: &Node,
    folder: &Folder,
    r: &Entry,
    local_old: Option<&Entry>,
    preserved_as_conflict: bool,
) -> Result<()> {
    let root = PathBuf::from(&folder.path);
    let target = root.join(&r.path);
    let mut trashed_blob: Option<String> = None;

    if !preserved_as_conflict {
        if let Ok(meta) = std::fs::symlink_metadata(&target) {
            if meta.is_file() {
                let blob_name = format!("{}.blob", random_hex(16));
                let blob_path = node.inner.trash_dir.join(&blob_name);
                match std::fs::rename(&target, &blob_path) {
                    Ok(()) => {}
                    Err(_) => {
                        std::fs::copy(&target, &blob_path)?;
                        std::fs::remove_file(&target)?;
                    }
                }
                trashed_blob = Some(blob_name);
            }
        }
    }

    let db = node.inner.db.lock().unwrap();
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
    if let Some(blob) = trashed_blob {
        let size = local_old.map(|o| o.size).unwrap_or(0);
        let hash = local_old.map(|o| o.file_hash.clone()).unwrap_or_default();
        db.add_trash(&folder.id, &r.path, &blob, size, &hash, &r.device_id)?;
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
    drop(db);
    node.transfer_remove(&folder.id, &r.path);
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
