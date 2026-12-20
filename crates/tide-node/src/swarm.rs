//! Parallel chunk reception ("swarm"): one file's missing chunks are pulled
//! from several connected peers at the same time.
//!
//! The scheduler keeps up to `chunks_per_peer` chunk requests in flight per
//! peer and up to `max_inflight` in total. Every received blob is decrypted and
//! hash-verified before it is stored (same check as the sequential path).
//! - A peer that returns a chunk the receiver already has is skipped for that
//!   chunk only; the chunk is retried on another peer.
//! - A peer that fails, times out, disconnects, or serves a corrupt chunk is
//!   dropped from this download; its in-flight chunks are re-queued to the
//!   remaining peers so the download continues instead of failing as a whole.
//! - Chunks already in the store (partial/interrupted earlier download) are
//!   never requested again (chunk-level resume).
//!
//! Setting any of `max_peers`, `chunks_per_peer`, `max_inflight` to 0 or 1
//! disables this path; the caller then uses the legacy sequential loop.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;

use tide_core::chunker::Manifest;
use tide_core::crypto::FolderKey;
use tide_core::error::{Result, TideError};
use tide_core::store::ChunkStore;
use tokio::task::JoinSet;

/// Result of one chunk fetch from a peer: `Ok(Some(blob))`, `Ok(None)` when
/// that peer does not have the chunk, or an error (timeout/disconnect/...).
type ChunkFetchResult = Result<Option<Vec<u8>>>;
type InflightChunk = (usize, String, ChunkFetchResult);

#[derive(Clone, Debug)]
pub struct SwarmPeer {
    pub peer_id: String,
    pub peer_name: String,
}

#[derive(Clone, Copy, Debug)]
pub struct SwarmLimits {
    pub max_peers: usize,
    pub chunks_per_peer: usize,
    pub max_inflight: usize,
    pub chunk_timeout_ms: u64,
}

impl SwarmLimits {
    /// Parallel reception is used only when all three degrees are greater than
    /// one; any of them set to 0/1 selects the legacy sequential path.
    pub fn parallel_enabled(&self) -> bool {
        self.max_peers > 1 && self.chunks_per_peer > 1 && self.max_inflight > 1
    }
}

#[derive(Debug, Default, Clone)]
pub struct SwarmOutcome {
    pub total_chunks: usize,
    /// Unique chunks fetched from peers in this call.
    pub fetched_chunks: usize,
    pub bytes_received: u64,
    /// Peers that delivered at least one valid chunk.
    pub peers_used: usize,
    /// (peer index, reason) for peers dropped from this download.
    pub peers_dropped: Vec<(usize, String)>,
    /// Chunk requests that were re-queued (missing on a peer, failed, corrupt).
    pub retries: usize,
}

#[derive(Debug, Clone)]
pub enum SwarmEvent {
    /// A chunk was verified and stored. `done_chunks` counts positions in the
    /// manifest (duplicate chunks count each time).
    ChunkStored {
        bytes: u64,
        done_chunks: usize,
        active_peers: usize,
    },
    /// A peer was removed from this download (failure, timeout, corrupt chunk).
    PeerDropped {
        peer_name: String,
        reason: String,
        active_peers: usize,
    },
    /// Current number of peers taking part in the download.
    ActivePeers(usize),
}

/// Fetch all chunks of `manifest` that are not already in `store`, using up to
/// `limits.max_peers` of `peers` in parallel.
///
/// `fetch(peer_idx, chunk_hash)` returns:
/// - `Ok(Some(blob))` — encrypted chunk blob from that peer,
/// - `Ok(None)` — that peer does not have the chunk,
/// - `Err(e)` — transport failure / timeout / disconnect (peer is dropped).
pub(crate) async fn fetch_chunks_swarm<F, Fut, P>(
    manifest: &Manifest,
    store: &ChunkStore,
    folder_key: &FolderKey,
    peers: &[SwarmPeer],
    limits: &SwarmLimits,
    fetch: F,
    mut on_event: P,
) -> Result<SwarmOutcome>
where
    F: Fn(usize, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ChunkFetchResult> + Send + 'static,
    P: FnMut(SwarmEvent) + Send,
{
    let total_chunks = manifest.chunks.len();
    let mut freq: HashMap<String, usize> = HashMap::new();
    for h in &manifest.chunks {
        *freq.entry(h.clone()).or_default() += 1;
    }

    // Unique chunk hashes still missing from the store (chunk-level resume).
    let mut queue: VecDeque<String> = VecDeque::new();
    let mut queued: HashSet<String> = HashSet::new();
    let mut remaining_positions = 0usize;
    for h in &manifest.chunks {
        if queued.insert(h.clone()) && !store.has_verified(h, folder_key)? {
            queue.push_back(h.clone());
            remaining_positions += freq[h];
        }
    }

    let per_peer = limits.chunks_per_peer.max(1);
    let max_inflight = limits.max_inflight.max(1);
    let max_peers = peers.len().min(limits.max_peers.max(1));
    let peers = &peers[..max_peers];

    let mut outcome = SwarmOutcome {
        total_chunks,
        ..Default::default()
    };
    if queue.is_empty() || peers.is_empty() {
        return Ok(outcome);
    }

    let mut alive: Vec<bool> = vec![true; peers.len()];
    let mut delivered: Vec<bool> = vec![false; peers.len()];
    let mut peer_inflight: Vec<usize> = vec![0; peers.len()];
    let mut missing_on: HashMap<String, HashSet<usize>> = HashMap::new();
    let mut inflight: JoinSet<InflightChunk> = JoinSet::new();
    let mut active_peers = peers.len();
    on_event(SwarmEvent::ActivePeers(active_peers));

    let fetch = Arc::new(fetch);

    loop {
        // Fill the pipeline: give the next queued chunk to the least-busy
        // eligible peer that still has capacity.
        while inflight.len() < max_inflight {
            let Some(hash) = queue.front().cloned() else {
                break;
            };
            let mut pick: Option<usize> = None;
            for i in 0..peers.len() {
                if !alive[i] || peer_inflight[i] >= per_peer {
                    continue;
                }
                if missing_on
                    .get(&hash)
                    .map(|s| s.contains(&i))
                    .unwrap_or(false)
                {
                    continue;
                }
                match pick {
                    Some(p) if peer_inflight[p] <= peer_inflight[i] => {}
                    _ => pick = Some(i),
                }
            }
            let Some(pi) = pick else {
                let any_alive_eligible = (0..peers.len()).any(|i| {
                    alive[i]
                        && !missing_on
                            .get(&hash)
                            .map(|s| s.contains(&i))
                            .unwrap_or(false)
                });
                if !any_alive_eligible {
                    return Err(TideError::protocol(format!(
                        "no peer has chunk {hash} ({} peer(s) tried)",
                        peers.len()
                    )));
                }
                // Every eligible peer is at its per-peer capacity; wait.
                break;
            };
            queue.pop_front();
            peer_inflight[pi] += 1;
            let fetch2 = fetch.clone();
            let hash2 = hash.clone();
            inflight.spawn(async move {
                let res = fetch2(pi, hash2.clone()).await;
                (pi, hash2, res)
            });
        }

        let joined = match inflight.join_next().await {
            Some(j) => j,
            None => {
                if queue.is_empty() {
                    break;
                }
                return Err(TideError::protocol("no peer available to fetch chunks"));
            }
        };
        let (pi, hash, res) =
            joined.map_err(|e| TideError::protocol(format!("chunk fetch task failed: {e}")))?;
        peer_inflight[pi] = peer_inflight[pi].saturating_sub(1);

        let mut requeue = false;
        let mut drop_reason: Option<String> = None;
        match res {
            Ok(Some(blob)) => match store.put_encrypted_verified(&hash, &blob, folder_key) {
                Ok(()) => {
                    outcome.fetched_chunks += 1;
                    outcome.bytes_received += blob.len() as u64;
                    delivered[pi] = true;
                    let n = freq.get(&hash).copied().unwrap_or(1);
                    remaining_positions = remaining_positions.saturating_sub(n);
                    let done_chunks = total_chunks - remaining_positions;
                    on_event(SwarmEvent::ChunkStored {
                        bytes: blob.len() as u64,
                        done_chunks,
                        active_peers,
                    });
                }
                Err(e) => {
                    // Corrupt or unverifiable chunk: drop this peer, retry elsewhere.
                    drop_reason = Some(format!("chunk verification failed: {e}"));
                    requeue = true;
                }
            },
            Ok(None) => {
                // Peer does not have this chunk; try another peer for it.
                missing_on.entry(hash.clone()).or_default().insert(pi);
                outcome.retries += 1;
                requeue = true;
            }
            Err(e) => {
                // Timeout / disconnect / protocol error: drop the slow or dead
                // peer and continue with the remaining peers.
                drop_reason = Some(format!("{e}"));
                requeue = true;
            }
        }

        if let Some(reason) = drop_reason {
            outcome.retries += 1;
            if alive[pi] {
                alive[pi] = false;
                active_peers = alive.iter().filter(|b| **b).count();
                let peer_name = peers[pi].peer_name.clone();
                outcome.peers_dropped.push((pi, reason.clone()));
                on_event(SwarmEvent::PeerDropped {
                    peer_name,
                    reason,
                    active_peers,
                });
            }
        }
        if requeue {
            queue.push_back(hash);
        }
    }

    outcome.peers_used = delivered.iter().filter(|b| **b).count();
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    struct Fixture {
        _dir: tempfile::TempDir,
        manifest: Manifest,
        store: ChunkStore,
        key: FolderKey,
        data: Vec<u8>,
        /// blobs[peer][chunk_hash] = valid encrypted blob
        blobs: Vec<HashMap<String, Vec<u8>>>,
    }

    fn fixture(chunks_target: usize, preseed: usize) -> Fixture {
        let chunk_size = 1024usize;
        let data: Vec<u8> = (0..(chunks_target * chunk_size - 100) as u32)
            .map(|i| (i % 251) as u8)
            .collect();
        let manifest = tide_core::chunker::manifest_from_bytes(&data, chunk_size);
        let key = FolderKey::generate();
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().join("chunks"));
        let mut blob_map: HashMap<String, Vec<u8>> = HashMap::new();
        for (hash, plain) in manifest.chunks.iter().zip(data.chunks(chunk_size)) {
            let blob = key.encrypt_chunk(plain, hash).unwrap();
            blob_map.insert(hash.clone(), blob);
        }
        for h in manifest.chunks.iter().take(preseed) {
            let blob = &blob_map[h];
            store.put_encrypted_verified(h, blob, &key).unwrap();
        }
        let blobs = vec![blob_map.clone(), blob_map];
        Fixture {
            _dir: dir,
            manifest,
            store,
            key,
            data,
            blobs,
        }
    }

    fn peers(n: usize) -> Vec<SwarmPeer> {
        (0..n)
            .map(|i| SwarmPeer {
                peer_id: format!("peer-{i}"),
                peer_name: format!("node-{i}"),
            })
            .collect()
    }

    fn limits() -> SwarmLimits {
        SwarmLimits {
            max_peers: 4,
            chunks_per_peer: 4,
            max_inflight: 16,
            chunk_timeout_ms: 500,
        }
    }

    fn assemble(f: &Fixture) -> Vec<u8> {
        let out = f._dir.path().join("out.bin");
        tide_core::chunker::write_file_from_chunks(&out, &f.manifest, |_, h| {
            f.store.get_plaintext(h, &f.key)
        })
        .unwrap();
        std::fs::read(&out).unwrap()
    }

    #[test]
    fn parallel_enabled_thresholds() {
        let mut l = limits();
        assert!(l.parallel_enabled());
        for (mp, cpp, mi) in [
            (1usize, 4usize, 16usize),
            (0, 4, 16),
            (4, 1, 16),
            (4, 0, 16),
            (4, 4, 1),
            (4, 4, 0),
        ] {
            l.max_peers = mp;
            l.chunks_per_peer = cpp;
            l.max_inflight = mi;
            assert!(
                !l.parallel_enabled(),
                "expected sequential for {mp}/{cpp}/{mi}"
            );
        }
    }

    #[tokio::test]
    async fn splits_missing_chunks_across_two_peers_with_resume() {
        let f = fixture(12, 5);
        let total = f.manifest.chunks.len();
        let preseeded = 5;
        let blobs = Arc::new(f.blobs.clone());
        let requested: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        let req2 = requested.clone();
        let fetch = move |pi: usize, hash: String| {
            let blobs = blobs.clone();
            let req = req2.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                *req.lock().unwrap().entry(hash.clone()).or_default() += 1;
                Ok(blobs[pi].get(&hash).cloned())
            }
        };
        let outcome = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            fetch,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(outcome.total_chunks, total);
        assert_eq!(outcome.fetched_chunks, total - preseeded);
        assert_eq!(outcome.peers_used, 2, "both peers should deliver chunks");
        assert!(outcome.peers_dropped.is_empty());
        // Chunks already in the store were never requested (resume).
        let req = requested.lock().unwrap();
        assert_eq!(req.len(), total - preseeded);
        for h in f.manifest.chunks.iter().take(preseeded) {
            assert!(!req.contains_key(h), "pre-seeded chunk was requested");
        }
        // Every missing chunk was requested exactly once.
        assert!(req.values().all(|n| *n == 1));
        // The assembled file is byte-identical (hash verification passed).
        assert_eq!(assemble(&f), f.data);
    }

    #[tokio::test]
    async fn corrupt_chunk_drops_peer_and_retries_on_other() {
        let f = fixture(8, 0);
        let total = f.manifest.chunks.len();
        let mut bad = f.blobs[1].clone();
        for blob in bad.values_mut() {
            let last = blob.len() - 1;
            blob[last] ^= 0xff; // corrupt the AEAD tag
        }
        // Peer 0 always serves corrupt data, peer 1 serves valid data.
        let blobs = Arc::new(vec![bad, f.blobs[1].clone()]);
        let fetch = move |pi: usize, hash: String| {
            let blobs = blobs.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                Ok(blobs[pi].get(&hash).cloned())
            }
        };
        let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let ev2 = events.clone();
        let outcome = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            fetch,
            move |ev| match ev {
                SwarmEvent::PeerDropped { reason, .. } => {
                    ev2.lock().unwrap().push(format!("dropped: {reason}"));
                }
                SwarmEvent::ChunkStored { done_chunks, .. } => {
                    ev2.lock().unwrap().push(format!("stored {done_chunks}"));
                }
                SwarmEvent::ActivePeers(_) => {}
            },
        )
        .await
        .unwrap();
        assert_eq!(outcome.fetched_chunks, total);
        assert_eq!(outcome.peers_dropped.len(), 1);
        assert_eq!(outcome.peers_dropped[0].0, 0);
        let ev = events.lock().unwrap();
        assert!(ev
            .iter()
            .any(|s| s.starts_with("dropped: chunk verification failed")));
        assert_eq!(assemble(&f), f.data);
    }

    #[tokio::test]
    async fn missing_chunk_falls_back_to_other_peer() {
        let f = fixture(6, 0);
        let total = f.manifest.chunks.len();
        let blobs = Arc::new(f.blobs[1].clone());
        // Peer 0 knows none of the chunks; peer 1 has all of them.
        let fetch = move |pi: usize, hash: String| {
            let blobs = blobs.clone();
            async move {
                if pi == 0 {
                    Ok(None)
                } else {
                    Ok(blobs.get(&hash).cloned())
                }
            }
        };
        let outcome = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            fetch,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(outcome.fetched_chunks, total);
        assert!(outcome.retries > 0);
        // A peer that merely lacks a chunk is not dropped.
        assert!(outcome.peers_dropped.is_empty());
        assert_eq!(outcome.peers_used, 1);
        assert_eq!(assemble(&f), f.data);
    }

    #[tokio::test]
    async fn slow_failing_peer_is_dropped_and_other_finishes() {
        let f = fixture(10, 0);
        let total = f.manifest.chunks.len();
        let blobs = Arc::new(f.blobs[1].clone());
        let peer0_calls = Arc::new(AtomicUsize::new(0));
        let calls = peer0_calls.clone();
        let fetch = move |pi: usize, hash: String| {
            let blobs = blobs.clone();
            let calls = calls.clone();
            async move {
                if pi == 0 {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // Simulate a request timeout from a slow peer.
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    Err(TideError::protocol("request timed out"))
                } else {
                    Ok(blobs.get(&hash).cloned())
                }
            }
        };
        let outcome = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            fetch,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(outcome.fetched_chunks, total);
        assert_eq!(outcome.peers_dropped.len(), 1);
        assert_eq!(outcome.peers_dropped[0].0, 0);
        assert!(outcome.peers_dropped[0].1.contains("timed out"));
        assert!(peer0_calls.load(Ordering::SeqCst) >= 1);
        assert_eq!(assemble(&f), f.data);
    }

    #[tokio::test]
    async fn fails_when_no_peer_has_the_chunk() {
        let f = fixture(3, 0);
        let fetch =
            |_pi: usize, _hash: String| async move { Ok::<Option<Vec<u8>>, TideError>(None) };
        let err = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            fetch,
            |_| {},
        )
        .await
        .unwrap_err();
        assert!(format!("{err}").contains("no peer has chunk"));
    }
}
