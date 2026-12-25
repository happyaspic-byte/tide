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
type InflightChunk = (usize, usize, ChunkFetchResult);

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
    /// Bound the outstanding payload even for extreme local settings.
    fn window(&self, peers: usize, chunk_size: usize) -> usize {
        self.max_inflight
            .min(peers.saturating_mul(self.chunks_per_peer))
            .min((64 * 1024 * 1024) / chunk_size.max(1))
            .clamp(1, 64)
    }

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
    // Borrow manifest keys instead of cloning every hash into a second set.
    let mut freq = HashMap::<&str, usize>::new();
    let mut queue = VecDeque::new();
    let mut remaining_positions = 0usize;
    for (index, h) in manifest.chunks.iter().enumerate() {
        let count = freq.entry(h.as_str()).or_default();
        if *count == 0 {
            queue.push_back(index);
        }
        *count += 1;
    }
    for _ in 0..queue.len() {
        let index = queue.pop_front().expect("one pass over unique hashes");
        let hash = manifest.chunks[index].as_str();
        if !store.has_verified(hash, folder_key)? {
            remaining_positions += freq[hash];
            queue.push_back(index);
        }
    }

    let per_peer = limits.chunks_per_peer.max(1);
    let max_peers = peers.len().min(limits.max_peers.max(1));
    let peers = &peers[..max_peers];
    let max_inflight = limits.window(max_peers, manifest.chunk_size as usize);

    let mut outcome = SwarmOutcome {
        total_chunks,
        ..Default::default()
    };
    if queue.is_empty() || peers.is_empty() {
        return Ok(outcome);
    }

    let mut alive: Vec<bool> = vec![true; peers.len()];
    let mut delivered: Vec<bool> = vec![false; peers.len()];
    // Each outstanding manifest index belongs to exactly one peer. Keep
    // its abort handle through both bandwidth pacing and the wire request.
    let mut peer_inflight: Vec<HashMap<usize, tokio::task::AbortHandle>> =
        (0..peers.len()).map(|_| HashMap::new()).collect();
    let mut missing_on: HashMap<usize, HashSet<usize>> = HashMap::new();
    let mut inflight: JoinSet<InflightChunk> = JoinSet::new();
    let mut active_peers = peers.len();
    on_event(SwarmEvent::ActivePeers(active_peers));

    let fetch = Arc::new(fetch);

    loop {
        // Fill the pipeline: give the next queued chunk to the least-busy
        // eligible peer that still has capacity.
        while inflight.len() < max_inflight {
            let Some(&index) = queue.front() else {
                break;
            };
            let mut pick: Option<usize> = None;
            for i in 0..peers.len() {
                if !alive[i] || peer_inflight[i].len() >= per_peer {
                    continue;
                }
                if missing_on
                    .get(&index)
                    .map(|s| s.contains(&i))
                    .unwrap_or(false)
                {
                    continue;
                }
                match pick {
                    Some(p) if peer_inflight[p].len() <= peer_inflight[i].len() => {}
                    _ => pick = Some(i),
                }
            }
            let Some(pi) = pick else {
                let any_alive_eligible = (0..peers.len()).any(|i| {
                    alive[i]
                        && !missing_on
                            .get(&index)
                            .map(|s| s.contains(&i))
                            .unwrap_or(false)
                });
                if !any_alive_eligible {
                    let hash = &manifest.chunks[index];
                    return Err(TideError::protocol(format!(
                        "no peer has chunk {hash} ({} peer(s) tried)",
                        peers.len()
                    )));
                }
                // Every eligible peer is at its per-peer capacity; wait.
                break;
            };
            queue.pop_front();
            let fetch2 = fetch.clone();
            let hash = manifest.chunks[index].clone();
            let handle = inflight.spawn(async move {
                let res = fetch2(pi, hash).await;
                (pi, index, res)
            });
            peer_inflight[pi].insert(index, handle);
        }

        let joined = match inflight.join_next().await {
            Some(Err(e)) if e.is_cancelled() => continue,
            Some(j) => j,
            None => {
                if queue.is_empty() {
                    break;
                }
                return Err(TideError::protocol("no peer available to fetch chunks"));
            }
        };
        let (pi, index, res) =
            joined.map_err(|e| TideError::protocol(format!("chunk fetch task failed: {e}")))?;
        // An already-completed sibling can win the race with abort. Its
        // index was requeued at drop time, so discard even a valid reply.
        if peer_inflight[pi].remove(&index).is_none() {
            continue;
        }

        let hash = &manifest.chunks[index];
        let mut requeue = false;
        let mut drop_reason: Option<String> = None;
        match res {
            Ok(Some(blob)) => match store.put_encrypted_verified(hash, &blob, folder_key) {
                Ok(()) => {
                    outcome.fetched_chunks += 1;
                    outcome.bytes_received += blob.len() as u64;
                    delivered[pi] = true;
                    let n = freq[hash.as_str()];
                    remaining_positions = remaining_positions.saturating_sub(n);
                    let done_chunks = total_chunks - remaining_positions;
                    on_event(SwarmEvent::ChunkStored {
                        bytes: blob.len() as u64,
                        done_chunks,
                        active_peers,
                    });
                }
                Err(e @ (TideError::Crypto(_) | TideError::Corrupt(_))) => {
                    drop_reason = Some(format!("chunk verification failed: {e}"));
                    requeue = true;
                }
                // Another peer cannot fix a local write or sync failure.
                Err(e) => return Err(e),
            },
            Ok(None) => {
                // Peer does not have this chunk; try another peer for it.
                missing_on.entry(index).or_default().insert(pi);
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
            alive[pi] = false;
            active_peers -= 1;
            outcome.retries += 1 + peer_inflight[pi].len();
            for (pending, handle) in peer_inflight[pi].drain() {
                handle.abort();
                queue.push_back(pending);
            }
            outcome.peers_dropped.push((pi, reason.clone()));
            on_event(SwarmEvent::PeerDropped {
                peer_name: peers[pi].peer_name.clone(),
                reason,
                active_peers,
            });
        }
        if requeue {
            queue.push_back(index);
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

    #[tokio::test]
    async fn local_store_failure_preserves_io_error_without_dropping_or_retrying_peers() {
        let f = fixture(1, 0);
        let root = f.store.root().to_owned();
        let blobs = Arc::new(f.blobs);
        let replies = blobs.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let calls = attempts.clone();
        let mut events = Vec::new();
        let err = fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits(),
            move |pi, hash| {
                calls.fetch_add(1, Ordering::SeqCst);
                // Block persistence only after the initial presence check, even as root.
                std::fs::write(&root, b"not a directory").unwrap();
                let blob = replies[pi][&hash].clone();
                async move { Ok(Some(blob)) }
            },
            |event| events.push(event),
        )
        .await
        .unwrap_err();

        let TideError::Io(io) = err else {
            panic!("expected local I/O error, got {err:?}");
        };
        let hash = &f.manifest.chunks[0];
        let Err(TideError::Io(expected)) =
            f.store
                .put_encrypted_verified(hash, &blobs[0][hash], &f.key)
        else {
            panic!("blocked store must produce an I/O error");
        };
        assert_eq!(io.kind(), expected.kind());
        assert_eq!(io.raw_os_error(), expected.raw_os_error());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert!(matches!(events.as_slice(), [SwarmEvent::ActivePeers(2)]));
    }

    #[tokio::test]
    async fn per_peer_and_total_limits_hold_during_refills() {
        let f = fixture(12, 0);
        let counts = Arc::new(Mutex::new(([0usize; 2], 0usize)));
        let observed = counts.clone();
        let blobs = Arc::new(f.blobs);
        let fetch = move |pi: usize, hash: String| {
            let counts = counts.clone();
            let blobs = blobs.clone();
            async move {
                {
                    let mut state = counts.lock().unwrap();
                    state.0[pi] += 1;
                    assert!(state.0[pi] <= 2);
                    state.1 = state.1.max(state.0.iter().sum());
                }
                tokio::task::yield_now().await;
                counts.lock().unwrap().0[pi] -= 1;
                Ok(blobs[pi].get(&hash).cloned())
            }
        };
        let limits = SwarmLimits {
            chunks_per_peer: 2,
            max_inflight: 3,
            ..limits()
        };
        fetch_chunks_swarm(
            &f.manifest,
            &f.store,
            &f.key,
            &peers(2),
            &limits,
            fetch,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(observed.lock().unwrap().1, 3);
    }

    #[test]
    fn extreme_configuration_still_bounds_buffered_blobs() {
        let limits = SwarmLimits {
            max_inflight: usize::MAX,
            chunks_per_peer: usize::MAX,
            ..limits()
        };
        assert_eq!(limits.window(2, 4 * 1024 * 1024), 16);
        assert_eq!(limits.window(2, 1024), 64);
        assert_eq!(self::limits().window(2, 1024), 8);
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
    async fn dropping_peer_cancels_pacing_and_queued_downloads_and_retries_once() {
        let f = fixture(6, 0);
        let failed = f.manifest.chunks[0].clone();
        let blobs = Arc::new(f.blobs[1].clone());
        let served = Arc::new(Mutex::new(HashSet::new()));
        let requests = served.clone();
        let bandwidth = Arc::new(crate::bandwidth::Bandwidth::default());
        let ready = Arc::new(tokio::sync::Barrier::new(3));
        let fetch = move |pi: usize, hash: String| {
            let bandwidth = bandwidth.clone();
            let ready = ready.clone();
            let requests = requests.clone();
            let blobs = blobs.clone();
            let fail = hash == failed;
            async move {
                let config = tide_core::config::NodeConfig {
                    download_limit_bps: 1,
                    ..Default::default()
                };
                if pi == 0 {
                    if fail {
                        ready.wait().await;
                        return Err(TideError::protocol("disconnect"));
                    }
                    // Poll both siblings into the limiter before allowing the
                    // failure: one owns the turn, the other waits in the FIFO.
                    let wait = bandwidth.download(&config, 1024);
                    tokio::pin!(wait);
                    tokio::select! {
                        biased;
                        _ = &mut wait => panic!("download escaped pacing"),
                        _ = ready.wait() => {}
                    }
                    wait.await;
                    panic!("dropped peer issued another request");
                }
                bandwidth.download(&config, 0).await;
                assert!(requests.lock().unwrap().insert(hash.clone()));
                Ok(blobs.get(&hash).cloned())
            }
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            fetch_chunks_swarm(
                &f.manifest,
                &f.store,
                &f.key,
                &peers(2),
                &limits(),
                fetch,
                |_| {},
            ),
        )
        .await
        .expect("cancelled downloads held the limiter")
        .unwrap();
        assert_eq!(outcome.retries, 3);
        assert_eq!(outcome.peers_dropped.len(), 1);
        assert_eq!(outcome.fetched_chunks, 6);
        assert_eq!(served.lock().unwrap().len(), 6);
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
