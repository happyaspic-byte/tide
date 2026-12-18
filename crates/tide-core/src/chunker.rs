//! File chunking and manifests.
//!
//! A file is split into fixed-size chunks (default 256 KiB). Each chunk is
//! identified by the BLAKE3 hash of its plaintext. The file hash is a BLAKE3
//! hash over the file size and the ordered list of chunk hashes (a small
//! Merkle-style root). A [`Manifest`] carries everything needed to verify and
//! reassemble the file chunk by chunk.

use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::crypto::FolderKey;
use crate::error::{Result, TideError};
use crate::store::ChunkStore;

pub const DEFAULT_CHUNK_SIZE: usize = 256 * 1024;
pub const MIN_CHUNK_SIZE: usize = 1024;
pub const MAX_CHUNK_SIZE: usize = 4 * 1024 * 1024;
pub const MAX_CHUNKS: usize = 1_000_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub file_hash: String,
    pub size: u64,
    pub chunk_size: u32,
    pub chunks: Vec<String>,
}

impl Manifest {
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }
}

/// Compute the file hash from the chunk list and total size.
pub fn hash_manifest(size: u64, chunks: &[String]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"tide-file-v1");
    hasher.update(&size.to_le_bytes());
    hasher.update(&(chunks.len() as u64).to_le_bytes());
    for c in chunks {
        hasher.update(&(c.len() as u64).to_le_bytes());
        hasher.update(c.as_bytes());
    }
    hex::encode(hasher.finalize().as_bytes())
}

/// Build a manifest for an in-memory buffer (no chunk store writes).
pub fn manifest_from_bytes(data: &[u8], chunk_size: usize) -> Manifest {
    let chunk_size = chunk_size.clamp(MIN_CHUNK_SIZE, MAX_CHUNK_SIZE);
    let mut chunks = Vec::new();
    for part in data.chunks(chunk_size) {
        chunks.push(crate::crypto::blake3_hex(part));
    }
    let file_hash = hash_manifest(data.len() as u64, &chunks);
    Manifest {
        file_hash,
        size: data.len() as u64,
        chunk_size: chunk_size as u32,
        chunks,
    }
}

/// Read a file, split it into chunks, encrypt each chunk into `store` (if
/// provided) and return its manifest.
///
/// `store`/`key` are optional so the function can also be used for pure hashing.
pub fn scan_file(
    path: &Path,
    chunk_size: usize,
    store: Option<(&ChunkStore, &FolderKey)>,
) -> Result<Manifest> {
    let chunk_size = chunk_size.clamp(MIN_CHUNK_SIZE, MAX_CHUNK_SIZE);
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; chunk_size];
    let mut chunks: Vec<String> = Vec::new();
    let mut total: u64 = 0;
    loop {
        let mut filled = 0usize;
        while filled < chunk_size {
            let n = file.read(&mut buf[filled..])?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        if filled == 0 {
            break;
        }
        let data = &buf[..filled];
        total += filled as u64;
        let hash = crate::crypto::blake3_hex(data);
        if let Some((store, key)) = store {
            store.put_plaintext(&hash, data, key)?;
        }
        chunks.push(hash);
        if chunks.len() > MAX_CHUNKS {
            return Err(TideError::input("file has too many chunks"));
        }
        if filled < chunk_size {
            break;
        }
    }
    let file_hash = hash_manifest(total, &chunks);
    Ok(Manifest {
        file_hash,
        size: total,
        chunk_size: chunk_size as u32,
        chunks,
    })
}

/// Validate structural limits of a manifest received from a peer.
pub fn validate_manifest(m: &Manifest) -> Result<()> {
    if (m.chunk_size as usize) < MIN_CHUNK_SIZE || (m.chunk_size as usize) > MAX_CHUNK_SIZE {
        return Err(TideError::corrupt("manifest chunk_size out of range"));
    }
    if m.chunks.len() > MAX_CHUNKS {
        return Err(TideError::corrupt("manifest has too many chunks"));
    }
    let expected_chunks = if m.size == 0 {
        0usize
    } else {
        m.size.div_ceil(m.chunk_size as u64) as usize
    };
    if expected_chunks != m.chunks.len() {
        return Err(TideError::corrupt(
            "manifest chunk count does not match size",
        ));
    }
    for c in &m.chunks {
        if c.len() != 64 || !c.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TideError::corrupt("manifest chunk hash is not b3 hex"));
        }
    }
    if hash_manifest(m.size, &m.chunks) != m.file_hash {
        return Err(TideError::corrupt("manifest file_hash mismatch"));
    }
    Ok(())
}

/// Reassemble a file from chunk plaintexts, writing it to `out`.
/// Calls `fetch(index, chunk_hash)` for every chunk in order.
pub fn write_file_from_chunks<F>(out: &Path, manifest: &Manifest, mut fetch: F) -> Result<()>
where
    F: FnMut(usize, &str) -> Result<Vec<u8>>,
{
    validate_manifest(manifest)?;
    let mut f = File::create(out)?;
    let mut written: u64 = 0;
    for (i, hash) in manifest.chunks.iter().enumerate() {
        let data = fetch(i, hash)?;
        let got_hash = crate::crypto::blake3_hex(&data);
        if &got_hash != hash {
            return Err(TideError::corrupt(format!(
                "chunk {i} hash mismatch: expected {hash}, got {got_hash}"
            )));
        }
        written += data.len() as u64;
        f.write_all(&data)?;
    }
    if written != manifest.size {
        return Err(TideError::corrupt(format!(
            "reassembled size {written} != manifest size {}",
            manifest.size
        )));
    }
    f.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::FolderKey;

    #[test]
    fn chunk_manifest_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().join("chunks"));
        let key = FolderKey::generate();
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let p = dir.path().join("f.bin");
        std::fs::write(&p, &data).unwrap();
        let m = scan_file(&p, 4096, Some((&store, &key))).unwrap();
        assert_eq!(m.size, data.len() as u64);
        assert_eq!(m.chunks.len(), 25);
        validate_manifest(&m).unwrap();

        let out = dir.path().join("out.bin");
        write_file_from_chunks(&out, &m, |_, h| store.get_plaintext(h, &key)).unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), data);
    }

    #[test]
    fn empty_file_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("empty");
        std::fs::write(&p, b"").unwrap();
        let m = scan_file(&p, 4096, None).unwrap();
        assert_eq!(m.size, 0);
        assert!(m.chunks.is_empty());
        validate_manifest(&m).unwrap();
        assert_eq!(m, manifest_from_bytes(&[], 4096));
    }

    #[test]
    fn manifest_tamper_detected() {
        let mut m = manifest_from_bytes(b"hello world", 4096);
        validate_manifest(&m).unwrap();
        m.size += 1;
        assert!(validate_manifest(&m).is_err());
        let mut m2 = manifest_from_bytes(b"hello world", 4096);
        m2.chunks = vec!["00".repeat(32)];
        assert!(validate_manifest(&m2).is_err());
    }
}
