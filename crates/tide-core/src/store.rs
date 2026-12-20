//! Per-folder encrypted chunk store.
//!
//! Chunks are stored content-addressed under `<root>/<first2>/<hash>` as
//! encrypted blobs (`nonce || ciphertext || tag`). Files are written atomically
//! (temp file + rename) so a crash never leaves a corrupt chunk behind.

use std::fs;
use std::path::{Path, PathBuf};

use crate::crypto::FolderKey;
use crate::error::{Result, TideError};

#[derive(Clone, Debug)]
pub struct ChunkStore {
    root: PathBuf,
}

impl ChunkStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn path_for(&self, hash: &str) -> PathBuf {
        let prefix = if hash.len() >= 2 { &hash[..2] } else { "xx" };
        self.root.join(prefix).join(hash)
    }

    pub fn has(&self, hash: &str) -> bool {
        self.path_for(hash).is_file()
    }

    /// A file's presence alone is insufficient to resume a transfer. A
    /// damaged local blob is replaceable, while I/O errors must be reported.
    pub fn has_verified(&self, hash: &str, key: &FolderKey) -> Result<bool> {
        if !self.has(hash) {
            return Ok(false);
        }
        match self.get_plaintext(hash, key) {
            Ok(_) => Ok(true),
            Err(TideError::Corrupt(_) | TideError::Crypto(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub fn count(&self) -> usize {
        let mut n = 0;
        if let Ok(dirs) = fs::read_dir(&self.root) {
            for d in dirs.flatten() {
                if let Ok(files) = fs::read_dir(d.path()) {
                    n += files.flatten().filter(|f| f.path().is_file()).count();
                }
            }
        }
        n
    }

    fn write_atomic(&self, hash: &str, data: &[u8]) -> Result<()> {
        let path = self.path_for(hash);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension(format!("tmp-{:016x}", rand_u64()));
        if let Err(e) = fs::write(&tmp, data).and_then(|_| fs::rename(&tmp, &path)) {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        Ok(())
    }

    /// Reuse verified chunks and repair damaged ones from the source file.
    pub fn put_plaintext(&self, hash: &str, plaintext: &[u8], key: &FolderKey) -> Result<()> {
        if self.has_verified(hash, key)? {
            return Ok(());
        }
        let blob = key.encrypt_chunk(plaintext, hash)?;
        self.write_atomic(hash, &blob)
    }

    /// Store an encrypted blob received from a peer after verifying it
    /// decrypts to a plaintext whose BLAKE3 hash equals `hash`.
    pub fn put_encrypted_verified(&self, hash: &str, blob: &[u8], key: &FolderKey) -> Result<()> {
        let plain = key.decrypt_chunk(blob, hash)?;
        let got = crate::crypto::blake3_hex(&plain);
        if got != hash {
            return Err(TideError::corrupt(format!(
                "received chunk content hash mismatch: expected {hash}, got {got}"
            )));
        }
        self.write_atomic(hash, blob)
    }

    /// Read the encrypted blob of a chunk (what the network serves).
    pub fn get_encrypted(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let p = self.path_for(hash);
        match fs::read(&p) {
            Ok(d) => Ok(Some(d)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Decrypt and verify a stored chunk, returning the plaintext.
    pub fn get_plaintext(&self, hash: &str, key: &FolderKey) -> Result<Vec<u8>> {
        let blob = self
            .get_encrypted(hash)?
            .ok_or_else(|| TideError::Corrupt(format!("chunk missing: {hash}")))?;
        let plain = key.decrypt_chunk(&blob, hash)?;
        let got = crate::crypto::blake3_hex(&plain);
        if got != hash {
            return Err(TideError::corrupt(format!(
                "stored chunk hash mismatch: expected {hash}, got {got}"
            )));
        }
        Ok(plain)
    }
}

fn rand_u64() -> u64 {
    use rand::RngCore;
    rand::rngs::OsRng.next_u64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_scan_repairs_a_damaged_cached_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let key = FolderKey::generate();
        let data = b"intact original";
        let hash = crate::crypto::blake3_hex(data);
        store.put_plaintext(&hash, data, &key).unwrap();
        fs::write(store.path_for(&hash), b"damaged").unwrap();
        store.put_plaintext(&hash, data, &key).unwrap();
        assert_eq!(store.get_plaintext(&hash, &key).unwrap(), data);
    }
}
