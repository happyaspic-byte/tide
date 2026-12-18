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
        if path.is_file() {
            return Ok(());
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension(format!("tmp-{:016x}", rand_u64()));
        fs::write(&tmp, data)?;
        match fs::rename(&tmp, &path) {
            Ok(()) => Ok(()),
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                if path.is_file() {
                    Ok(())
                } else {
                    Err(e.into())
                }
            }
        }
    }

    /// Encrypt and store a plaintext chunk (no-op if already present).
    pub fn put_plaintext(&self, hash: &str, plaintext: &[u8], key: &FolderKey) -> Result<()> {
        if self.has(hash) {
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
