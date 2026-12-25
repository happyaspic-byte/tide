//! Per-folder encrypted chunk store.
//!
//! Chunks are stored content-addressed under `<root>/<first2>/<hash>` as
//! encrypted blobs (`nonce || ciphertext || tag`). Files are written atomically
//! (sync a same-directory temporary file, then rename it over the destination).

use std::fs;
use std::io::{self, Write};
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

    fn path_for(&self, hash: &str) -> Result<PathBuf> {
        if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TideError::input("invalid chunk hash"));
        }
        Ok(self.root.join(&hash[..2]).join(hash))
    }

    /// Best-effort presence hint only. Use `has_verified` for storage decisions.
    pub fn has(&self, hash: &str) -> bool {
        self.path_for(hash).is_ok_and(|p| p.is_file())
    }

    /// A file's presence alone is insufficient to resume a transfer. A
    /// damaged local blob is replaceable, while I/O errors must be reported.
    pub fn has_verified(&self, hash: &str, key: &FolderKey) -> Result<bool> {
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
                    n += files
                        .flatten()
                        .filter(|f| f.file_name().len() == 64 && f.path().is_file())
                        .count();
                }
            }
        }
        n
    }

    fn write_atomic(
        &self,
        hash: &str,
        write: impl FnOnce(&mut fs::File) -> io::Result<()>,
    ) -> Result<()> {
        let path = self.path_for(hash)?;
        let parent = path.parent().expect("chunk path includes a shard");
        fs::create_dir_all(parent)?;
        let tmp = path.with_extension(format!("tmp-{:016x}", rand_u64()));
        // Only remove a temporary file we actually created.
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        // Delayed allocation can report ENOSPC only at sync, not write.
        let staged = write(&mut file).and_then(|_| file.sync_all());
        drop(file);
        if let Err(e) = staged.and_then(|_| fs::rename(&tmp, &path)) {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        Ok(())
    }

    /// Reuse verified chunks and repair damaged ones from the source file.
    pub fn put_plaintext(&self, hash: &str, plaintext: &[u8], key: &FolderKey) -> Result<()> {
        if crate::crypto::blake3_hex(plaintext) != hash {
            return Err(TideError::corrupt("plaintext chunk hash mismatch"));
        }
        if self.has_verified(hash, key)? {
            return Ok(());
        }
        let blob = key.encrypt_chunk(plaintext, hash)?;
        self.write_atomic(hash, |file| file.write_all(&blob))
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
        if self.has_verified(hash, key)? {
            return Ok(());
        }
        self.write_atomic(hash, |file| file.write_all(blob))
    }

    /// Read the encrypted blob of a chunk (what the network serves).
    pub fn get_encrypted(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let p = self.path_for(hash)?;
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
        fs::write(store.path_for(&hash).unwrap(), b"damaged").unwrap();
        store.put_plaintext(&hash, data, &key).unwrap();
        assert_eq!(store.get_plaintext(&hash, &key).unwrap(), data);
    }

    #[test]
    fn disk_full_never_publishes_partial_data_or_loses_a_good_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let key = FolderKey::generate();
        let data = b"intact original";
        let hash = crate::crypto::blake3_hex(data);
        let path = store.path_for(&hash).unwrap();
        for existing in [false, true] {
            if existing {
                store.put_plaintext(&hash, data, &key).unwrap();
            }
            let before = store.get_encrypted(&hash).unwrap();
            let result = store.write_atomic(&hash, |file| {
                file.write_all(b"partial")?;
                assert_eq!(store.get_encrypted(&hash).unwrap(), before);
                assert_eq!(store.count(), usize::from(existing));
                Err(io::ErrorKind::StorageFull.into())
            });
            assert!(
                matches!(result, Err(TideError::Io(e)) if e.kind() == io::ErrorKind::StorageFull)
            );
            assert_eq!(store.get_encrypted(&hash).unwrap(), before);
            assert_eq!(store.has_verified(&hash, &key).unwrap(), existing);
            let entries = fs::read_dir(path.parent().unwrap()).unwrap();
            assert_eq!(entries.count(), usize::from(existing));
        }
    }

    #[test]
    fn failed_rename_cleans_staging_file_without_removing_destination() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let hash = crate::crypto::blake3_hex(b"chunk");
        let path = store.path_for(&hash).unwrap();
        fs::create_dir_all(&path).unwrap();
        let result = store.write_atomic(&hash, |file| file.write_all(b"blob"));
        assert!(matches!(result, Err(TideError::Io(_))));
        assert!(path.is_dir());
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
    }

    #[test]
    fn storage_errors_are_not_cache_misses_or_repair_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let key = FolderKey::generate();
        let data = b"chunk";
        let hash = crate::crypto::blake3_hex(data);
        let path = store.path_for(&hash).unwrap();
        fs::create_dir_all(&path).unwrap();
        assert!(matches!(
            store.has_verified(&hash, &key),
            Err(TideError::Io(_))
        ));
        let blob = key.encrypt_chunk(data, &hash).unwrap();
        assert!(matches!(
            store.put_plaintext(&hash, data, &key),
            Err(TideError::Io(_))
        ));
        assert!(matches!(
            store.put_encrypted_verified(&hash, &blob, &key),
            Err(TideError::Io(_))
        ));
        assert!(path.is_dir());
    }

    #[test]
    fn invalid_replacements_do_not_change_good_data() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let key = FolderKey::generate();
        let data = b"original";
        let hash = crate::crypto::blake3_hex(data);
        assert!(store.put_plaintext(&hash, b"wrong", &key).is_err());
        assert!(!store.has(&hash));
        store.put_plaintext(&hash, data, &key).unwrap();
        assert!(store.put_plaintext(&hash, b"wrong", &key).is_err());
        assert!(store.put_encrypted_verified(&hash, b"bad", &key).is_err());
        assert_eq!(store.get_plaintext(&hash, &key).unwrap(), data);
    }

    #[test]
    fn peer_blob_repairs_corrupt_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        let key = FolderKey::generate();
        let data = b"original";
        let hash = crate::crypto::blake3_hex(data);
        let blob = key.encrypt_chunk(data, &hash).unwrap();
        store.put_encrypted_verified(&hash, &blob, &key).unwrap();
        fs::write(store.path_for(&hash).unwrap(), b"broken").unwrap();
        assert!(!store.has_verified(&hash, &key).unwrap());
        store.put_encrypted_verified(&hash, &blob, &key).unwrap();
        assert_eq!(store.get_plaintext(&hash, &key).unwrap(), data);
    }

    #[test]
    fn invalid_hashes_never_become_paths() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::new(dir.path().to_owned());
        for hash in ["../outside", "aé", ""] {
            assert!(matches!(
                store.get_encrypted(hash),
                Err(TideError::InvalidInput(_))
            ));
            assert!(!store.has(hash));
        }
    }
}
