//! Content encryption with the per-folder key.
//!
//! Every chunk is encrypted with ChaCha20-Poly1305 using the folder key. The
//! nonce is derived deterministically from the (plaintext) chunk hash, which
//! makes the ciphertext content-addressed: the same plaintext chunk under the
//! same folder key always yields the same bytes, so chunk de-duplication and
//! resumable transfers work naturally.
//!
//! KNOWN LIMITATION (accepted for the MVP, TODO for phase 2): deriving the
//! nonce from the plaintext hash means identical plaintext chunks under the
//! same folder key always produce identical ciphertext. That leaks which
//! files share a block (and lets someone who guesses candidate plaintexts test
//! for their presence) to anyone who can read the chunk store. Different
//! folder keys cannot be compared. Planned fix: a random per-chunk nonce
//! stored alongside the ciphertext (giving up cross-file dedup) or a keyed
//! PRF for dedup. Not changed in this MVP.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rand::RngCore;

use crate::error::{Result, TideError};

const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;

/// BLAKE3 hash of `bytes` as lowercase hex.
pub fn blake3_hex(bytes: &[u8]) -> String {
    hex::encode(blake3::hash(bytes).as_bytes())
}

/// Derive a 12-byte nonce for a chunk from its hash string.
///
/// TODO(phase 2): see the module docs — deterministic plaintext-hash nonces
/// reveal identical chunks; replace with random nonces when dedup is revisited.
fn nonce_for(chunk_hash_hex: &str) -> [u8; NONCE_LEN] {
    let h = blake3::hash(format!("tide-chunk-nonce-v1:{chunk_hash_hex}").as_bytes());
    let mut n = [0u8; NONCE_LEN];
    n.copy_from_slice(&h.as_bytes()[..NONCE_LEN]);
    n
}

/// A 256-bit symmetric folder key. Shared via invite links; never leaves the
/// device in plaintext.
#[derive(Clone, Copy)]
pub struct FolderKey(pub [u8; 32]);

impl std::fmt::Debug for FolderKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FolderKey(<redacted>)")
    }
}

impl FolderKey {
    pub fn generate() -> Self {
        let mut k = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut k);
        Self(k)
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn to_base64(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.0)
    }

    pub fn from_base64(s: &str) -> Result<Self> {
        let bytes = URL_SAFE_NO_PAD
            .decode(s.trim())
            .map_err(|e| TideError::crypto(format!("folder key base64: {e}")))?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| TideError::crypto("folder key must be 32 bytes"))?;
        Ok(Self(arr))
    }

    /// Encrypt one chunk. Output: `nonce (12) || ciphertext || tag (16)`.
    pub fn encrypt_chunk(&self, plaintext: &[u8], chunk_hash_hex: &str) -> Result<Vec<u8>> {
        let cipher = ChaCha20Poly1305::new((&self.0).into());
        let nonce_bytes = nonce_for(chunk_hash_hex);
        let ct = cipher
            .encrypt(Nonce::from_slice(&nonce_bytes), plaintext)
            .map_err(|_| TideError::crypto("chunk encryption failed"))?;
        let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    /// Decrypt a chunk blob produced by [`FolderKey::encrypt_chunk`].
    pub fn decrypt_chunk(&self, blob: &[u8], chunk_hash_hex: &str) -> Result<Vec<u8>> {
        if blob.len() < NONCE_LEN + TAG_LEN {
            return Err(TideError::crypto("chunk blob too short"));
        }
        let (nonce_bytes, ct) = blob.split_at(NONCE_LEN);
        if nonce_bytes != nonce_for(chunk_hash_hex) {
            return Err(TideError::crypto(
                "chunk nonce mismatch (wrong folder key?)",
            ));
        }
        let cipher = ChaCha20Poly1305::new((&self.0).into());
        cipher
            .decrypt(Nonce::from_slice(nonce_bytes), ct)
            .map_err(|_| {
                TideError::crypto("chunk decryption failed (wrong folder key or corrupt chunk)")
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypt_decrypt_roundtrip_and_wrong_key() {
        let key = FolderKey::generate();
        let data = b"the quick brown fox jumps over the lazy dog";
        let hash = blake3_hex(data);
        let blob = key.encrypt_chunk(data, &hash).unwrap();
        assert_ne!(&blob[12..], &data[..]);
        let back = key.decrypt_chunk(&blob, &hash).unwrap();
        assert_eq!(back, data);

        let other = FolderKey::generate();
        assert!(other.decrypt_chunk(&blob, &hash).is_err());

        // tampering fails
        let mut bad = blob.clone();
        bad[20] ^= 0x01;
        assert!(key.decrypt_chunk(&bad, &hash).is_err());
    }

    #[test]
    fn key_base64_roundtrip() {
        let k = FolderKey::generate();
        let s = k.to_base64();
        let k2 = FolderKey::from_base64(&s).unwrap();
        assert_eq!(k.0, k2.0);
    }
}
