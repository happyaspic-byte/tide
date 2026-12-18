//! Device identity: an ed25519 keypair that identifies this device.
//!
//! The public key (hex, 64 chars) is the device id. The 32-byte seed is stored
//! in `<data_dir>/identity.key` with mode 0600 and is never committed or synced.

use std::fs;
use std::io::Write;
use std::path::Path;

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::rngs::OsRng;

use crate::error::{Result, TideError};

#[derive(Clone)]
pub struct Identity {
    signing: SigningKey,
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("device_id", &self.device_id())
            .finish()
    }
}

impl Identity {
    pub fn generate() -> Self {
        Self {
            signing: SigningKey::generate(&mut OsRng),
        }
    }

    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self {
            signing: SigningKey::from_bytes(seed),
        }
    }

    pub fn seed(&self) -> [u8; 32] {
        self.signing.to_bytes()
    }

    pub fn verifying_key(&self) -> VerifyingKey {
        self.signing.verifying_key()
    }

    pub fn public_key_bytes(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

    /// Hex-encoded ed25519 public key. This is the device id.
    pub fn device_id(&self) -> String {
        hex::encode(self.public_key_bytes())
    }

    /// Short display form (first 8 bytes as hex).
    pub fn short_id(&self) -> String {
        self.device_id().chars().take(16).collect()
    }

    pub fn sign(&self, msg: &[u8]) -> Vec<u8> {
        self.signing.sign(msg).to_bytes().to_vec()
    }

    /// PKCS#8 DER encoding of the private key, used to build the self-signed TLS cert.
    pub fn pkcs8_der(&self) -> Vec<u8> {
        use ed25519_dalek::pkcs8::EncodePrivateKey;
        self.signing
            .to_pkcs8_der()
            .expect("ed25519 pkcs8 encoding")
            .as_bytes()
            .to_vec()
    }

    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            let text = fs::read_to_string(path)?;
            let hex_seed = text.trim();
            let bytes = hex::decode(hex_seed)
                .map_err(|e| TideError::Corrupt(format!("identity.key: {e}")))?;
            let seed: [u8; 32] = bytes
                .try_into()
                .map_err(|_| TideError::Corrupt("identity.key: wrong length".into()))?;
            return Ok(Self::from_seed(&seed));
        }
        let id = Self::generate();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        save_secret(path, hex::encode(id.seed()).as_bytes())?;
        Ok(id)
    }
}

#[cfg(unix)]
fn save_secret(path: &Path, data: &[u8]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(data)?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn save_secret(path: &Path, data: &[u8]) -> Result<()> {
    let mut f = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    f.write_all(data)?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    Ok(())
}

/// Verify an ed25519 signature made by `public_key_bytes` over `msg`.
pub fn verify_signature(public_key_bytes: &[u8; 32], msg: &[u8], sig: &[u8]) -> bool {
    let Ok(sig_bytes): std::result::Result<[u8; 64], _> = sig.try_into() else {
        return false;
    };
    let Ok(vk) = VerifyingKey::from_bytes(public_key_bytes) else {
        return false;
    };
    vk.verify(msg, &Signature::from_bytes(&sig_bytes)).is_ok()
}

/// Parse a hex device id into raw key bytes.
pub fn parse_device_id(device_id: &str) -> Result<[u8; 32]> {
    let bytes = hex::decode(device_id)
        .map_err(|_| TideError::InvalidInput("device id is not hex".into()))?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| TideError::InvalidInput("device id must be 32 bytes".into()))?;
    Ok(arr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_verify_roundtrip() {
        let id = Identity::generate();
        let sig = id.sign(b"hello");
        assert!(verify_signature(&id.public_key_bytes(), b"hello", &sig));
        assert!(!verify_signature(&id.public_key_bytes(), b"hell0", &sig));
        let other = Identity::generate();
        assert!(!verify_signature(&other.public_key_bytes(), b"hello", &sig));
    }

    #[test]
    fn load_or_create_persists() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("identity.key");
        let a = Identity::load_or_create(&p).unwrap();
        let b = Identity::load_or_create(&p).unwrap();
        assert_eq!(a.device_id(), b.device_id());
        assert_eq!(a.device_id().len(), 64);
    }

    #[test]
    fn pkcs8_der_is_contiguous() {
        let id = Identity::generate();
        let der = id.pkcs8_der();
        assert!(!der.is_empty());
        assert!(der.starts_with(&[0x30]));
    }
}
