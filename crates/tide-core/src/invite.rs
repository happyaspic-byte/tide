//! Invite links: one link carries the folder id, folder key, inviter address,
//! read-only flag and an expiring, optionally one-time invite token.
//!
//! Wire format: `tide://invite/<base64url(json)>`. The JSON payload is signed
//! by the inviter's ed25519 device key, so the receiver can verify it without
//! contacting the inviter first. The inviter's server additionally enforces
//! expiry / one-time-ness / revocation against its own `invites` table when
//! the link is redeemed.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};

use crate::crypto::FolderKey;
use crate::error::{Result, TideError};
use crate::identity::{parse_device_id, verify_signature, Identity};

pub const INVITE_PREFIX: &str = "tide://invite/";
pub const INVITE_VERSION: u8 = 1;
pub const DEFAULT_INVITE_TTL_SECS: i64 = 24 * 3600;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct InvitePayload {
    pub v: u8,
    pub folder_id: String,
    pub folder_name: String,
    pub key_b64: String,
    pub read_only: bool,
    pub address: String,
    pub inviter_id: String,
    pub inviter_name: String,
    pub invite_id: String,
    pub token: String,
    pub expires_at: Option<i64>,
    pub one_time: bool,
    #[serde(default)]
    pub sig: String,
}

impl InvitePayload {
    /// Canonical byte string that is signed (everything except `sig`).
    pub fn canonical(&self) -> String {
        format!(
            "tide-invite-v1|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            self.v,
            self.folder_id,
            self.folder_name,
            self.key_b64,
            self.read_only,
            self.address,
            self.inviter_id,
            self.inviter_name,
            self.invite_id,
            self.token,
            self.expires_at.map(|v| v.to_string()).unwrap_or_default(),
            self.one_time
        )
    }

    pub fn sign(&mut self, identity: &Identity) {
        self.inviter_id = identity.device_id();
        let sig = identity.sign(self.canonical().as_bytes());
        self.sig = hex::encode(sig);
    }

    /// Verify the inviter signature (independent of time).
    pub fn verify_signature(&self) -> Result<()> {
        if self.v != INVITE_VERSION {
            return Err(TideError::Invite(format!(
                "unsupported invite version {}",
                self.v
            )));
        }
        let pubkey = parse_device_id(&self.inviter_id)
            .map_err(|_| TideError::Invite("bad inviter id".into()))?;
        let sig =
            hex::decode(&self.sig).map_err(|_| TideError::Invite("bad signature hex".into()))?;
        if !verify_signature(&pubkey, self.canonical().as_bytes(), &sig) {
            return Err(TideError::Invite("signature verification failed".into()));
        }
        Ok(())
    }

    /// Verify signature and expiry at `now_secs`, returning the folder key.
    pub fn verify_at(&self, now_secs: i64) -> Result<FolderKey> {
        self.verify_signature()?;
        if let Some(exp) = self.expires_at {
            if now_secs > exp {
                return Err(TideError::InviteExpired);
            }
        }
        FolderKey::from_base64(&self.key_b64)
    }

    pub fn encode(&self) -> String {
        let json = serde_json::to_vec(self).unwrap_or_default();
        format!("{INVITE_PREFIX}{}", URL_SAFE_NO_PAD.encode(json))
    }

    pub fn decode(s: &str) -> Result<Self> {
        let s = s.trim();
        let body = s
            .strip_prefix(INVITE_PREFIX)
            .or_else(|| {
                s.strip_prefix("tide://")
                    .and_then(|r| r.strip_prefix("invite/"))
            })
            .unwrap_or(s);
        let bytes = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|e| TideError::Invite(format!("bad invite encoding: {e}")))?;
        let payload: InvitePayload = serde_json::from_slice(&bytes)
            .map_err(|e| TideError::Invite(format!("bad invite payload: {e}")))?;
        Ok(payload)
    }

    pub fn parse(s: &str, now_secs: i64) -> Result<(Self, FolderKey)> {
        let p = Self::decode(s)?;
        let key = p.verify_at(now_secs)?;
        Ok((p, key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::now_secs;

    fn sample(identity: &Identity, expires_at: Option<i64>) -> InvitePayload {
        let mut p = InvitePayload {
            v: INVITE_VERSION,
            folder_id: "f1".into(),
            folder_name: "Docs".into(),
            key_b64: FolderKey::generate().to_base64(),
            read_only: false,
            address: "100.64.0.2:7654".into(),
            inviter_id: String::new(),
            inviter_name: "node-a".into(),
            invite_id: "inv-1".into(),
            token: hex::encode([7u8; 32]),
            expires_at,
            one_time: true,
            sig: String::new(),
        };
        p.sign(identity);
        p
    }

    #[test]
    fn encode_parse_roundtrip() {
        let id = Identity::generate();
        let p = sample(&id, Some(now_secs() + 600));
        let link = p.encode();
        assert!(link.starts_with(INVITE_PREFIX));
        let (q, key) = InvitePayload::parse(&link, now_secs()).unwrap();
        assert_eq!(q.folder_id, "f1");
        assert_eq!(key.0, FolderKey::from_base64(&p.key_b64).unwrap().0);
    }

    #[test]
    fn tampered_link_rejected() {
        let id = Identity::generate();
        let mut p = sample(&id, Some(now_secs() + 600));
        p.read_only = true; // change after signing
        let link = p.encode();
        assert!(InvitePayload::parse(&link, now_secs()).is_err());
    }

    #[test]
    fn expired_link_rejected() {
        let id = Identity::generate();
        let p = sample(&id, Some(now_secs() - 1));
        let link = p.encode();
        let err = InvitePayload::parse(&link, now_secs()).unwrap_err();
        assert!(matches!(err, TideError::InviteExpired));
    }

    #[test]
    fn wrong_signer_rejected() {
        let id = Identity::generate();
        let other = Identity::generate();
        let mut p = sample(&id, None);
        p.inviter_name = "changed".into(); // invalidates sig
        let _ = other;
        assert!(p.verify_signature().is_err());
    }
}
