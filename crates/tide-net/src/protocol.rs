//! Peer wire protocol: length-prefixed bincode frames over the TLS stream.
//!
//! After the TLS handshake both sides exchange a signed `Hello` / `HelloAck`
//! that binds the TLS certificate's ed25519 key to the device id and a random
//! nonce. Everything after that is `Wire` frames.

use serde::{Deserialize, Serialize};
use tide_core::chunker::Manifest;
use tide_core::db::Entry;
use tide_core::error::{Result, TideError};
use tide_core::identity::{verify_signature, Identity};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL_VERSION: u16 = 1;
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntryWire {
    pub path: String,
    pub file_hash: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub version: u64,
    pub device_id: String,
    pub deleted: bool,
    pub synced_hash: Option<String>,
}

impl From<&Entry> for EntryWire {
    fn from(e: &Entry) -> Self {
        Self {
            path: e.path.clone(),
            file_hash: e.file_hash.clone(),
            size: e.size,
            mtime_ms: e.mtime_ms,
            version: e.version,
            device_id: e.device_id.clone(),
            deleted: e.deleted,
            synced_hash: e.synced_hash.clone(),
        }
    }
}

impl From<&EntryWire> for Entry {
    fn from(e: &EntryWire) -> Self {
        Self {
            path: e.path.clone(),
            file_hash: e.file_hash.clone(),
            size: e.size,
            mtime_ms: e.mtime_ms,
            version: e.version,
            device_id: e.device_id.clone(),
            deleted: e.deleted,
            synced_hash: e.synced_hash.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InviteClaim {
    pub invite_id: String,
    pub token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub version: u16,
    pub device_id: String,
    pub device_name: String,
    pub nonce: [u8; 32],
    pub listen_addr: Option<String>,
    pub folders: Vec<String>,
    pub invite: Option<InviteClaim>,
    pub signature: Vec<u8>,
}

fn hello_bytes(nonce: &[u8; 32], device_id: &str, device_name: &str) -> Vec<u8> {
    let mut v = b"tide-v1-hello|".to_vec();
    v.extend_from_slice(nonce);
    v.push(b'|');
    v.extend_from_slice(device_id.as_bytes());
    v.push(b'|');
    v.extend_from_slice(device_name.as_bytes());
    v
}

impl Hello {
    pub fn new(identity: &Identity, device_name: &str, folders: Vec<String>) -> Self {
        let nonce: [u8; 32] = rand_bytes();
        let device_id = identity.device_id();
        let signature = identity.sign(&hello_bytes(&nonce, &device_id, device_name));
        Self {
            version: PROTOCOL_VERSION,
            device_id,
            device_name: device_name.to_string(),
            nonce,
            listen_addr: None,
            folders,
            invite: None,
            signature,
        }
    }

    pub fn verify_signature(&self) -> bool {
        match tide_core::identity::parse_device_id(&self.device_id) {
            Ok(pk) => verify_signature(
                &pk,
                &hello_bytes(&self.nonce, &self.device_id, &self.device_name),
                &self.signature,
            ),
            Err(_) => false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HelloAck {
    pub version: u16,
    pub device_id: String,
    pub device_name: String,
    pub nonce: [u8; 32],
    pub echo_nonce: [u8; 32],
    pub shared_folders: Vec<String>,
    pub signature: Vec<u8>,
}

fn ack_bytes(echo_nonce: &[u8; 32], device_id: &str, device_name: &str) -> Vec<u8> {
    let mut v = b"tide-v1-helloack|".to_vec();
    v.extend_from_slice(echo_nonce);
    v.push(b'|');
    v.extend_from_slice(device_id.as_bytes());
    v.push(b'|');
    v.extend_from_slice(device_name.as_bytes());
    v
}

impl HelloAck {
    pub fn new(
        identity: &Identity,
        device_name: &str,
        echo_nonce: [u8; 32],
        shared_folders: Vec<String>,
    ) -> Self {
        let device_id = identity.device_id();
        let signature = identity.sign(&ack_bytes(&echo_nonce, &device_id, device_name));
        Self {
            version: PROTOCOL_VERSION,
            device_id,
            device_name: device_name.to_string(),
            nonce: rand_bytes(),
            echo_nonce,
            shared_folders,
            signature,
        }
    }

    pub fn verify_signature(&self) -> bool {
        match tide_core::identity::parse_device_id(&self.device_id) {
            Ok(pk) => verify_signature(
                &pk,
                &ack_bytes(&self.echo_nonce, &self.device_id, &self.device_name),
                &self.signature,
            ),
            Err(_) => false,
        }
    }
}

fn rand_bytes() -> [u8; 32] {
    use rand::RngCore;
    let mut b = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut b);
    b
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireWriteRequest {
    pub id: String,
    pub folder_id: String,
    pub path: String,
    pub device_id: String,
    pub device_name: String,
    pub ts: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireWriteDecision {
    pub id: String,
    pub folder_id: String,
    pub approved: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Wire {
    Hello(Hello),
    HelloAck(HelloAck),
    HelloReject {
        reason: String,
    },
    /// A batch of upserts and tombstones. Absence from a batch never means deletion.
    Entries {
        folder_id: String,
        entries: Vec<EntryWire>,
    },
    /// Something changed locally; ask the peer to re-send entries.
    ChangeNotify {
        folder_id: Option<String>,
    },
    NeedManifest {
        req_id: u64,
        folder_id: String,
        file_hash: String,
    },
    Manifest {
        req_id: u64,
        manifest: Option<Manifest>,
    },
    NeedChunk {
        req_id: u64,
        folder_id: String,
        chunk_hash: String,
    },
    /// Encrypted chunk blob (nonce || ciphertext || tag).
    Chunk {
        req_id: u64,
        data: Option<Vec<u8>>,
    },
    WriteRequest(WireWriteRequest),
    WriteDecision(WireWriteDecision),
    Ping,
    Pong,
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, msg: &Wire) -> Result<()> {
    let bytes = bincode::serialize(msg)
        .map_err(|e| TideError::protocol(format!("serialize frame: {e}")))?;
    if bytes.len() > MAX_FRAME_LEN {
        return Err(TideError::protocol(format!(
            "frame too large: {} bytes",
            bytes.len()
        )));
    }
    w.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    w.write_all(&bytes).await?;
    w.flush().await?;
    Ok(())
}

/// Read one frame. Returns `Ok(None)` on clean EOF.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<Wire>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_LEN {
        return Err(TideError::protocol(format!("invalid frame length {len}")));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    let msg: Wire = bincode::deserialize(&buf)
        .map_err(|e| TideError::protocol(format!("deserialize frame: {e}")))?;
    Ok(Some(msg))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_roundtrip() {
        let (mut a, mut b) = tokio::io::duplex(64 * 1024);
        let id = Identity::generate();
        let hello = Hello::new(&id, "node-a", vec!["f1".into(), "f2".into()]);
        assert!(hello.verify_signature());
        let writer = tokio::spawn(async move {
            write_frame(&mut a, &Wire::Hello(hello)).await.unwrap();
            write_frame(
                &mut a,
                &Wire::Chunk {
                    req_id: 7,
                    data: Some(vec![1, 2, 3, 4]),
                },
            )
            .await
            .unwrap();
            write_frame(&mut a, &Wire::Ping).await.unwrap();
        });
        match read_frame(&mut b).await.unwrap().unwrap() {
            Wire::Hello(h) => {
                assert_eq!(h.device_name, "node-a");
                assert!(h.verify_signature());
            }
            other => panic!("unexpected {other:?}"),
        }
        match read_frame(&mut b).await.unwrap().unwrap() {
            Wire::Chunk { req_id, data } => {
                assert_eq!(req_id, 7);
                assert_eq!(data.unwrap(), vec![1, 2, 3, 4]);
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            read_frame(&mut b).await.unwrap().unwrap(),
            Wire::Ping
        ));
        assert!(read_frame(&mut b).await.unwrap().is_none());
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn hello_tamper_rejected() {
        let id = Identity::generate();
        let mut hello = Hello::new(&id, "node-a", vec![]);
        hello.device_name = "evil".into();
        assert!(!hello.verify_signature());
        let ack = HelloAck::new(&id, "node-a", [1u8; 32], vec![]);
        assert!(ack.verify_signature());
        let mut ack2 = ack.clone();
        ack2.echo_nonce = [2u8; 32];
        assert!(!ack2.verify_signature());
    }
}
