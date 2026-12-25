//! Peer wire protocol: length-prefixed bincode frames over the TLS stream.
//!
//! After the TLS handshake both sides exchange a signed `Hello` / `HelloAck`
//! that binds the TLS certificate's ed25519 key to the device id and a random
//! nonce. Everything after that is `Wire` frames.

use serde::{Deserialize, Serialize};
use tide_core::chunker::{self, Manifest};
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
    // Keep v1's fixed entry layout. Frames carry clocks after the entire batch.
    #[serde(skip)]
    pub ancestry: tide_core::db::Ancestry,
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
            ancestry: e.ancestry.clone(),
        }
    }
}

impl From<Entry> for EntryWire {
    fn from(e: Entry) -> Self {
        Self {
            path: e.path,
            file_hash: e.file_hash,
            size: e.size,
            mtime_ms: e.mtime_ms,
            version: e.version,
            device_id: e.device_id,
            deleted: e.deleted,
            synced_hash: e.synced_hash,
            ancestry: e.ancestry,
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
            ancestry: e.ancestry.clone(),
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
    // Encoded as v1 Ping/Pong with optional trailers by write_frame. A probe
    // has no next token. A first page has no previous token.
    IndexPing {
        folder_id: String,
        previous: Option<[u8; 32]>,
        next: Option<[u8; 32]>,
    },
    IndexPong([u8; 32]),
    // Offset zero advertises paging via a v1 NeedManifest trailer. Only send
    // nonzero offsets after receiving a ManifestPage from this peer.
    NeedManifestPage {
        req_id: u64,
        folder_id: String,
        file_hash: String,
        offset: u32,
    },
    ManifestPage {
        req_id: u64,
        page: ManifestPage,
    },
}

// v1 fixed-width bincode: tag, request ID, Some, file hash string, size,
// chunk size, vector length, then a length and 64 hex bytes per hash.
pub fn needs_manifest_pages(m: &Manifest) -> bool {
    const HEADER: usize = 4 + 8 + 1 + 8 + 64 + 8 + 4 + 8;
    m.chunks.len() > (MAX_FRAME_LEN - HEADER) / (8 + 64)
}

const PAGE_CHUNKS: usize = 16_384;

/// Fixed-size pages except for the tail. Offsets count hashes, not bytes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ManifestPage {
    file_hash: [u8; 32],
    size: u64,
    chunk_size: u32,
    total: u32,
    offset: u32,
    hashes: Vec<u8>,
}

impl ManifestPage {
    pub fn new(m: &Manifest, offset: u32) -> Result<Self> {
        let start = offset as usize;
        if m.chunks.len() > chunker::MAX_CHUNKS
            || start >= m.chunks.len()
            || !start.is_multiple_of(PAGE_CHUNKS)
        {
            return Err(TideError::protocol("invalid manifest page range"));
        }
        let chunks = &m.chunks[start..m.chunks.len().min(start + PAGE_CHUNKS)];
        let mut file_hash = [0; 32];
        hex::decode_to_slice(&m.file_hash, &mut file_hash)
            .map_err(|_| TideError::corrupt("invalid manifest hash"))?;
        let mut hashes = vec![0; chunks.len() * 32];
        for (hash, out) in chunks.iter().zip(hashes.as_chunks_mut::<32>().0) {
            hex::decode_to_slice(hash, out)
                .map_err(|_| TideError::corrupt("invalid manifest chunk hash"))?;
        }
        Ok(Self {
            file_hash,
            size: m.size,
            chunk_size: m.chunk_size,
            total: m.chunks.len() as u32,
            offset,
            hashes,
        })
    }

    pub fn is_last(&self) -> bool {
        self.offset as usize + self.hashes.len() / 32 == self.total as usize
    }

    /// Append only the expected page. The caller must validate the completed root.
    pub fn append_to(&self, m: &mut Manifest) -> Result<bool> {
        let start = m.chunks.len();
        let total = self.total as usize;
        if total > chunker::MAX_CHUNKS
            || start >= total
            || start != self.offset as usize
            || !start.is_multiple_of(PAGE_CHUNKS)
            || self.hashes.len() != (total - start).min(PAGE_CHUNKS) * 32
            || self.size != m.size
            || hex::encode(self.file_hash) != m.file_hash
            || (start != 0 && self.chunk_size != m.chunk_size)
            || !(chunker::MIN_CHUNK_SIZE..=chunker::MAX_CHUNK_SIZE)
                .contains(&(self.chunk_size as usize))
            || self.size.div_ceil(self.chunk_size as u64) != self.total as u64
        {
            return Err(TideError::protocol("invalid or out-of-order manifest page"));
        }
        m.chunk_size = self.chunk_size;
        m.chunks
            .extend(self.hashes.as_chunks::<32>().0.iter().map(hex::encode));
        Ok(m.chunks.len() == total)
    }
}

const ANCESTRY_TRAILER: &[u8] = b"tide-ancestry-1";
const INDEX_TRAILER: &[u8] = b"tide-index-1";
const MANIFEST_TRAILER: &[u8] = b"tide-manifest-pages-1";

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, msg: &Wire) -> Result<()> {
    // v1 bincode::deserialize ignores trailing bytes within the length prefix.
    // A plain Pong grants flow control only, never permission to skip rows.
    let base = match msg {
        Wire::IndexPing { .. } => &Wire::Ping,
        Wire::IndexPong(_) => &Wire::Pong,
        Wire::NeedManifestPage {
            req_id,
            folder_id,
            file_hash,
            offset: 0,
        } => &Wire::NeedManifest {
            req_id: *req_id,
            folder_id: folder_id.clone(),
            file_hash: file_hash.clone(),
        },
        _ => msg,
    };
    let mut bytes = bincode::serialize(base)
        .map_err(|e| TideError::protocol(format!("serialize frame: {e}")))?;
    if matches!(msg, Wire::NeedManifestPage { offset: 0, .. }) {
        bytes.extend_from_slice(MANIFEST_TRAILER);
    } else if matches!(msg, Wire::IndexPing { .. } | Wire::IndexPong(_)) {
        bytes.extend_from_slice(INDEX_TRAILER);
        bincode::serialize_into(&mut bytes, msg)
            .map_err(|e| TideError::protocol(format!("serialize index trailer: {e}")))?;
    }
    if let Wire::Entries { entries, .. } = msg {
        if entries.iter().any(|e| !e.ancestry.is_empty()) {
            bytes.extend_from_slice(ANCESTRY_TRAILER);
            for entry in entries {
                bincode::serialize_into(&mut bytes, &entry.ancestry)
                    .map_err(|e| TideError::protocol(format!("serialize ancestry: {e}")))?;
            }
        }
    }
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
    let mut msg: Wire = bincode::deserialize(&buf)
        .map_err(|e| TideError::protocol(format!("deserialize frame: {e}")))?;
    if matches!(msg, Wire::Entries { .. }) {
        let end = bincode::serialized_size(&msg)
            .map_err(|e| TideError::protocol(format!("measure entries: {e}")))?
            as usize;
        if let (Wire::Entries { entries, .. }, Some(mut rest)) =
            (&mut msg, buf[end..].strip_prefix(ANCESTRY_TRAILER))
        {
            for entry in entries {
                // Check for duplicate keys before advancing by the decoded
                // map size. Never trust a row count to index the frame.
                let count: u64 = bincode::deserialize(rest)
                    .map_err(|e| TideError::protocol(format!("read ancestry count: {e}")))?;
                entry.ancestry = bincode::deserialize(rest)
                    .map_err(|e| TideError::protocol(format!("deserialize ancestry: {e}")))?;
                if entry.ancestry.len() as u64 != count
                    || entry.ancestry.values().any(|&v| v > entry.version)
                {
                    return Err(TideError::protocol("invalid ancestry"));
                }
                let size = bincode::serialized_size(&entry.ancestry)
                    .map_err(|e| TideError::protocol(format!("measure ancestry: {e}")))?;
                rest = &rest[size as usize..];
            }
            if !rest.is_empty() {
                return Err(TideError::protocol("unexpected ancestry data"));
            }
        }
    }
    if let Wire::NeedManifest {
        req_id,
        folder_id,
        file_hash,
    } = msg
    {
        // Check the exact extension boundary, not a suffix inside either string.
        // v1 encodes the tag, request ID and two fixed-width string lengths.
        let end = 4 + 8 + 8 + folder_id.len() + 8 + file_hash.len();
        return Ok(Some(if buf.get(end..) == Some(MANIFEST_TRAILER) {
            Wire::NeedManifestPage {
                req_id,
                folder_id,
                file_hash,
                offset: 0,
            }
        } else {
            Wire::NeedManifest {
                req_id,
                folder_id,
                file_hash,
            }
        }));
    }
    if matches!(msg, Wire::Ping | Wire::Pong) {
        // Unit enum variants consist solely of the v1 fixed-width u32 tag.
        if let Some(extra) = buf[4..].strip_prefix(INDEX_TRAILER) {
            match (&msg, bincode::deserialize::<Wire>(extra)) {
                (Wire::Ping, Ok(ext @ Wire::IndexPing { .. }))
                | (Wire::Pong, Ok(ext @ Wire::IndexPong(_))) => return Ok(Some(ext)),
                _ => {} // Unknown extension: ordinary v1 barrier.
            }
        }
    }
    Ok(Some(msg))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn v1_entries_stay_aligned_with_and_without_ancestry() {
        let mut first = EntryWire {
            path: "one".into(),
            file_hash: "12".repeat(32),
            size: 1,
            mtime_ms: 0,
            version: 3,
            device_id: "ab".repeat(32),
            deleted: false,
            synced_hash: None,
            ancestry: Default::default(),
        };
        let mut second = first.clone();
        second.path = "two".into();
        first.ancestry.insert("cd".repeat(32), 2);
        let batch = Wire::Entries {
            folder_id: "f".into(),
            entries: vec![first.clone(), second.clone()],
        };
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &batch).await.unwrap();
        let legacy: Wire = bincode::deserialize(&bytes[4..]).unwrap();
        let Wire::Entries { entries, .. } = legacy else {
            panic!()
        };
        assert!(entries[0].ancestry.is_empty());
        assert_eq!(entries[1], second);
        let Some(Wire::Entries { entries, .. }) = read_frame(&mut &bytes[..]).await.unwrap() else {
            panic!()
        };
        assert_eq!(entries, [first, second.clone()]);
        let old = bincode::serialize(&batch).unwrap();
        let mut frame = (old.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&old);
        let Some(Wire::Entries { entries, .. }) = read_frame(&mut &frame[..]).await.unwrap() else {
            panic!()
        };
        assert!(entries[0].ancestry.is_empty());
        assert_eq!(entries[1], second);
    }
    #[tokio::test]
    async fn manifest_capability_is_optional_and_outside_v1_fields() {
        let hash = "ab".repeat(32);
        let request = Wire::NeedManifestPage {
            req_id: 7,
            folder_id: "folder".into(),
            file_hash: hash.clone(),
            offset: 0,
        };
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &request).await.unwrap();
        assert!(matches!(
            bincode::deserialize::<Wire>(&bytes[4..]).unwrap(),
            Wire::NeedManifest { req_id: 7, folder_id, file_hash }
                if folder_id == "folder" && file_hash == hash
        ));
        assert!(matches!(
            read_frame(&mut bytes.as_slice()).await.unwrap(),
            Some(Wire::NeedManifestPage {
                req_id: 7,
                offset: 0,
                ..
            })
        ));
        *bytes.last_mut().unwrap() ^= 1;
        assert!(matches!(
            read_frame(&mut bytes.as_slice()).await.unwrap(),
            Some(Wire::NeedManifest { req_id: 7, .. })
        ));
    }

    #[tokio::test]
    async fn manifest_pages_roundtrip_100_gib_with_bounded_binary_frames() {
        let size = 100_u64 << 30;
        let chunks: Vec<_> = (0..409_600).map(|i| format!("{i:064x}")).collect();
        let source = Manifest {
            file_hash: chunker::hash_manifest(size, &chunks),
            size,
            chunk_size: chunker::DEFAULT_CHUNK_SIZE as u32,
            chunks,
        };
        assert!(needs_manifest_pages(&source));
        let mut received = Manifest {
            file_hash: source.file_hash.clone(),
            size,
            chunk_size: 0,
            chunks: Vec::new(),
        };
        loop {
            let offset = received.chunks.len() as u32;
            let page = ManifestPage::new(&source, offset).unwrap();
            let mut bytes = Vec::new();
            write_frame(&mut bytes, &Wire::ManifestPage { req_id: 1, page })
                .await
                .unwrap();
            assert!(bytes.len() <= PAGE_CHUNKS * 32 + 128);
            let Some(Wire::ManifestPage { page, .. }) =
                read_frame(&mut bytes.as_slice()).await.unwrap()
            else {
                panic!("missing manifest page");
            };
            if page.append_to(&mut received).unwrap() {
                break;
            }
        }
        chunker::validate_manifest(&received).unwrap();
        assert!(received == source);
    }

    #[test]
    fn manifest_page_rejects_bad_order_limits_and_corruption() {
        let source = chunker::manifest_from_bytes(b"test", 1024);
        assert!(!needs_manifest_pages(&source));
        let mut target = source.clone();
        target.chunks.clear();
        let mut page = ManifestPage::new(&source, 0).unwrap();
        page.offset = 1;
        assert!(page.append_to(&mut target).is_err());
        page.offset = 0;
        page.total = chunker::MAX_CHUNKS as u32 + 1;
        assert!(page.append_to(&mut target).is_err());
        page.total = 1;
        page.hashes.pop();
        assert!(page.append_to(&mut target).is_err());
        page.hashes.push(0);
        page.hashes[0] ^= 1;
        assert!(page.append_to(&mut target).unwrap());
        assert!(chunker::validate_manifest(&target).is_err());
    }

    #[tokio::test]
    async fn index_barriers_are_legacy_ping_pong_and_keep_frame_alignment() {
        let mut bytes = Vec::new();
        write_frame(
            &mut bytes,
            &Wire::IndexPing {
                folder_id: "f".into(),
                previous: None,
                next: Some([1; 32]),
            },
        )
        .await
        .unwrap();
        write_frame(&mut bytes, &Wire::IndexPong([1; 32]))
            .await
            .unwrap();
        let mut legacy = bytes.as_slice();
        for ping in [true, false] {
            let len = legacy.read_u32().await.unwrap() as usize;
            let msg: Wire = bincode::deserialize(&legacy[..len]).unwrap();
            assert!(matches!(
                (ping, msg),
                (true, Wire::Ping) | (false, Wire::Pong)
            ));
            legacy = &legacy[len..];
        }
        assert!(legacy.is_empty());
        let mut reader = bytes.as_slice();
        assert!(matches!(read_frame(&mut reader).await.unwrap(),
            Some(Wire::IndexPing { next: Some(t), .. }) if t == [1; 32]));
        assert!(matches!(read_frame(&mut reader).await.unwrap(),
            Some(Wire::IndexPong(t)) if t == [1; 32]));
    }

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
