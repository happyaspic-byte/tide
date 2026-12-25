//! The sync node: owns identity, database, folders, sessions and background tasks.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tide_core::chunker::Manifest;
use tide_core::config::NodeConfig;
use tide_core::crypto::FolderKey;
use tide_core::db::{
    Db, Entry, EventRecord, Folder, FolderPeer, InviteRecord, PeerRecord, TrashRecord,
    VersionRecord, WriteRequest,
};
use tide_core::error::{Result, TideError};
use tide_core::identity::Identity;
use tide_core::invite::{InvitePayload, DEFAULT_INVITE_TTL_SECS, INVITE_VERSION};
use tide_core::store::ChunkStore;
use tide_core::{now_ms, now_secs};
use tide_net::discovery::DiscoveredPeer;
use tide_net::protocol::Wire;
use tokio::sync::{oneshot, watch, Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

use crate::scan::DeletePolicy;
use crate::util::{default_device_name, random_hex};

#[derive(Clone)]
pub struct Node {
    pub(crate) inner: Arc<NodeInner>,
}

pub(crate) struct NodeInner {
    // Retain the OS lock for the lifetime of all writers, including blocking tasks.
    _data_lock: std::fs::File,
    pub config: NodeConfig,
    pub bandwidth: crate::bandwidth::Bandwidth,
    pub upload_slots: Arc<tokio::sync::Semaphore>,
    pub identity: Identity,
    pub device_name: String,
    pub db: Mutex<Db>,
    pub folders_root: PathBuf,
    pub trash_dir: PathBuf,
    pub epoch: AtomicU64,
    pub transfers: Mutex<HashMap<String, TransferInfo>>,
    pub sessions: Mutex<HashMap<String, SessionRegistryEntry>>,
    runtime: tokio::runtime::Handle,
    registration: AsyncMutex<()>,
    pub scan_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    ignore_fingerprints: Mutex<HashMap<String, [u8; 32]>>,
    pub listen_addr: Mutex<Option<SocketAddr>>,
    pub api_addr: Mutex<Option<SocketAddr>>,
    pub discovery: Mutex<DiscoverySnapshot>,
    pub extra_addresses: Mutex<HashSet<String>>,
    pub dialing: Mutex<HashMap<String, usize>>,
    pub dial_cooldown: Mutex<HashMap<String, i64>>,
    pub stats: Stats,
    pub shutdown: watch::Sender<bool>,
    pub tls_acceptor: TlsAcceptor,
    pub tls_client_config: Arc<rustls::ClientConfig>,
    pub conn_seq: AtomicU64,
    pub bg_tasks: Mutex<Vec<JoinHandle<()>>>,
    pub watchers: Mutex<HashMap<String, oneshot::Sender<()>>>,
}

#[derive(Default)]
pub(crate) struct Stats {
    pub chunks_served: AtomicU64,
    pub chunks_received: AtomicU64,
    pub bytes_served: AtomicU64,
    pub bytes_received: AtomicU64,
    pub index_entries_sent: AtomicU64,
    pub index_batches_sent: AtomicU64,
    pub files_examined: AtomicU64,
    pub full_scans: AtomicU64,
    pub incremental_scans: AtomicU64,
    pub sessions_total: AtomicU64,
}

pub(crate) struct SessionRegistryEntry {
    pub conn_id: u64,
    pub peer_id: String,
    pub peer_name: String,
    pub canonical: bool,
    /// Replacing this registry entry wakes the previous session, even when
    /// its writer is full or its sync loop is waiting on a file.
    pub _cancel_on_drop: oneshot::Sender<()>,
    pub io: Arc<crate::session::SessionIo>,
    pub connected_addr: Option<String>,
    pub shared_folders: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct TransferInfo {
    pub folder_id: String,
    pub path: String,
    pub direction: String,
    pub peer: String,
    pub total_chunks: usize,
    pub done_chunks: usize,
    pub total_bytes: u64,
    pub done_bytes: u64,
    /// Number of peers currently taking part in this download (1 = sequential
    /// single-peer or legacy path; >1 = parallel swarm reception).
    #[serde(default)]
    pub parallel_peers: usize,
    pub started_ms: i64,
    pub updated_ms: i64,
}

/// A local deletion run held back by the mass-delete guard until the user
/// confirms it (`--allow-mass-delete` / confirm API). Stored in the `meta`
/// table under `mass_delete_hold:<folder_id>` and exposed in the status API.
#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct PendingMassDelete {
    pub folder_id: String,
    pub count: usize,
    pub indexed_files: usize,
    pub ratio_percent: u32,
    pub max_files: usize,
    pub max_ratio_percent: u32,
    pub reason: String,
    pub sample_paths: Vec<String>,
    /// Covers every held path and version, including those outside the preview.
    #[serde(default)]
    pub revision: String,
    pub created_ms: i64,
}

impl PendingMassDelete {
    pub fn meta_key(folder_id: &str) -> String {
        format!("mass_delete_hold:{folder_id}")
    }
}

pub(crate) fn read_mass_delete_hold(db: &Db, folder_id: &str) -> Result<Option<PendingMassDelete>> {
    db.get_meta(&PendingMassDelete::meta_key(folder_id))?
        .map(|s| serde_json::from_str(&s).map_err(TideError::from))
        .transpose()
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DiscoverySnapshot {
    pub tailscale_available: bool,
    pub tailscale_error: Option<String>,
    pub self_address: Option<String>,
    pub peers: Vec<DiscoveredPeer>,
    pub manual_peers: Vec<String>,
    pub updated_ms: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct FolderStatus {
    pub id: String,
    pub name: String,
    pub path: String,
    pub read_only: bool,
    pub role: String,
    pub files: usize,
    pub tombstones: usize,
    pub selected_subpaths: Vec<String>,
    pub excludes: Vec<String>,
    pub created_at: i64,
    pub chunk_size: u32,
    pub peers: Vec<FolderPeer>,
    /// The inviter was unavailable; no invitation data is exposed here.
    pub pending_join: bool,
    /// Set when a scan's deletions were held back by the mass-delete guard.
    #[serde(default)]
    pub pending_mass_delete: Option<PendingMassDelete>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerStatus {
    pub device_id: String,
    pub device_name: String,
    pub address: Option<String>,
    pub last_seen: i64,
    pub connected: bool,
    pub listening_port_known: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct StatusSnapshot {
    pub version: String,
    pub device_id: String,
    pub device_name: String,
    pub listen_addr: Option<String>,
    pub api_addr: Option<String>,
    pub advertise_addr: Option<String>,
    pub epoch: u64,
    pub folders: Vec<FolderStatus>,
    pub peers: Vec<PeerStatus>,
    pub transfers: Vec<TransferInfo>,
    pub discovery: DiscoverySnapshot,
    pub pending_write_requests: usize,
    pub tailscale_peers: Vec<DiscoveredPeer>,
    pub stats: StatsSnapshot,
    pub recent_events: Vec<EventRecord>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct StatsSnapshot {
    pub chunks_served: u64,
    pub chunks_received: u64,
    pub bytes_served: u64,
    pub bytes_received: u64,
    #[serde(default)]
    pub index_entries_sent: u64,
    #[serde(default)]
    pub index_batches_sent: u64,
    #[serde(default)]
    pub files_examined: u64,
    #[serde(default)]
    pub full_scans: u64,
    #[serde(default)]
    pub incremental_scans: u64,
    pub sessions_total: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct InviteInfo {
    pub link: String,
    pub invite_id: String,
    pub folder_id: String,
    pub read_only: bool,
    pub one_time: bool,
    pub expires_at: Option<i64>,
    pub address: String,
}

#[derive(Clone, Debug, Default)]
pub struct ScanStats {
    pub added: usize,
    pub changed: usize,
    pub removed: usize,
    pub unchanged: usize,
    pub skipped: usize,
    /// Deletions held back by the mass-delete guard (not yet propagated).
    pub held_deletions: usize,
}

pub struct NodeHandle {
    pub node: Node,
    pub api_task: Mutex<Option<JoinHandle<()>>>,
}

impl NodeHandle {
    /// Stop background tasks and wait briefly for them to finish.
    pub async fn stop(self) {
        let api = self.api_task.lock().unwrap().take();
        if let Some(h) = api {
            h.abort();
            let _ = h.await;
        }
        self.node.shutdown_and_wait().await;
    }
}

impl Clone for NodeHandle {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            api_task: Mutex::new(None),
        }
    }
}

impl Node {
    /// Start a node: load identity/config, bind listener, scan folders, start loops.
    pub async fn start(config: NodeConfig) -> Result<NodeHandle> {
        config.validate()?;
        std::fs::create_dir_all(&config.data_dir)?;
        let data_lock = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(config.data_dir.join("tide.lock"))?;
        data_lock.try_lock().map_err(|e| {
            TideError::Config(format!(
                "cannot lock data directory {} (another tide node may be running): {e}",
                config.data_dir.display()
            ))
        })?;
        let folders_root = config.data_dir.join("folders");
        let trash_dir = config.data_dir.join("trash");
        std::fs::create_dir_all(&folders_root)?;
        std::fs::create_dir_all(&trash_dir)?;

        let identity = Identity::load_or_create(&config.data_dir.join("identity.key"))?;
        let short = identity.short_id();
        let device_name = config
            .device_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| default_device_name(&short));
        let db = Db::open(&config.data_dir.join("tide.db"))?;

        let tls_server = tide_net::tls::server_config(&identity)?;
        let tls_client = tide_net::tls::client_config(&identity)?;
        let tls_acceptor = TlsAcceptor::from(tls_server);
        let (shutdown_tx, _) = watch::channel(false);

        let inner = Arc::new(NodeInner {
            _data_lock: data_lock,
            bandwidth: Default::default(),
            upload_slots: Arc::new(tokio::sync::Semaphore::new(16)),
            config: config.clone(),
            identity,
            device_name,
            db: Mutex::new(db),
            folders_root,
            trash_dir,
            epoch: AtomicU64::new(1),
            transfers: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            runtime: tokio::runtime::Handle::current(),
            registration: AsyncMutex::new(()),
            scan_locks: Mutex::new(HashMap::new()),
            ignore_fingerprints: Mutex::new(HashMap::new()),
            listen_addr: Mutex::new(None),
            api_addr: Mutex::new(None),
            discovery: Mutex::new(DiscoverySnapshot::default()),
            extra_addresses: Mutex::new(HashSet::new()),
            dialing: Mutex::new(HashMap::new()),
            dial_cooldown: Mutex::new(HashMap::new()),
            stats: Stats::default(),
            shutdown: shutdown_tx,
            tls_acceptor,
            tls_client_config: tls_client,
            conn_seq: AtomicU64::new(1),
            bg_tasks: Mutex::new(Vec::new()),
            watchers: Mutex::new(HashMap::new()),
        });
        let node = Node { inner };

        crate::recovery::replay(&node)?;

        // Purge trash older than the retention window.
        node.purge_expired_trash();

        // Bind the peer listener.
        let listener = tokio::net::TcpListener::bind(&config.listen)
            .await
            .map_err(|e| TideError::Config(format!("cannot listen on {}: {e}", config.listen)))?;
        let local = listener.local_addr()?;
        *node.inner.listen_addr.lock().unwrap() = Some(local);
        tracing::info!("tide listening on {local}");

        // Scan existing folders (rescan recovery after restart).
        let folders = node.list_folders()?;
        for f in &folders {
            if let Err(e) = crate::sync::clean_interrupted_files(&node, f) {
                node.add_event(
                    Some(&f.id),
                    "error",
                    &format!("중단된 임시 파일 정리 실패: {e}"),
                );
            }
            node.maybe_import_resilio_ignore(f);
            node.ensure_watcher(f);
            if let Err(e) = node.rescan_folder(&f.id).await {
                node.add_event(Some(&f.id), "error", &format!("초기 스캔 실패: {e}"));
            }
        }

        node.start_gc();

        // Spawn listener accept loop.
        node.spawn_tracked(crate::runtime::accept_loop(node.clone(), listener));
        // Spawn dial loop + discovery loop.
        node.spawn_tracked(crate::runtime::dial_loop(node.clone()));
        node.spawn_tracked(crate::runtime::discovery_loop(node.clone()));

        Ok(NodeHandle {
            node,
            api_task: Mutex::new(None),
        })
    }

    pub fn device_id(&self) -> String {
        self.inner.identity.device_id()
    }

    pub fn device_name(&self) -> String {
        self.inner.device_name.clone()
    }

    pub fn config(&self) -> &NodeConfig {
        &self.inner.config
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        *self.inner.listen_addr.lock().unwrap()
    }

    pub fn set_api_addr(&self, addr: SocketAddr) {
        *self.inner.api_addr.lock().unwrap() = Some(addr);
    }

    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.inner.shutdown.subscribe()
    }

    pub fn is_shutting_down(&self) -> bool {
        *self.inner.shutdown.borrow()
    }

    pub fn spawn_tracked<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.inner.bg_tasks.lock().unwrap();
        if self.is_shutting_down() {
            return;
        }
        let h = tokio::spawn(fut);
        tasks.retain(|t| !t.is_finished());
        tasks.push(h);
    }

    pub async fn shutdown_and_wait(&self) {
        self.inner.shutdown.send_replace(true);
        let handles: Vec<JoinHandle<()>> = {
            let mut tasks = self.inner.bg_tasks.lock().unwrap();
            tasks.drain(..).collect()
        };
        for mut h in handles {
            if tokio::time::timeout(Duration::from_millis(500), &mut h)
                .await
                .is_err()
            {
                h.abort();
                let _ = h.await;
            }
        }
    }

    pub fn bump_epoch(&self) -> u64 {
        self.inner.epoch.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn epoch(&self) -> u64 {
        self.inner.epoch.load(Ordering::SeqCst)
    }

    pub fn add_event(&self, folder_id: Option<&str>, kind: &str, message: &str) {
        let db = self.inner.db.lock().unwrap();
        let _ = db.add_event(folder_id, kind, message);
    }

    pub fn chunk_store(&self, folder_id: &str) -> ChunkStore {
        ChunkStore::new(self.inner.folders_root.join(folder_id).join("chunks"))
    }

    pub(crate) fn scan_lock(&self, folder_id: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.inner.scan_locks.lock().unwrap();
        map.entry(folder_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub(crate) async fn lock_scan(&self, folder_id: &str) -> OwnedMutexGuard<()> {
        self.scan_lock(folder_id).lock_owned().await
    }

    pub fn advertise_addr(&self) -> Option<String> {
        if let Some(a) = self.inner.config.advertise_addr.as_deref() {
            if !a.trim().is_empty() {
                return Some(a.trim().to_string());
            }
        }
        if let Some(self_addr) = self.inner.discovery.lock().unwrap().self_address.clone() {
            return Some(self_addr);
        }
        let listen = (*self.inner.listen_addr.lock().unwrap())?;
        if listen.ip().is_unspecified() {
            Some(format!("127.0.0.1:{}", listen.port()))
        } else {
            Some(listen.to_string())
        }
    }

    // ---------- folders ----------

    pub fn list_folders(&self) -> Result<Vec<Folder>> {
        self.inner.db.lock().unwrap().list_folders()
    }

    pub fn get_folder(&self, id: &str) -> Result<Option<Folder>> {
        self.inner.db.lock().unwrap().get_folder(id)
    }

    pub fn require_folder(&self, id: &str) -> Result<Folder> {
        self.get_folder(id)?
            .ok_or_else(|| TideError::NotFound(format!("folder {id}")))
    }

    // Called under the registration lock before renaming any user files.
    fn new_folder_path(&self, path: &Path) -> Result<PathBuf> {
        if !path.try_exists()? {
            std::fs::create_dir_all(path)?;
        }
        let root = path.canonicalize()?;
        if !root.is_dir() || root.to_str().is_none() {
            return Err(TideError::input(format!(
                "not a UTF-8 directory: {}",
                root.display()
            )));
        }
        let data = self.config().data_dir.canonicalize()?;
        // A default ~/.tide beneath a shared home directory is permanently
        // excluded. A custom state directory must never index its own writes.
        if root.starts_with(&data)
            || data
                .strip_prefix(&root)
                .is_ok_and(|rel| !rel.iter().any(|part| part == ".tide" || part == ".sync"))
        {
            return Err(TideError::input(
                "동기화 폴더와 tide 데이터 디렉터리가 겹칩니다",
            ));
        }
        if self
            .list_folders()?
            .iter()
            .any(|f| Path::new(&f.path) == root)
        {
            return Err(TideError::input("folder is already added"));
        }
        Ok(root)
    }

    /// Add a new local folder as owner and run the first scan.
    pub async fn add_folder(&self, path: &Path, name: Option<&str>) -> Result<Folder> {
        let registration = self.inner.registration.lock().await;
        let path_buf = self.new_folder_path(path)?;
        tide_core::ignore::IgnoreMatcher::load(&path_buf, &[])?;
        let path_str = path_buf.to_string_lossy().to_string();
        let folder_name = name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                path_buf
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
            })
            .unwrap_or_else(|| "folder".to_string());
        let folder = Folder {
            id: random_hex(16),
            name: folder_name,
            path: path_str,
            folder_key: FolderKey::generate(),
            read_only: false,
            role: "owner".to_string(),
            selected_subpaths: Vec::new(),
            excludes: Vec::new(),
            created_at: now_ms(),
            chunk_size: self.inner.config.chunk_size as u32,
        };
        std::fs::create_dir_all(self.chunk_store(&folder.id).root())?;
        {
            let db = self.inner.db.lock().unwrap();
            let tx = db.conn().unchecked_transaction()?;
            db.add_folder(&folder)?;
            db.add_event(
                Some(&folder.id),
                "folder_added",
                &format!("폴더 추가: {}", folder.name),
            )?;
            tx.commit()?;
        }
        drop(registration);
        // Folder adoption: ignore Resilio `.sync/` and import `.sync/IgnoreList`
        // once into `.tideignore` (silently skipped if there is none).
        self.maybe_import_resilio_ignore(&folder);
        self.ensure_watcher(&folder);
        self.bump_epoch();
        if let Err(e) = self.rescan_folder(&folder.id).await {
            self.add_event(Some(&folder.id), "error", &format!("초기 스캔 실패: {e}"));
        }
        Ok(folder)
    }

    /// Remove a folder from tide (does not delete files on disk).
    pub async fn remove_folder(&self, id: &str) -> Result<()> {
        let _guard = self.lock_scan(id).await;
        let folder = self.require_folder(id)?;
        {
            let db = self.inner.db.lock().unwrap();
            crate::recovery::ensure_removable(&db, id)?;
            db.remove_folder(id)?;
            // Restart affected connections with the reduced folder list.
            self.inner
                .sessions
                .lock()
                .unwrap()
                .retain(|_, s| !s.shared_folders.iter().any(|folder| folder == id));
            let _ = db.add_event(
                None,
                "folder_removed",
                &format!("폴더 제거: {}", folder.name),
            );
        }
        self.inner.watchers.lock().unwrap().remove(id);
        self.inner.ignore_fingerprints.lock().unwrap().remove(id);
        self.bump_epoch();
        Ok(())
    }

    pub fn set_folder_options(
        &self,
        id: &str,
        selected_subpaths: Option<Vec<String>>,
        excludes: Option<Vec<String>>,
    ) -> Result<Folder> {
        if let Some(patterns) = &excludes {
            tide_core::ignore::IgnoreMatcher::validate_excludes(patterns)?;
        }
        // Keep the read, partial update and returned snapshot under one lock.
        let folder = {
            let db = self.inner.db.lock().unwrap();
            let mut folder = db
                .get_folder(id)?
                .ok_or_else(|| TideError::NotFound(format!("folder {id}")))?;
            if let Some(subpaths) = selected_subpaths {
                folder.selected_subpaths = subpaths;
            }
            if let Some(patterns) = excludes {
                folder.excludes = patterns;
            }
            db.set_folder_options(id, &folder.selected_subpaths, &folder.excludes)?;
            folder
        };
        self.bump_epoch();
        self.request_index(id);
        Ok(folder)
    }

    /// Called under the folder lock. A receive batch can skip files using a
    /// policy that was never scanned or indexed, even between two local scans.
    pub(crate) fn observe_ignore_rules(
        &self,
        id: &str,
        matcher: &tide_core::ignore::IgnoreMatcher,
    ) {
        let current = matcher.folder_fingerprint();
        let mut fingerprints = self.inner.ignore_fingerprints.lock().unwrap();
        let Some(previous) = fingerprints.get_mut(id) else {
            fingerprints.insert(id.to_owned(), current);
            return;
        };
        if *previous != current {
            *previous = current;
            drop(fingerprints);
            self.request_index(id);
        }
    }

    /// Selective sync may now cover paths skipped at the previous cursor.
    pub(crate) fn request_index(&self, folder_id: &str) {
        for peer in self.inner.sessions.lock().unwrap().values() {
            if peer.shared_folders.iter().any(|id| id == folder_id) {
                let tx = &peer.io.tx;
                let notify = Wire::ChangeNotify {
                    folder_id: Some(folder_id.to_owned()),
                };
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(msg)) = tx.try_send(notify)
                {
                    // Never lose a cursor reset to a temporarily full writer.
                    let tx = tx.clone();
                    self.inner.runtime.spawn(async move {
                        let _ = tx.send(msg).await;
                    });
                }
            }
        }
    }

    /// Rescan one folder: diff disk vs index, update chunks/journal/history.
    pub async fn rescan_folder(&self, id: &str) -> Result<ScanStats> {
        self.rescan_folder_with(id, false).await
    }

    /// Rescan one folder. With `allow_mass_delete` the mass-delete guard is
    /// bypassed for this scan (explicit user confirmation).
    pub async fn rescan_folder_with(&self, id: &str, allow_mass_delete: bool) -> Result<ScanStats> {
        self.scan(
            id,
            if allow_mass_delete {
                DeletePolicy::Force
            } else {
                DeletePolicy::Guard
            },
            None,
        )
        .await
    }

    pub(crate) async fn scan(
        &self,
        id: &str,
        policy: DeletePolicy,
        paths: Option<HashSet<PathBuf>>,
    ) -> Result<ScanStats> {
        let guard = self.lock_scan(id).await;
        let folder = self.require_folder(id)?;
        let node = self.clone();
        let folder2 = folder.clone();
        let (stats, changed) =
            tokio::task::spawn_blocking(move || -> Result<(ScanStats, Vec<String>)> {
                let _guard = guard;
                crate::scan::scan_folder_blocking(&node, &folder2, policy, paths)
            })
            .await
            .map_err(|e| TideError::input(format!("scan task failed: {e}")))??;

        if !changed.is_empty() || stats.removed > 0 || stats.added > 0 || stats.changed > 0 {
            self.bump_epoch();
        }
        Ok(stats)
    }

    /// Confirm only the most recent set, never newly missing paths.
    pub async fn confirm_mass_delete(&self, id: &str) -> Result<ScanStats> {
        self.confirm_mass_delete_at(id, None).await
    }

    pub async fn confirm_mass_delete_at(
        &self,
        id: &str,
        revision: Option<String>,
    ) -> Result<ScanStats> {
        let specific = revision.is_some();
        let stats = self.scan(id, DeletePolicy::Confirm(revision), None).await?;
        if stats.held_deletions > 0 || (specific && stats.removed == 0) {
            return Err(TideError::input(
                "보류된 삭제 대상이 바뀌었습니다. 상태를 다시 확인한 뒤 승인하세요.",
            ));
        }
        Ok(stats)
    }

    // ---------- invites ----------

    pub fn create_invite(
        &self,
        folder_id: &str,
        read_only: bool,
        expires_in_secs: Option<i64>,
        one_time: bool,
    ) -> Result<InviteInfo> {
        let folder = self.require_folder(folder_id)?;
        let address = self
            .advertise_addr()
            .ok_or_else(|| TideError::input("no advertise address available"))?;
        let ttl = expires_in_secs.unwrap_or(DEFAULT_INVITE_TTL_SECS);
        let expires_at = Some(now_secs() + ttl);
        let invite_id = random_hex(8);
        let token = random_hex(24);
        let token_hash = tide_core::crypto::blake3_hex(token.as_bytes());
        {
            let db = self.inner.db.lock().unwrap();
            db.insert_invite(&InviteRecord {
                id: invite_id.clone(),
                folder_id: folder.id.clone(),
                token_hash,
                read_only,
                expires_at,
                one_time,
                used_at: None,
                created_at: now_secs(),
                issued_by: self.device_id(),
                revoked: false,
            })?;
            db.add_event(
                Some(&folder.id),
                "invite_created",
                &format!(
                    "초대 링크 생성 ({}, {}, 만료 {})",
                    if read_only {
                        "읽기전용"
                    } else {
                        "읽기/쓰기"
                    },
                    if one_time { "1회용" } else { "다회용" },
                    expires_at
                        .map(|e| format!("{}초 후", e - now_secs()))
                        .unwrap_or_else(|| "없음".into())
                ),
            )?;
        }
        let mut payload = InvitePayload {
            v: INVITE_VERSION,
            folder_id: folder.id.clone(),
            folder_name: folder.name.clone(),
            key_b64: folder.folder_key.to_base64(),
            read_only,
            address: address.clone(),
            inviter_id: String::new(),
            inviter_name: self.device_name(),
            invite_id: invite_id.clone(),
            token,
            expires_at,
            one_time,
            sig: String::new(),
        };
        payload.sign(&self.inner.identity);
        let link = payload.encode();
        // Invite links carry the folder key: password-grade. Log only the masked form;
        // the full link is returned exactly once, in this creation response.
        tracing::info!(
            folder = %folder.id,
            invite_id = %invite_id,
            link = %tide_core::mask::mask_invite_link(&link),
            "invite link created (shown once to the creator)"
        );
        Ok(InviteInfo {
            link,
            invite_id,
            folder_id: folder.id.clone(),
            read_only,
            one_time,
            expires_at,
            address,
        })
    }

    /// One-time adoption step for Resilio Sync folders: import
    /// `.sync/IgnoreList` (if present) into `.tideignore`. `.sync/` itself is
    /// ignored by the scanner, existing `*.Conflict` files and `.sync/Archive`
    /// are never touched. Silently does nothing when no ignore list exists.
    fn maybe_import_resilio_ignore(&self, folder: &Folder) {
        let key = format!("resilio_import_done:{}", folder.id);
        {
            let db = self.inner.db.lock().unwrap();
            if db.get_meta(&key).ok().flatten().is_some() {
                return;
            }
        }
        let root = Path::new(&folder.path);
        match tide_core::ignore::import_resilio_ignore_list(root) {
            Ok(Some(info)) => {
                let db = self.inner.db.lock().unwrap();
                let _ = db.set_meta(&key, "1");
                let _ = db.add_event(
                    Some(&folder.id),
                    "resilio_adopted",
                    &format!(
                        "Resilio 무시 목록을 .tideignore로 가져옴: {}줄 ({}; .sync/는 색인 제외, 기존 *.Conflict·.sync/Archive는 그대로 둠)",
                        info.lines_added,
                        if info.created_tideignore {
                            ".tideignore 새로 생성"
                        } else {
                            "기존 .tideignore에 병합"
                        }
                    ),
                );
            }
            Ok(None) => {
                // No Resilio metadata: silently skip (nothing to log).
            }
            Err(e) => {
                tracing::warn!("resilio ignore import failed for {}: {e}", folder.id);
            }
        }
    }

    /// Has the inviter yet to acknowledge this folder registration?
    pub fn join_pending(&self, folder_id: &str) -> Result<bool> {
        let db = self.inner.db.lock().unwrap();
        Ok(db.get_meta(&format!("pending_join:{folder_id}"))?.is_some())
    }

    /// Join a folder shared by another device through an invite link.
    /// Refuses when the target local folder is not empty (see
    /// [`Node::join_folder_with_options`]).
    pub async fn join_folder(&self, link: &str, path: &Path, name: Option<&str>) -> Result<Folder> {
        self.join_folder_with_options(link, path, name, false).await
    }

    /// Join a folder shared by another device through an invite link.
    ///
    /// A1 initial-join protection:
    /// - The default (`preserve_existing == false`) refuses to join when the
    ///   local folder already contains files, so existing files can never be
    ///   overwritten without a backup. A `join_refused` event is recorded.
    /// - With `preserve_existing == true`, every pre-existing local file is
    ///   first renamed to a unique `(충돌 - 기기명)` copy (both sides kept) and
    ///   the join proceeds. A `join_preserved_existing` event is recorded.
    ///
    /// Performs an immediate handshake so expired/used/revoked links fail
    /// synchronously; if the inviter is merely offline the folder is kept and
    /// the claim is retried by the dial loop.
    pub async fn join_folder_with_options(
        &self,
        link: &str,
        path: &Path,
        name: Option<&str>,
        preserve_existing: bool,
    ) -> Result<Folder> {
        tracing::info!(
            link = %tide_core::mask::mask_invite_link(link),
            "joining folder via invite link"
        );
        let (payload, folder_key) = InvitePayload::parse(link, now_secs())?;
        if payload.address.trim().is_empty() {
            return Err(TideError::Invite("invite link has no peer address".into()));
        }
        let registration = self.inner.registration.lock().await;
        if self.get_folder(&payload.folder_id)?.is_some() {
            return Err(TideError::input("folder is already joined"));
        }
        let path_buf = self.new_folder_path(path)?;

        // A1: initial-join protection for non-empty local folders.
        let existing_matcher = tide_core::ignore::IgnoreMatcher::load(&path_buf, &[])?;
        let existing_files = collect_existing_local_files(&path_buf, &existing_matcher)?;
        if !existing_files.is_empty() && !preserve_existing {
            let sample: Vec<String> = existing_files.iter().take(5).cloned().collect();
            let msg = format!(
                "로컬 폴더가 비어 있지 않아 합류를 거부했습니다 ({}개 기존 파일: {}{}). 기존 파일을 충돌 사본으로 보존하며 합류하려면 --preserve-existing 옵션을 사용하세요",
                existing_files.len(),
                sample.join(", "),
                if existing_files.len() > sample.len() {
                    " 등"
                } else {
                    ""
                }
            );
            tracing::warn!("join refused: {msg}");
            {
                let db = self.inner.db.lock().unwrap();
                let _ = db.add_event(None, "join_refused", &format!("합류 거부: {msg}"));
            }
            return Err(TideError::input(msg));
        }
        std::fs::create_dir_all(self.chunk_store(&payload.folder_id).root())?;
        let mut preserved: Vec<(String, String)> = Vec::new();
        if preserve_existing && !existing_files.is_empty() {
            preserved = preserve_existing_files(&path_buf, &self.device_name(), &existing_files)?;
        }
        let folder_name = name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| payload.folder_name.clone());
        let folder = Folder {
            id: payload.folder_id.clone(),
            name: folder_name,
            path: path_buf.to_string_lossy().to_string(),
            folder_key,
            read_only: payload.read_only,
            role: "member".to_string(),
            selected_subpaths: Vec::new(),
            excludes: Vec::new(),
            created_at: now_ms(),
            chunk_size: self.inner.config.chunk_size as u32,
        };
        let registered = (|| -> Result<()> {
            let db = self.inner.db.lock().unwrap();
            let tx = db.conn().unchecked_transaction()?;
            db.add_folder(&folder)?;
            db.upsert_folder_peer(
                &folder.id,
                &payload.inviter_id,
                &payload.inviter_name,
                false,
            )?;
            // A direct invite handshake follows. Do not let the background
            // loop dial this newly visible address without the claim.
            crate::runtime::set_dial_cooldown(self, &payload.address);
            db.upsert_peer(
                &payload.inviter_id,
                &payload.inviter_name,
                Some(&payload.address),
            )?;
            // Save the retry and the new folder together so a process exit
            // during the first handshake cannot leave an unreachable folder.
            db.set_meta(
                &format!("pending_join:{}", folder.id),
                &payload.seal_pending(&self.inner.identity)?,
            )?;
            tx.commit()?;
            let _ = db.add_event(
                Some(&folder.id),
                "folder_joined",
                &format!(
                    "초대 링크로 폴더 합류: {} (초대한 기기 {})",
                    folder.name, payload.inviter_name
                ),
            );
            if !preserved.is_empty() {
                let sample: Vec<String> = preserved
                    .iter()
                    .take(5)
                    .map(|(orig, copy)| format!("{orig} → {copy}"))
                    .collect();
                let _ = db.add_event(
                    Some(&folder.id),
                    "join_preserved_existing",
                    &format!(
                        "기존 로컬 파일 {}개를 충돌 사본으로 보존하고 합류: {}{}",
                        preserved.len(),
                        sample.join(", "),
                        if preserved.len() > sample.len() {
                            " 등"
                        } else {
                            ""
                        }
                    ),
                );
            }
            Ok(())
        })();
        if let Err(e) = registered {
            let leftover = restore_preserved_files(&path_buf, &preserved);
            if !leftover.is_empty() {
                self.add_event(
                    None,
                    "join_preserve_rollback_failed",
                    &format!(
                        "등록 실패 후 복원하지 못한 파일 {}개가 충돌 사본으로 남았습니다",
                        leftover.len()
                    ),
                );
            }
            return Err(e);
        }
        drop(registration);
        if !preserved.is_empty() {
            tracing::info!(
                folder = %folder.id,
                count = preserved.len(),
                "preserved existing local files as conflict copies before joining"
            );
        }
        self.ensure_watcher(&folder);
        self.bump_epoch();

        let addr = payload.address.clone();
        // Keep the dial loop from racing a second connection to the same address.
        let dial = crate::runtime::DialGuard::begin(self, &addr);
        let attempt = tokio::time::timeout(
            Duration::from_millis(self.config().connect_timeout_ms.max(1000) + 2000),
            crate::runtime::dial_and_handshake(self, &addr, Some(&payload)),
        )
        .await;
        drop(dial);
        match attempt {
            Ok(Ok((stream, info))) => {
                self.inner
                    .db
                    .lock()
                    .unwrap()
                    .delete_meta(&format!("pending_join:{}", folder.id))?;
                let node2 = self.clone();
                let addr2 = addr.clone();
                self.spawn_tracked(async move {
                    crate::session::run_established(node2, stream, info, Some(addr2)).await;
                });
            }
            Ok(Err(TideError::Invite(reason))) => {
                // The inviter explicitly refused the invite (used/expired/revoked).
                {
                    let db = self.inner.db.lock().unwrap();
                    let _ = db.remove_folder(&folder.id);
                }
                self.inner.watchers.lock().unwrap().remove(&folder.id);
                // If we renamed pre-existing local files for a preserve-existing
                // join that was refused, put their original names back.
                if !preserved.is_empty() {
                    let leftover = restore_preserved_files(&path_buf, &preserved);
                    let msg = if leftover.is_empty() {
                        format!(
                            "합류 거부({reason})로 기존 로컬 파일 {}개의 이름을 원래대로 되돌렸습니다",
                            preserved.len()
                        )
                    } else {
                        format!(
                            "합류 거부({reason}) 후 일부 기존 파일을 원래 이름으로 되돌리지 못했습니다: {}",
                            leftover
                                .iter()
                                .map(|(o, c)| format!("{c} → {o}"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    };
                    tracing::warn!("{msg}");
                    self.add_event(None, "join_preserve_rolled_back", &msg);
                }
                return Err(TideError::Invite(reason));
            }
            Ok(Err(_)) | Err(_) => {
                self.add_event(
                    Some(&folder.id),
                    "error",
                    "초대한 피어에 지금 연결할 수 없습니다 — 백그라운드에서 재시도합니다",
                );
            }
        }
        if let Err(e) = self.rescan_folder(&folder.id).await {
            self.add_event(Some(&folder.id), "error", &format!("초기 스캔 실패: {e}"));
        }
        Ok(folder)
    }

    pub fn list_invites(&self, folder_id: &str) -> Result<Vec<InviteRecord>> {
        self.inner.db.lock().unwrap().list_invites(folder_id)
    }

    pub fn revoke_invite(&self, invite_id: &str) -> Result<bool> {
        let ok = self.inner.db.lock().unwrap().revoke_invite(invite_id)?;
        if ok {
            self.add_event(
                None,
                "invite_revoked",
                &format!("초대 링크 폐기: {invite_id}"),
            );
        }
        Ok(ok)
    }

    /// Validate and consume an invite claim during a peer Hello.
    /// Returns the peer's allowed folders (folder_id, read_only).
    pub(crate) fn redeem_invite(
        &self,
        claim: &tide_net::protocol::InviteClaim,
        peer_id: &str,
        peer_name: &str,
    ) -> Result<Vec<(String, bool)>> {
        let db = self.inner.db.lock().unwrap();
        let inv = db
            .get_invite(&claim.invite_id)?
            .ok_or_else(|| TideError::Invite("unknown invite".into()))?;
        let token_hash = tide_core::crypto::blake3_hex(claim.token.as_bytes());
        if token_hash != inv.token_hash {
            return Err(TideError::Invite("invalid invite token".into()));
        }
        if inv.revoked {
            return Err(TideError::InviteRevoked);
        }
        if let Some(exp) = inv.expires_at {
            if now_secs() > exp {
                return Err(TideError::InviteExpired);
            }
        }
        if db.get_folder(&inv.folder_id)?.is_none() {
            return Err(TideError::Invite("folder no longer exists".into()));
        }
        let already = db.folder_peer_access(&inv.folder_id, peer_id)?.is_some();
        if inv.one_time && inv.used_at.is_some() && !already {
            return Err(TideError::InviteUsed);
        }
        if !already {
            let tx = db.conn().unchecked_transaction()?;
            db.mark_invite_used(&inv.id, now_secs())?;
            db.upsert_folder_peer(&inv.folder_id, peer_id, peer_name, inv.read_only)?;
            db.add_event(
                Some(&inv.folder_id),
                "invite_redeemed",
                &format!(
                    "초대 링크로 피어 합류: {peer_name} ({})",
                    &peer_id[..peer_id.len().min(12)]
                ),
            )?;
            tx.commit()?;
        }
        db.folders_for_peer(peer_id)
    }

    // ---------- events / history / trash ----------

    pub fn list_files(&self, folder_id: &str) -> Result<Vec<Entry>> {
        self.inner.db.lock().unwrap().list_active_entries(folder_id)
    }

    pub fn list_tombstones(&self, folder_id: &str) -> Result<Vec<Entry>> {
        self.inner
            .db
            .lock()
            .unwrap()
            .entries_after(folder_id, "", None, Some(true))
    }

    pub fn file_page(
        &self,
        folder_id: &str,
        after: &str,
        limit: Option<usize>,
        deleted: Option<bool>,
    ) -> Result<(Vec<Entry>, Option<String>)> {
        if limit.is_some_and(|n| !(1..=1000).contains(&n)) {
            return Err(TideError::input("limit must be between 1 and 1000"));
        }
        let db = self.inner.db.lock().unwrap();
        if db.get_folder(folder_id)?.is_none() {
            return Err(TideError::NotFound(format!("folder {folder_id}")));
        }
        let mut entries = db.entries_after(folder_id, after, limit.map(|n| n + 1), deleted)?;
        let mut next = None;
        if limit.is_some_and(|n| entries.len() > n) {
            entries.pop();
            next = entries.last().map(|entry| entry.path.clone());
        }
        Ok((entries, next))
    }

    pub fn list_partials(&self, folder_id: &str) -> Result<Vec<(String, String)>> {
        self.inner.db.lock().unwrap().list_partials(folder_id)
    }

    pub fn list_events(&self, since_id: i64, limit: usize) -> Result<Vec<EventRecord>> {
        self.inner.db.lock().unwrap().list_events(since_id, limit)
    }

    pub fn list_history(&self, folder_id: &str, path: &str) -> Result<Vec<VersionRecord>> {
        self.inner.db.lock().unwrap().list_versions(folder_id, path)
    }

    pub fn list_trash(&self) -> Result<Vec<TrashRecord>> {
        self.inner.db.lock().unwrap().list_trash()
    }

    fn purge_expired_trash(&self) {
        let older_than = now_ms() - (self.inner.config.trash_retention_days as i64) * 86_400_000;
        let purged = {
            let db = self.inner.db.lock().unwrap();
            db.purge_old_trash(older_than).unwrap_or_default()
        };
        for t in purged {
            let _ = std::fs::remove_file(self.inner.trash_dir.join(&t.blob_name));
        }
    }

    // ---------- peers ----------

    pub fn list_peers(&self) -> Result<Vec<PeerRecord>> {
        self.inner.db.lock().unwrap().list_peers()
    }

    pub fn add_manual_peer(&self, address: &str) -> Result<()> {
        let addr = address.trim();
        if addr.is_empty() || !addr.contains(':') {
            return Err(TideError::input("peer address must be host:port"));
        }
        self.inner
            .extra_addresses
            .lock()
            .unwrap()
            .insert(addr.to_string());
        self.add_event(None, "peer_added", &format!("수동 피어 주소 추가: {addr}"));
        Ok(())
    }

    pub fn remove_peer(&self, device_id: &str) -> Result<()> {
        let db = self.inner.db.lock().unwrap();
        db.remove_peer(device_id)?;
        self.inner.sessions.lock().unwrap().remove(device_id);
        let _ = db.add_event(None, "peer_removed", "피어 제거");
        Ok(())
    }

    // ---------- transfers / stats ----------

    pub(crate) fn transfer_set(&self, info: TransferInfo) {
        let key = format!("{}:{}", info.folder_id, info.path);
        self.inner.transfers.lock().unwrap().insert(key, info);
    }

    pub(crate) fn transfer_update(
        &self,
        folder_id: &str,
        path: &str,
        done_chunks: usize,
        done_bytes: u64,
    ) {
        let key = format!("{folder_id}:{path}");
        if let Some(t) = self.inner.transfers.lock().unwrap().get_mut(&key) {
            t.done_chunks = done_chunks;
            t.done_bytes = done_bytes;
            t.updated_ms = now_ms();
        }
    }

    pub(crate) fn transfer_remove(&self, folder_id: &str, path: &str) {
        let key = format!("{folder_id}:{path}");
        self.inner.transfers.lock().unwrap().remove(&key);
    }

    /// Update the number of peers currently taking part in a download.
    pub(crate) fn transfer_set_peers(&self, folder_id: &str, path: &str, parallel_peers: usize) {
        let key = format!("{folder_id}:{path}");
        if let Some(t) = self.inner.transfers.lock().unwrap().get_mut(&key) {
            t.parallel_peers = parallel_peers;
            t.updated_ms = now_ms();
        }
    }

    // ---------- sessions ----------

    pub fn send_to_peer(&self, device_id: &str, wire: Wire) -> bool {
        self.inner
            .sessions
            .lock()
            .unwrap()
            .get(device_id)
            .is_some_and(|s| s.io.tx.try_send(wire).is_ok())
    }

    pub fn broadcast_wire(&self, wire: Wire) {
        for session in self.inner.sessions.lock().unwrap().values() {
            let _ = session.io.tx.try_send(wire.clone());
        }
    }

    /// Request a chunk through a peer's reader and writer, independently of
    /// the peer's sync loop (which can itself be awaiting a download).
    pub(crate) async fn request_from_peer(
        &self,
        peer_id: &str,
        timeout_ms: u64,
        build: impl FnOnce(u64) -> Wire,
    ) -> Result<Wire> {
        let io = self
            .inner
            .sessions
            .lock()
            .unwrap()
            .get(peer_id)
            .map(|s| s.io.clone())
            .ok_or_else(|| TideError::protocol("peer session is not connected"))?;
        io.request_with_timeout(Duration::from_millis(timeout_ms.max(1)), build)
            .await
    }

    /// Connected peers that share `folder_id`: the initiator first, then the
    /// rest sorted by device id, capped at `max_peers`. Used to spread one
    /// file's chunk requests across several peers (P1).
    pub(crate) fn swarm_peers_for_folder(
        &self,
        folder_id: &str,
        initiator_peer_id: &str,
        max_peers: usize,
    ) -> Vec<crate::swarm::SwarmPeer> {
        if max_peers == 0 {
            return Vec::new();
        }
        let sessions = self.inner.sessions.lock().unwrap();
        let shares = |s: &SessionRegistryEntry| s.shared_folders.iter().any(|f| f == folder_id);
        let mut out: Vec<crate::swarm::SwarmPeer> = Vec::new();
        if let Some(s) = sessions.get(initiator_peer_id) {
            if shares(s) {
                out.push(crate::swarm::SwarmPeer {
                    peer_id: s.peer_id.clone(),
                    peer_name: s.peer_name.clone(),
                });
            }
        }
        let mut others: Vec<&SessionRegistryEntry> = sessions
            .values()
            .filter(|s| s.peer_id != initiator_peer_id && shares(s))
            .collect();
        others.sort_by(|a, b| a.peer_id.cmp(&b.peer_id));
        for s in others {
            if out.len() >= max_peers {
                break;
            }
            out.push(crate::swarm::SwarmPeer {
                peer_id: s.peer_id.clone(),
                peer_name: s.peer_name.clone(),
            });
        }
        out.truncate(max_peers);
        out
    }

    pub fn connected_peer_ids(&self) -> Vec<String> {
        self.inner
            .sessions
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn next_conn_id(&self) -> u64 {
        self.inner.conn_seq.fetch_add(1, Ordering::SeqCst)
    }

    /// Register a session; duplicates resolved deterministically via the
    /// canonical rule (dialer_id < responder_id).
    pub(crate) fn register_session(&self, entry: SessionRegistryEntry) -> bool {
        let db = self.inner.db.lock().unwrap();
        if !db
            .still_shares(&entry.peer_id, &entry.shared_folders)
            .unwrap_or(false)
        {
            return false;
        }
        let mut sessions = self.inner.sessions.lock().unwrap();
        if let Some(existing) = sessions.get(&entry.peer_id) {
            if existing.conn_id == entry.conn_id {
                return true;
            }
            // An invitation can expand an existing connection's folder
            // set. Prefer that session before breaking ties by direction.
            if existing.canonical
                && !entry.canonical
                && entry
                    .shared_folders
                    .iter()
                    .all(|id| existing.shared_folders.contains(id))
            {
                return false;
            }
        }
        sessions.insert(entry.peer_id.clone(), entry);
        true
    }

    pub(crate) fn unregister_session(&self, peer_id: &str, conn_id: u64) -> bool {
        let mut sessions = self.inner.sessions.lock().unwrap();
        if let Some(s) = sessions.get(peer_id) {
            if s.conn_id == conn_id {
                sessions.remove(peer_id);
                return true;
            }
        }
        false
    }

    /// Is some live session already attached to this dialable address?
    pub(crate) fn is_addr_connected(&self, addr: &str) -> bool {
        self.inner
            .sessions
            .lock()
            .unwrap()
            .values()
            .any(|s| s.connected_addr.as_deref() == Some(addr))
    }

    // ---------- write requests (read-only sharing) ----------

    /// Queue approvals in the same transaction as the local edits. The
    /// session cursor delivers these even if no peer is currently online.
    pub(crate) fn note_readonly_changes(
        &self,
        db: &Db,
        folder: &Folder,
        paths: &[String],
    ) -> Result<()> {
        if !folder.read_only
            || paths.is_empty()
            || !db.get_folder(&folder.id)?.is_some_and(|f| f.read_only)
        {
            return Ok(());
        }
        let device_id = self.device_id();
        let mut pending: HashSet<_> = db
            .list_write_requests(Some(&folder.id), Some("pending"))?
            .into_iter()
            .filter(|w| w.device_id == device_id)
            .map(|w| w.path)
            .collect();
        for path in paths {
            if !pending.insert(path.clone()) {
                continue;
            }
            db.insert_write_request(&WriteRequest {
                id: random_hex(8),
                folder_id: folder.id.clone(),
                device_id: device_id.clone(),
                device_name: self.device_name(),
                path: path.clone(),
                state: "pending".to_string(),
                created_at: now_ms(),
                decided_at: None,
            })?;
            db.add_event(
                Some(&folder.id),
                "write_request",
                &format!("읽기전용 폴더 쓰기 승인 요청: {path}"),
            )?;
        }
        Ok(())
    }

    pub fn list_write_requests(
        &self,
        folder_id: Option<&str>,
        state: Option<&str>,
    ) -> Result<Vec<WriteRequest>> {
        self.inner
            .db
            .lock()
            .unwrap()
            .list_write_requests(folder_id, state)
    }

    /// Owner approves or rejects a read-only peer's write request.
    pub fn decide_write_request(
        &self,
        folder_id: &str,
        req_id: &str,
        approve: bool,
    ) -> Result<WriteRequest> {
        let folder = self.require_folder(folder_id)?;
        if folder.read_only {
            return Err(TideError::PermissionDenied(
                "this device only holds a read-only share of the folder".into(),
            ));
        }
        let req = {
            let db = self.inner.db.lock().unwrap();
            let tx = db.conn().unchecked_transaction()?;
            let get = || {
                db.get_write_request(req_id)?
                    .ok_or_else(|| TideError::NotFound(format!("write request {req_id}")))
            };
            let req = get()?;
            if req.folder_id != folder_id {
                return Err(TideError::input("request belongs to another folder"));
            }
            let decision = if approve { "approved" } else { "rejected" };
            if req.state == decision {
                return Ok(req);
            }
            if req.state != "pending"
                || db.folder_peer_access(folder_id, &req.device_id)? != Some(true)
            {
                return Err(TideError::input(
                    "no pending request for this read-only peer",
                ));
            }
            db.set_write_request_state(req_id, decision)?;
            if approve {
                db.set_folder_peer_read_only(folder_id, &req.device_id, false)?;
                db.approve_pending_writes(folder_id, &req.device_id)?;
            }
            db.add_event(
                Some(folder_id),
                if approve {
                    "write_approved"
                } else {
                    "write_rejected"
                },
                &format!(
                    "쓰기 요청 {}: {} ({})",
                    if approve { "승인" } else { "거부" },
                    req.path,
                    req.device_name
                ),
            )?;
            let updated = get()?;
            tx.commit()?;
            updated
        };
        self.bump_epoch();
        Ok(req)
    }

    // ---------- status ----------

    pub fn status(&self) -> StatusSnapshot {
        let (folders, peers, pending_wr, events) = {
            let db = self.inner.db.lock().unwrap();
            let folders: Vec<FolderStatus> = db
                .list_folders()
                .unwrap_or_default()
                .into_iter()
                .map(|f| {
                    let (files, tombstones) = db.count_entries(&f.id).unwrap_or((0, 0));
                    let peers = db.list_folder_peers(&f.id).unwrap_or_default();
                    let pending_mass_delete =
                        read_mass_delete_hold(&db, &f.id).unwrap_or_else(|e| {
                            tracing::warn!(folder = %f.id, "cannot read deletion hold: {e}");
                            None
                        });
                    FolderStatus {
                        id: f.id.clone(),
                        name: f.name,
                        path: f.path,
                        read_only: f.read_only,
                        role: f.role,
                        files,
                        tombstones,
                        selected_subpaths: f.selected_subpaths,
                        excludes: f.excludes,
                        created_at: f.created_at,
                        chunk_size: f.chunk_size,
                        peers,
                        pending_join: db
                            .get_meta(&format!("pending_join:{}", f.id))
                            .ok()
                            .flatten()
                            .is_some(),
                        pending_mass_delete,
                    }
                })
                .collect();
            let connected: HashSet<String> = self
                .inner
                .sessions
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            let peers: Vec<PeerStatus> = db
                .list_peers()
                .unwrap_or_default()
                .into_iter()
                .map(|p| PeerStatus {
                    connected: connected.contains(&p.device_id),
                    listening_port_known: p.address.is_some(),
                    device_id: p.device_id,
                    device_name: p.device_name,
                    address: p.address,
                    last_seen: p.last_seen,
                })
                .collect();
            let pending_wr = db
                .list_write_requests(None, Some("pending"))
                .map(|v| v.len())
                .unwrap_or(0);
            let events = db.recent_events(50).unwrap_or_default();
            (folders, peers, pending_wr, events)
        };
        let transfers: Vec<TransferInfo> = self
            .inner
            .transfers
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        let discovery = self.inner.discovery.lock().unwrap().clone();
        let tailscale_peers = discovery.peers.clone();
        let listen_addr = self.listen_addr().map(|a| a.to_string());
        let api_addr = self.inner.api_addr.lock().unwrap().map(|a| a.to_string());
        let advertise_addr = self.advertise_addr();
        let s = &self.inner.stats;
        StatusSnapshot {
            version: tide_core::VERSION.to_string(),
            device_id: self.device_id(),
            device_name: self.device_name(),
            listen_addr,
            api_addr,
            advertise_addr,
            epoch: self.epoch(),
            folders,
            peers,
            transfers,
            discovery,
            pending_write_requests: pending_wr,
            tailscale_peers,
            stats: StatsSnapshot {
                chunks_served: s.chunks_served.load(Ordering::SeqCst),
                chunks_received: s.chunks_received.load(Ordering::SeqCst),
                bytes_served: s.bytes_served.load(Ordering::SeqCst),
                bytes_received: s.bytes_received.load(Ordering::SeqCst),
                index_entries_sent: s.index_entries_sent.load(Ordering::Relaxed),
                index_batches_sent: s.index_batches_sent.load(Ordering::Relaxed),
                files_examined: s.files_examined.load(Ordering::Relaxed),
                full_scans: s.full_scans.load(Ordering::Relaxed),
                incremental_scans: s.incremental_scans.load(Ordering::Relaxed),
                sessions_total: s.sessions_total.load(Ordering::SeqCst),
            },
            recent_events: events,
        }
    }

    /// Read a manifest for a file hash (local manifests table).
    pub(crate) fn get_manifest(&self, file_hash: &str) -> Result<Option<Manifest>> {
        self.inner.db.lock().unwrap().get_manifest(file_hash)
    }

    pub(crate) fn ensure_watcher(&self, folder: &Folder) {
        if !self.inner.config.watch {
            return;
        }
        let mut watchers = self.inner.watchers.lock().unwrap();
        if watchers.contains_key(&folder.id) {
            return;
        }
        let stop = crate::watcher::spawn_folder_watcher(self, folder);
        watchers.insert(folder.id.clone(), stop);
    }
}

/// A1: regular files already present under a join target that would take part
/// in sync (built-in default ignores and an existing `.tideignore` are
/// respected; `.tideignore` itself is treated as configuration, not data).
fn collect_existing_local_files(
    root: &Path,
    matcher: &tide_core::ignore::IgnoreMatcher,
) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut stack: Vec<(PathBuf, String)> = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, rel_dir)) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let ft = entry.file_type()?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| TideError::input("non-UTF-8 filename during join"))?;
            let rel = if rel_dir.is_empty() {
                name
            } else {
                format!("{rel_dir}/{name}")
            };
            if ft.is_dir() {
                if matcher.is_ignored(&rel, true) {
                    continue;
                }
                stack.push((entry.path(), rel));
            } else if ft.is_file() {
                if rel == ".tideignore" || matcher.is_ignored(&rel, false) {
                    continue;
                }
                out.push(rel);
            }
        }
    }
    out.sort();
    Ok(out)
}

/// A1: undo [`preserve_existing_files`] after a refused join (orig path still free).
/// Returns the pairs that could not be restored.
fn restore_preserved_files(root: &Path, preserved: &[(String, String)]) -> Vec<(String, String)> {
    let mut leftover = Vec::new();
    for (orig, copy) in preserved {
        let copy_path = root.join(copy);
        let orig_path = root.join(orig);
        if copy_path.is_file()
            && !orig_path.exists()
            && std::fs::rename(&copy_path, &orig_path).is_ok()
        {
            continue;
        }
        leftover.push((orig.clone(), copy.clone()));
    }
    leftover
}

fn preserve_existing_files(
    root: &Path,
    device_name: &str,
    files: &[String],
) -> Result<Vec<(String, String)>> {
    let mut moved = Vec::new();
    for rel in files {
        let src = root.join(rel);
        if !src.is_file() {
            continue;
        }
        let exists = |cand: &str| root.join(cand).exists();
        let cname = tide_core::conflict::conflict_path_unique(rel, device_name, exists);
        let dst = root.join(&cname);
        // Both names are in the same directory. A failed rename must not
        // leave earlier files renamed or a partially copied destination.
        if let Err(e) = std::fs::rename(&src, &dst) {
            let leftover = restore_preserved_files(root, &moved);
            if !leftover.is_empty() {
                tracing::warn!(
                    count = leftover.len(),
                    "could not restore all original names after a failed join"
                );
            }
            return Err(e.into());
        }
        moved.push((rel.clone(), cname));
    }
    Ok(moved)
}
