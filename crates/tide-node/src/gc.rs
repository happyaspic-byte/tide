//! Per-folder chunk collection. The scan lock covers both marking and
//! sweeping, including when an HTTP client abandons a running request.
use std::collections::HashSet;
use std::fs;
use std::time::{Duration, SystemTime};

use serde::Serialize;
use tide_core::chunker::{validate_manifest, Manifest};
use tide_core::db::Db;
use tide_core::error::{Result, TideError};

use crate::Node;

const GRACE: Duration = Duration::from_secs(24 * 3600);

#[derive(Debug, Serialize, Default)]
pub struct GcReport {
    pub dry_run: bool,
    pub referenced_chunks: usize,
    pub eligible_chunks: usize,
    pub eligible_bytes: u64,
    pub removed_chunks: usize,
    pub removed_bytes: u64,
}

/// Resolve every root before opening the store for deletion. In particular,
/// INNER JOIN would silently lose a live reference if a manifest was missing.
fn retained_chunks(db: &Db, folder_id: &str) -> Result<HashSet<String>> {
    let mut keep = HashSet::new();
    let mut stmt = db.conn().prepare(
        "WITH roots AS (
           SELECT file_hash FROM files WHERE folder_id=?1 AND deleted=0
           UNION SELECT file_hash FROM versions WHERE folder_id=?1
           UNION SELECT file_hash FROM trash WHERE folder_id=?1
         )
         SELECT r.file_hash,m.json FROM roots r LEFT JOIN manifests m USING(file_hash)
         UNION ALL SELECT NULL,manifest_json FROM partials WHERE folder_id=?1",
    )?;
    let mut rows = stmt.query([folder_id])?;
    while let Some(row) = rows.next()? {
        let hash: Option<String> = row.get(0)?;
        let json: Option<String> = row.get(1)?;
        let json = json.ok_or_else(|| TideError::corrupt("missing manifest during GC"))?;
        let manifest: Manifest = serde_json::from_str(&json)?;
        validate_manifest(&manifest)?;
        if hash.is_some_and(|h| h != manifest.file_hash) {
            return Err(TideError::corrupt("mismatched manifest during GC"));
        }
        keep.extend(manifest.chunks);
    }
    Ok(keep)
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Node {
    /// Only recognized blobs in this folder's own store are candidates.
    /// Leave unknown files, symlinks, and recently written chunks alone.
    pub async fn collect_garbage(&self, id: &str, apply: bool) -> Result<GcReport> {
        let guard = self.lock_scan(id).await;
        let folder = self.require_folder(id)?;
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let root = node.inner.folders_root.join(&folder.id);
            let chunks = node.chunk_store(&folder.id);
            for dir in [
                node.inner.folders_root.as_path(),
                root.as_path(),
                chunks.root(),
            ] {
                if !fs::symlink_metadata(dir)?.is_dir() {
                    return Err(TideError::input("unexpected chunk store directory"));
                }
            }
            let keep = retained_chunks(&node.inner.db.lock().unwrap(), &folder.id)?;
            let mut report = GcReport {
                dry_run: !apply,
                referenced_chunks: keep.len(),
                ..Default::default()
            };
            let now = SystemTime::now();
            for item in fs::read_dir(chunks.root())? {
                let dir = item?;
                let prefix = dir.file_name().to_string_lossy().into_owned();
                if !lower_hex(&prefix, 2) || !dir.file_type()?.is_dir() {
                    continue;
                }
                for item in fs::read_dir(dir.path())? {
                    let file = item?;
                    let name = file.file_name().to_string_lossy().into_owned();
                    if !lower_hex(&name, 64) || !name.starts_with(&prefix) || keep.contains(&name) {
                        continue;
                    }
                    let meta = file.metadata()?;
                    if !meta.is_file()
                        || now.duration_since(meta.modified()?).unwrap_or_default() < GRACE
                    {
                        continue;
                    }
                    report.eligible_chunks += 1;
                    report.eligible_bytes += meta.len();
                    if apply {
                        fs::remove_file(file.path())?;
                        report.removed_chunks += 1;
                        report.removed_bytes += meta.len();
                    }
                }
            }
            if apply {
                node.add_event(
                    Some(&folder.id),
                    "gc_completed",
                    &format!(
                        "미참조 청크 {}개 정리 ({}바이트)",
                        report.removed_chunks, report.removed_bytes
                    ),
                );
            }
            Ok(report)
        })
        .await
        .map_err(|e| TideError::input(format!("GC task failed: {e}")))?
    }
}

impl Node {
    /// Disabled unless the operator sets a positive interval. Run once on
    /// startup and then wait a full interval after the previous pass.
    pub(crate) fn start_gc(&self) {
        let hours = self.config().gc_interval_hours;
        if hours == 0 {
            return;
        }
        let interval = Duration::from_secs(u64::from(hours) * 3600);
        let mut shutdown = self.shutdown_receiver();
        let node = self.clone();
        self.spawn_tracked(async move {
            while !node.is_shutting_down() {
                match node.list_folders() {
                    Ok(folders) => {
                        for f in folders {
                            if node.is_shutting_down() {
                                return;
                            }
                            if let Err(e) = node.collect_garbage(&f.id, true).await {
                                node.add_event(
                                    Some(&f.id),
                                    "error",
                                    &format!("청크 정리 실패: {e}"),
                                );
                            }
                        }
                    }
                    Err(e) => tracing::warn!("cannot list folders for GC: {e}"),
                }
                tokio::select! {
                    _ = shutdown.changed() => return,
                    _ = tokio::time::sleep(interval) => {}
                }
            }
        });
    }
}
