//! Check complete indexed files, including retained versions and trash. Never
//! treat an incomplete download as corruption or index a pending local edit.
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;

use serde::Serialize;
use tide_core::chunker::{validate_manifest, Manifest};
use tide_core::crypto::{blake3_hex, FolderKey};
use tide_core::db::Folder;
use tide_core::error::{Result, TideError};
use tide_core::store::ChunkStore;

use crate::Node;

/// Counts are per distinct chunk. Damage is reported as first observed;
/// unrecoverable files are determined after trying all matching sources.
#[derive(Debug, Default, Serialize)]
pub struct IntegrityReport {
    pub checked_files: usize,
    pub checked_chunks: usize,
    pub missing_chunks: usize,
    pub corrupt_chunks: usize,
    pub unreadable_chunks: usize,
    pub repaired_chunks: usize,
    pub unrecoverable_chunks: usize,
    pub changed_files: Vec<String>,
    pub unavailable_files: Vec<String>,
    pub invalid_manifests: Vec<String>,
    pub damaged_files: Vec<String>,
    pub unrecoverable_files: Vec<String>,
}

struct Record {
    label: String,
    hash: String,
    size: u64,
    // No independent on-disk source for history entries.
    source: Option<String>,
    trash: bool,
}

#[derive(PartialEq, Eq)]
enum Status {
    Healthy,
    Repairable,
    Unreadable,
    Repaired,
}

impl Node {
    /// Hash all local originals regardless of timestamps. Keep the scan lock
    /// in the worker even if an API client disconnects during a long check.
    pub async fn check_integrity(&self, id: &str) -> Result<IntegrityReport> {
        let guard = self.lock_scan(id).await;
        let folder = self.require_folder(id)?;
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            node.check_locked(&folder)
        })
        .await
        .map_err(|e| TideError::input(format!("integrity task failed: {e}")))?
    }

    fn records_for_check(&self, id: &str) -> Result<Vec<Record>> {
        let db = self.inner.db.lock().unwrap();
        let mut stmt = db.conn().prepare(
            "SELECT path AS label, file_hash, size, path AS source, 0 AS trash
               FROM files WHERE folder_id=?1 AND deleted=0
             UNION ALL SELECT 'version:' || id || ':' || path, file_hash, size, NULL, 0
               FROM versions WHERE folder_id=?1
             UNION ALL SELECT 'trash:' || id || ':' || orig_path, file_hash, size, blob_name, 1
               FROM trash WHERE folder_id=?1 ORDER BY label",
        )?;
        let mut rows = stmt.query([id])?;
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            records.push(Record {
                label: row.get(0)?,
                hash: row.get(1)?,
                size: row.get(2)?,
                source: row.get(3)?,
                trash: row.get(4)?,
            });
        }
        Ok(records)
    }

    fn check_locked(&self, folder: &Folder) -> Result<IntegrityReport> {
        let store = self.chunk_store(&folder.id);
        let root = self.inner.folders_root.join(&folder.id);
        for dir in [self.inner.folders_root.as_path(), &root, store.root()] {
            check_directory(dir)?;
        }
        let mut report = IntegrityReport::default();
        let mut chunks = HashMap::new();
        let mut pending = Vec::new();
        let mut buf = Vec::new();
        let key = &folder.folder_key;
        for record in self.records_for_check(&folder.id)? {
            report.checked_files += 1;
            let m = match self.get_manifest(&record.hash) {
                Ok(Some(m))
                    if m.file_hash == record.hash
                        && m.size == record.size
                        && validate_manifest(&m).is_ok() =>
                {
                    m
                }
                Ok(_) | Err(TideError::Json(_) | TideError::Corrupt(_)) => {
                    report.invalid_manifests.push(record.label.clone());
                    report.damaged_files.push(record.label.clone());
                    report.unrecoverable_files.push(record.label);
                    continue;
                }
                Err(e) => return Err(e),
            };
            let mut damaged = false;
            for hash in &m.chunks {
                if let Some(state) = chunks.get(hash) {
                    damaged |= *state != Status::Healthy;
                } else {
                    let state = inspect(&store, key, hash, &mut report);
                    damaged |= state != Status::Healthy;
                    chunks.insert(hash.clone(), state);
                }
            }
            if let Some(rel) = &record.source {
                let base = if record.trash {
                    self.inner.trash_dir.as_path()
                } else {
                    Path::new(&folder.path)
                };
                let verified = open_original(base, rel)
                    .and_then(|mut f| matches_original(&mut f, &m, &mut buf).map(|ok| (f, ok)));
                match verified {
                    Ok((mut file, true)) if damaged => {
                        for (i, hash) in m.chunks.iter().enumerate() {
                            if chunks[hash] != Status::Repairable {
                                continue;
                            }
                            // Recheck the exact bytes used for repair: even an open
                            // file can be edited in place since verification.
                            let offset = i as u64 * u64::from(m.chunk_size);
                            let len = (m.size - offset).min(u64::from(m.chunk_size)) as usize;
                            let bytes = &mut buf[..len];
                            if file.seek(SeekFrom::Start(offset)).is_err()
                                || file.read_exact(bytes).is_err()
                            {
                                report.unavailable_files.push(record.label.clone());
                                break;
                            }
                            if blake3_hex(bytes) != *hash {
                                report.changed_files.push(record.label.clone());
                                break;
                            }
                            if repair(&store, key, hash, bytes).is_ok() {
                                *chunks.get_mut(hash).unwrap() = Status::Repaired;
                                report.repaired_chunks += 1;
                            }
                        }
                    }
                    Ok((_, true)) => {}
                    Ok((_, false)) => report.changed_files.push(record.label.clone()),
                    Err(_) => report.unavailable_files.push(record.label.clone()),
                }
            }
            if damaged {
                let remaining: Vec<_> = m
                    .chunks
                    .into_iter()
                    .filter(|h| matches!(chunks[h], Status::Repairable | Status::Unreadable))
                    .collect();
                if !remaining.is_empty() {
                    pending.push((record.label.clone(), remaining));
                }
                report.damaged_files.push(record.label);
            }
        }
        for (label, hashes) in pending {
            if hashes.iter().any(|h| chunks[h] != Status::Repaired) {
                report.unrecoverable_files.push(label);
            }
        }
        report.checked_chunks = chunks.len();
        report.unrecoverable_chunks =
            report.missing_chunks + report.corrupt_chunks + report.unreadable_chunks
                - report.repaired_chunks;
        self.add_event(
            Some(&folder.id),
            "integrity_completed",
            &format!(
                "파일 {}개 검사 · 청크 {}개 복구 · 복구 불가 파일 {}개",
                report.checked_files,
                report.repaired_chunks,
                report.unrecoverable_files.len()
            ),
        );
        Ok(report)
    }
}

// Missing store directories can be recreated by the atomic writer. Never
// traverse a symlink or use a special file as a chunk or original.
fn check_directory(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(TideError::input("unexpected chunk store directory")),
        Err(e) => Err(e.into()),
    }
}

fn chunk_present(store: &ChunkStore, hash: &str) -> Result<bool> {
    let dir = store.root().join(&hash[..2]);
    check_directory(&dir)?;
    match fs::symlink_metadata(dir.join(hash)) {
        Ok(meta) if meta.is_file() => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Ok(_) => Err(TideError::input("unexpected chunk type")),
        Err(e) => Err(e.into()),
    }
}

fn inspect(
    store: &ChunkStore,
    key: &FolderKey,
    hash: &str,
    report: &mut IntegrityReport,
) -> Status {
    match chunk_present(store, hash) {
        Ok(false) => report.missing_chunks += 1,
        Ok(true) => match store.get_plaintext(hash, key) {
            Ok(_) => return Status::Healthy,
            Err(TideError::Crypto(_) | TideError::Corrupt(_)) => report.corrupt_chunks += 1,
            Err(_) => {
                report.unreadable_chunks += 1;
                return Status::Unreadable;
            }
        },
        Err(_) => {
            report.unreadable_chunks += 1;
            return Status::Unreadable;
        }
    }
    Status::Repairable
}

fn repair(store: &ChunkStore, key: &FolderKey, hash: &str, data: &[u8]) -> Result<()> {
    chunk_present(store, hash)?;
    store.put_plaintext(hash, data, key)?;
    store.get_plaintext(hash, key)?;
    Ok(())
}

fn open_original(base: &Path, rel: &str) -> Result<File> {
    tide_core::paths::validate_rel_path(rel)?;
    let mut path = base.to_path_buf();
    for part in rel.split('/') {
        if !fs::symlink_metadata(&path)?.is_dir() {
            return Err(TideError::input("unsafe source directory"));
        }
        path.push(part);
    }
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(TideError::input("not a regular source file"));
    }
    Ok(File::open(path)?)
}

fn matches_original(file: &mut File, m: &Manifest, buf: &mut Vec<u8>) -> Result<bool> {
    if file.metadata()?.len() != m.size {
        return Ok(false);
    }
    let mut left = m.size;
    for hash in &m.chunks {
        let len = left.min(u64::from(m.chunk_size)) as usize;
        if len > buf.len() {
            buf.resize(len, 0);
        }
        file.read_exact(&mut buf[..len])?;
        if blake3_hex(&buf[..len]) != *hash {
            return Ok(false);
        }
        left -= len as u64;
    }
    Ok(file.read(&mut [0])? == 0)
}
