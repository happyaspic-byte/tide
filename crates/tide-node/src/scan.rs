//! Folder scanning: diff disk vs index, hash changed files, store chunks,
//! update journal/history/events. Runs inside `spawn_blocking`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use tide_core::chunker;
use tide_core::db::{Entry, Folder};
use tide_core::error::{Result, TideError};
use tide_core::ignore::IgnoreMatcher;
use tide_core::now_ms;

use crate::node::{Node, ScanStats};
use crate::util::mtime_ms;

fn dir_may_contain(rel_dir: &str, subs: &[String]) -> bool {
    if subs.is_empty() {
        return true;
    }
    subs.iter().any(|s| {
        let s = s.trim().trim_matches('/');
        s.is_empty()
            || rel_dir == s
            || rel_dir.starts_with(&format!("{s}/"))
            || s.starts_with(&format!("{rel_dir}/"))
    })
}

pub fn scan_folder_blocking(node: &Node, folder: &Folder) -> Result<(ScanStats, Vec<String>)> {
    let root = Path::new(&folder.path);
    if !root.is_dir() {
        return Err(TideError::input(format!(
            "folder path is not a directory: {}",
            root.display()
        )));
    }
    let matcher = IgnoreMatcher::load(root, &folder.excludes);
    let store = node.chunk_store(&folder.id);
    let chunk_size = folder.chunk_size as usize;
    let device_id = node.device_id();
    let history_limit = node.config().history_limit;

    // 1. Walk the disk.
    let mut disk: HashMap<String, (u64, i64)> = HashMap::new();
    let mut stats = ScanStats::default();
    let mut stack: Vec<(PathBuf, String)> = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, rel_dir)) = stack.pop() {
        let rd = match std::fs::read_dir(&dir) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("read_dir {}: {e}", dir.display());
                continue;
            }
        };
        for entry in rd.flatten() {
            let ft = match entry.file_type() {
                Ok(t) => t,
                Err(_) => continue,
            };
            let name = entry.file_name().to_string_lossy().to_string();
            let rel = if rel_dir.is_empty() {
                name
            } else {
                format!("{rel_dir}/{name}")
            };
            let path = entry.path();
            if ft.is_dir() {
                if !dir_may_contain(&rel, &folder.selected_subpaths) {
                    stats.skipped += 1;
                    continue;
                }
                if matcher.is_ignored(&rel, true) {
                    stats.skipped += 1;
                    continue;
                }
                stack.push((path, rel));
            } else if ft.is_file() {
                if matcher.is_excluded(&rel, false, &folder.selected_subpaths) {
                    stats.skipped += 1;
                    continue;
                }
                let meta = match entry.metadata() {
                    Ok(m) => m,
                    Err(_) => continue,
                };
                disk.insert(rel, (meta.len(), mtime_ms(&meta)));
            }
            // symlinks and special files are skipped
        }
    }

    let db = node.inner.db.lock().unwrap();
    let existing: HashMap<String, Entry> = db
        .list_entries(&folder.id)?
        .into_iter()
        .map(|e| (e.path.clone(), e))
        .collect();
    let now = now_ms();
    let mut changed: Vec<String> = Vec::new();

    let mut disk_sorted: Vec<(String, (u64, i64))> =
        disk.iter().map(|(k, v)| (k.clone(), *v)).collect();
    disk_sorted.sort_by(|a, b| a.0.cmp(&b.0));

    for (rel, (size, mtime)) in &disk_sorted {
        let old = existing.get(rel);
        if let Some(e) = old {
            if !e.deleted && e.size == *size && e.mtime_ms == *mtime {
                stats.unchanged += 1;
                continue;
            }
        }
        let full = root.join(rel);
        let manifest =
            match chunker::scan_file(&full, chunk_size, Some((&store, &folder.folder_key))) {
                Ok(m) => m,
                Err(e) => {
                    // File may have vanished or be unreadable mid-scan; retry next scan.
                    tracing::debug!("scan {rel}: {e}");
                    continue;
                }
            };
        db.put_manifest(&manifest)?;
        match old {
            Some(e) if !e.deleted && e.file_hash == manifest.file_hash => {
                // Touched only (mtime/size changed, content identical).
                let mut ne = e.clone();
                ne.size = manifest.size;
                ne.mtime_ms = *mtime;
                db.upsert_entry(&folder.id, &ne)?;
                stats.unchanged += 1;
            }
            Some(e) => {
                let resurrected = e.deleted;
                if !e.deleted {
                    db.add_version(&folder.id, e, "local_change", history_limit)?;
                }
                let ne = Entry {
                    path: rel.clone(),
                    file_hash: manifest.file_hash.clone(),
                    size: manifest.size,
                    mtime_ms: *mtime,
                    version: e.version + 1,
                    device_id: device_id.clone(),
                    deleted: false,
                    synced_hash: e.synced_hash.clone(),
                };
                db.upsert_entry(&folder.id, &ne)?;
                db.add_journal(
                    &folder.id,
                    rel,
                    if resurrected {
                        "local_restore"
                    } else {
                        "local_put"
                    },
                    Some(&ne.file_hash),
                )?;
                db.add_event(
                    Some(&folder.id),
                    if resurrected {
                        "local_file_added"
                    } else {
                        "local_file_changed"
                    },
                    &format!("로컬 변경: {rel}"),
                )?;
                changed.push(rel.clone());
                if resurrected {
                    stats.added += 1;
                } else {
                    stats.changed += 1;
                }
            }
            None => {
                let ne = Entry {
                    path: rel.clone(),
                    file_hash: manifest.file_hash.clone(),
                    size: manifest.size,
                    mtime_ms: *mtime,
                    version: 1,
                    device_id: device_id.clone(),
                    deleted: false,
                    synced_hash: None,
                };
                db.upsert_entry(&folder.id, &ne)?;
                db.add_journal(&folder.id, rel, "local_add", Some(&ne.file_hash))?;
                db.add_event(
                    Some(&folder.id),
                    "local_file_added",
                    &format!("로컬 파일 추가: {rel}"),
                )?;
                changed.push(rel.clone());
                stats.added += 1;
            }
        }
    }

    // 2. Deletions: indexed as active but missing on disk (including paths now excluded).
    let mut existing_sorted: Vec<(&String, &Entry)> = existing.iter().collect();
    existing_sorted.sort_by(|a, b| a.0.cmp(b.0));
    for (path, e) in existing_sorted {
        if e.deleted {
            continue;
        }
        if disk.contains_key(path.as_str()) {
            continue;
        }
        if matcher.is_excluded(path, false, &folder.selected_subpaths) {
            // Selective sync: path is now excluded on this device (`.tideignore`,
            // device excludes or subpath selection). Drop the local row without
            // propagating a deletion to peers.
            db.delete_entry_row(&folder.id, path)?;
            db.add_journal(&folder.id, path, "local_unselect", None)?;
            stats.skipped += 1;
            continue;
        }
        db.add_version(&folder.id, e, "local_delete", history_limit)?;
        let ne = Entry {
            path: path.clone(),
            file_hash: String::new(),
            size: 0,
            mtime_ms: now,
            version: e.version + 1,
            device_id: device_id.clone(),
            deleted: true,
            synced_hash: e.synced_hash.clone(),
        };
        db.upsert_entry(&folder.id, &ne)?;
        db.add_journal(&folder.id, path, "local_delete", None)?;
        db.add_event(
            Some(&folder.id),
            "local_file_removed",
            &format!("로컬 삭제: {path}"),
        )?;
        changed.push(path.clone());
        stats.removed += 1;
    }

    Ok((stats, changed))
}
