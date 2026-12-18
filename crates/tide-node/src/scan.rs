//! Folder scanning: diff disk vs index, hash changed files, store chunks,
//! update journal/history/events. Runs inside `spawn_blocking`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use tide_core::chunker;
use tide_core::db::{Db, Entry, Folder};
use tide_core::error::{Result, TideError};
use tide_core::ignore::IgnoreMatcher;
use tide_core::now_ms;

use crate::node::{Node, PendingMassDelete, ScanStats};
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

/// Mark one previously indexed file as locally deleted (tombstone) so the
/// deletion propagates to peers, keeping its old version in history.
#[allow(clippy::too_many_arguments)]
fn mark_deleted(
    db: &Db,
    folder: &Folder,
    path: &str,
    e: &Entry,
    now: i64,
    device_id: &str,
    history_limit: u32,
) -> Result<()> {
    db.add_version(&folder.id, e, "local_delete", history_limit)?;
    let ne = Entry {
        path: path.to_string(),
        file_hash: String::new(),
        size: 0,
        mtime_ms: now,
        version: e.version + 1,
        device_id: device_id.to_string(),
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
    Ok(())
}

pub fn scan_folder_blocking(
    node: &Node,
    folder: &Folder,
    allow_mass_delete: bool,
) -> Result<(ScanStats, Vec<String>)> {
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
    // Hashes of files newly added under a path in this scan: a deletion whose
    // hash shows up here is a move/rename and is processed normally (A2).
    let mut added_hashes: HashSet<String> = HashSet::new();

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
                    added_hashes.insert(manifest.file_hash.clone());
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
                added_hashes.insert(manifest.file_hash.clone());
            }
        }
    }

    // 2. Deletions: indexed as active but missing on disk (including paths now excluded).
    let mut existing_sorted: Vec<(&String, &Entry)> = existing.iter().collect();
    existing_sorted.sort_by(|a, b| a.0.cmp(b.0));

    let mut candidates: Vec<(&String, &Entry)> = Vec::new();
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
        candidates.push((path, e));
    }

    // A2: separate moves/renames (content still present at a newly added path
    // in this scan) from true deletions. Renames propagate normally and never
    // count toward the mass-delete guard.
    let mut renames: Vec<(&String, &Entry)> = Vec::new();
    let mut deletions: Vec<(&String, &Entry)> = Vec::new();
    for (path, e) in candidates {
        if !e.file_hash.is_empty() && added_hashes.contains(&e.file_hash) {
            renames.push((path, e));
        } else {
            deletions.push((path, e));
        }
    }

    for (path, e) in &renames {
        mark_deleted(&db, folder, path, e, now, &device_id, history_limit)?;
        changed.push((*path).clone());
        stats.removed += 1;
    }

    // A2 mass-delete guard: hold propagation when one scan would delete more
    // than `mass_delete_max_files` files OR more than
    // `mass_delete_max_ratio_percent`% of the active index (the ratio rule
    // applies only from `mass_delete_ratio_min_files` deletions upward).
    let config = node.config();
    let active_total = existing.values().filter(|e| !e.deleted).count();
    let max_files = config.mass_delete_max_files;
    let max_ratio = config.mass_delete_max_ratio_percent;
    let ratio_min_files = config.mass_delete_ratio_min_files.max(1);
    let over_count = max_files > 0 && deletions.len() > max_files;
    let over_ratio = max_ratio > 0
        && deletions.len() >= ratio_min_files
        && active_total > 0
        && (deletions.len() as u64) * 100 > (active_total as u64) * (max_ratio as u64);
    let would_hold = !deletions.is_empty() && (over_count || over_ratio);
    let hold_key = PendingMassDelete::meta_key(&folder.id);
    let prev_hold = crate::node::read_mass_delete_hold(&db, &folder.id);

    if would_hold && !allow_mass_delete {
        let count = deletions.len();
        let ratio_percent = if active_total > 0 {
            (count as u64 * 100 / active_total as u64) as u32
        } else {
            0
        };
        let mut reasons: Vec<String> = Vec::new();
        if over_count {
            reasons.push(format!(
                "삭제 후보 {count}개가 절대 상한 {max_files}개 초과"
            ));
        }
        if over_ratio {
            reasons.push(format!(
                "삭제 후보 {count}개가 색인 활성 파일 {active_total}개 대비 {ratio_percent}%로 비율 상한 {max_ratio}% 초과"
            ));
        }
        let pd = PendingMassDelete {
            folder_id: folder.id.clone(),
            count,
            indexed_files: active_total,
            ratio_percent,
            max_files,
            max_ratio_percent: max_ratio,
            reason: reasons.join("; "),
            sample_paths: deletions
                .iter()
                .take(20)
                .map(|(p, _)| (*p).clone())
                .collect(),
            created_ms: now,
        };
        let same_as_prev = prev_hold
            .as_ref()
            .map(|p| {
                p.count == pd.count
                    && p.indexed_files == pd.indexed_files
                    && p.sample_paths == pd.sample_paths
            })
            .unwrap_or(false);
        if !same_as_prev {
            db.set_meta(&hold_key, &serde_json::to_string(&pd)?)?;
            let ev_msg = format!(
                "대량 삭제 보류: 로컬에서 {count}개 파일이 사라진 것으로 보여 삭제 전파를 보류했습니다 ({}). 정말 삭제한 것이면 `tide folder rescan <id> --allow-mass-delete`(또는 API allow_mass_delete / confirm-deletes)로 확인하세요",
                pd.reason
            );
            tracing::warn!(folder = %folder.id, "{ev_msg}");
            db.add_event(Some(&folder.id), "mass_delete_held", &ev_msg)?;
        } else {
            tracing::debug!(
                folder = %folder.id,
                "대량 삭제 보류 유지: {count}개 (이미 보류 중)"
            );
        }
        stats.held_deletions = count;
    } else {
        for (path, e) in &deletions {
            mark_deleted(&db, folder, path, e, now, &device_id, history_limit)?;
            changed.push((*path).clone());
            stats.removed += 1;
        }
        if allow_mass_delete && would_hold {
            db.delete_meta(&hold_key)?;
            let msg = format!(
                "대량 삭제 확인됨: {}개 파일의 삭제를 전파합니다",
                deletions.len()
            );
            tracing::warn!(folder = %folder.id, "{msg}");
            db.add_event(Some(&folder.id), "mass_delete_confirmed", &msg)?;
        } else if prev_hold.is_some() {
            db.delete_meta(&hold_key)?;
            let msg = if deletions.is_empty() {
                "대량 삭제 보류 해소: 삭제 후보가 사라졌습니다 (파일이 다시 보입니다)".to_string()
            } else {
                format!(
                    "대량 삭제 보류 해소: 남은 삭제 후보 {}개는 임계치 이하입니다",
                    deletions.len()
                )
            };
            db.add_event(Some(&folder.id), "mass_delete_cleared", &msg)?;
        }
    }

    Ok((stats, changed))
}
