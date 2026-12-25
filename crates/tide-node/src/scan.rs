//! Folder scanning: diff disk vs index, hash changed files, store chunks,
//! update journal/history/events. Runs inside `spawn_blocking`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use tide_core::chunker;
use tide_core::db::{Db, Entry, Folder};
use tide_core::error::{Result, TideError};
use tide_core::ignore::IgnoreMatcher;
use tide_core::now_ms;

use crate::node::{Node, PendingMassDelete, ScanStats};
use crate::util::{file_stamp, mtime_ms};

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
        ancestry: e.child_ancestry(),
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

struct DiskFile {
    size: u64,
    mtime: i64,
    stamp: String,
}

impl DiskFile {
    fn new(meta: &std::fs::Metadata) -> Self {
        Self {
            size: meta.len(),
            mtime: mtime_ms(meta),
            stamp: file_stamp(meta),
        }
    }
}

/// Never infer a deletion from an incomplete walk. The caller retries
/// transient failures and retains the last good index in the meantime.
fn walk(
    root: &Path,
    folder: &Folder,
    matcher: &IgnoreMatcher,
    stats: &mut ScanStats,
) -> Result<BTreeMap<String, DiskFile>> {
    let mut disk = BTreeMap::new();
    let mut stack: Vec<(PathBuf, String)> = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, rel_dir)) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| TideError::input("non-UTF-8 filename during scan"))?;
            let rel = if rel_dir.is_empty() {
                name
            } else {
                format!("{rel_dir}/{name}")
            };
            if tide_core::ignore::is_temp_name(&rel) {
                stats.skipped += 1;
                continue;
            }
            let ft = entry.file_type()?;
            if ft.is_dir() {
                if !dir_may_contain(&rel, &folder.selected_subpaths)
                    || matcher.is_ignored(&rel, true)
                {
                    stats.skipped += 1;
                    continue;
                }
                stack.push((entry.path(), rel));
            } else if ft.is_file() {
                if matcher.is_excluded(&rel, false, &folder.selected_subpaths) {
                    stats.skipped += 1;
                    continue;
                }
                disk.insert(rel, DiskFile::new(&entry.metadata()?));
            }
        }
    }
    Ok(disk)
}

/// Fast path for regular files only. Missing paths, folder moves, policy
/// changes and pending deletions require a whole-folder view for the guard.
fn changed_files(
    root: &Path,
    folder: &Folder,
    matcher: &IgnoreMatcher,
    paths: HashSet<PathBuf>,
) -> Option<BTreeMap<String, DiskFile>> {
    let mut disk = BTreeMap::new();
    for path in paths {
        let rel = tide_core::paths::relativize(root, &path)?;
        if rel == ".tideignore" {
            return None;
        }
        if tide_core::ignore::is_temp_name(&rel) {
            continue;
        }
        let meta = path.symlink_metadata().ok()?;
        if !meta.is_file() || path.canonicalize().ok()? != path {
            return None;
        }
        if !matcher.is_excluded(&rel, false, &folder.selected_subpaths) {
            disk.insert(rel, DiskFile::new(&meta));
        }
    }
    Some(disk)
}

pub(crate) enum DeletePolicy {
    Guard,
    Force,
    Confirm(Option<String>),
}

pub fn scan_folder_blocking(
    node: &Node,
    folder: &Folder,
    policy: DeletePolicy,
    paths: Option<HashSet<PathBuf>>,
) -> Result<(ScanStats, Vec<String>)> {
    let root = Path::new(&folder.path);
    if !root.is_dir() {
        return Err(TideError::input(format!(
            "folder path is not a directory: {}",
            root.display()
        )));
    }
    let matcher = IgnoreMatcher::load(root, &folder.excludes)?;
    let store = node.chunk_store(&folder.id);
    let chunk_size = folder.chunk_size as usize;
    let device_id = node.device_id();
    let history_limit = node.config().history_limit;

    let mut stats = ScanStats::default();
    let counters = &node.inner.stats;
    // The folder lock covers the whole scan. Never infer permission to
    // propagate deletions from a missing or unreadable approval record.
    let prev_hold = crate::node::read_mass_delete_hold(&node.inner.db.lock().unwrap(), &folder.id)?;
    if prev_hold.is_none() {
        match policy {
            // Keep the original idempotent empty POST contract. No scan or
            // propagation is allowed without an outstanding approval.
            DeletePolicy::Confirm(None) => return Ok((stats, Vec::new())),
            DeletePolicy::Confirm(Some(_)) => {
                return Err(TideError::input("승인 대기 중인 삭제가 없습니다."))
            }
            _ => {}
        }
    }
    node.observe_ignore_rules(&folder.id, &matcher);
    let touched = paths
        .filter(|_| prev_hold.is_none())
        .and_then(|paths| changed_files(root, folder, &matcher, paths));
    let incremental = touched.is_some();
    let (disk, rows) = if let Some(disk) = touched {
        let db = node.inner.db.lock().unwrap();
        let mut rows = Vec::new();
        for path in disk.keys() {
            if let Some(entry) = db.get_entry(&folder.id, path)? {
                rows.push((entry, db.file_stamp(&folder.id, path)?));
            }
        }
        counters.incremental_scans.fetch_add(1, Ordering::Relaxed);
        (disk, rows)
    } else {
        let disk = walk(root, folder, &matcher, &mut stats)?;
        let rows = node.inner.db.lock().unwrap().scan_entries(&folder.id)?;
        counters.full_scans.fetch_add(1, Ordering::Relaxed);
        (disk, rows)
    };
    counters
        .files_examined
        .fetch_add(disk.len() as u64, Ordering::Relaxed);
    let existing: BTreeMap<_, _> = rows
        .into_iter()
        .map(|(e, stamp)| (e.path.clone(), (e, stamp)))
        .collect();

    // Hold only the folder lock during disk I/O. A large file should not
    // monopolize the node's database or block unrelated API requests.
    let mut prepared = Vec::new();
    for (rel, file) in &disk {
        let old = existing.get(rel);
        if old.is_some_and(|(e, stamp)| {
            !e.deleted
                && e.size == file.size
                && e.mtime_ms == file.mtime
                && stamp.as_ref() == Some(&file.stamp)
        }) {
            stats.unchanged += 1;
            continue;
        }
        let full = root.join(rel);
        // The content id depends on chunk boundaries. A touch or chmod of a
        // received file must not create a new version on a differently
        // configured node.
        let boundaries = match old {
            Some((entry, _)) if !entry.deleted && entry.size == file.size => node
                .get_manifest(&entry.file_hash)?
                .map_or(chunk_size, |m| m.chunk_size as usize),
            _ => chunk_size,
        };
        let manifest = chunker::scan_file(&full, boundaries, Some((&store, &folder.folder_key)))?;
        if file_stamp(&std::fs::symlink_metadata(&full)?) != file.stamp
            || manifest.size != file.size
        {
            return Err(TideError::input(format!(
                "file changed while scanning: {rel}"
            )));
        }
        prepared.push((rel, file, manifest));
    }

    let db = node.inner.db.lock().unwrap();
    let tx = db.conn().unchecked_transaction()?;
    let now = now_ms();
    let mut changed = Vec::new();
    let mut added_hashes = HashMap::<String, usize>::new();
    for (rel, file, manifest) in prepared {
        let old = existing.get(rel).map(|(e, _)| e);
        db.put_manifest(&manifest)?;
        match old {
            Some(e) if !e.deleted && e.file_hash == manifest.file_hash => {
                // Touched only (mtime/size changed, content identical).
                let mut ne = e.clone();
                ne.size = manifest.size;
                ne.mtime_ms = file.mtime;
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
                    mtime_ms: file.mtime,
                    version: e.version + 1,
                    device_id: device_id.clone(),
                    deleted: false,
                    synced_hash: e.synced_hash.clone(),
                    ancestry: e.child_ancestry(),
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
                    *added_hashes.entry(manifest.file_hash).or_default() += 1;
                } else {
                    stats.changed += 1;
                }
            }
            None => {
                let ne = Entry {
                    path: rel.clone(),
                    file_hash: manifest.file_hash.clone(),
                    size: manifest.size,
                    mtime_ms: file.mtime,
                    version: 1,
                    device_id: device_id.clone(),
                    deleted: false,
                    synced_hash: None,
                    ancestry: Default::default(),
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
                *added_hashes.entry(manifest.file_hash).or_default() += 1;
            }
        }
        db.set_file_stamp(&folder.id, rel, &file.stamp)?;
    }

    if incremental {
        node.note_readonly_changes(&db, folder, &changed)?;
        tx.commit()?;
        return Ok((stats, changed));
    }

    let mut candidates = Vec::new();
    for (path, (e, _)) in &existing {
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
        // Each new path can account for at most one removed path, even
        // when many unrelated files share a hash (e.g. empty documents).
        if let Some(count) = added_hashes.get_mut(&e.file_hash).filter(|n| **n > 0) {
            *count -= 1;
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
    let active_total = existing.values().filter(|(e, _)| !e.deleted).count();
    let max_files = config.mass_delete_max_files;
    let max_ratio = config.mass_delete_max_ratio_percent;
    let ratio_min_files = config.mass_delete_ratio_min_files.max(1);
    let over_count = max_files > 0 && deletions.len() > max_files;
    let over_ratio = max_ratio > 0
        && deletions.len() >= ratio_min_files
        && active_total > 0
        && (deletions.len() as u64) * 100 > (active_total as u64) * (max_ratio as u64);
    // A partially remounted volume can bring the count back below the
    // threshold. Keep the remainder on hold until it too returns or is approved.
    let would_hold = !deletions.is_empty() && (over_count || over_ratio || prev_hold.is_some());
    let hold_key = PendingMassDelete::meta_key(&folder.id);

    // BTreeMap iteration makes this stable across process restarts.
    let revision = if would_hold {
        let candidates: Vec<_> = deletions
            .iter()
            .map(|(p, e)| (p, e.version, &e.file_hash))
            .collect();
        tide_core::crypto::blake3_hex(&serde_json::to_vec(&candidates)?)
    } else {
        String::new()
    };
    let stale_confirmation = match &policy {
        DeletePolicy::Confirm(expected) => {
            !prev_hold
                .as_ref()
                .is_some_and(|hold| hold.revision == revision)
                || expected.as_ref().is_some_and(|r| r != &revision)
        }
        _ => false,
    };
    let allow_mass_delete = !matches!(policy, DeletePolicy::Guard) && !stale_confirmation;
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
        if stale_confirmation {
            reasons.push("삭제 대상 변경으로 재확인 필요".into());
        } else if !over_ratio && !over_count {
            reasons.push("보류된 파일 일부가 여전히 보이지 않습니다".into());
        }
        let pd = PendingMassDelete {
            revision,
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
                    && p.revision == pd.revision
            })
            .unwrap_or(false);
        if !same_as_prev {
            db.set_meta(&hold_key, &serde_json::to_string(&pd)?)?;
            let ev_msg = format!(
                "대량 삭제 보류: 로컬에서 {count}개 파일이 사라진 것으로 보여 삭제 전파를 보류했습니다 ({}). 정말 삭제한 것이면 `tide folder confirm-deletes <id>`(또는 API allow_mass_delete / confirm-deletes)로 확인하세요",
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
            db.add_event(
                Some(&folder.id),
                "mass_delete_cleared",
                "대량 삭제 보류 해소: 삭제 후보가 사라졌습니다",
            )?;
        }
    }

    node.note_readonly_changes(&db, folder, &changed)?;
    tx.commit()?;
    Ok((stats, changed))
}
