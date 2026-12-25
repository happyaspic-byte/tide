//! Verified, rollback-capable restores. Never consume the trash blob or
//! replace a user's file until all of the replacement bytes are available.
use std::fs;
use std::path::Path;

use tide_core::chunker::{self, Manifest};
use tide_core::db::{Entry, Folder};
use tide_core::error::{Result, TideError};

use crate::sync::preserve_if_needed;
use crate::util::{file_stamp, mtime_ms, safe_target_path, StagedFile};
use crate::Node;

enum Source {
    History { path: String, version_id: i64 },
    Trash(i64),
}

impl Node {
    /// Restore an older version as a new local change.
    pub async fn restore_version(
        &self,
        folder_id: &str,
        path: &str,
        version_id: i64,
    ) -> Result<Entry> {
        tide_core::paths::validate_rel_path(path)?;
        self.restore(
            folder_id,
            Source::History {
                path: path.to_owned(),
                version_id,
            },
        )
        .await
    }

    /// Restore from trash without overwriting a file at the original path.
    pub async fn restore_trash(&self, trash_id: i64) -> Result<Entry> {
        let record = self
            .inner
            .db
            .lock()
            .unwrap()
            .get_trash(trash_id)?
            .ok_or_else(|| TideError::NotFound(format!("trash {trash_id}")))?;
        self.restore(&record.folder_id, Source::Trash(trash_id))
            .await
    }

    async fn restore(&self, folder_id: &str, source: Source) -> Result<Entry> {
        let guard = self.lock_scan(folder_id).await;
        let folder = self.require_folder(folder_id)?;
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let entry = node.restore_locked(&folder, source)?;
            node.bump_epoch();
            Ok(entry)
        })
        .await
        .map_err(|e| TideError::input(format!("restore task failed: {e}")))?
    }

    fn restore_locked(&self, folder: &Folder, source: Source) -> Result<Entry> {
        let id = &folder.id;
        let store = self.chunk_store(id);
        // Re-read the selected record under the scan lock. Another restore
        // or a history prune may have completed while we waited.
        let (path, manifest, trash, message) = match source {
            Source::History { path, version_id } => {
                let version = self
                    .inner
                    .db
                    .lock()
                    .unwrap()
                    .get_version(version_id)?
                    .ok_or_else(|| TideError::NotFound(format!("version {version_id}")))?;
                if version.folder_id != *id || version.path != path {
                    return Err(TideError::input("version does not belong to this path"));
                }
                let manifest = self
                    .get_manifest(&version.file_hash)?
                    .ok_or_else(|| TideError::corrupt("history manifest missing"))?;
                verify(&manifest, &version.file_hash, version.size)?;
                let msg = format!("히스토리 복원: {path} (v{})", version.version);
                (path, manifest, None, msg)
            }
            Source::Trash(trash_id) => {
                let rec = self
                    .inner
                    .db
                    .lock()
                    .unwrap()
                    .get_trash(trash_id)?
                    .filter(|rec| rec.folder_id == *id)
                    .ok_or_else(|| TideError::NotFound(format!("trash {trash_id}")))?;
                let blob = self.inner.trash_dir.join(&rec.blob_name);
                if !fs::symlink_metadata(&blob)?.is_file() {
                    return Err(TideError::corrupt("trash blob missing"));
                }
                let boundaries = self
                    .get_manifest(&rec.file_hash)?
                    .map_or(folder.chunk_size, |m| m.chunk_size);
                let manifest = chunker::scan_file(
                    &blob,
                    boundaries as usize,
                    Some((&store, &folder.folder_key)),
                )?;
                verify(&manifest, &rec.file_hash, rec.size)?;
                let msg = format!("휴지통에서 복원: {}", rec.orig_path);
                (rec.orig_path, manifest, Some((trash_id, blob)), msg)
            }
        };
        let target = safe_target_path(Path::new(&folder.path), &path)?;
        if trash.is_some() && target.try_exists()? {
            return Err(TideError::input(
                "원래 경로에 이미 파일이 있습니다 (먼저 다른 이름으로 옮기세요)",
            ));
        }
        let staged = StagedFile::beside(&target);
        chunker::write_file_from_chunks(&staged.0, &manifest, |_, hash| {
            store.get_plaintext(hash, &folder.folder_key)
        })?;
        let old = self.inner.db.lock().unwrap().get_entry(id, &path)?;
        let mut entry = Entry {
            path: path.clone(),
            file_hash: manifest.file_hash.clone(),
            size: manifest.size,
            mtime_ms: 0,
            version: old.as_ref().map_or(1, |e| e.version + 1),
            device_id: self.device_id(),
            deleted: false,
            synced_hash: old.as_ref().and_then(|e| e.synced_hash.clone()),
            ancestry: old.as_ref().map(Entry::child_ancestry).unwrap_or_default(),
        };
        let checked = if trash.is_none() {
            Some(preserve_if_needed(
                self,
                folder,
                &entry,
                old.as_ref(),
                None,
            )?)
        } else {
            None
        };
        staged.install(
            &target,
            &manifest,
            checked
                .as_ref()
                .map(|c| c.replacement(self, id, &path, &target))
                .transpose()?
                .flatten(),
            |meta, intent| {
                entry.mtime_ms = mtime_ms(meta);
                let db = self.inner.db.lock().unwrap();
                let tx = db.conn().unchecked_transaction()?;
                // A missing path can still have a live entry while deletion is on hold.
                if let Some(old) = &old {
                    db.add_version(id, old, "before_restore", self.config().history_limit)?;
                }
                let (operation, event) = if let Some((trash_id, _)) = &trash {
                    db.put_manifest(&manifest)?;
                    db.remove_trash(*trash_id)?;
                    ("trash_restore", "trash_restored")
                } else {
                    ("restore", "restore")
                };
                db.upsert_entry(id, &entry)?;
                db.set_file_stamp(id, &path, &file_stamp(meta))?;
                db.delete_partial(id, &path)?;
                db.add_journal(id, &path, operation, Some(&entry.file_hash))?;
                db.add_event(Some(id), event, &message)?;
                self.note_readonly_changes(&db, folder, std::slice::from_ref(&entry.path))?;
                if let Some(op) = intent {
                    op.mark_committed(&db)?;
                }
                tx.commit()?;
                Ok(())
            },
        )?;
        if let Some((_, blob)) = trash {
            if let Err(e) = fs::remove_file(&blob) {
                tracing::warn!(?blob, "could not remove restored trash blob: {e}");
            }
        }
        Ok(entry)
    }
}

fn verify(manifest: &Manifest, hash: &str, size: u64) -> Result<()> {
    chunker::validate_manifest(manifest)?;
    if manifest.file_hash != hash || manifest.size != size {
        return Err(TideError::corrupt(
            "restore contents do not match the selected version",
        ));
    }
    Ok(())
}
