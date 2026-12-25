//! Prepare before displacement. Commit the displaced stamp with the new index
//! entry. Retire only after cleanup. Never undo a committed deletion on replay.
use crate::util::{random_hex, safe_target_path, StagedFile};
use crate::Node;
use std::{fs, path::Path};
use tide_core::{
    chunker,
    db::Db,
    error::{Result, TideError},
};

#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    folder: String,
    path: String,
    backup: String,
    trash: bool,
    // Older intents were created only after a snapshot existed.
    #[serde(default)]
    before_move: bool,
    #[serde(default)]
    committed_stamp: Option<String>,
}

pub(crate) struct Intent<'a> {
    node: &'a Node,
    key: String,
    pending: bool,
    record: Record,
}

impl<'a> Intent<'a> {
    pub fn begin(node: &'a Node, folder: &str, path: &str, backup: &Path) -> Result<Self> {
        crate::util::sync_parent(backup)?;
        let record = Record {
            folder: folder.into(),
            path: path.into(),
            // New operations always displace within the sync root. Replay
            // still understands older cross-volume trash intents.
            trash: false,
            before_move: true,
            committed_stamp: None,
            backup: backup
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| TideError::input("invalid recovery filename"))?
                .into(),
        };
        let key = format!("file-op:{}", random_hex(16));
        node.inner
            .db
            .lock()
            .unwrap()
            .set_meta(&key, &serde_json::to_string(&record)?)?;
        Ok(Self {
            node,
            key,
            pending: true,
            record,
        })
    }

    pub fn set_stamp(&mut self, stamp: &str) {
        self.record.committed_stamp = Some(stamp.into());
    }
    // Called in the same transaction as the file index mutation.
    pub fn mark_committed(&self, db: &Db) -> Result<()> {
        db.set_meta(&self.key, &serde_json::to_string(&self.record)?)
    }
    pub fn finalize(&self, backup: &Path) -> Result<()> {
        cleanup_committed(
            backup,
            &self.key,
            self.record
                .committed_stamp
                .as_deref()
                .ok_or_else(|| TideError::corrupt("missing displaced stamp"))?,
        )?;
        self.node.inner.db.lock().unwrap().delete_meta(&self.key)
    }
    pub fn disarm(&mut self) {
        self.pending = false;
    }
}

impl Drop for Intent<'_> {
    fn drop(&mut self) {
        // Normal failure rolled back on disk. A process kill skips destructors.
        if self.pending && !std::thread::panicking() {
            if let Err(e) = self.node.inner.db.lock().unwrap().delete_meta(&self.key) {
                tracing::error!("could not retire file intent: {e}");
            }
        }
    }
}

#[test]
fn late_target_creation_keeps_both_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("doc");
    let backup = dir.path().join("backup");
    fs::write(&backup, b"previous").unwrap();
    let expected = chunker::scan_file(&backup, 1024, None).unwrap();
    fs::write(&target, b"new edit").unwrap();
    assert!(!restore_at(&backup, &target, &expected).unwrap());
    assert_eq!(fs::read(&target).unwrap(), b"new edit");
    let recovered = dir.path().join("recovered");
    assert!(restore_at(&backup, &recovered, &expected).unwrap());
    assert_eq!(fs::read(&recovered).unwrap(), b"previous");
}

fn restore_at(backup: &Path, dest: &Path, expected: &chunker::Manifest) -> Result<bool> {
    match dest.symlink_metadata() {
        Ok(m) if m.is_file() => {}
        Ok(_) => return Err(TideError::input("unsafe recovery destination")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let tmp = StagedFile::beside(dest);
            tmp.snapshot(backup)?;
            match tmp.install(dest, expected, None, |_, _| Ok(())) {
                Ok(()) => {}
                Err(TideError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Ok(false)
                }
                Err(e) => return Err(e),
            }
        }
        Err(e) => return Err(e.into()),
    }
    Ok(
        chunker::scan_file(dest, expected.chunk_size as usize, None)?.file_hash
            == expected.file_hash,
    )
}

fn cleanup_committed(backup: &Path, key: &str, stamp: &str) -> Result<()> {
    match backup.symlink_metadata() {
        Ok(meta) if !meta.is_file() => return Err(TideError::input("unsafe cleanup path")),
        Ok(meta) if crate::util::file_stamp(&meta) == stamp => fs::remove_file(backup)?,
        Ok(_) => {
            let dest = backup.with_file_name(format!("tide-recovered-{}", &key[8..]));
            crate::util::publish(backup, &dest)?;
            tracing::warn!(?dest, "preserved concurrent edit");
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    crate::util::sync_parent(backup)
}

pub(crate) fn ensure_removable(db: &Db, folder: &str) -> Result<()> {
    let mut stmt = db
        .conn()
        .prepare("SELECT value FROM meta WHERE key GLOB 'file-op:*'")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if serde_json::from_str::<Record>(&row.get::<_, String>(0)?)?.folder == folder {
            return Err(TideError::input(
                "복구가 대기 중입니다. Tide를 다시 시작해 복구한 뒤 폴더를 제거하세요.",
            ));
        }
    }
    Ok(())
}

pub(crate) fn replay(node: &Node) -> Result<()> {
    let db = node.inner.db.lock().unwrap();
    let records = db
        .conn()
        .prepare("SELECT key,value FROM meta WHERE key GLOB 'file-op:*'")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for (key, json) in records {
        let rec: Record = serde_json::from_str(&json)?;
        if key.len() != 40 || !key[8..].bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TideError::corrupt("invalid recovery key"));
        }
        let folder = db
            .get_folder(&rec.folder)?
            .ok_or_else(|| TideError::corrupt("missing recovery folder"))?;
        let root = Path::new(&folder.path);
        if !root.symlink_metadata()?.is_dir() {
            return Err(TideError::input("unsafe recovery root"));
        }
        let target = safe_target_path(root, &rec.path)?;
        let token = if rec.trash {
            rec.backup.strip_suffix(".blob")
        } else {
            rec.backup.strip_prefix(".tide.tmp.")
        };
        if !token.is_some_and(|s| {
            s.len() == if rec.trash { 32 } else { 16 } && s.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            return Err(TideError::corrupt("invalid recovery filename"));
        }
        let backup = if rec.trash {
            node.inner.trash_dir.join(&rec.backup)
        } else {
            target.with_file_name(&rec.backup)
        };
        if let Some(stamp) = &rec.committed_stamp {
            cleanup_committed(&backup, &key, stamp)?;
            db.delete_meta(&key)?;
            continue;
        }
        let file_exists = |path: &Path| -> Result<bool> {
            match path.symlink_metadata() {
                Ok(m) if m.is_file() => Ok(true),
                Ok(_) => Err(TideError::input("unsafe recovery file")),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e.into()),
            }
        };
        let exists = file_exists(&target)?;
        let mut dest = target.clone();
        let has_backup = file_exists(&backup)?;
        if has_backup {
            let expected = chunker::scan_file(&backup, folder.chunk_size as usize, None)?;
            if !restore_at(&backup, &target, &expected)? {
                dest = target.with_file_name(format!("tide-recovered-{}", &key[8..]));
                if !restore_at(&backup, &dest, &expected)? {
                    return Err(TideError::input("recovery destination occupied"));
                }
            }
            crate::util::sync_parent(&dest)?;
        } else if rec.before_move {
            // No displacement, or rollback already restored the original.
            // An editor may also have removed the target before the move.
            db.delete_meta(&key)?;
            continue;
        } else if !exists {
            return Err(TideError::corrupt(format!(
                "missing recovery copy for {}",
                rec.path
            )));
        }
        let tx = db.conn().unchecked_transaction()?;
        db.add_event(
            Some(&rec.folder),
            "file_recovered",
            &format!("중단 작업 복구: {} → {}", rec.path, dest.display()),
        )?;
        db.delete_meta(&key)?;
        tx.commit()?;
        if has_backup {
            if let Err(e) = fs::remove_file(&backup) {
                tracing::warn!(?backup, "recovery succeeded but cleanup failed: {e}");
            }
        }
    }
    Ok(())
}
