use std::path::{Path, PathBuf};

use tide_core::error::{Result, TideError};

/// Random lowercase hex id of `bytes` bytes.
pub fn random_hex(bytes: usize) -> String {
    use rand::RngCore;
    let mut buf = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buf);
    hex::encode(buf)
}

pub fn mtime_ms(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Local-only identity of a disk revision. Millisecond mtimes and sizes
/// alone cannot distinguish a quick save or an atomic replacement.
pub fn file_stamp(meta: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!(
            "{}:{}:{}:{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec(),
            meta.ctime(),
            meta.ctime_nsec()
        )
    }
    #[cfg(not(unix))]
    {
        format!("{}:{:?}:{:?}", meta.len(), meta.modified(), meta.created())
    }
}

#[test]
fn rollback_keeps_a_concurrent_edit() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("new");
    let tmp = StagedFile::beside(&target);
    std::fs::write(&tmp.0, b"incoming").unwrap();
    let expected = tide_core::chunker::manifest_from_bytes(b"incoming", 1024);
    let result: Result<()> = tmp.install(&target, &expected, None, |_, _| {
        std::fs::write(&target, b"user edit").unwrap();
        Err(TideError::input("commit failed"))
    });
    assert!(result.is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"user edit");
}

#[test]
fn rollback_does_not_treat_an_early_edit_as_the_download() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("note");
    let expected = tide_core::chunker::manifest_from_bytes(b"remote", 1024);
    std::fs::write(&path, b"remote").unwrap();
    let time = path.metadata().unwrap().modified().unwrap();
    std::fs::write(&path, b"edited").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(time)
        .unwrap();
    undo_install(&path, &path.metadata().unwrap(), &expected).unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"edited");
}

pub(crate) fn sync_parent(_path: &Path) -> Result<()> {
    #[cfg(unix)]
    if let Some(dir) = _path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Only publish a complete file. Never reserve the live name with an empty file.
pub(crate) fn publish(from: &Path, target: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        renameat_with(CWD, from, CWD, target, RenameFlags::NOREPLACE)?;
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::fs::hard_link(from, target)?;
        if let Err(e) = std::fs::remove_file(from) {
            tracing::warn!(?from, "could not remove staging link: {e}");
        }
    }
    Ok(())
}

fn isolate(target: &Path, backup: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        publish(target, backup)
    }
    #[cfg(not(target_os = "linux"))]
    std::fs::rename(target, backup)
}

// Rename changes ctime. Compare stable identity and mtime, then verify bytes.
fn same_revision(before: &std::fs::Metadata, after: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev() || before.ino() != after.ino() {
            return false;
        }
    }
    after.is_file()
        && before.len() == after.len()
        && before.modified().ok() == after.modified().ok()
}

pub(crate) struct Replacement<'a> {
    pub node: &'a crate::Node,
    pub folder: &'a str,
    pub path: &'a str,
    pub before: std::fs::Metadata,
    pub hash: &'a str,
    pub chunk_size: u32,
}

/// Unlike an assembly temp, the displaced file must never be deleted on error.
pub(crate) struct Displaced<'a> {
    target: &'a Path,
    pub backup: PathBuf,
    pub intent: crate::recovery::Intent<'a>,
    stamp: String,
}

impl<'a> Replacement<'a> {
    pub fn displace(self, target: &'a Path) -> Result<Displaced<'a>> {
        // Without exclusive rename, require hard-link support before moving
        // the original. Probe only private names, not the editor's inode.
        #[cfg(not(target_os = "linux"))]
        {
            let probe = StagedFile::beside(target);
            let link = StagedFile::beside(target);
            std::fs::File::create_new(&probe.0)?;
            std::fs::hard_link(&probe.0, &link.0)?;
        }
        let backup = StagedFile::beside(target).keep();
        let intent = crate::recovery::Intent::begin(self.node, self.folder, self.path, &backup)?;
        isolate(target, &backup)?;
        let mut old = Displaced {
            target,
            backup,
            intent,
            stamp: String::new(),
        };
        sync_parent(target)?;
        let meta = old.backup.symlink_metadata()?;
        old.stamp = file_stamp(&meta);
        if !same_revision(&self.before, &meta)
            || tide_core::chunker::scan_file(&old.backup, self.chunk_size as usize, None)?.file_hash
                != self.hash
        {
            return Err(TideError::input("displaced revision changed"));
        }
        old.check()?;
        old.intent.set_stamp(&old.stamp);
        Ok(old)
    }
}

impl Displaced<'_> {
    pub fn check(&self) -> Result<()> {
        let meta = self.backup.symlink_metadata()?;
        if !meta.is_file() || self.stamp != file_stamp(&meta) {
            return Err(TideError::input("displaced file changed during commit"));
        }
        Ok(())
    }

    pub fn committed(mut self) {
        self.intent.disarm();
        if let Err(e) = self.intent.finalize(&self.backup) {
            tracing::warn!(backup = ?self.backup, "committed cleanup deferred to startup: {e}");
        }
        self.backup.clear();
    }
}

impl Drop for Displaced<'_> {
    fn drop(&mut self) {
        if self.backup.as_os_str().is_empty() {
            return;
        }
        if let Err(e) = publish(&self.backup, self.target)
            .map_err(TideError::from)
            .and_then(|_| sync_parent(self.target))
        {
            self.intent.disarm();
            tracing::error!(?self.backup, "rollback deferred to startup recovery: {e}");
        }
    }
}

fn retain_edit(target: &Path, from: &Path) {
    let recovered = target.with_file_name(format!("tide-recovered-{}", random_hex(16)));
    if let Err(e) = publish(from, &recovered) {
        tracing::error!(?from, "retained concurrent edit in place: {e}");
    } else {
        tracing::warn!(?recovered, "preserved concurrent edit");
    }
}

/// Same-directory staging makes the final rename atomic. Failed assembly
/// and cancelled requests never leave a partially written user file.
pub(crate) struct StagedFile(pub PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}

impl StagedFile {
    pub fn beside(target: &Path) -> Self {
        Self(target.with_file_name(format!(".tide.tmp.{}", random_hex(8))))
    }

    /// Copy across filesystems only when the cheap hard-link path fails.
    pub fn snapshot(&self, from: &Path) -> Result<()> {
        if std::fs::hard_link(from, &self.0).is_err() {
            std::fs::copy(from, &self.0)?;
            #[cfg(unix)]
            std::fs::File::open(&self.0)?.sync_all()?;
        }
        Ok(())
    }

    /// Transfer ownership to a durable record or leave a recovery copy.
    pub fn keep(mut self) -> PathBuf {
        std::mem::take(&mut self.0)
    }

    /// Keep the previous bytes until the database transaction succeeds.
    pub fn install<T>(
        self,
        target: &Path,
        expected: &tide_core::chunker::Manifest,
        replace: Option<Replacement<'_>>,
        commit: impl FnOnce(&std::fs::Metadata, Option<&crate::recovery::Intent<'_>>) -> Result<T>,
    ) -> Result<T> {
        let staged = self.0.symlink_metadata()?;
        if !staged.is_file() {
            return Err(TideError::input("invalid staged file"));
        }
        let previous = replace.map(|r| r.displace(target)).transpose()?;
        publish(&self.0, target)?;
        self.keep();
        let installed = target.symlink_metadata()?;
        if !same_revision(&staged, &installed) {
            return Err(TideError::input("destination changed during publication"));
        }
        let result = sync_parent(target).and_then(|_| {
            if let Some(old) = &previous {
                old.check()?;
            }
            commit(&installed, previous.as_ref().map(|old| &old.intent))
        });
        if result.is_ok() {
            if let Some(old) = previous {
                old.committed();
            }
        } else if let Err(e) = undo_install(target, &installed, expected) {
            tracing::warn!(?target, "could not undo file installation: {e}");
        }
        result
    }
}

/// Rollback has the same check-to-unlink race as replacement. Only discard
/// bytes after moving them out of the editor's namespace and checking again.
fn undo_install(
    target: &Path,
    installed: &std::fs::Metadata,
    expected: &tide_core::chunker::Manifest,
) -> Result<()> {
    use tide_core::chunker::scan_file;
    let unchanged =
        || -> Result<bool> { Ok(file_stamp(installed) == file_stamp(&target.symlink_metadata()?)) };
    if !unchanged()? {
        return Ok(());
    }
    let undo = StagedFile::beside(target).keep();
    isolate(target, &undo)?;
    let matches = || -> Result<bool> {
        let meta = undo.symlink_metadata()?;
        Ok(same_revision(installed, &meta)
            && scan_file(&undo, expected.chunk_size as usize, None)?.file_hash
                == expected.file_hash
            && file_stamp(&meta) == file_stamp(&undo.symlink_metadata()?))
    };
    if matches().unwrap_or(false) {
        std::fs::remove_file(&undo)?;
    } else if publish(&undo, target).is_err() {
        retain_edit(target, &undo);
    }
    sync_parent(target)
}

pub fn set_mtime_ms(path: &Path, ms: i64) {
    let ms = ms.max(0) as u64;
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms);
    let times = std::fs::FileTimes::new().set_modified(t);
    if let Ok(f) = std::fs::OpenOptions::new().write(true).open(path) {
        let _ = f.set_times(times);
    }
}

/// Create parent directories for `base/rel`, refusing to traverse symlinks.
pub fn ensure_parent_dirs_safe(base: &Path, rel: &str) -> Result<PathBuf> {
    tide_core::paths::validate_rel_path(rel)?;
    let mut cur = base.to_path_buf();
    let comps: Vec<&str> = rel.split('/').collect();
    for comp in &comps[..comps.len().saturating_sub(1)] {
        cur.push(comp);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(TideError::InvalidPath(format!(
                        "refusing to traverse symlink {}",
                        cur.display()
                    )));
                }
                if !meta.is_dir() {
                    return Err(TideError::InvalidPath(format!(
                        "{} exists and is not a directory",
                        cur.display()
                    )));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&cur)?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(cur)
}

/// Target path `base/rel`, refusing to overwrite a symlink at the target.
pub fn safe_target_path(base: &Path, rel: &str) -> Result<PathBuf> {
    let parent = ensure_parent_dirs_safe(base, rel)?;
    let name = rel.rsplit('/').next().unwrap_or(rel);
    let target = parent.join(name);
    if let Ok(meta) = std::fs::symlink_metadata(&target) {
        if meta.file_type().is_symlink() {
            return Err(TideError::InvalidPath(format!(
                "refusing to overwrite symlink {}",
                target.display()
            )));
        }
    }
    Ok(target)
}

/// Hostname fallback for the device name.
pub fn default_device_name(short_id: &str) -> String {
    let from_file = std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let name = from_file
        .or_else(|| std::env::var("HOSTNAME").ok().filter(|s| !s.is_empty()))
        .unwrap_or_else(|| format!("tide-{short_id}"));
    name.chars().take(40).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_never_overwrites_a_late_save_or_creates_a_placeholder() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("note");
        let missing = dir.path().join("missing");
        assert!(publish(&missing, &target).is_err());
        assert!(!target.exists());
        std::fs::write(&target, b"editor").unwrap();
        let staged = StagedFile::beside(&target);
        std::fs::write(&staged.0, b"remote").unwrap();
        assert!(publish(&staged.0, &target).is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"editor");
    }

    #[tokio::test]
    async fn displacement_checks_bytes_and_replays_a_blocked_rollback() {
        use std::fs;
        use tide_core::{chunker, config::NodeConfig};
        let dir = tempfile::tempdir().unwrap();
        let handle = crate::Node::start(NodeConfig {
            data_dir: dir.path().join("data"),
            listen: "127.0.0.1:0".into(),
            watch: false,
            tailscale_discovery: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let root = dir.path().join("root");
        let node = &handle.node;
        let folder = node.add_folder(&root, None).await.unwrap();
        let target = root.join("note");
        fs::write(&target, b"first").unwrap();
        let before = target.metadata().unwrap();
        let expected = chunker::scan_file(&target, folder.chunk_size as usize, None).unwrap();
        let replace = || Replacement {
            node,
            folder: &folder.id,
            path: "note",
            before: before.clone(),
            hash: &expected.file_hash,
            chunk_size: expected.chunk_size,
        };
        let incoming = StagedFile::beside(&target);
        fs::write(&incoming.0, b"remote").unwrap();
        let remote = chunker::manifest_from_bytes(b"remote", folder.chunk_size as usize);
        let result: Result<()> = incoming.install(&target, &remote, Some(replace()), |_, _| {
            assert_eq!(fs::read(&target).unwrap(), b"remote");
            Err(TideError::input("database commit failed"))
        });
        assert!(result.is_err());
        assert_eq!(fs::read(&target).unwrap(), b"first");

        // Same inode, size and mtime as at the final preflight check.
        fs::write(&target, b"saved").unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&target)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(before.modified().unwrap()))
            .unwrap();
        let incoming = StagedFile::beside(&target);
        fs::write(&incoming.0, b"remote").unwrap();
        assert!(incoming
            .install(&target, &remote, Some(replace()), |_, _| Ok(()))
            .is_err());
        assert_eq!(fs::read(&target).unwrap(), b"saved");
        // A second save wins the pathname while a delete is in flight.
        let actual = chunker::scan_file(&target, folder.chunk_size as usize, None).unwrap();
        let delete = Replacement {
            before: target.metadata().unwrap(),
            hash: &actual.file_hash,
            ..replace()
        };
        let previous = delete.displace(&target).unwrap();
        fs::write(&target, b"second").unwrap();
        drop(previous);
        assert!(node.remove_folder(&folder.id).await.is_err());
        crate::recovery::replay(node).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"second");
        assert!(fs::read_dir(&root).unwrap().flatten().any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("tide-recovered-")
                && fs::read(e.path()).unwrap() == b"saved"
        }));
        // Simulate process exit between the index commit and backup cleanup.
        for edited in [false, true] {
            fs::write(&target, b"second").unwrap();
            let m = chunker::scan_file(&target, folder.chunk_size as usize, None).unwrap();
            let mut old = Replacement {
                node,
                folder: &folder.id,
                path: "note",
                before: target.metadata().unwrap(),
                hash: &m.file_hash,
                chunk_size: m.chunk_size,
            }
            .displace(&target)
            .unwrap();
            old.intent
                .mark_committed(&node.inner.db.lock().unwrap())
                .unwrap();
            if edited {
                fs::write(&old.backup, b"late write").unwrap();
            }
            old.intent.disarm();
            old.backup.clear();
            drop(old);
            assert!(node.remove_folder(&folder.id).await.is_err());
            crate::recovery::replay(node).unwrap();
            assert!(!target.exists(), "committed deletion was undone");
            assert_eq!(
                fs::read_dir(&root)
                    .unwrap()
                    .flatten()
                    .filter(|e| e
                        .file_name()
                        .to_string_lossy()
                        .starts_with("tide-recovered-")
                        && fs::read(e.path()).unwrap() == b"late write")
                    .count(),
                usize::from(edited)
            );
        }
        node.remove_folder(&folder.id).await.unwrap();
        handle.stop().await;
    }

    #[test]
    fn random_hex_len() {
        let a = random_hex(16);
        let b = random_hex(16);
        assert_eq!(a.len(), 32);
        assert_ne!(a, b);
    }

    #[test]
    fn safe_dirs_and_symlink_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let p = safe_target_path(root, "a/b/c.txt").unwrap();
        assert!(p.parent().unwrap().is_dir());
        assert!(tide_core::paths::validate_rel_path("../escape").is_err());

        #[cfg(unix)]
        {
            let outside = dir.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            let root2 = dir.path().join("root2");
            std::fs::create_dir(&root2).unwrap();
            std::os::unix::fs::symlink(&outside, root2.join("link")).unwrap();
            assert!(safe_target_path(&root2, "link/evil.txt").is_err());
        }
    }
}
