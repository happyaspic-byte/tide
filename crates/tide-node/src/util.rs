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
        }
        Ok(())
    }

    /// Transfer ownership to a durable record or leave a recovery copy.
    pub fn keep(mut self) -> PathBuf {
        std::mem::take(&mut self.0)
    }

    /// Keep the previous bytes until the database transaction succeeds.
    /// A hard link is cheap even when the old file is very large.
    pub fn install<T>(
        self,
        target: &Path,
        replace: bool,
        commit: impl FnOnce(&std::fs::Metadata) -> Result<T>,
    ) -> Result<T> {
        use std::fs;

        let previous = match fs::symlink_metadata(target) {
            Ok(meta) if replace && meta.is_file() => {
                let backup = Self::beside(target);
                backup.snapshot(target)?;
                Some(backup)
            }
            Ok(_) => return Err(TideError::input("destination already exists")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        if previous.is_some() {
            fs::rename(&self.0, target)?;
        } else if fs::hard_link(&self.0, target).is_ok() {
            // Unlink the temporary name before recording the change timestamp.
            drop(self);
        } else {
            // A filesystem without hard links still needs a no-clobber check.
            fs::File::create_new(target)?;
            if let Err(e) = fs::rename(&self.0, target) {
                let _ = fs::remove_file(target);
                return Err(e.into());
            }
        }
        let result = target
            .metadata()
            .map_err(TideError::from)
            .and_then(|meta| commit(&meta));
        if result.is_err() {
            if let Some(previous) = previous {
                if let Err(e) = fs::rename(&previous.0, target) {
                    // Do not delete the only surviving backup if rollback itself fails.
                    let retained = previous.keep();
                    tracing::error!(?retained, "could not restore previous file: {e}");
                }
            } else if let Err(e) = fs::remove_file(target) {
                tracing::error!(?target, "could not undo file installation: {e}");
            }
        }
        result
    }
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
