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

pub fn path_mtime_ms(path: &Path) -> i64 {
    std::fs::metadata(path).map(|m| mtime_ms(&m)).unwrap_or(0)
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
