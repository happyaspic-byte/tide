//! Relative path validation for paths received from peers or the local filesystem.

use std::path::{Path, PathBuf};

use crate::error::{Result, TideError};

pub const MAX_REL_PATH_LEN: usize = 4096;

/// Validate a relative path from a peer (must stay inside the folder root).
pub fn validate_rel_path(path: &str) -> Result<()> {
    if path.is_empty() {
        return Err(TideError::InvalidPath("empty path".into()));
    }
    if path.len() > MAX_REL_PATH_LEN {
        return Err(TideError::InvalidPath("path too long".into()));
    }
    if path.contains('\0') {
        return Err(TideError::InvalidPath("path contains NUL".into()));
    }
    if path.starts_with('/') || path.starts_with('\\') {
        return Err(TideError::InvalidPath("absolute path not allowed".into()));
    }
    if path.contains('\\') {
        return Err(TideError::InvalidPath("backslash not allowed".into()));
    }
    if path.ends_with('/') {
        return Err(TideError::InvalidPath("trailing slash not allowed".into()));
    }
    for comp in path.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." {
            return Err(TideError::InvalidPath(format!(
                "invalid path component in {path:?}"
            )));
        }
        if comp.starts_with(".tide.tmp.")
            || comp.starts_with(".tide-tmp")
            || comp.ends_with(".tidepart")
        {
            return Err(TideError::InvalidPath("reserved temp name".into()));
        }
        if comp == ".tide" {
            return Err(TideError::InvalidPath("reserved .tide directory".into()));
        }
        if comp == ".sync" {
            return Err(TideError::InvalidPath("reserved .sync directory".into()));
        }
    }
    Ok(())
}

/// Join a validated relative path onto a folder root.
pub fn join_checked(root: &Path, rel: &str) -> Result<PathBuf> {
    validate_rel_path(rel)?;
    let mut out = root.to_path_buf();
    for comp in rel.split('/') {
        out.push(comp);
    }
    Ok(out)
}

/// Convert an absolute path under `root` to a `/`-separated relative path.
pub fn relativize(root: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    let mut parts = Vec::new();
    for c in rel.components() {
        let s = c.as_os_str().to_str()?;
        parts.push(s.to_string());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_traversal_and_absolute() {
        assert!(validate_rel_path("a/b.txt").is_ok());
        assert!(validate_rel_path(".../a.txt").is_ok());
        assert!(validate_rel_path("../a.txt").is_err());
        assert!(validate_rel_path("a/../../b").is_err());
        assert!(validate_rel_path("/etc/passwd").is_err());
        assert!(validate_rel_path("a//b").is_err());
        assert!(validate_rel_path("a/").is_err());
        assert!(validate_rel_path("a\\b").is_err());
        assert!(validate_rel_path(".tide/x").is_err());
        assert!(validate_rel_path(".sync/ID").is_err());
        assert!(validate_rel_path("sub/.sync/x").is_err());
        assert!(validate_rel_path("x.tidepart").is_err());
    }

    #[test]
    fn join_checked_stays_under_root() {
        let root = Path::new("/tmp/root");
        assert_eq!(
            join_checked(root, "a/b.txt").unwrap(),
            PathBuf::from("/tmp/root/a/b.txt")
        );
        assert!(join_checked(root, "../x").is_err());
    }
}
