//! Selective sync: `.tideignore` patterns, per-device excludes, subpath selection.

use std::path::Path;

use ignore::gitignore::{Gitignore, GitignoreBuilder};

/// True for tide's own temporary files (never synced, never indexed).
pub fn is_temp_name(rel_path: &str) -> bool {
    rel_path.split('/').any(|comp| {
        comp.starts_with(".tide.tmp.")
            || comp.starts_with(".tide-tmp")
            || comp.ends_with(".tidepart")
    })
}

/// Built-in default ignore patterns: NAS system metadata (Synology `@eaDir`,
/// `#recycle`, `#snapshot`, ...), OS/desktop cruft and Office lock files.
///
/// They are loaded **before** `.tideignore` into the same gitignore matcher, so a
/// user rule in `.tideignore` (for example `!@eaDir/`) overrides them — later
/// patterns win in gitignore order.
pub const DEFAULT_IGNORE_PATTERNS: &[&str] = &[
    "@eaDir",
    "\\#recycle",
    "\\#snapshot",
    "@SynoResource",
    "@tmp",
    ".@__thumb",
    ".DS_Store",
    "Thumbs.db",
    "desktop.ini",
    "~$*",
    ".Spotlight-V100",
    ".fseventsd",
];

/// Resilio Sync metadata directory. tide never indexes, syncs or modifies it:
/// adopting a Resilio folder means ignoring `.sync/` and indexing the folder
/// contents fresh. Existing `*.Conflict` files and `.sync/Archive` are left
/// untouched.
pub const RESILIO_META_DIR: &str = ".sync";

/// True if the path is Resilio Sync metadata (`.sync` directory or anything inside it).
pub fn is_resilio_meta(rel_path: &str) -> bool {
    let rel = rel_path.trim_start_matches('/');
    rel == RESILIO_META_DIR || rel.split('/').any(|c| c == RESILIO_META_DIR)
}

/// Result of a one-time import of a Resilio ignore list into `.tideignore`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResilioIgnoreImport {
    /// Source file that was read (`.sync/IgnoreList`, or legacy `/.SyncIgnore`).
    pub source: String,
    /// Number of pattern lines added to `.tideignore`.
    pub lines_added: usize,
    /// True if `.tideignore` was created, false if patterns were merged into an existing one.
    pub created_tideignore: bool,
}

/// Look for a Resilio ignore list (`<root>/.sync/IgnoreList`, fallback legacy
/// `<root>/.SyncIgnore`) and convert it once into `<root>/.tideignore`.
///
/// - No Resilio ignore list -> `Ok(None)` (silently skipped).
/// - An existing `.tideignore` is never overwritten: new patterns are appended
///   under a header comment, duplicates skipped.
/// - Resilio wildcard syntax (`*`, `?`, `!`) is compatible with the gitignore
///   syntax `.tideignore` uses; patterns without `/` match at any depth in both.
pub fn import_resilio_ignore_list(root: &Path) -> std::io::Result<Option<ResilioIgnoreImport>> {
    let candidates = [
        root.join(RESILIO_META_DIR).join("IgnoreList"),
        root.join(".SyncIgnore"),
    ];
    let Some(src) = candidates.into_iter().find(|p| p.is_file()) else {
        return Ok(None);
    };
    let text = std::fs::read_to_string(&src)?;
    let mut patterns: Vec<String> = Vec::new();
    for line in text.lines() {
        let l = line.trim_end_matches('\r').trim();
        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        if !patterns.iter().any(|p| p == l) {
            patterns.push(l.to_string());
        }
    }

    let target = root.join(".tideignore");
    let existed = target.exists();
    let existing = if existed {
        std::fs::read_to_string(&target)?
    } else {
        String::new()
    };
    let existing_lines: std::collections::HashSet<&str> =
        existing.lines().map(|l| l.trim()).collect();
    let to_add: Vec<String> = patterns
        .into_iter()
        .filter(|p| !existing_lines.contains(p.as_str()))
        .collect();

    if to_add.is_empty() {
        return Ok(Some(ResilioIgnoreImport {
            source: src.display().to_string(),
            lines_added: 0,
            created_tideignore: false,
        }));
    }

    let mut out = existing;
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    if !out.is_empty() {
        out.push('\n');
    }
    out.push_str("# Imported once from the Resilio Sync ignore list\n");
    for p in &to_add {
        out.push_str(p);
        out.push('\n');
    }
    // Atomic replace through a temp file name the scanner ignores.
    let tmp = root.join(format!(
        ".tide.tmp.import.{}.{}",
        std::process::id(),
        crate::now_ms()
    ));
    std::fs::write(&tmp, out.as_bytes())?;
    std::fs::rename(&tmp, &target)?;
    Ok(Some(ResilioIgnoreImport {
        source: src.display().to_string(),
        lines_added: to_add.len(),
        created_tideignore: !existed,
    }))
}

#[derive(Debug)]
pub struct IgnoreMatcher {
    folder: Gitignore,
    device: Gitignore,
    folder_fingerprint: [u8; 32],
}

impl IgnoreMatcher {
    /// Load `<root>/.tideignore` plus device-local exclude patterns.
    pub fn load(root: &Path, device_excludes: &[String]) -> crate::error::Result<Self> {
        let path = root.join(".tideignore");
        let source = match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => Some(path.as_path()),
            Ok(_) => {
                return Err(crate::error::TideError::input(
                    ".tideignore must be a regular file",
                ))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(crate::error::TideError::input(format!(".tideignore: {e}"))),
        };
        let (folder, folder_fingerprint) = Self::folder_rules(root, source)?;
        Ok(Self {
            folder,
            folder_fingerprint,
            device: Self::device_rules(root, device_excludes)?,
        })
    }

    /// Check downloaded rules before replacing the last usable policy.
    pub fn validate_staged(root: &Path, path: &Path) -> crate::error::Result<()> {
        Self::folder_rules(root, Some(path)).map(drop)
    }

    /// Identifies the ordered rules loaded from `.tideignore`, independent of selection.
    pub fn folder_fingerprint(&self) -> [u8; 32] {
        self.folder_fingerprint
    }

    fn folder_rules(
        root: &Path,
        source: Option<&Path>,
    ) -> crate::error::Result<(Gitignore, [u8; 32])> {
        use std::io::BufRead;
        let invalid = |e| crate::error::TideError::input(format!(".tideignore: {e}"));
        let mut builder = GitignoreBuilder::new(root);
        builder.allow_unclosed_class(false);
        // User rules must come last so negations can override defaults.
        for pat in DEFAULT_IGNORE_PATTERNS {
            builder.add_line(None, pat).map_err(invalid)?;
        }
        // Hash and compile the same snapshot, including when the file is
        // replaced mid-read. Match GitignoreBuilder::add's BOM handling.
        let mut hash = blake3::Hasher::new();
        if let Some(path) = source {
            let io_error = |e| crate::error::TideError::input(format!(".tideignore: {e}"));
            let file = std::fs::File::open(path).map_err(io_error)?;
            for (i, line) in std::io::BufReader::new(file).lines().enumerate() {
                let line = line.map_err(io_error)?;
                let rule = if i == 0 {
                    line.trim_start_matches('\u{feff}')
                } else {
                    &line
                };
                if rule.starts_with('#') || rule.trim().is_empty() {
                    continue;
                }
                builder.add_line(Some(path.to_owned()), rule).map_err(|e| {
                    crate::error::TideError::input(format!(".tideignore:{}: {e}", i + 1))
                })?;
                hash.update(rule.as_bytes());
                hash.update(b"\n");
            }
        }
        Ok((
            builder.build().map_err(invalid)?,
            *hash.finalize().as_bytes(),
        ))
    }

    pub fn validate_excludes(patterns: &[String]) -> crate::error::Result<()> {
        Self::device_rules(Path::new(""), patterns).map(drop)
    }

    fn device_rules(root: &Path, patterns: &[String]) -> crate::error::Result<Gitignore> {
        let invalid = |e| crate::error::TideError::input(format!("device excludes: {e}"));
        let mut builder = GitignoreBuilder::new(root);
        builder.allow_unclosed_class(false);
        for pat in patterns {
            builder.add_line(None, pat.trim()).map_err(invalid)?;
        }
        builder.build().map_err(invalid)
    }

    /// Is the relative path ignored (by .tideignore, device excludes, or temp rules)?
    pub fn is_ignored(&self, rel_path: &str, is_dir: bool) -> bool {
        let rel_path = rel_path.trim_start_matches('/');
        if rel_path.is_empty() || is_temp_name(rel_path) {
            return true;
        }
        // Tide internals are never synced.
        if rel_path.split('/').any(|part| part == ".tide") {
            return true;
        }
        // Resilio Sync metadata is never indexed or synced (folder adoption).
        if is_resilio_meta(rel_path) {
            return true;
        }
        let p = Path::new(rel_path);
        if self
            .device
            .matched_path_or_any_parents(p, is_dir)
            .is_ignore()
        {
            return true;
        }
        self.folder
            .matched_path_or_any_parents(p, is_dir)
            .is_ignore()
    }

    pub fn is_folder_ignored(&self, rel_dir: &str) -> bool {
        self.is_ignored(rel_dir, true)
    }

    pub fn is_file_ignored(&self, rel_file: &str) -> bool {
        self.is_ignored(rel_file, false)
    }
}

/// Check whether a path is inside one of the selected subpaths (empty = all).
pub fn path_in_subpaths(rel_path: &str, subpaths: &[String]) -> bool {
    if subpaths.is_empty() {
        return true;
    }
    let rel = rel_path.trim_start_matches('/');
    subpaths.iter().any(|s| {
        let s = s.trim().trim_matches('/');
        if s.is_empty() {
            return true;
        }
        rel == s || rel.starts_with(&format!("{s}/"))
    })
}

impl IgnoreMatcher {
    /// Combined ignore check: ignore rules + selected subpaths.
    pub fn is_excluded(&self, rel_path: &str, is_dir: bool, selected_subpaths: &[String]) -> bool {
        if !path_in_subpaths(rel_path, selected_subpaths) {
            return true;
        }
        self.is_ignored(rel_path, is_dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tideignore_patterns() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(".tideignore"),
            "# comment\n*.tmp\nsecret/\n!important.tmp\nbuild/**\n",
        )
        .unwrap();
        let m = IgnoreMatcher::load(dir.path(), &[]).unwrap();
        assert!(m.is_file_ignored("a.tmp"));
        assert!(m.is_file_ignored("sub/b.tmp"));
        assert!(!m.is_file_ignored("important.tmp"));
        assert!(m.is_file_ignored("secret/key.txt"));
        assert!(m.is_folder_ignored("secret"));
        assert!(m.is_file_ignored("build/out/a.o"));
        assert!(!m.is_file_ignored("src/main.rs"));
        assert!(!m.is_file_ignored(".tideignore"));
        // temp files are always ignored
        assert!(m.is_file_ignored(".tide.tmp.abc"));
        assert!(m.is_file_ignored("x.tidepart"));
        assert!(m.is_file_ignored(".tide/state"));
        // Resilio metadata is ignored, but existing *.Conflict files are normal files.
        assert!(m.is_folder_ignored(".sync"));
        assert!(m.is_file_ignored(".sync/ID"));
        assert!(m.is_file_ignored(".sync/Archive/old.txt"));
        assert!(!m.is_file_ignored("report.Conflict"));
    }

    #[test]
    fn imports_resilio_ignore_list_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".sync").join("Archive")).unwrap();
        std::fs::write(dir.path().join(".sync").join("ID"), b"resilio-id").unwrap();
        std::fs::write(
            dir.path().join(".sync").join("IgnoreList"),
            b"# resiliom comment\n*.bak\nsecret/\n\n!keep.bak\n*.bak\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join(".sync").join("Archive").join("old.txt"),
            b"old",
        )
        .unwrap();

        let info = import_resilio_ignore_list(dir.path()).unwrap().unwrap();
        assert!(info.created_tideignore);
        assert_eq!(info.lines_added, 3);
        let tideignore = std::fs::read_to_string(dir.path().join(".tideignore")).unwrap();
        assert!(tideignore.contains("*.bak"));
        assert!(tideignore.contains("secret/"));
        assert!(tideignore.contains("!keep.bak"));
        assert!(!tideignore.contains("resiliom comment"));

        let m = IgnoreMatcher::load(dir.path(), &[]).unwrap();
        assert!(m.is_file_ignored("data.bak"));
        assert!(!m.is_file_ignored("keep.bak"));
        assert!(m.is_file_ignored("secret/x"));
        assert!(m.is_file_ignored(".sync/ID"));
        assert!(m.is_file_ignored(".sync/Archive/old.txt"));
        assert!(!m.is_file_ignored("notes.txt"));

        // Second import adds nothing and leaves the file unchanged.
        let before = std::fs::read_to_string(dir.path().join(".tideignore")).unwrap();
        let info2 = import_resilio_ignore_list(dir.path()).unwrap().unwrap();
        assert_eq!(info2.lines_added, 0);
        assert!(!info2.created_tideignore);
        assert_eq!(
            std::fs::read_to_string(dir.path().join(".tideignore")).unwrap(),
            before
        );
        // Resilio metadata files were not touched.
        assert_eq!(
            std::fs::read(dir.path().join(".sync").join("ID")).unwrap(),
            b"resilio-id"
        );
        assert!(dir
            .path()
            .join(".sync")
            .join("Archive")
            .join("old.txt")
            .exists());
    }

    #[test]
    fn imports_merges_into_existing_tideignore_without_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".sync")).unwrap();
        std::fs::write(
            dir.path().join(".sync").join("IgnoreList"),
            b"*.bak\n*.log\n",
        )
        .unwrap();
        std::fs::write(dir.path().join(".tideignore"), b"*.log\nnode_modules/\n").unwrap();
        let info = import_resilio_ignore_list(dir.path()).unwrap().unwrap();
        assert_eq!(info.lines_added, 1);
        assert!(!info.created_tideignore);
        let merged = std::fs::read_to_string(dir.path().join(".tideignore")).unwrap();
        assert!(merged.contains("node_modules/"));
        assert!(merged.contains("*.log"));
        assert!(merged.contains("*.bak"));
        assert_eq!(merged.matches("*.log").count(), 1);
    }

    #[test]
    fn no_resilio_list_is_silently_skipped() {
        let dir = tempfile::tempdir().unwrap();
        assert!(import_resilio_ignore_list(dir.path()).unwrap().is_none());
        assert!(!dir.path().join(".tideignore").exists());
    }

    #[test]
    fn device_excludes_override() {
        let dir = tempfile::tempdir().unwrap();
        let m =
            IgnoreMatcher::load(dir.path(), &["*.iso".to_string(), "big/".to_string()]).unwrap();
        assert!(m.is_file_ignored("image.iso"));
        assert!(m.is_file_ignored("big/data.bin"));
        assert!(!m.is_file_ignored("doc.txt"));
    }

    #[test]
    fn default_ignore_list_covers_nas_and_os_junk() {
        let dir = tempfile::tempdir().unwrap();
        let m = IgnoreMatcher::load(dir.path(), &[]).unwrap();
        for p in [
            "@eaDir/x.jpg",
            "photos/@eaDir/thumb.jpg",
            "#recycle/a.txt",
            "#snapshot/snap",
            "@SynoResource/a",
            "@tmp/x",
            "a/.@__thumb/t.jpg",
            ".DS_Store",
            "sub/.DS_Store",
            "Thumbs.db",
            "sub/Thumbs.db",
            "desktop.ini",
            "~$report.docx",
            "sub/~$x.xlsx",
            ".Spotlight-V100/Store",
            ".fseventsd/x",
        ] {
            assert!(m.is_file_ignored(p), "expected ignored file: {p}");
        }
        for d in [
            "@eaDir",
            "#recycle",
            "#snapshot",
            "@SynoResource",
            "@tmp",
            ".@__thumb",
            ".Spotlight-V100",
            ".fseventsd",
        ] {
            assert!(m.is_folder_ignored(d), "expected ignored dir: {d}");
        }
        assert!(!m.is_file_ignored("notes.txt"));
        assert!(!m.is_file_ignored("docs/@eaDir-notes.txt"));
        assert!(!m.is_folder_ignored("photos"));
    }

    #[test]
    fn tideignore_overrides_default_ignores() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(".tideignore"),
            "!@eaDir/\n!~$keep.docx\n!Thumbs.db\n",
        )
        .unwrap();
        let m = IgnoreMatcher::load(dir.path(), &[]).unwrap();
        assert!(!m.is_folder_ignored("@eaDir"));
        assert!(!m.is_file_ignored("@eaDir/photo.jpg"));
        assert!(!m.is_file_ignored("sub/@eaDir/photo.jpg"));
        assert!(!m.is_file_ignored("~$keep.docx"));
        assert!(!m.is_file_ignored("sub/Thumbs.db"));
        // Other defaults stay ignored unless the user un-ignores them too.
        assert!(m.is_file_ignored("#recycle/a.txt"));
        assert!(m.is_file_ignored(".DS_Store"));
        assert!(m.is_file_ignored("~$report.docx"));
    }

    #[test]
    fn subpath_selection() {
        let subs = vec!["docs".to_string(), "photos/2026".to_string()];
        assert!(path_in_subpaths("docs/a.txt", &subs));
        assert!(path_in_subpaths("photos/2026/a.jpg", &subs));
        assert!(!path_in_subpaths("photos/2025/a.jpg", &subs));
        assert!(!path_in_subpaths("photos/2026x/a.jpg", &subs));
        assert!(path_in_subpaths("anything", &[]));
    }
}
