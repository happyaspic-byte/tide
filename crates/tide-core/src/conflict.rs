//! Conflict copy naming: `파일명 (충돌 - 기기명).확장자`.

/// Make a device name safe to embed in a file name.
pub fn sanitize_device_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.').trim();
    let s: String = trimmed.chars().take(40).collect();
    if s.is_empty() {
        "기기".to_string()
    } else {
        s
    }
}

/// Split a relative path into (dir_prefix_with_slash, stem, ext_with_dot).
fn split_file_name(rel_path: &str) -> (String, String, String) {
    let (dir, name) = match rel_path.rfind('/') {
        Some(idx) => (&rel_path[..=idx], &rel_path[idx + 1..]),
        None => ("", rel_path),
    };
    match name.rfind('.') {
        Some(idx) if idx > 0 => (
            dir.to_string(),
            name[..idx].to_string(),
            name[idx..].to_string(),
        ),
        _ => (dir.to_string(), name.to_string(), String::new()),
    }
}

/// `dir/파일명.ext` + `기기명` -> `dir/파일명 (충돌 - 기기명).ext`
pub fn conflict_path(rel_path: &str, device_name: &str) -> String {
    let (dir, stem, ext) = split_file_name(rel_path);
    let safe = sanitize_device_name(device_name);
    format!("{dir}{stem} (충돌 - {safe}){ext}")
}

/// Same as [`conflict_path`] but adds a counter when the name is taken.
pub fn conflict_path_unique(
    rel_path: &str,
    device_name: &str,
    exists: impl Fn(&str) -> bool,
) -> String {
    let first = conflict_path(rel_path, device_name);
    if !exists(&first) {
        return first;
    }
    let (dir, stem, ext) = split_file_name(rel_path);
    let safe = sanitize_device_name(device_name);
    for n in 2..10_000u32 {
        let cand = format!("{dir}{stem} (충돌 - {safe} {n}){ext}");
        if !exists(&cand) {
            return cand;
        }
    }
    format!("{dir}{stem} (충돌 - {safe} {}){ext}", rand_suffix())
}

fn rand_suffix() -> String {
    use rand::RngCore;
    format!("{:08x}", rand::rngs::OsRng.next_u32())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_conflict_names() {
        assert_eq!(
            conflict_path("report.pdf", "MacBook"),
            "report (충돌 - MacBook).pdf"
        );
        assert_eq!(
            conflict_path("docs/2026/a.b.txt", "나스"),
            "docs/2026/a.b (충돌 - 나스).txt"
        );
        assert_eq!(conflict_path("README", "dev"), "README (충돌 - dev)");
        assert_eq!(conflict_path(".env", "dev"), ".env (충돌 - dev)");
    }

    #[test]
    fn device_name_is_sanitized() {
        assert_eq!(sanitize_device_name("a/b\\c:d"), "a_b_c_d");
        assert_eq!(sanitize_device_name(""), "기기");
        assert_eq!(sanitize_device_name("  ..  "), "기기");
    }

    #[test]
    fn unique_adds_counter() {
        let name = conflict_path_unique("a.txt", "dev", |p| p == "a (충돌 - dev).txt");
        assert_eq!(name, "a (충돌 - dev 2).txt");
    }
}
