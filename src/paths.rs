//! Path helpers: language detection, project-root detection, file URIs,
//! glob matching, template substitution, PATH lookup. No shell anywhere.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Extension -> (languageId, builtin serverId). Case-insensitive.
pub fn language_for_path(path: &Path) -> Option<(&'static str, &'static str)> {
    if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
        match name {
            "Dockerfile" => return Some(("dockerfile", "dockerls")),
            "Makefile" | "GNUmakefile" => return Some(("makefile", "makefile-tools")),
            _ => {}
        }
    }
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    let dot = format!(".{ext}");
    Some(match dot.as_str() {
        ".rs" => ("rust", "rust-analyzer"),
        ".py" | ".pyi" | ".pyw" => ("python", "pyright"),
        ".ts" | ".mts" | ".cts" => ("typescript", "vtsls"),
        ".tsx" => ("typescriptreact", "vtsls"),
        ".js" | ".mjs" | ".cjs" => ("javascript", "vtsls"),
        ".jsx" => ("javascriptreact", "vtsls"),
        ".go" => ("go", "gopls"),
        ".java" => ("java", "jdtls"),
        ".c" | ".h" => ("c", "clangd"),
        ".cpp" | ".cc" | ".cxx" | ".hpp" | ".hh" | ".hxx" => ("cpp", "clangd"),
        ".json" => ("json", "jsonls"),
        ".jsonc" => ("jsonc", "jsonls"),
        ".yaml" | ".yml" => ("yaml", "yamlls"),
        ".sh" | ".bash" | ".zsh" => ("shellscript", "bashls"),
        _ => return None,
    })
}

pub fn extension_of(path: &Path) -> String {
    match path.extension().and_then(|e| e.to_str()) {
        Some(e) => format!(".{}", e.to_ascii_lowercase()),
        None => String::new(),
    }
}

/// Shebang-based detection for extensionless files.
pub fn language_by_shebang(first_line: &str) -> Option<(&'static str, &'static str)> {
    let l = first_line.trim_start();
    if !l.starts_with("#!") {
        return None;
    }
    if l.contains("python") {
        Some(("python", "pyright"))
    } else if l.contains("node") || l.contains("deno") || l.contains("bun") {
        Some(("javascript", "vtsls"))
    } else if l.contains("bash") || l.contains("sh") {
        Some(("shellscript", "bashls"))
    } else {
        None
    }
}

/// Walk up from `start_dir`; nearest ancestor containing any marker wins.
/// Markers may be files or directories (`.git` can be a worktree file).
pub fn find_project_root(start_dir: &Path, markers: &[&str]) -> Option<PathBuf> {
    let mut dir: Option<&Path> = Some(start_dir);
    while let Some(d) = dir {
        for m in markers {
            if d.join(m).exists() {
                return Some(d.to_path_buf());
            }
            // Glob markers (`*.sln`, `*.tf`, `*.xcodeproj`): one-level scan.
            if m.contains('*') || m.contains('?') {
                if let Ok(rd) = std::fs::read_dir(d) {
                    for entry in rd.filter_map(|e| e.ok()) {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if glob_match(m, &name) {
                            return Some(d.to_path_buf());
                        }
                    }
                }
            }
        }
        dir = d.parent();
    }
    None
}

/// Find the nearest ancestor (including dir itself) containing `.pi/lsp.json`.
pub fn find_project_config(start_dir: &Path) -> Option<PathBuf> {
    let mut dir: Option<&Path> = Some(start_dir);
    while let Some(d) = dir {
        let p = d.join(".pi").join("lsp.json");
        if p.is_file() {
            return Some(p);
        }
        dir = d.parent();
    }
    None
}

pub fn canonical(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| {
        // Lexical absolutize for paths that may not exist yet.
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(p)
        }
    })
}

pub fn to_file_uri(path: &Path) -> String {
    let abs = if path.is_absolute() { path.to_path_buf() } else { std::env::current_dir().unwrap_or_default().join(path) };
    let mut out = String::from("file://");
    for seg in abs.to_string_lossy().split('/') {
        if seg.is_empty() {
            continue;
        }
        out.push('/');
        out.push_str(&uri_escape(seg));
    }
    if abs.to_string_lossy() == "/" {
        out.push('/');
    }
    out
}

fn uri_escape(seg: &str) -> String {
    let mut s = String::with_capacity(seg.len());
    for b in seg.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => s.push(b as char),
            _ => s.push_str(&format!("%{b:02X}")),
        }
    }
    s
}

pub fn from_file_uri(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let rest = rest.strip_prefix("localhost").unwrap_or(rest);
    let decoded = percent_decode(rest);
    Some(PathBuf::from(decoded))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Mini glob: `**` (any depth), `*` (no slash), `?` (single non-slash char).
pub fn glob_match(pattern: &str, text: &str) -> bool {
    // Memoized recursion: the naive version branches on every `**`/`*`
    // position and is exponential for patterns like `**a**b**c` on long
    // non-matching paths (config patterns are attacker-influenced).
    fn rec(p: &[u8], t: &[u8], memo: &mut std::collections::HashMap<(usize, usize), bool>) -> bool {
        let key = (p.len(), t.len());
        if let Some(v) = memo.get(&key) {
            return *v;
        }
        let result = compute(p, t, memo);
        memo.insert(key, result);
        result
    }
    fn compute(p: &[u8], t: &[u8], memo: &mut std::collections::HashMap<(usize, usize), bool>) -> bool {
        if p.is_empty() {
            return t.is_empty();
        }
        if p.len() >= 2 && p[0] == b'*' && p[1] == b'*' {
            let rest = if p.len() >= 3 && p[2] == b'/' { &p[3..] } else { &p[2..] };
            if rec(rest, t, memo) {
                return true;
            }
            let mut i = 0;
            while i < t.len() {
                if rec(rest, &t[i + 1..], memo) {
                    return true;
                }
                i += 1;
            }
            return false;
        }
        if t.is_empty() {
            return false;
        }
        match p[0] {
            b'*' => {
                let mut i = 0;
                loop {
                    if rec(&p[1..], &t[i..], memo) {
                        return true;
                    }
                    if i >= t.len() || t[i] == b'/' {
                        return false;
                    }
                    i += 1;
                }
            }
            b'?' => t[0] != b'/' && rec(&p[1..], &t[1..], memo),
            c => c == t[0] && rec(&p[1..], &t[1..], memo),
        }
    }
    let mut memo = std::collections::HashMap::new();
    rec(pattern.as_bytes(), text.as_bytes(), &mut memo)
}

pub fn substitute_templates(s: &str, vars: &HashMap<String, String>) -> String {
    // Single left-to-right pass: values inserted for one placeholder must
    // never be re-scanned for other placeholders (a project path may
    // literally contain "{file}"). Unknown placeholders stay literal.
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'{' {
            if let Some(end) = s[i + 1..].find('}') {
                let name = &s[i + 1..i + 1 + end];
                if let Some(v) = vars.get(name) {
                    out.push_str(v);
                    i = i + 1 + end + 1;
                    continue;
                }
            }
        }
        let ch_len = s[i..].chars().next().map(|c| c.len_utf8()).unwrap_or(1);
        out.push_str(&s[i..i + ch_len]);
        i += ch_len;
    }
    out
}

/// Resolve a binary name/path (never through a shell):
/// contains '/' -> relative to root (or absolute); bare name -> PATH lookup.
pub fn find_executable(bin: &str, root: &Path) -> Option<PathBuf> {
    let cand = expand_tilde_path(bin)?;
    if cand.is_absolute() {
        if is_executable(&cand) { Some(cand) } else { None }
    } else if bin.contains('/') {
        let p = root.join(&cand);
        if is_executable(&p) { Some(p) } else { None }
    } else {
        find_in_path(bin)
    }
}

pub fn expand_tilde_path(s: &str) -> Option<PathBuf> {
    if let Some(rest) = s.strip_prefix("~/") {
        let home = std::env::var_os("HOME")?;
        return Some(PathBuf::from(home).join(rest));
    }
    if s == "~" {
        return std::env::var_os("HOME").map(PathBuf::from);
    }
    Some(PathBuf::from(s))
}

pub fn find_in_path(name: &str) -> Option<PathBuf> {
    if name.contains('/') {
        let p = PathBuf::from(name);
        return if is_executable(&p) { Some(p) } else { None };
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        // Skip empty/relative components: an empty component means "."
        // (the project cwd) in execvp semantics — executing a binary that
        // a cloned repository plants in its root must not happen.
        if !dir.is_absolute() {
            continue;
        }
        let cand = dir.join(name);
        if is_executable(&cand) {
            return Some(cand);
        }
        #[cfg(windows)]
        for ext in ["exe", "cmd", "bat"] {
            let c2 = dir.join(format!("{name}.{ext}"));
            if c2.exists() {
                return Some(c2);
            }
        }
    }
    None
}

pub fn is_executable(p: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(m) = p.metadata() {
            return m.is_file() && m.permissions().mode() & 0o111 != 0;
        }
        false
    }
    #[cfg(not(unix))]
    {
        p.is_file()
    }
}

/// Convert a 1-based (line, column) tool position to 0-based LSP position.
/// Column counts UTF-16 code units (LSP default). Err on (0, ..)/(.., 0).
pub fn to_lsp_position(line1: u64, col1: u64) -> Result<(u64, u64), String> {
    if line1 == 0 || col1 == 0 {
        return Err(format!("line/column are 1-based, got ({line1},{col1})"));
    }
    Ok((line1 - 1, col1 - 1))
}

/// Byte index in `line` corresponding to a UTF-16 column.
pub fn utf16_col_to_byte_idx(line: &str, col: usize) -> Option<usize> {
    if col == 0 {
        return Some(0);
    }
    let mut units = 0usize;
    for (idx, ch) in line.char_indices() {
        units += ch.len_utf16();
        if units == col {
            return Some(idx + ch.len_utf8());
        }
        if units > col {
            return None; // column lands inside a surrogate pair
        }
    }
    if units == col { Some(line.len()) } else { None }
}

pub fn utf16_len(s: &str) -> usize {
    s.chars().map(|c| c.len_utf16()).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lang_detect() {
        assert_eq!(language_for_path(Path::new("a/b.rs")), Some(("rust", "rust-analyzer")));
        assert_eq!(language_for_path(Path::new("x.TS")), Some(("typescript", "vtsls")));
        assert_eq!(language_for_path(Path::new("m.go")), Some(("go", "gopls")));
        assert_eq!(language_for_path(Path::new("noext")), None);
    }
    #[test]
    fn uri_roundtrip() {
        let p = Path::new("/tmp/a b/файл.rs");
        let uri = to_file_uri(p);
        assert!(uri.starts_with("file:///tmp/a%20b/"));
        assert_eq!(from_file_uri(&uri), Some(p.to_path_buf()));
    }
    #[test]
    fn root_detect_nearest() {
        let base = std::env::temp_dir().join(format!("pi-lsp-test-{}", std::process::id()));
        let inner = base.join("a/b/c");
        std::fs::create_dir_all(&inner).unwrap();
        std::fs::write(base.join("Cargo.toml"), "").unwrap();
        std::fs::write(base.join("a/go.mod"), "").unwrap();
        assert_eq!(find_project_root(&inner, &["Cargo.toml"]), Some(base.clone()));
        assert_eq!(find_project_root(&inner, &["go.mod"]), Some(base.join("a")));
        assert_eq!(find_project_root(&inner, &["nope.marker"]), None);
        let _ = std::fs::remove_dir_all(&base);
    }
    #[test]
    fn glob_cases() {
        assert!(glob_match("**/*.ts", "src/a/b.ts"));
        assert!(glob_match("**/*.ts", "b.ts"));
        assert!(glob_match("src/*.ts", "src/a.ts"));
        assert!(!glob_match("src/*.ts", "src/x/a.ts"));
        assert!(glob_match("**/skip.ts", "a/b/skip.ts"));
        assert!(!glob_match("*.rs", "a/b.rs"));
    }
    #[test]
    fn position_conversion() {
        assert_eq!(to_lsp_position(1, 1), Ok((0, 0)));
        assert!(to_lsp_position(0, 5).is_err());
        assert_eq!(utf16_len("a😀б"), 4);
    }
    #[test]
    fn shebang_detect() {
        assert_eq!(language_by_shebang("#!/usr/bin/env python3"), Some(("python", "pyright")));
        assert_eq!(language_by_shebang("#!/bin/bash"), Some(("shellscript", "bashls")));
        assert_eq!(language_by_shebang("hello"), None);
    }
}
