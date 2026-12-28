//! Routing classifier and bounded text search for `codeSearch`.
//!
//! The model should not have to guess between semantic LSP search and
//! plain text search on every lookup. `classify` decides intent from the
//! query/mode; the daemon executes exactly one route. Text search here is
//! the fallback (and the correct route for literal text): hand-rolled,
//! dependency-free, hard-bounded so a huge tree can never blow up time or
//! memory. Not .gitignore-aware — the skip list + caps are the bound.

use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    Definition,
    References { include_declaration: bool },
    Implementation,
    Text,
}

impl Resolved {
    /// Name reported in `details.resolvedMode`.
    pub fn mode_name(&self) -> &'static str {
        match self {
            Resolved::Definition => "definition",
            Resolved::References { .. } => "references",
            Resolved::Implementation => "implementations",
            Resolved::Text => "text",
        }
    }

    /// Name passed to `locations_tool` (cache kind / LSP method selector).
    pub fn locations_kind(&self) -> Option<&'static str> {
        match self {
            Resolved::Definition => Some("definition"),
            Resolved::References { .. } => Some("references"),
            Resolved::Implementation => Some("implementation"),
            Resolved::Text => None,
        }
    }
}

/// Does `s` look like a (possibly qualified) code identifier?
/// `hello`, `ns::Bar`, `a.b.c`, `_x$1` qualify; phrases and literals don't.
pub fn is_qualified_ident(s: &str) -> bool {
    let s = s.trim();
    if s.len() < 2 || s.contains(char::is_whitespace) {
        return false;
    }
    // Split on '.' and '::'.
    let mut segments: Vec<&str> = Vec::new();
    let mut rest = s;
    loop {
        if let Some(pos) = rest.find("::") {
            segments.push(&rest[..pos]);
            rest = &rest[pos + 2..];
        } else {
            break;
        }
    }
    for part in rest.split('.') {
        segments.push(part);
    }
    !segments.is_empty()
        && segments.iter().all(|seg| {
            let mut chars = seg.chars();
            match chars.next() {
                Some(c) if c.is_ascii_alphabetic() || c == '_' || c == '$' => {
                    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
                }
                _ => false,
            }
        })
}

fn last_segment(ident: &str) -> String {
    let after_colons = ident.rsplit("::").next().unwrap_or(ident);
    after_colons.rsplit('.').next().unwrap_or(after_colons).to_string()
}

const INTENT_PREFIXES: &[&str] = &[
    "find definition of",
    "find definitions of",
    "find implementations of",
    "find references to",
    "find usages of",
    "find usage of",
    "definition of",
    "definitions of",
    "declaration of",
    "implementations of",
    "implementation of",
    "references to",
    "reference to",
    "usages of",
    "usage of",
    "callers of",
    "who implements",
    "who calls",
    "who uses",
    "where is",
    "where are",
    "find",
    "the",
];

fn strip_intent_prefix(s0: &str) -> &str {
    // ASCII case-insensitive prefix strip, preserving the remainder's case
    // (identifiers extracted later keep their original spelling).
    let mut s = s0.trim();
    loop {
        let mut stripped = false;
        for p in INTENT_PREFIXES {
            if s.len() >= p.len()
                && s.is_char_boundary(p.len())
                && s[..p.len()].eq_ignore_ascii_case(p)
                && (s.len() == p.len() || s[p.len()..].starts_with(char::is_whitespace))
            {
                s = s[p.len()..].trim();
                stripped = true;
                break;
            }
        }
        if !stripped {
            return s;
        }
    }
}

fn clean_remainder(query: &str) -> String {
    let rest = strip_intent_prefix(query.trim());
    rest.trim_matches(|c| c == '?' || c == '.' || c == '"' || c == '\'' || c == '`' || c == ',')
        .trim()
        .to_string()
}

const KEYWORD_TAILS: &[&str] = &[
    "used", "using", "uses", "usage", "usages", "defined", "definition", "definitions",
    "implemented", "implements", "implementation", "implementations", "called", "calls",
    "referenced", "references",
];

/// Extract an identifier from an intent-stripped remainder: either the
/// whole remainder is a qualified identifier, or it is "<ident> <tail>"
/// where the tail is a semantic keyword ("hello used"). Anything else
/// (phrases, literals) yields None — auto routing stays deliberately dumb;
/// callers who know the intent pass an explicit `mode`.
fn identifier_from_remainder(remainder: &str) -> Option<String> {
    if is_qualified_ident(remainder) {
        return Some(last_segment(remainder));
    }
    let mut tokens = remainder.split_whitespace();
    let first = tokens.next()?;
    let first = first.trim_matches(|c| c == '?' || c == '.' || c == '"' || c == '\'' || c == '`' || c == ',');
    if !is_qualified_ident(first) {
        return None;
    }
    if tokens.any(|t| KEYWORD_TAILS.contains(&t.trim_matches(|c| c == '?' || c == '.').to_ascii_lowercase().as_str())) {
        Some(last_segment(first))
    } else {
        None
    }
}

/// Resolve a `codeSearch` request into (route, identifier, fallback_query).
///
/// - Explicit non-auto `mode` wins verbatim (identifier still extracted
///   when the query contains one, so the daemon can resolve by name).
/// - Auto: a bare qualified identifier is a definition lookup; otherwise
///   intent keywords win in order implementation > references > definition;
///   anything else (phrases, literals, `TODO: ...`, `hello()`) is text.
pub fn classify(query: &str, mode: &str) -> (Resolved, Option<String>, String) {
    let trimmed = query.trim();
    let remainder = clean_remainder(trimmed);
    let identifier = if is_qualified_ident(trimmed) {
        Some(last_segment(trimmed))
    } else {
        identifier_from_remainder(&remainder)
    };
    let fallback_query = if identifier.is_some() {
        if is_qualified_ident(trimmed) { trimmed.to_string() } else { remainder.clone() }
    } else if remainder.is_empty() {
        trimmed.to_string()
    } else {
        remainder
    };

    let resolved = match mode {
        "definition" => Resolved::Definition,
        "references" => Resolved::References { include_declaration: false },
        "implementations" | "implementation" => Resolved::Implementation,
        "text" => Resolved::Text,
        "auto" => {
            if is_qualified_ident(trimmed) {
                Resolved::Definition
            } else {
                let lower = trimmed.to_lowercase();
                if lower.contains("implement") {
                    Resolved::Implementation
                } else if [
                    "used",
                    "usage",
                    "usages",
                    "caller",
                    "callers",
                    "called from",
                    "who calls",
                    "who uses",
                    "references to",
                    "reference to",
                    "uses of",
                ]
                .iter()
                .any(|k| lower.contains(k))
                {
                    Resolved::References {
                        include_declaration: lower.contains("defined") || lower.contains("declaration"),
                    }
                } else if lower.contains("defined")
                    || lower.contains("definition of")
                    || lower.contains("declaration of")
                    || lower.contains("where is")
                    || lower.contains("where are")
                {
                    Resolved::Definition
                } else {
                    Resolved::Text
                }
            }
        }
        _ => Resolved::Text,
    };
    (resolved, identifier, fallback_query)
}

// ---------------------------------------------------------------------------
// Bounded text search
// ---------------------------------------------------------------------------

pub const MAX_TEXT_FILES: usize = 2000;
pub const MAX_TEXT_ENTRIES: usize = 20_000;
pub const MAX_TEXT_RESULTS: usize = 500;
pub const MAX_TEXT_FILE_BYTES: u64 = 256 * 1024;

const SKIP_DIRS: &[&str] = &[
    ".git", "node_modules", "target", "dist", "build", "coverage", ".next", "vendor",
    "__pycache__", ".venv", ".mypy_cache", ".pytest_cache",
];

fn is_skipped_dir(name: &str) -> bool {
    if SKIP_DIRS.contains(&name) {
        return true;
    }
    // Hidden dirs are skipped except .github (CI configs are legit text).
    name.starts_with('.') && name != ".github"
}

fn find_ascii_ci(haystack: &str, needle_lower: &str) -> Option<usize> {
    let h = haystack.as_bytes();
    let n = needle_lower.as_bytes();
    if n.is_empty() || n.len() > h.len() {
        return None;
    }
    h.windows(n.len()).position(|w| w.eq_ignore_ascii_case(n))
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$'
}

/// Bounded literal text search. `whole_word` (used for semantic fallback)
/// requires the match to be flanked by non-identifier chars so `hello`
/// does not hit `helloWorld`. Returns normalized items
/// `{uri, range, text, source:"text"}` sorted by (uri, line, character).
pub fn text_search(root: &Path, needle: &str, whole_word: bool) -> Vec<Value> {
    let needle_trim = needle.trim();
    if needle_trim.is_empty() {
        return Vec::new();
    }
    let needle_lower = needle_trim.to_ascii_lowercase();
    let mut items: Vec<Value> = Vec::new();
    let mut files_read = 0usize;
    let mut entries_seen = 0usize;

    let mut stack: Vec<PathBuf> = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if items.len() >= MAX_TEXT_RESULTS {
            break;
        }
        let mut entries: Vec<PathBuf> = match std::fs::read_dir(&dir) {
            Ok(rd) => rd.filter_map(|e| e.ok().map(|e| e.path())).collect(),
            Err(_) => continue,
        };
        entries.sort();
        // Files before subdirs keeps the walk deterministic and finds
        // shallow matches within budget on huge trees.
        entries.sort_by_key(|p| p.is_dir());
        for path in entries {
            if items.len() >= MAX_TEXT_RESULTS || entries_seen >= MAX_TEXT_ENTRIES {
                break;
            }
            entries_seen += 1;
            let ft = match std::fs::symlink_metadata(&path) {
                Ok(m) => m.file_type(),
                Err(_) => continue,
            };
            if ft.is_symlink() {
                continue;
            }
            if ft.is_dir() {
                let name = path.file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
                if !is_skipped_dir(&name) {
                    stack.push(path);
                }
                continue;
            }
            if !ft.is_file() || files_read >= MAX_TEXT_FILES {
                continue;
            }
            let meta = match std::fs::metadata(&path) {
                Ok(m) => m,
                Err(_) => continue,
            };
            if meta.len() > MAX_TEXT_FILE_BYTES {
                continue;
            }
            let bytes = match std::fs::read(&path) {
                Ok(b) => b,
                Err(_) => continue,
            };
            files_read += 1;
            let probe = &bytes[..bytes.len().min(8192)];
            if probe.contains(&0) {
                continue; // binary
            }
            let text = String::from_utf8_lossy(&bytes);
            let uri = crate::paths::to_file_uri(&path);
            for (lineno, line) in text.lines().enumerate() {
                if items.len() >= MAX_TEXT_RESULTS {
                    break;
                }
                // One item per matching line (first occurrence).
                let mut search_from = 0usize;
                let mut found: Option<usize> = None;
                while let Some(rel) = find_ascii_ci(&line[search_from..], &needle_lower) {
                    let idx = search_from + rel;
                    if whole_word {
                        let before_ok = line[..idx].chars().next_back().map(|c| !is_word_char(c)).unwrap_or(true);
                        let after_idx = idx + needle_trim.len();
                        let after_ok = line[after_idx.min(line.len())..]
                            .chars()
                            .next()
                            .map(|c| !is_word_char(c))
                            .unwrap_or(true);
                        if before_ok && after_ok {
                            found = Some(idx);
                            break;
                        }
                        search_from = idx + 1;
                    } else {
                        found = Some(idx);
                        break;
                    }
                }
                if let Some(idx) = found {
                    let character = crate::paths::utf16_len(&line[..idx]) as u64;
                    let end_char = character + crate::paths::utf16_len(&needle_lower) as u64;
                    let snippet: String = line.trim().chars().take(200).collect();
                    items.push(json!({
                        "uri": uri,
                        "range": {
                            "start": {"line": lineno as u64, "character": character},
                            "end": {"line": lineno as u64, "character": end_char}
                        },
                        "text": snippet,
                        "source": "text",
                    }));
                }
            }
        }
    }
    items.sort_by(|a, b| {
        let ka = (
            a.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
            a.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0),
            a.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0),
        );
        let kb = (
            b.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
            b.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0),
            b.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0),
        );
        ka.cmp(&kb)
    });
    items
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifier_table() {
        let cases: Vec<(&str, &str, Resolved, Option<&str>)> = vec![
            ("where is hello used", "auto", Resolved::References { include_declaration: false }, Some("hello")),
            ("where is hello used?", "auto", Resolved::References { include_declaration: false }, Some("hello")),
            ("where is hello defined and used", "auto", Resolved::References { include_declaration: true }, Some("hello")),
            ("where is hello defined", "auto", Resolved::Definition, Some("hello")),
            ("definition of ns::Bar", "auto", Resolved::Definition, Some("Bar")),
            ("implementations of Handler", "auto", Resolved::Implementation, Some("Handler")),
            ("who calls handleRequest", "auto", Resolved::References { include_declaration: false }, Some("handleRequest")),
            ("handleRequest", "auto", Resolved::Definition, Some("handleRequest")),
            ("a.b.c", "auto", Resolved::Definition, Some("c")),
            ("TODO: fix parser", "auto", Resolved::Text, None),
            ("hello()", "auto", Resolved::Text, None),
            ("fix the parserConfig timeout", "auto", Resolved::Text, None),
            ("hello", "text", Resolved::Text, Some("hello")),
            ("some phrase", "references", Resolved::References { include_declaration: false }, None),
        ];
        for (q, mode, want, ident) in cases {
            let (got, got_ident, _fb) = classify(q, mode);
            assert_eq!(got, want, "classify({q:?}, {mode})");
            assert_eq!(got_ident.as_deref(), ident, "identifier of {q:?}");
        }
    }

    fn temp_tree(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("pi-lsp-search-{tag}-{}-{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn text_search_bounds_and_whole_word() {
        let root = temp_tree("bounds");
        std::fs::write(root.join("a.rs"), "fn hello() {}\nhello();\nlet helloWorld = 1;\n").unwrap();
        std::fs::create_dir_all(root.join("target")).unwrap();
        std::fs::write(root.join("target/junk.rs"), "hello in target\n").unwrap();
        std::fs::create_dir_all(root.join("node_modules")).unwrap();
        std::fs::write(root.join("node_modules/x.js"), "hello in modules\n").unwrap();
        std::fs::write(root.join("b.rs"), vec![0u8; 9000]).unwrap();

        let hits = text_search(&root, "hello", false);
        assert_eq!(hits.len(), 3, "target/node_modules/binary must be skipped: {hits:?}");

        let whole = text_search(&root, "hello", true);
        assert_eq!(whole.len(), 2, "whole-word must reject helloWorld: {whole:?}");
        assert!(whole.iter().all(|h| h["source"] == "text"));

        let _ = std::fs::remove_dir_all(&root);
    }
}
