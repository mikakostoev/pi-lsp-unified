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

// ---------------------------------------------------------------------------
// Gitignore support (subset): `!` negation, dir-only `/`, anchored `/` or
// interior-slash patterns, basename patterns, `**` segments. No character
// classes or backslash escapes mid-pattern (glob_match is literal there).
// ---------------------------------------------------------------------------

const MAX_GITIGNORE_BYTES: u64 = 256 * 1024;

#[derive(Clone)]
struct IgnoreRule {
    base: PathBuf,
    negated: bool,
    dir_only: bool,
    anchored: bool,
    segs: Vec<String>,
}

#[derive(Clone, Default)]
struct RuleSet {
    rules: Vec<IgnoreRule>,
    has_negation: bool,
}

type RuleStack = std::sync::Arc<Vec<RuleSet>>;

fn parse_gitignore(base: &Path, text: &str) -> RuleSet {
    let mut rs = RuleSet::default();
    for raw in text.lines() {
        let mut line = raw.trim_end().to_string();
        if line.is_empty() {
            continue;
        }
        let mut escaped = false;
        if line.starts_with("\\#") || line.starts_with("\\!") {
            line.remove(0);
            escaped = true;
        }
        if !escaped && line.starts_with('#') {
            continue;
        }
        let mut negated = false;
        if !escaped && line.starts_with('!') {
            negated = true;
            line.remove(0);
        }
        if line.trim().is_empty() {
            continue;
        }
        let mut dir_only = false;
        if let Some(stripped) = line.strip_suffix('/') {
            dir_only = true;
            line = stripped.to_string();
        }
        let mut anchored = false;
        if let Some(stripped) = line.strip_prefix('/') {
            anchored = true;
            line = stripped.to_string();
        }
        if line.contains('/') {
            anchored = true;
        }
        if line.is_empty() {
            continue;
        }
        let segs: Vec<String> = line.split('/').filter(|seg| !seg.is_empty()).map(|seg| seg.to_string()).collect();
        if segs.is_empty() {
            continue;
        }
        if negated {
            rs.has_negation = true;
        }
        rs.rules.push(IgnoreRule { base: base.to_path_buf(), negated, dir_only, anchored, segs });
    }
    rs
}

fn load_ruleset_file(base: &Path, file: &Path) -> Option<RuleSet> {
    let meta = std::fs::metadata(file).ok()?;
    if meta.len() > MAX_GITIGNORE_BYTES {
        return None;
    }
    let text = std::fs::read_to_string(file).ok()?;
    let rs = parse_gitignore(base, &text);
    if rs.rules.is_empty() { None } else { Some(rs) }
}

fn load_ruleset(dir: &Path) -> Option<RuleSet> {
    load_ruleset_file(dir, &dir.join(".gitignore"))
}

fn git_dir_for(repo: &Path) -> Option<PathBuf> {
    let dot = repo.join(".git");
    if dot.is_dir() {
        return Some(dot);
    }
    if dot.is_file() {
        let text = std::fs::read_to_string(&dot).ok()?;
        let target = text.trim().strip_prefix("gitdir:")?.trim();
        let p = PathBuf::from(target);
        return Some(if p.is_absolute() { p } else { repo.join(p) });
    }
    None
}

fn exclude_ruleset(repo: &Path) -> Option<RuleSet> {
    let gd = git_dir_for(repo)?;
    load_ruleset_file(repo, &gd.join("info").join("exclude"))
}

/// Rules from repo ancestors of `root` (excluding root itself, which is
/// loaded when the walker pops it): `.git/info/exclude` first (lowest
/// precedence), then `.gitignore` files shallow→deep.
fn initial_stack(root: &Path) -> RuleStack {
    let mut sets: Vec<RuleSet> = Vec::new();
    if let Some(repo) = crate::paths::find_project_root(root, &[".git"]) {
        if let Some(ex) = exclude_ruleset(&repo) {
            sets.push(ex);
        }
        let mut chain: Vec<PathBuf> = Vec::new();
        let mut cur: Option<&Path> = Some(root);
        while let Some(d) = cur {
            chain.push(d.to_path_buf());
            if d == repo.as_path() {
                break;
            }
            cur = d.parent();
        }
        chain.reverse();
        for d in &chain {
            if let Some(rs) = load_ruleset(d) {
                sets.push(rs);
            }
        }
    }
    std::sync::Arc::new(sets)
}

fn stack_has_negation(stack: &RuleStack) -> bool {
    stack.iter().any(|rs| rs.has_negation)
}

fn match_segs(pat: &[String], path: &[String]) -> bool {
    fn rec(pat: &[String], path: &[String], pi: usize, si: usize, memo: &mut std::collections::HashMap<(usize, usize), bool>) -> bool {
        if let Some(v) = memo.get(&(pi, si)) {
            return *v;
        }
        let res = if pi == pat.len() {
            si == path.len()
        } else if pat[pi] == "**" {
            if pi == pat.len() - 1 {
                si < path.len() // trailing ** requires at least one segment
            } else {
                (si..=path.len()).any(|k| rec(pat, path, pi + 1, k, memo))
            }
        } else if si < path.len() && crate::paths::glob_match(&pat[pi], &path[si]) {
            rec(pat, path, pi + 1, si + 1, memo)
        } else {
            false
        };
        memo.insert((pi, si), res);
        res
    }
    let mut memo = std::collections::HashMap::new();
    rec(pat, path, 0, 0, &mut memo)
}

fn rule_matches(rule: &IgnoreRule, path: &Path, is_dir: bool) -> bool {
    let rel = match path.strip_prefix(&rule.base) {
        Ok(r) => r,
        Err(_) => return false,
    };
    if rel.as_os_str().is_empty() {
        return false;
    }
    let segs: Vec<String> = rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
    if segs.is_empty() {
        return false;
    }
    if !rule.anchored {
        // Single-segment pattern: matches any segment; a final-segment
        // match counts only for non-dir patterns (or dir candidates),
        // non-final segments are ancestor dirs and always count.
        let pat = &rule.segs[0];
        for (i, seg) in segs.iter().enumerate() {
            let is_final = i == segs.len() - 1;
            let counts = if is_final { !rule.dir_only || is_dir } else { true };
            if counts && crate::paths::glob_match(pat, seg) {
                return true;
            }
        }
        return false;
    }
    // Anchored: full relative path or any ancestor prefix (proper prefixes
    // are directories by construction).
    for k in 1..=segs.len() {
        let is_full = k == segs.len();
        if is_full && rule.dir_only && !is_dir {
            continue;
        }
        if match_segs(&rule.segs, &segs[..k]) {
            return true;
        }
    }
    false
}

fn is_ignored(stack: &RuleStack, path: &Path, is_dir: bool) -> bool {
    let mut ignored = false;
    for rs in stack.iter() {
        for rule in &rs.rules {
            if rule_matches(rule, path, is_dir) {
                ignored = !rule.negated;
            }
        }
    }
    ignored
}

fn scan_file(path: &Path, needle_trim: &str, needle_lower: &str, whole_word: bool, items: &mut Vec<Value>) {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return,
    };
    if meta.len() > MAX_TEXT_FILE_BYTES {
        return;
    }
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(_) => return,
    };
    let probe = &bytes[..bytes.len().min(8192)];
    if probe.contains(&0) {
        return; // binary
    }
    let text = String::from_utf8_lossy(&bytes);
    let uri = crate::paths::to_file_uri(path);
    for (lineno, line) in text.lines().enumerate() {
        if items.len() >= MAX_TEXT_RESULTS {
            break;
        }
        // One item per matching line (first occurrence).
        let mut search_from = 0usize;
        let mut found: Option<usize> = None;
        while let Some(rel) = find_ascii_ci(&line[search_from..], needle_lower) {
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
            let end_char = character + crate::paths::utf16_len(needle_lower) as u64;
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

/// Bounded literal text search. `whole_word` (used for semantic fallback)
/// requires the match to be flanked by non-identifier chars so `hello`
/// does not hit `helloWorld`. Honors `.gitignore` (repo ancestors, nested
/// files, `.git/info/exclude`) plus the hard skip list. An explicit
/// single-file root bypasses ignore rules. Returns normalized items
/// `{uri, range, text, source:"text"}` sorted by (uri, line, character).
pub fn text_search(root: &Path, needle: &str, whole_word: bool) -> Vec<Value> {
    let needle_trim = needle.trim();
    if needle_trim.is_empty() {
        return Vec::new();
    }
    let needle_lower = needle_trim.to_ascii_lowercase();
    let canonical_root = crate::paths::canonical(root);

    // Explicit single file: search it directly, bypassing ignore rules.
    if let Ok(m) = std::fs::symlink_metadata(&canonical_root) {
        if m.file_type().is_symlink() {
            return Vec::new();
        }
        if m.is_file() {
            let mut items = Vec::new();
            scan_file(&canonical_root, needle_trim, &needle_lower, whole_word, &mut items);
            return items;
        }
    }

    let mut items: Vec<Value> = Vec::new();
    let mut files_read = 0usize;
    let mut entries_seen = 0usize;

    let mut stack: Vec<(PathBuf, RuleStack)> = vec![(canonical_root.clone(), initial_stack(&canonical_root))];
    while let Some((dir, inherited)) = stack.pop() {
        if items.len() >= MAX_TEXT_RESULTS {
            break;
        }
        // This directory's own rules apply to its subtree.
        let mut sets: Vec<RuleSet> = (*inherited).clone();
        if dir.join(".git").exists() {
            if let Some(ex) = exclude_ruleset(&dir) {
                sets.push(ex);
            }
        }
        if let Some(rs) = load_ruleset(&dir) {
            sets.push(rs);
        }
        let stack2: RuleStack = std::sync::Arc::new(sets);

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
                if is_skipped_dir(&name) {
                    continue;
                }
                // Prune ignored dirs unless a negation somewhere in the
                // inherited rules could re-include contents below.
                if is_ignored(&stack2, &path, true) && !stack_has_negation(&stack2) {
                    continue;
                }
                stack.push((path, stack2.clone()));
                continue;
            }
            if !ft.is_file() || files_read >= MAX_TEXT_FILES {
                continue;
            }
            if is_ignored(&stack2, &path, false) {
                continue;
            }
            files_read += 1;
            scan_file(&path, needle_trim, &needle_lower, whole_word, &mut items);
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
    #[test]
    fn gitignore_match_table() {
        let base = PathBuf::from("/repo");
        let rs = parse_gitignore(&base, "*.log\n!keep.log\n/build\ndocs/*.md\n**/*.tmp\na/**/b.txt\nfoo/\ngen/**\n");
        let stack: RuleStack = std::sync::Arc::new(vec![rs]);
        let f = |p: &str| is_ignored(&stack, Path::new(p), false);
        let d = |p: &str| is_ignored(&stack, Path::new(p), true);
        assert!(f("/repo/x.log"));
        assert!(f("/repo/deep/x.log"));
        assert!(!f("/repo/keep.log"), "negation wins");
        assert!(!f("/repo/deep/keep.log"));
        assert!(d("/repo/build"));
        assert!(!d("/repo/src/build"), "anchored /build does not match nested");
        assert!(f("/repo/docs/a.md"));
        assert!(!f("/repo/docs/sub/a.md"), "anchored docs/*.md stays one level");
        assert!(f("/repo/a.tmp"));
        assert!(f("/repo/x/y/a.tmp"));
        assert!(f("/repo/a/b.txt"), "** matches zero segments");
        assert!(f("/repo/a/x/y/b.txt"));
        assert!(d("/repo/foo"));
        assert!(!f("/repo/foo"), "dir-only pattern does not match a file");
        assert!(f("/repo/foo/bar.txt"), "ignored dir ignores contents");
        assert!(f("/repo/gen/deep.txt"));
        assert!(!f("/repo/src/main.rs"));
    }

    fn hit_names(items: &[Value]) -> std::collections::HashSet<String> {
        items.iter().map(|it| {
            let uri = it["uri"].as_str().unwrap_or("");
            uri.rsplit('/').next().unwrap_or(uri).to_string()
        }).collect()
    }

    #[test]
    fn text_search_gitignore_tree() {
        let root = temp_tree("gitignore");
        std::fs::write(root.join(".gitignore"), "*.log\n!keep.log\nout/\n!out/keep.txt\n/root-only.txt\ngen/**\n").unwrap();
        std::fs::create_dir_all(root.join("out")).unwrap();
        std::fs::create_dir_all(root.join("gen")).unwrap();
        std::fs::create_dir_all(root.join("sub")).unwrap();
        std::fs::write(root.join("sub/.gitignore"), "local.txt\n").unwrap();
        for rel in ["a.txt", "x.log", "keep.log", "out/skip.txt", "out/keep.txt", "root-only.txt", "sub/root-only.txt", "gen/deep.txt", "sub/local.txt", "sub/other.txt"] {
            std::fs::write(root.join(rel), "MARKER line\n").unwrap();
        }
        let hits = text_search(&root, "MARKER", false);
        let names: std::collections::HashSet<String> = hits.iter().map(|it| {
            let uri = it["uri"].as_str().unwrap_or("");
            uri.strip_prefix(&format!("file://{}", crate::paths::canonical(&root).display())).unwrap_or(uri).trim_start_matches('/').to_string()
        }).collect();
        let expected: std::collections::HashSet<String> = ["a.txt", "keep.log", "out/keep.txt", "sub/root-only.txt", "sub/other.txt"].iter().map(|s| s.to_string()).collect();
        assert_eq!(names, expected, "gitignore-filtered hits");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn text_search_ancestor_and_exclude() {
        let repo = temp_tree("ancestor");
        std::fs::create_dir_all(repo.join(".git/info")).unwrap();
        std::fs::write(repo.join(".git/info/exclude"), "*.tmp\n").unwrap();
        std::fs::write(repo.join(".gitignore"), "*.log\n").unwrap();
        let sub = repo.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join(".gitignore"), "local.txt\n").unwrap();
        for rel in ["a.tmp", "a.log", "local.txt", "b.txt"] {
            std::fs::write(sub.join(rel), "MARKER\n").unwrap();
        }
        let hits = text_search(&sub, "MARKER", false);
        assert_eq!(hit_names(&hits), std::collections::HashSet::from(["b.txt".to_string()]), "ancestor + exclude + nested rules");
        let _ = std::fs::remove_dir_all(&repo);
    }

    #[test]
    fn text_search_single_file_bypasses_ignore() {
        let root = temp_tree("singlefile");
        std::fs::write(root.join(".gitignore"), "a.rs\n").unwrap();
        let f = root.join("a.rs");
        std::fs::write(&f, "MARKER here\n").unwrap();
        let hits = text_search(&f, "MARKER", false);
        assert_eq!(hits.len(), 1, "explicit single file bypasses gitignore");
        let _ = std::fs::remove_dir_all(&root);
    }

}
