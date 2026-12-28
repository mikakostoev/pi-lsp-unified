//! Diagnostics store fed by `textDocument/publishDiagnostics`.
//! Key: (serverId, canonicalRoot, uri). Empty publish removes the entry.
//! A monotonically increasing sequence per key lets `checkDiagnostics`
//! wait for a *fresh* publish instead of sleeping a fixed delay
//! (the main improvement over upstream pi-lsp).

use crate::paths;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Clone)]
pub struct DiagEntry {
    pub items: Vec<Value>,
    pub seq: u64,
    pub at: Instant,
}

pub type DiagKey = (String, PathBuf, String);

pub const MAX_DIAG_KEYS: usize = 4096;

pub struct DiagnosticsStore {
    map: Mutex<HashMap<DiagKey, DiagEntry>>,
    // Sequence numbers live apart from entries: clear_server()/eviction must
    // NOT reset them, or wait_for_diagnostics() (seq > seq_before) can miss
    // fresh publishes that arrive after a restart (audit finding).
    seqs: Mutex<HashMap<DiagKey, u64>>,
}

impl DiagnosticsStore {
    pub fn new() -> Self {
        Self { map: Mutex::new(HashMap::new()), seqs: Mutex::new(HashMap::new()) }
    }

    fn bump_seq(&self, key: &DiagKey) -> u64 {
        let mut seqs = self.seqs.lock().unwrap();
        let n = seqs.get(key).copied().unwrap_or(0) + 1;
        seqs.insert(key.clone(), n);
        if seqs.len() > MAX_DIAG_KEYS * 2 {
            // Prune arbitrary old sequences; losing one only affects a waiter
            // that already timed out in practice.
            let drop_n = seqs.len() - MAX_DIAG_KEYS;
            for k in seqs.keys().take(drop_n).cloned().collect::<Vec<_>>() {
                seqs.remove(&k);
            }
        }
        n
    }

    pub fn publish(&self, server: &str, root: &Path, uri: &str, diags: Vec<Value>) {
        let key = (server.to_string(), root.to_path_buf(), uri.to_string());
        let seq = self.bump_seq(&key);
        let mut map = self.map.lock().unwrap();
        // Keep a tombstone (empty items) so waiters observe the clean publish,
        // but bound total keys: evict the oldest entries when over capacity.
        map.insert(key.clone(), DiagEntry { items: diags, seq, at: Instant::now() });
        if map.len() > MAX_DIAG_KEYS {
            let mut keys: Vec<(Instant, DiagKey)> = map.iter().map(|(k, e)| (e.at, k.clone())).collect();
            keys.sort_by_key(|(at, _)| *at);
            let excess = map.len() - MAX_DIAG_KEYS;
            for (_, k) in keys.into_iter().take(excess) {
                if k != key {
                    map.remove(&k);
                }
            }
        }
    }

    pub fn seq_of(&self, key: &DiagKey) -> u64 {
        self.seqs.lock().unwrap().get(key).copied().unwrap_or(0)
    }

    /// Atomic (seq, items) snapshot under one lock acquisition.
    pub fn snapshot(&self, key: &DiagKey) -> (u64, Vec<Value>) {
        let seq = self.seq_of(key);
        let items = self.map.lock().unwrap().get(key).map(|e| e.items.clone()).unwrap_or_default();
        (seq, items)
    }

    pub fn get(&self, key: &DiagKey) -> Vec<Value> {
        self.map.lock().unwrap().get(key).map(|e| e.items.clone()).unwrap_or_default()
    }

    pub fn clear_server(&self, server: &str, root: &Path) {
        // Deliberately keep seqs: monotonicity across restarts is the point.
        self.map.lock().unwrap().retain(|(s, r, _), _| !(s == server && r == root));
    }

    pub fn remove_uri(&self, uri: &str) {
        self.map.lock().unwrap().retain(|(_, _, u), _| u != uri);
    }

    pub fn clear_all(&self) {
        self.map.lock().unwrap().clear();
    }

    /// All diagnostics for a file across servers (usually exactly one).
    pub fn for_file(&self, uri: &str) -> Vec<(String, Vec<Value>)> {
        let map = self.map.lock().unwrap();
        map.iter()
            .filter(|((_, _, u), e)| u == uri && !e.items.is_empty())
            .map(|((s, _, _), e)| (s.clone(), e.items.clone()))
            .collect()
    }
}

pub fn severity_name(sev: u64) -> &'static str {
    match sev {
        1 => "error",
        2 => "warning",
        3 => "information",
        4 => "hint",
        _ => "error",
    }
}

/// Sort by severity asc, then line, then character.
pub fn sort_diagnostics(items: &mut [Value]) {
    items.sort_by(|a, b| {
        let sev = |v: &Value| v.get("severity").and_then(|s| s.as_u64()).unwrap_or(1);
        let pos = |v: &Value, k: &str| {
            v.get("range").and_then(|r| r.get("start")).and_then(|s| s.get(k)).and_then(|n| n.as_u64()).unwrap_or(0)
        };
        sev(a).cmp(&sev(b))
            .then(pos(a, "line").cmp(&pos(b, "line")))
            .then(pos(a, "character").cmp(&pos(b, "character")))
    });
}

fn rel_display(uri: &str, root: &Path) -> String {
    match paths::from_file_uri(uri) {
        Some(p) => match p.strip_prefix(root) {
            Ok(r) => r.to_string_lossy().into_owned(),
            Err(_) => p.to_string_lossy().into_owned(),
        },
        None => uri.to_string(),
    }
}

/// Format like upstream pi-lsp output.ts (limits: 20 shown, 3 related).
/// Returns None when there is nothing to show (and caller should stay silent).
pub fn format_diagnostics_block(
    groups: &[(String, Vec<Value>)],
    root: &Path,
    max_items: usize,
    show_clean: bool,
    clean_label: Option<&str>,
) -> Option<String> {
    let mut out = String::new();
    let mut any = false;
    for (server, items_ref) in groups {
        if items_ref.is_empty() {
            continue;
        }
        let mut items = items_ref.clone();
        sort_diagnostics(&mut items);
        if !any {
            out.push_str("LSP diagnostics:\n");
            any = true;
        }
        out.push_str(&format!("\n⚠️ {server}:\n"));
        let total = items.len();
        for d in items.iter().take(max_items) {
            let range = d.get("range").cloned().unwrap_or(json!(null));
            let line = range.get("start").and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
            let ch = range.get("start").and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
            let sev = severity_name(d.get("severity").and_then(|s| s.as_u64()).unwrap_or(1));
            let msg = d.get("message").and_then(|m| m.as_str()).unwrap_or("");
            let code = d.get("code").and_then(|c| c.as_str().map(|s| s.to_string()).or_else(|| c.as_u64().map(|n| n.to_string())));
            let loc = rel_display(uri_of(d), root);
            out.push_str(&format!("{loc}:{line}:{ch} - {sev}: {msg}"));
            if let Some(c) = code {
                out.push_str(&format!(" [{c}]"));
            }
            out.push('\n');
            if let Some(rel) = d.get("relatedInformation").and_then(|r| r.as_array()) {
                for r in rel.iter().take(3) {
                    let rloc = r.get("location").cloned().unwrap_or(json!(null));
                    let rline = rloc.get("range").and_then(|x| x.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
                    let rch = rloc.get("range").and_then(|x| x.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
                    let rmsg = r.get("message").and_then(|m| m.as_str()).unwrap_or("");
                    out.push_str(&format!("  related: {}:{}:{} {rmsg}\n", rel_display(uri_of(&rloc), root), rline, rch));
                }
            }
        }
        if total > max_items {
            out.push_str(&format!("… {} more diagnostics\n", total - max_items));
        }
    }
    if any {
        return Some(out.trim_end().to_string());
    }
    if show_clean {
        let label = clean_label.unwrap_or("no diagnostics");
        return Some(format!("✅ {label}"));
    }
    None
}

fn uri_of(v: &Value) -> &str {
    v.get("uri").and_then(|u| u.as_str()).unwrap_or("")
}

/// Attach the file URI to stored diagnostics lacking one (publishDiagnostics
/// diagnostics normally have no uri field; the uri is in params).
pub fn with_uri(mut items: Vec<Value>, uri: &str) -> Vec<Value> {
    for d in &mut items {
        if d.get("uri").is_none() {
            if let Some(obj) = d.as_object_mut() {
                obj.insert("uri".to_string(), json!(uri));
            }
        }
    }
    items
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn format_groups() {
        let root = Path::new("/proj");
        let groups = vec![(
            "pyright".to_string(),
            vec![json!({"uri":"file:///proj/src/app.py","range":{"start":{"line":11,"character":7},"end":{"line":11,"character":9}},"severity":1,"message":"bad arg","code":"reportArgumentType"})],
        )];
        let s = format_diagnostics_block(&groups, root, 20, false, None).unwrap();
        assert!(s.contains("src/app.py:12:8 - error: bad arg [reportArgumentType]"), "{s}");
        assert!(format_diagnostics_block(&[], root, 20, false, None).is_none());
        assert!(format_diagnostics_block(&[], root, 20, true, Some("x: no diagnostics")).is_some());
    }
    #[test]
    fn empty_publish_is_tombstone() {
        let st = DiagnosticsStore::new();
        st.publish("s", Path::new("/r"), "file:///r/a.rs", vec![json!({"severity":1})]);
        assert_eq!(st.get(&("s".into(), PathBuf::from("/r"), "file:///r/a.rs".into())).len(), 1);
        st.publish("s", Path::new("/r"), "file:///r/a.rs", vec![]);
        let key = ("s".to_string(), PathBuf::from("/r"), "file:///r/a.rs".to_string());
        assert!(st.get(&key).is_empty());
        assert_eq!(st.seq_of(&key), 2);
    }
}
