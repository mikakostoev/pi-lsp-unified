//! WorkspaceEdit planning and application.
//!
//! Shared by daemon-initiated rename/code-actions and by client-side
//! handling of server-initiated `workspace/applyEdit`. All text batches
//! are validated against current disk content before anything is written;
//! targets must be regular files under a size cap (symlinks, dirs, FIFOs
//! are refused for text edits/creates). Snippet edits are rejected.

use crate::error::{LspError, LspResult};
use crate::paths;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutedChange {
    pub kind: &'static str, // "edit" | "create" | "delete" | "rename"
    pub uri: String,
    pub old_uri: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ExecOp {
    TextEdits { uri: String, edits: Vec<Value> },
    Create { uri: String, overwrite: bool, ignore_if_exists: bool },
    Rename { old_uri: String, new_uri: String, overwrite: bool, ignore_if_exists: bool, ignore_if_not_exists: bool },
    Delete { uri: String, recursive: bool, ignore_if_not_exists: bool },
}

type Pos = (u64, u64);

fn range_of(edit: &Value) -> Option<(Pos, Pos, String, i64)> {
    let r = edit.get("range")?;
    let start = (r.get("start")?.get("line")?.as_u64()?, r.get("start")?.get("character")?.as_u64()?);
    let end = (r.get("end")?.get("line")?.as_u64()?, r.get("end")?.get("character")?.as_u64()?);
    let text = edit.get("newText").and_then(|t| t.as_str()).unwrap_or("").to_string();
    let format = edit.get("insertTextFormat").and_then(|f| f.as_i64()).unwrap_or(1);
    Some((start, end, text, format))
}

fn ranges_overlap(a_start: Pos, a_end: Pos, b_start: Pos, b_end: Pos) -> bool {
    a_start < b_end && b_start < a_end
}

/// Apply a batch of TextEdits to `content` (validated, bottom-up).
pub fn apply_text_edits_to_string(content: &str, edits: &[Value]) -> LspResult<String> {
    #[derive(Clone)]
    struct E { start: Pos, end: Pos, text: String, orig: usize }
    let mut parsed: Vec<E> = Vec::new();
    for (i, edit) in edits.iter().enumerate() {
        let Some((start, end, text, format)) = range_of(edit) else {
            return Err(LspError::protocol("text edit missing range/newText"));
        };
        if format == 2 {
            return Err(LspError::protocol("snippet text edits (insertTextFormat=2) are not supported"));
        }
        if end < start {
            return Err(LspError::protocol(format!("text edit end {:?} before start {:?}", end, start)));
        }
        parsed.push(E { start, end, text, orig: i });
    }
    // Overlap validation on ascending order; identical duplicates dropped.
    let mut asc = parsed.clone();
    asc.sort_by(|a, b| a.start.cmp(&b.start).then(a.end.cmp(&b.end)).then(a.orig.cmp(&b.orig)));
    let mut deduped: Vec<E> = Vec::new();
    for e in asc {
        if deduped.iter().any(|o: &E| o.start == e.start && o.end == e.end && o.text == e.text && e.start != e.end) {
            continue;
        }
        if let Some(prev) = deduped.last() {
            if prev.end > e.start {
                return Err(LspError::protocol(format!("overlapping text edits at {:?} and {:?}", prev.start, e.start)));
            }
        }
        deduped.push(e);
    }
    // Bounds are checked during application against current lines.
    let mut lines: Vec<String> = content.split('\n').map(|s| s.to_string()).collect();
    let mut desc = deduped;
    desc.sort_by(|a, b| b.start.cmp(&a.start).then(b.end.cmp(&a.end)).then(b.orig.cmp(&a.orig)));
    for e in desc {
        let (sl, sc) = e.start;
        let (el, ec) = e.end;
        let sl = sl as usize;
        let el = el as usize;
        if el >= lines.len() || sl >= lines.len() {
            return Err(LspError::protocol(format!("text edit out of bounds: line {} (file has {} lines)", el, lines.len())));
        }
        let sb = paths::utf16_col_to_byte_idx(&lines[sl], sc as usize)
            .ok_or_else(|| LspError::protocol(format!("text edit column {sc} out of bounds or inside a surrogate pair at line {}", sl + 1)))?;
        let eb = paths::utf16_col_to_byte_idx(&lines[el], ec as usize)
            .ok_or_else(|| LspError::protocol(format!("text edit column {ec} out of bounds or inside a surrogate pair at line {}", el + 1)))?;
        if sl == el {
            let merged = format!("{}{}{}", &lines[sl][..sb], e.text, &lines[sl][eb..]);
            let parts: Vec<String> = merged.split('\n').map(|s| s.to_string()).collect();
            lines.splice(sl..=sl, parts);
        } else {
            let merged = format!("{}{}{}", &lines[sl][..sb], e.text, &lines[el][eb..]);
            let parts: Vec<String> = merged.split('\n').map(|s| s.to_string()).collect();
            lines.splice(sl..=el, parts);
        }
    }
    Ok(lines.join("\n"))
}

/// Flatten a WorkspaceEdit into ordered ops, flushing pending text edits
/// before any resource op that touches the same URI tree.
pub fn plan_document_changes(edit: &Value) -> LspResult<Vec<ExecOp>> {
    let mut ops: Vec<ExecOp> = Vec::new();
    let mut pending: Vec<(String, Vec<Value>)> = Vec::new();
    fn flush(pending: &mut Vec<(String, Vec<Value>)>, ops: &mut Vec<ExecOp>) {
        for (uri, edits) in pending.drain(..) {
            ops.push(ExecOp::TextEdits { uri, edits });
        }
    }
    if let Some(doc_changes) = edit.get("documentChanges").and_then(|v| v.as_array()) {
        for item in doc_changes {
            if let Some(kind) = item.get("kind").and_then(|k| k.as_str()) {
                let uri = item.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string();
                flush(&mut pending, &mut ops);
                let opts = item.get("options").cloned().unwrap_or(json!({}));
                let flag = |k: &str| opts.get(k).and_then(|v| v.as_bool()).unwrap_or(false);
                match kind {
                    "create" => ops.push(ExecOp::Create { uri, overwrite: flag("overwrite"), ignore_if_exists: flag("ignoreIfExists") }),
                    "delete" => ops.push(ExecOp::Delete { uri, recursive: flag("recursive"), ignore_if_not_exists: flag("ignoreIfNotExists") }),
                    "rename" => ops.push(ExecOp::Rename {
                        old_uri: uri,
                        new_uri: item.get("newUri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
                        overwrite: flag("overwrite"),
                        ignore_if_exists: flag("ignoreIfExists"),
                        ignore_if_not_exists: flag("ignoreIfNotExists"),
                    }),
                    other => return Err(LspError::protocol(format!("unknown resource operation '{other}'"))),
                }
            } else if let Some(uri) = item.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()) {
                let edits = item.get("edits").and_then(|e| e.as_array()).cloned().unwrap_or_default();
                if let Some((_, slot)) = pending.iter_mut().find(|(u, _)| u == uri) {
                    slot.extend(edits);
                } else {
                    pending.push((uri.to_string(), edits));
                }
            }
        }
        flush(&mut pending, &mut ops);
        return Ok(ops);
    }
    if let Some(changes) = edit.get("changes").and_then(|v| v.as_object()) {
        for (uri, edits) in changes {
            let arr = edits.as_array().cloned().unwrap_or_default();
            ops.push(ExecOp::TextEdits { uri: uri.clone(), edits: arr });
        }
        return Ok(ops);
    }
    Ok(Vec::new())
}

fn uri_path(uri: &str) -> LspResult<PathBuf> {
    paths::from_file_uri(uri).ok_or_else(|| LspError::protocol(format!("not a file URI: {uri}")))
}

fn require_regular_file(path: &Path, size_cap: u64) -> LspResult<Vec<u8>> {
    let md = std::fs::symlink_metadata(path)
        .map_err(|e| LspError::io(format!("cannot stat {}: {e}", path.display())))?;
    if md.file_type().is_symlink() || !md.is_file() {
        return Err(LspError::protocol(format!("refusing to edit non-regular file {}", path.display())));
    }
    if md.len() > size_cap {
        return Err(LspError::protocol(format!("file {} exceeds size cap ({} > {})", path.display(), md.len(), size_cap)));
    }
    std::fs::read(path).map_err(|e| LspError::io(format!("cannot read {}: {e}", path.display())))
}

fn read_text(path: &Path, size_cap: u64) -> LspResult<String> {
    let bytes = require_regular_file(path, size_cap)?;
    String::from_utf8(bytes).map_err(|e| LspError::protocol(format!("{} is not valid UTF-8: {e}", path.display())))
}

/// Apply ops. All text-edit batches are validated against current disk
/// content before ANY mutation happens (pre-pass).
pub fn apply_ops(ops: &[ExecOp], size_cap: u64, executed: &mut Vec<ExecutedChange>) -> LspResult<()> {
    // Pre-validate text batches.
    for op in ops {
        if let ExecOp::TextEdits { uri, edits } = op {
            if edits.is_empty() {
                continue;
            }
            let path = uri_path(uri)?;
            let content = read_text(&path, size_cap)?;
            apply_text_edits_to_string(&content, edits)?;
        }
    }
    for op in ops {
        match op {
            ExecOp::TextEdits { uri, edits } => {
                if edits.is_empty() {
                    continue;
                }
                let path = uri_path(uri)?;
                let content = read_text(&path, size_cap)?;
                let new = apply_text_edits_to_string(&content, edits)?;
                if new != content {
                    std::fs::write(&path, new).map_err(|e| LspError::io(format!("cannot write {}: {e}", path.display())))?;
                    executed.push(ExecutedChange { kind: "edit", uri: uri.clone(), old_uri: None });
                }
            }
            ExecOp::Create { uri, overwrite, ignore_if_exists } => {
                let path = uri_path(uri)?;
                if path.exists() {
                    if *overwrite {
                        let md = std::fs::symlink_metadata(&path).map_err(|e| LspError::io(e.to_string()))?;
                        if md.is_dir() || md.file_type().is_symlink() {
                            return Err(LspError::protocol(format!("create overwrite target {} is not a regular file", path.display())));
                        }
                        std::fs::write(&path, "").map_err(|e| LspError::io(e.to_string()))?;
                        executed.push(ExecutedChange { kind: "create", uri: uri.clone(), old_uri: None });
                    } else if !ignore_if_exists {
                        return Err(LspError::protocol(format!("create target already exists: {}", path.display())));
                    }
                } else {
                    if let Some(parent) = path.parent() {
                        std::fs::create_dir_all(parent).map_err(|e| LspError::io(e.to_string()))?;
                    }
                    std::fs::write(&path, "").map_err(|e| LspError::io(e.to_string()))?;
                    executed.push(ExecutedChange { kind: "create", uri: uri.clone(), old_uri: None });
                }
            }
            ExecOp::Delete { uri, recursive, ignore_if_not_exists } => {
                let path = uri_path(uri)?;
                if !path.exists() && !path.is_symlink() {
                    if *ignore_if_not_exists {
                        continue;
                    }
                    return Err(LspError::protocol(format!("delete target missing: {}", path.display())));
                }
                let md = std::fs::symlink_metadata(&path).map_err(|e| LspError::io(e.to_string()))?;
                if md.is_dir() && !md.file_type().is_symlink() {
                    if *recursive {
                        std::fs::remove_dir_all(&path).map_err(|e| LspError::io(e.to_string()))?;
                    } else {
                        std::fs::remove_dir(&path).map_err(|e| LspError::io(e.to_string()))?;
                    }
                } else {
                    std::fs::remove_file(&path).map_err(|e| LspError::io(e.to_string()))?;
                }
                executed.push(ExecutedChange { kind: "delete", uri: uri.clone(), old_uri: None });
            }
            ExecOp::Rename { old_uri, new_uri, overwrite, ignore_if_exists, ignore_if_not_exists } => {
                let old = uri_path(old_uri)?;
                let new = uri_path(new_uri)?;
                if old == new {
                    continue;
                }
                if !old.exists() && !old.is_symlink() {
                    if *ignore_if_not_exists {
                        continue;
                    }
                    return Err(LspError::protocol(format!("rename source missing: {}", old.display())));
                }
                if new.exists() || new.is_symlink() {
                    if *ignore_if_exists {
                        continue;
                    }
                    if !overwrite {
                        return Err(LspError::protocol(format!("rename target exists: {}", new.display())));
                    }
                    let md = std::fs::symlink_metadata(&new).map_err(|e| LspError::io(e.to_string()))?;
                    if md.is_dir() && !md.file_type().is_symlink() {
                        std::fs::remove_dir_all(&new).map_err(|e| LspError::io(e.to_string()))?;
                    } else {
                        std::fs::remove_file(&new).map_err(|e| LspError::io(e.to_string()))?;
                    }
                }
                if let Some(parent) = new.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| LspError::io(e.to_string()))?;
                }
                std::fs::rename(&old, &new).map_err(|e| LspError::io(format!("rename {} -> {}: {e}", old.display(), new.display())))?;
                executed.push(ExecutedChange { kind: "rename", uri: new_uri.clone(), old_uri: Some(old_uri.clone()) });
            }
        }
    }
    Ok(())
}

pub fn apply_workspace_edit(edit: &Value, size_cap: u64, executed: &mut Vec<ExecutedChange>) -> LspResult<()> {
    let ops = plan_document_changes(edit)?;
    apply_ops(&ops, size_cap, executed)
}

/// Merge several WorkspaceEdits (e.g. from multiple servers' willRename)
/// into one documentChanges edit. First writer wins on overlaps per URI;
/// resource ops are dropped (renameFile handles the move itself).
pub fn coalesce_workspace_edits(edits: &[Value]) -> Value {
    let mut by_uri: Vec<(String, Vec<Value>)> = Vec::new();
    for edit in edits {
        let ops = plan_document_changes(edit).unwrap_or_default();
        for op in ops {
            if let ExecOp::TextEdits { uri, edits } = op {
                let idx = match by_uri.iter().position(|(u, _)| *u == uri) {
                    Some(i) => i,
                    None => {
                        by_uri.push((uri.clone(), Vec::new()));
                        by_uri.len() - 1
                    }
                };
                let slot = &mut by_uri[idx].1;
                for e in edits {
                    let Some((s, en, t, _)) = range_of(&e) else { continue };
                    let dup = slot.iter().any(|o: &Value| {
                        range_of(o).map(|(os, oe, ot, _)| os == s && oe == en && ot == t).unwrap_or(false)
                    });
                    if dup {
                        continue;
                    }
                    let overlaps = slot.iter().any(|o: &Value| {
                        range_of(o).map(|(os, oe, _, _)| ranges_overlap(s, en, os, oe)).unwrap_or(false)
                    });
                    if !overlaps {
                        slot.push(e);
                    }
                }
            }
        }
    }
    json!({
        "documentChanges": by_uri.into_iter().map(|(uri, edits)| json!({
            "textDocument": {"uri": uri, "version": null},
            "edits": edits,
        })).collect::<Vec<_>>()
    })
}

/// Compact human-readable preview of a WorkspaceEdit.
pub fn format_workspace_edit(edit: &Value, root: &Path) -> String {
    let mut out = String::new();
    let ops = plan_document_changes(edit).unwrap_or_default();
    for op in &ops {
        match op {
            ExecOp::TextEdits { uri, edits } => {
                let rel = paths::from_file_uri(uri)
                    .map(|p| p.strip_prefix(root).map(|r| r.to_string_lossy().into_owned()).unwrap_or_else(|_| p.to_string_lossy().into_owned()))
                    .unwrap_or_else(|| uri.clone());
                out.push_str(&format!("{rel}:\n"));
                for e in edits {
                    if let Some(((line, ch), _, text, _)) = range_of(e) {
                        let first = text.lines().next().unwrap_or("");
                        let preview: String = first.chars().take(80).collect();
                        out.push_str(&format!("  {}:{} {}\n", line + 1, ch + 1, preview));
                    }
                }
            }
            ExecOp::Create { uri, .. } => out.push_str(&format!("create {}\n", uri)),
            ExecOp::Delete { uri, .. } => out.push_str(&format!("delete {}\n", uri)),
            ExecOp::Rename { old_uri, new_uri, .. } => out.push_str(&format!("rename {old_uri} -> {new_uri}\n")),
        }
    }
    if out.is_empty() {
        out.push_str("(no edits)\n");
    }
    out
}

pub fn snapshot_files(paths: &[PathBuf]) -> HashMap<PathBuf, Vec<u8>> {
    let mut map = HashMap::new();
    for p in paths {
        if let Ok(bytes) = std::fs::read(p) {
            map.insert(p.clone(), bytes);
        }
    }
    map
}

pub fn restore_files(snaps: &HashMap<PathBuf, Vec<u8>>) {
    for (p, bytes) in snaps {
        let _ = std::fs::write(p, bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ed(sl: u64, sc: u64, el: u64, ec: u64, text: &str) -> Value {
        json!({"range":{"start":{"line":sl,"character":sc},"end":{"line":el,"character":ec}},"newText":text})
    }

    #[test]
    fn applies_simple_and_multiline_edits() {
        let content = "hello world\nsecond line\n";
        let out = apply_text_edits_to_string(content, &[ed(0, 6, 0, 11, "rust")]).unwrap();
        assert_eq!(out, "hello rust\nsecond line\n");
        let out = apply_text_edits_to_string(content, &[ed(0, 5, 1, 6, "X\nY")]).unwrap();
        assert_eq!(out, "helloX\nY line\n");
        // Insert at trailing empty segment after final newline.
        let out = apply_text_edits_to_string("a\n", &[ed(1, 0, 1, 0, "b")]).unwrap();
        assert_eq!(out, "a\nb");
        // CRLF preserved: \r counts as a column char (split on \n only).
        let out = apply_text_edits_to_string("ab\r\ncd\n", &[ed(0, 2, 0, 2, "!")]).unwrap();
        assert_eq!(out, "ab!\r\ncd\n");
    }

    #[test]
    fn rejects_overlap_snippet_and_mid_surrogate() {
        let content = "hello\n";
        assert!(apply_text_edits_to_string(content, &[ed(0, 0, 0, 3, "x"), ed(0, 2, 0, 4, "y")]).is_err(), "overlap rejected");
        let snippet = json!({"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":0}},"newText":"x","insertTextFormat":2});
        assert!(apply_text_edits_to_string(content, &[snippet]).is_err(), "snippet rejected");
        // Astral char (😀 = 2 UTF-16 units): column 1 lands inside it.
        let astral = "😀x\n";
        assert!(apply_text_edits_to_string(astral, &[ed(0, 1, 0, 1, "!")]).is_err(), "mid-surrogate rejected");
        let ok = apply_text_edits_to_string(astral, &[ed(0, 2, 0, 2, "!")]).unwrap();
        assert_eq!(ok, "😀!x\n");
        // Out of bounds column rejected, never clamped.
        assert!(apply_text_edits_to_string("ab\n", &[ed(0, 9, 0, 9, "!")]).is_err());
    }

    #[test]
    fn coalesce_first_writer_wins() {
        let a = json!({"changes":{"file:///x.rs":[ed(0,0,0,1,"A")]}});
        let b = json!({"changes":{"file:///x.rs":[ed(0,0,0,3,"B"), ed(0,5,0,6,"C")]}});
        let merged = coalesce_workspace_edits(&[a, b]);
        let edits = merged["documentChanges"][0]["edits"].as_array().unwrap();
        assert_eq!(edits.len(), 2, "overlapping B dropped, C kept: {merged}");
        assert_eq!(edits[0]["newText"], "A");
        assert_eq!(edits[1]["newText"], "C");
    }
}
