//! Mock LSP server for integration tests — deliberately independent
//! framing implementation (own Content-Length codec) so a client framing
//! bug cannot be masked. Synchronous, std-only.
//!
//! Behaviour:
//!  - `initialize` -> fixed capabilities, logs rootUri
//!  - didOpen/didChange -> publishDiagnostics: TODO=warning(mock-todo), FIXME=error(mock-fixme)
//!  - hover/definition/references/documentSymbol/workspaceSymbol from opened docs
//!  - env MOCK_LSP_LOG=<path>  append "<pid> <method> <id>\n" per message
//!  - env MOCK_LSP_CRASH_AFTER_INIT=1  exit(2) right after initialize response
//!  - env MOCK_LSP_PUBLISH_DELAY_MS=n  delay before publishDiagnostics

use std::collections::HashMap;
use std::io::{Read, Write};
use std::time::Duration;

fn read_frame(stdin: &mut impl Read) -> Option<Vec<u8>> {
    let mut header = Vec::new();
    let mut buf = [0u8; 1];
    loop {
        match stdin.read(&mut buf) {
            Ok(0) => return None,
            Ok(_) => header.push(buf[0]),
            Err(_) => return None,
        }
        if header.ends_with(b"\r\n\r\n") {
            break;
        }
        if header.len() > 8192 {
            return None;
        }
    }
    let text = String::from_utf8_lossy(&header);
    let mut len: Option<usize> = None;
    for line in text.split("\r\n") {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                len = v.trim().parse().ok();
            }
        }
    }
    let len = len?;
    let mut body = vec![0u8; len];
    stdin.read_exact(&mut body).ok()?;
    Some(body)
}

fn write_frame(stdout: &mut impl Write, value: &serde_json::Value) {
    let body = serde_json::to_vec(value).unwrap();
    let _ = write!(stdout, "Content-Length: {}\r\n\r\n", body.len());
    let _ = stdout.write_all(&body);
    let _ = stdout.flush();
}

fn log_line(method: &str, id: &serde_json::Value) {
    if let Ok(path) = std::env::var("MOCK_LSP_LOG") {
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&path) {
            let _ = writeln!(f, "{} {} {}", std::process::id(), method, id);
        }
    }
}

fn word_at(line: &str, character: usize) -> Option<(String, usize, usize)> {
    let chars: Vec<char> = line.chars().collect();
    if character >= chars.len() {
        return None;
    }
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    if !is_ident(chars[character]) {
        return None;
    }
    let mut start = character;
    while start > 0 && is_ident(chars[start - 1]) {
        start -= 1;
    }
    let mut end = character + 1;
    while end < chars.len() && is_ident(chars[end]) {
        end += 1;
    }
    Some((chars[start..end].iter().collect(), start, end))
}

fn find_defs(docs: &HashMap<String, String>, word: &str) -> Vec<(String, usize, usize, usize)> {
    // (uri, line, start, endOfName)
    let mut out = Vec::new();
    let prefixes = ["fn ", "struct ", "class ", "def ", "function ", "const ", "enum ", "trait ", "interface ", "type ", "pub fn ", "async fn "];
    for (uri, text) in docs {
        for (li, line) in text.lines().enumerate() {
            let trimmed = line.trim_start();
            for p in prefixes {
                if let Some(rest) = trimmed.strip_prefix(p) {
                    let rest = rest.trim_start();
                    if let Some(w) = rest.split(|c: char| !c.is_alphanumeric() && c != '_').next() {
                        if w == word {
                            let col = line.find(word).unwrap_or(0);
                            out.push((uri.clone(), li, col, col + word.len()));
                        }
                    }
                }
            }
        }
    }
    out
}

fn loc(uri: &str, line: usize, start: usize, end: usize) -> serde_json::Value {
    serde_json::json!({
        "uri": uri,
        "range": {
            "start": {"line": line, "character": start},
            "end": {"line": line, "character": end}
        }
    })
}

fn main() {
    let mut stdin = std::io::stdin().lock();
    let mut stdout = std::io::stdout().lock();
    let mut docs: HashMap<String, String> = HashMap::new();
    let mut initialized = false;
    let mut got_shutdown = false;
    let mut last_codeaction_uri = String::new();
    let crash_after_init = std::env::var("MOCK_LSP_CRASH_AFTER_INIT").map(|v| v == "1").unwrap_or(false);
    let publish_delay: u64 = std::env::var("MOCK_LSP_PUBLISH_DELAY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
    // Cold-start simulation: first N workspace/symbol (resp. navigation)
    // calls answer empty, as a still-indexing server would.
    let mut empty_ws_remaining: usize = std::env::var("MOCK_LSP_EMPTY_WS_CALLS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
    let mut empty_loc_remaining: usize = std::env::var("MOCK_LSP_EMPTY_LOC_CALLS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);

    while let Some(body) = read_frame(&mut stdin) {
        let msg: serde_json::Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let method = msg.get("method").and_then(|m| m.as_str()).unwrap_or("").to_string();
        let id = msg.get("id").cloned().unwrap_or(serde_json::Value::Null);
        log_line(&method, &id);
        let params = msg.get("params").cloned().unwrap_or(serde_json::Value::Null);

        match method.as_str() {
            "initialize" => {
                if let Ok(dump_path) = std::env::var("MOCK_LSP_DUMP_ENV") {
                    let mut content = String::new();
                    for (k, v) in std::env::vars() {
                        content.push_str(&format!("{k}={v}\n"));
                    }
                    let _ = std::fs::write(&dump_path, content);
                }
                if let Ok(path) = std::env::var("MOCK_LSP_LOG") {
                    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&path) {
                        let root = params.get("rootUri").and_then(|r| r.as_str()).unwrap_or("");
                        let _ = writeln!(f, "{} ROOT {}", std::process::id(), root);
                    }
                }
                initialized = true;
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {
                        "capabilities": {
                            "textDocumentSync": {"openClose": true, "change": 1, "save": true},
                            "hoverProvider": true,
                            "definitionProvider": true,
                            "referencesProvider": true,
                            "implementationProvider": true,
                            "documentSymbolProvider": true,
                            "workspaceSymbolProvider": true,
                            "renameProvider": {"prepareSupport": true},
                            "codeActionProvider": {"resolveProvider": true},
                            "fileOperationProvider": {"willRename": {}, "didRename": true},
                            "textDocument": {"diagnostic": {}}
                        },
                        "serverInfo": {"name": "mock-lsp", "version": "0.1.0"}
                    }
                }));
                if std::env::var("MOCK_LSP_IGNORE_STDIN_AFTER_INIT").map(|v| v == "1").unwrap_or(false) {
                    // Stop reading stdin forever: client writes will block on
                    // a full pipe and must time out + kill us.
                    loop {
                        std::thread::sleep(Duration::from_secs(3600));
                    }
                }
                if crash_after_init {
                    std::process::exit(2);
                }
            }
            "initialized" => {}
            "shutdown" => {
                got_shutdown = true;
                write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": null}));
            }
            "exit" => {
                std::process::exit(if got_shutdown { 0 } else { 1 });
            }
            "textDocument/didOpen" | "textDocument/didChange" | "textDocument/didSave" => {
                let td = params.get("textDocument").cloned().unwrap_or(serde_json::Value::Null);
                let uri = td.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string();
                let text_opt = if method == "textDocument/didChange" {
                    params.get("contentChanges").and_then(|c| c.as_array())
                        .and_then(|a| a.last()).and_then(|c| c.get("text")).and_then(|t| t.as_str()).map(|s| s.to_string())
                } else {
                    td.get("text").and_then(|t| t.as_str()).map(|s| s.to_string())
                };
                if let Some(t) = text_opt {
                    docs.insert(uri.clone(), t);
                }
                if method != "textDocument/didSave" {
                    if publish_delay > 0 {
                        std::thread::sleep(Duration::from_millis(publish_delay));
                    }
                    let text = docs.get(&uri).cloned().unwrap_or_default();
                    let mut diags = Vec::new();
                    for (li, line) in text.lines().enumerate() {
                        if let Some(pos) = line.find("FIXME") {
                            diags.push(serde_json::json!({
                                "range": {"start": {"line": li, "character": pos}, "end": {"line": li, "character": pos + 5}},
                                "severity": 1, "message": "mock fixme", "source": "mock-lsp", "code": "mock-fixme"
                            }));
                        } else if let Some(pos) = line.find("TODO") {
                            diags.push(serde_json::json!({
                                "range": {"start": {"line": li, "character": pos}, "end": {"line": li, "character": pos + 4}},
                                "severity": 2, "message": "mock todo", "source": "mock-lsp", "code": "mock-todo"
                            }));
                        }
                    }
                    write_frame(&mut stdout, &serde_json::json!({
                        "jsonrpc": "2.0",
                        "method": "textDocument/publishDiagnostics",
                        "params": {"uri": uri, "diagnostics": diags}
                    }));
                }
            }
            "textDocument/didClose" => {
                if method != "textDocument/hover" && empty_loc_remaining > 0 {
                    empty_loc_remaining -= 1;
                    let result = if method == "textDocument/references" {
                        serde_json::json!([])
                    } else {
                        serde_json::Value::Null
                    };
                    write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}));
                    continue;
                }
                let uri = params.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                docs.remove(&uri);
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0",
                    "method": "textDocument/publishDiagnostics",
                    "params": {"uri": uri, "diagnostics": []}
                }));
            }

            "textDocument/prepareRename" => {
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 5}}, "placeholder": "hello"}
                }));
            }
            "textDocument/rename" => {
                let uri = params.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                let new_name = params.get("newName").and_then(|n| n.as_str()).unwrap_or("hello");
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"changes": {uri: [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 5}}, "newText": new_name}]}}
                }));
            }
            "textDocument/codeAction" => {
                last_codeaction_uri = params.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                if std::env::var("MOCK_LSP_APPLY_EDIT").map(|v| v == "1").unwrap_or(false) {
                    // Server-initiated workspace/applyEdit before answering.
                    write_frame(&mut stdout, &serde_json::json!({
                        "jsonrpc": "2.0", "id": 9001, "method": "workspace/applyEdit",
                        "params": {"edit": {"changes": {(last_codeaction_uri.clone()): [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 0}}, "newText": "srv\n"}]}}}
                    }));
                }
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": [
                        {"title": "Fix mock", "kind": "quickfix", "data": {"fix": 1}},
                        {"title": "Run mock command", "command": {"title": "Mock command", "command": "mock.doIt", "arguments": [{"note": "x"}]}}
                    ]
                }));
            }
            "codeAction/resolve" => {
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"title": "Fix mock", "kind": "quickfix", "edit": {"changes": {(last_codeaction_uri.clone()): [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 0}}, "newText": "fixed\n"}]}}}
                }));
            }
            "workspace/executeCommand" => {
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"changes": {(last_codeaction_uri.clone()): [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 0}}, "newText": "cmd\n"}]}}
                }));
            }
            "textDocument/diagnostic" => {
                let items = if std::env::var("MOCK_LSP_PULL").map(|v| v == "1").unwrap_or(false) {
                    serde_json::json!([{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 1}}, "severity": 2, "message": "mock pull warning", "source": "mock"}])
                } else {
                    serde_json::json!([])
                };
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"kind": "full", "items": items}
                }));
            }
            "workspace/willRenameFiles" => {
                if let Ok(path) = std::env::var("MOCK_LSP_LOG") {
                    if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                        let _ = writeln!(f, "{} willRenameFiles", std::process::id());
                    }
                }
                let old_uri = params.get("files").and_then(|f| f.as_array()).and_then(|a| a.first())
                    .and_then(|f| f.get("oldUri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                write_frame(&mut stdout, &serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"changes": {old_uri: [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 0}}, "newText": "renamed\n"}]}}
                }));
            }
            "textDocument/hover" | "textDocument/definition" | "textDocument/references" | "textDocument/implementation" => {
                if std::env::var("MOCK_LSP_OVERSIZE").map(|v| v == "1").unwrap_or(false) {
                    let _ = write!(stdout, "Content-Length: 17000000\r\n\r\n{{}}");
                    let _ = stdout.flush();
                    loop {
                        std::thread::sleep(Duration::from_secs(3600));
                    }
                }
                if !initialized {
                    write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32002, "message": "not initialized"}}));
                    continue;
                }
                let uri = params.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                let line_no = params.get("position").and_then(|p| p.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) as usize;
                let ch = params.get("position").and_then(|p| p.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) as usize;
                let text = docs.get(&uri).cloned().unwrap_or_default();
                let line_text = text.lines().nth(line_no).unwrap_or("");
                match method.as_str() {
                    "textDocument/hover" => {
                        let result = match word_at(line_text, ch) {
                            Some((w, s, e)) => serde_json::json!({
                                "contents": {"kind": "markdown", "value": format!("mock hover for `{w}`")},
                                "range": {"start": {"line": line_no, "character": s}, "end": {"line": line_no, "character": e}}
                            }),
                            None => serde_json::Value::Null,
                        };
                        write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}));
                    }
                    "textDocument/definition" | "textDocument/implementation" => {
                        let result = match word_at(line_text, ch) {
                            Some((w, _, _)) => {
                                let defs = find_defs(&docs, &w);
                                if defs.is_empty() {
                                    serde_json::Value::Null
                                } else {
                                    serde_json::Value::Array(defs.iter().map(|(u, l, s, e)| loc(u, *l, *s, *e)).collect())
                                }
                            }
                            None => serde_json::Value::Null,
                        };
                        write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}));
                    }
                    _ => {
                        // references
                        let include_decl = params.get("context").and_then(|c| c.get("includeDeclaration")).and_then(|b| b.as_bool()).unwrap_or(false);
                        let mut out = Vec::new();
                        if let Some((w, _, _)) = word_at(line_text, ch) {
                            let def_ranges: Vec<(String, usize, usize)> = if include_decl {
                                vec![]
                            } else {
                                find_defs(&docs, &w).iter().map(|(u, l, s, _e)| (u.clone(), *l, *s)).collect()
                            };
                            for (u, t) in &docs {
                                for (li, l) in t.lines().enumerate() {
                                    let mut from = 0usize;
                                    while let Some(pos) = l[from..].find(&w) {
                                        let start = from + pos;
                                        let before_ok = start == 0 || !l.as_bytes()[start - 1].is_ascii_alphanumeric() && l.as_bytes()[start - 1] != b'_';
                                        let after = start + w.len();
                                        let after_ok = after >= l.len() || !(l.as_bytes()[after].is_ascii_alphanumeric() || l.as_bytes()[after] == b'_');
                                        if before_ok && after_ok && !def_ranges.iter().any(|(du, dl, ds)| du == u && *dl == li && *ds == start) {
                                            out.push(loc(u, li, start, after));
                                        }
                                        from = start + w.len();
                                        if from >= l.len() {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        out.sort_by(|a, b| {
                            let ka = (a["range"]["start"]["line"].as_u64(), a["range"]["start"]["character"].as_u64());
                            let kb = (b["range"]["start"]["line"].as_u64(), b["range"]["start"]["character"].as_u64());
                            ka.cmp(&kb)
                        });
                        write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": out}));
                    }
                }
            }
            "textDocument/documentSymbol" => {
                let uri = params.get("textDocument").and_then(|t| t.get("uri")).and_then(|u| u.as_str()).unwrap_or("").to_string();
                let text = docs.get(&uri).cloned().unwrap_or_default();
                let mut symbols = Vec::new();
                symbols.extend(collect_symbols(&uri, &text, None));
                write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": symbols}));
            }
            "workspace/symbol" => {
                if empty_ws_remaining > 0 {
                    empty_ws_remaining -= 1;
                    write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": []}));
                    continue;
                }
                let query = params.get("query").and_then(|q| q.as_str()).unwrap_or("").to_ascii_lowercase();
                let mut out = Vec::new();
                for (uri, text) in &docs {
                    for s in collect_symbols(uri, text, Some(&query)) {
                        out.push(s);
                    }
                }
                write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "result": out}));
            }
            _ => {
                if !id.is_null() {
                    write_frame(&mut stdout, &serde_json::json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("method not found: {method}")}}));
                }
            }
        }
    }
    // EOF on stdin
    std::process::exit(if got_shutdown { 0 } else { 1 });
}

fn collect_symbols(uri: &str, text: &str, query: Option<&str>) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let rules: &[(&str, u64)] = &[
        ("fn ", 12), ("pub fn ", 12), ("async fn ", 12), ("struct ", 23),
        ("class ", 5), ("def ", 12), ("function ", 12), ("const ", 14),
        ("enum ", 10), ("trait ", 26), ("interface ", 11),
    ];
    for (li, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        for (prefix, kind) in rules {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let rest = rest.trim_start();
                if let Some(w) = rest.split(|c: char| !c.is_alphanumeric() && c != '_').next() {
                    if w.is_empty() {
                        continue;
                    }
                    if let Some(q) = query {
                        if !q.is_empty() && !w.to_ascii_lowercase().contains(q) {
                            continue;
                        }
                    }
                    let col = line.find(w).unwrap_or(0);
                    out.push(serde_json::json!({
                        "name": w, "kind": kind,
                        "uri": uri,
                        "range": {"start": {"line": li, "character": col}, "end": {"line": li, "character": col + w.len()}},
                        "location": {"uri": uri, "range": {"start": {"line": li, "character": col}, "end": {"line": li, "character": col + w.len()}}},
                        "containerName": ""
                    }));
                }
                break;
            }
        }
    }
    out
}
