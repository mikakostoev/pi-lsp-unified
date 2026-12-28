//! Integration test: real daemon process <-> mock LSP server.
//! Covers lazy start, process reuse, hover/definition/references/symbols,
//! auto-diagnostics (checkDiagnostics), pagination via lsp_more, shutdown.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

struct Daemon {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
    next_id: i64,
}

impl Daemon {
    fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next_id += 1;
        let id = self.next_id;
        let line = json!({"id": id, "method": method, "params": params}).to_string();
        writeln!(self.stdin, "{line}").map_err(|e| e.to_string())?;
        self.stdin.flush().map_err(|e| e.to_string())?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!("timeout waiting for {method}"));
            }
            match self.lines.recv_timeout(remaining) {
                Ok(line) => {
                    let v: Value = serde_json::from_str(&line).map_err(|e| format!("bad line {e:?}: {line}"))?;
                    if v.get("id").and_then(|i| i.as_i64()) == Some(id) {
                        if let Some(err) = v.get("error") {
                            return Err(format!("{}: {}", err.get("code").and_then(|c| c.as_str()).unwrap_or("?"), err.get("message").and_then(|m| m.as_str()).unwrap_or("")));
                        }
                        return Ok(v.get("result").cloned().unwrap_or(Value::Null));
                    }
                    // ignore events/other ids
                }
                Err(RecvTimeoutError::Timeout) => return Err(format!("timeout waiting for {method}")),
                Err(RecvTimeoutError::Disconnected) => return Err("daemon stdout closed".into()),
            }
        }
    }

    fn shutdown(mut self) {
        let _ = self.call("shutdown", json!({}));
        let _ = self.child.wait();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn unique_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("pi-lsp-it-{tag}-{}-{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn full_flow_with_mock_lsp() {
    let base = unique_dir("mock");
    let agent = base.join("agent");
    let project = base.join("project");
    std::fs::create_dir_all(agent.join("lsp")).unwrap();
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(project.join("Cargo.toml"), "[package]\nname=\"x\"\n").unwrap();

    let mock = env!("CARGO_BIN_EXE_mock-lsp");
    let core = env!("CARGO_BIN_EXE_pi-lsp-core");
    let mock_log = base.join("mock.log");
    // Global config: point rust-analyzer at the mock server.
    let cfg = json!({
        "installMode": "off",
        "warmup": false,
        "diagnostics": {"afterWriteEdit": true, "waitMs": 800, "debounceMs": 10, "showClean": false, "maxItems": 20},
        "pagination": {"pageSize": 25, "maxCacheEntries": 128, "maxCacheSizeMb": 64, "ttlMs": 900000},
        "servers": {"rust-analyzer": {"bin": mock, "args": [], "extensions": [".rs"], "rootMarkers": ["Cargo.toml"], "env": {"MOCK_LSP_LOG": mock_log.to_string_lossy()}}}
    });
    std::fs::write(agent.join("lsp.json"), serde_json::to_string_pretty(&cfg).unwrap()).unwrap();

    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n// TODO fix this\n").unwrap();
    let refs_rs = project.join("src/refs.rs");
    let mut refs_text = String::from("fn hello() {}\n");
    for _ in 0..60 {
        refs_text.push_str("fn call_it() { hello(); }\n");
    }
    std::fs::write(&refs_rs, &refs_text).unwrap();

    let mut child = Command::new(core)
        .arg("serve")
        .current_dir(&project)
        .env("PI_AGENT_DIR", &agent)
        .env("MOCK_LSP_LOG", &mock_log)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn daemon");
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    let mut d = Daemon { child, stdin, lines: rx, next_id: 0 };

    // ping + status before any server starts (lazy: no mock process yet)
    let ping = d.call("ping", json!({})).expect("ping");
    assert_eq!(ping["protocol"], 1);
    let status = d.call("status", json!({})).expect("status");
    assert_eq!(status["runningCount"], 0);
    assert!(status["catalog"].as_array().unwrap().iter().any(|s| s["id"] == "rust-analyzer"));
    let log_before = std::fs::read_to_string(&mock_log).unwrap_or_default();
    assert!(!log_before.contains("initialize"), "lazy: server must not start on status; log={log_before:?}");

    // hover on `hello` usage (line 2 col 13 in 1-based = line 1 char 12 0-based)
    let hover = d.call("hover", json!({"file": main_rs.to_string_lossy(), "line": 1, "character": 12})).expect("hover");
    assert!(hover["text"].as_str().unwrap().contains("mock hover for `hello`"), "hover text: {hover}");

    // definition
    let def = d.call("definition", json!({"file": main_rs.to_string_lossy(), "line": 1, "character": 12})).expect("definition");
    assert_eq!(def["details"]["total"], 1, "definition: {def}");
    assert!(def["text"].as_str().unwrap().contains(":1:"), "definition text: {def}");

    // document symbols
    let syms = d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("documentSymbols");
    let sym_text = syms["text"].as_str().unwrap();
    assert!(sym_text.contains("hello") && sym_text.contains("main"), "symbols: {sym_text}");

    // references with pagination (60 call sites, pageSize 25)
    let refs = d.call("references", json!({"file": refs_rs.to_string_lossy(), "line": 0, "character": 3, "includeDeclaration": false})).expect("references");
    assert!(refs["details"]["total"].as_u64().unwrap_or(0) >= 60, "refs: {refs}");
    assert_eq!(refs["details"]["shown"], 25);
    let result_id = refs["details"]["resultId"].as_str().expect("resultId").to_string();
    let page2 = d.call("more", json!({"resultId": result_id.clone()})).expect("more p2");
    assert_eq!(page2["details"]["page"]["start"], 26, "page2: {page2}");
    let page3 = d.call("more", json!({"resultId": result_id.clone()})).expect("more p3");
    assert_eq!(page3["details"]["done"], true, "page3: {page3}");
    // exhausted id is gone
    let gone = d.call("more", json!({"resultId": result_id.clone()}));
    assert!(gone.is_err(), "exhausted resultId should error: {gone:?}");

    // auto-diagnostics after change (TODO in main.rs)
    let chk = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 2000})).expect("checkDiagnostics");
    let chk_text = chk["text"].as_str().unwrap_or("");
    assert!(chk_text.contains("mock todo"), "diagnostics text: {chk_text}");
    assert!(chk_text.contains("warning"), "diagnostics severity: {chk_text}");

    // diagnostics tool reads the store (no wake needed)
    let diags = d.call("diagnostics", json!({"file": main_rs.to_string_lossy()})).expect("diagnostics");
    assert_eq!(diags["details"]["total"], 1, "diagnostics tool: {diags}");

    // unknown extension must not spawn anything
    let weird = project.join("src/notes.zzz");
    std::fs::write(&weird, "hello\n").unwrap();
    let err = d.call("hover", json!({"file": weird.to_string_lossy(), "line": 0, "character": 0}));
    assert!(err.is_err(), "unknown ext should error: {err:?}");

    // process reuse: exactly one initialize in the mock log so far
    let log = std::fs::read_to_string(&mock_log).unwrap_or_default();
    let inits = log.lines().filter(|l| l.contains(" initialize ")).count();
    assert_eq!(inits, 1, "expected single server start, log:\n{log}");

    // invalid position errors cleanly (does not crash daemon)
    let bad = d.call("hover", json!({"file": main_rs.to_string_lossy(), "line": 999, "character": 0}));
    assert!(bad.is_err() && bad.as_ref().unwrap_err().contains("INVALID_POSITION"), "bad pos: {bad:?}");

    // workspace symbols (explicit server)
    let ws = d.call("workspaceSymbols", json!({"query": "hello", "serverId": "rust-analyzer"})).expect("workspaceSymbols");
    assert!(ws["details"]["total"].as_u64().unwrap_or(0) >= 1, "ws: {ws}");

    // stop/start lifecycle
    let stopped = d.call("stop", json!({"serverId": "rust-analyzer"})).expect("stop");
    assert!(stopped["text"].as_str().unwrap().to_lowercase().contains("stopped"));

    d.shutdown();

    // mock observed graceful shutdown+exit
    let log = std::fs::read_to_string(&mock_log).unwrap_or_default();
    assert!(log.contains(" shutdown"), "log should contain shutdown:\n{log}");
    assert!(log.contains(" exit"), "log should contain exit:\n{log}");

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn missing_binary_reports_not_installed() {
    let base = unique_dir("missing");
    let agent = base.join("agent");
    let project = base.join("project");
    std::fs::create_dir_all(agent.join("lsp")).unwrap();
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join("Cargo.toml"), "").unwrap();
    // python server pointing at a nonexistent binary, installMode off
    let cfg = json!({
        "installMode": "off",
        "servers": {"pyright": {"bin": "/nonexistent/definitely-missing-lsp-binary-xyz", "args": []}}
    });
    std::fs::write(agent.join("lsp.json"), serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
    let py = project.join("a.py");
    std::fs::write(&py, "x = 1\n").unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-lsp-core"))
        .arg("serve").current_dir(&project)
        .env("PI_AGENT_DIR", &agent)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
        .spawn().unwrap();
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if let Ok(l) = line {
                if tx.send(l).is_err() { break; }
            }
        }
    });
    let mut d = Daemon { child, stdin, lines: rx, next_id: 0 };
    let err = d.call("hover", json!({"file": py.to_string_lossy(), "line": 0, "character": 0}));
    let msg = err.expect_err("should fail with NOT_INSTALLED");
    assert!(msg.contains("NOT_INSTALLED"), "expected NOT_INSTALLED, got: {msg}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

fn _unused(_: &Path) {}

fn mock_daemon(tag: &str, server_env: Vec<(String, String)>, daemon_env: Vec<(String, String)>) -> (Daemon, PathBuf, PathBuf, PathBuf) {
    let base = unique_dir(tag);
    let agent = base.join("agent");
    let project = base.join("project");
    std::fs::create_dir_all(agent.join("lsp")).unwrap();
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(project.join("Cargo.toml"), "[package]\nname=\"x\"\n").unwrap();
    let mock_log = base.join("mock.log");
    let mut env_map = serde_json::Map::new();
    env_map.insert("MOCK_LSP_LOG".to_string(), json!(mock_log.to_string_lossy()));
    for (k, v) in server_env {
        env_map.insert(k, json!(v));
    }
    let cfg = json!({
        "installMode": "off",
        "diagnostics": {"afterWriteEdit": true, "waitMs": 800, "debounceMs": 10, "showClean": false, "maxItems": 20},
        "servers": {"rust-analyzer": {"bin": env!("CARGO_BIN_EXE_mock-lsp"), "args": [], "extensions": [".rs"], "rootMarkers": ["Cargo.toml"], "env": env_map}}
    });
    std::fs::write(agent.join("lsp.json"), serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-lsp-core"));
    cmd.arg("serve").current_dir(&project)
        .env("PI_AGENT_DIR", &agent)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit());
    for (k, v) in daemon_env {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn daemon");
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if let Ok(l) = line {
                if tx.send(l).is_err() { break; }
            }
        }
    });
    (Daemon { child, stdin, lines: rx, next_id: 0 }, base, project, mock_log)
}

#[test]
fn crash_after_init_fails_fast_and_daemon_survives() {
    let (mut d, base, project, _log) = mock_daemon("crash", vec![("MOCK_LSP_CRASH_AFTER_INIT".into(), "1".into())], vec![]);
    let f = project.join("src/main.rs");
    std::fs::write(&f, "fn main() {}\n").unwrap();
    let t = Instant::now();
    let r = d.call("hover", json!({"file": f.to_string_lossy(), "line": 0, "character": 3}));
    assert!(r.is_err(), "crashing server must error: {r:?}");
    assert!(t.elapsed() < Duration::from_secs(25), "must fail fast, took {:?}", t.elapsed());
    // daemon still alive and responsive
    let ping = d.call("ping", json!({})).expect("daemon survives crash");
    assert_eq!(ping["protocol"], 1);
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn oversize_frame_kills_server_and_fails_fast() {
    let (mut d, base, project, log) = mock_daemon("oversize", vec![("MOCK_LSP_OVERSIZE".into(), "1".into())], vec![]);
    let f = project.join("src/main.rs");
    std::fs::write(&f, "fn main() { let x = 1; }\n").unwrap();
    let t = Instant::now();
    let r = d.call("hover", json!({"file": f.to_string_lossy(), "line": 0, "character": 3}));
    let msg = r.expect_err("oversize must error");
    assert!(msg.contains("CRASHED"), "expected CRASHED, got: {msg}");
    assert!(t.elapsed() < Duration::from_secs(20), "reader must die fast, took {:?}", t.elapsed());
    // the oversize mock pid recorded in log must be dead (daemon kills it)
    let log_text = std::fs::read_to_string(&log).unwrap_or_default();
    if let Some(first) = log_text.lines().next() {
        if let Some(pid) = first.split_whitespace().next() {
            #[cfg(unix)]
            {
                let alive = Command::new("kill").args(["-0", pid]).status().map(|s| s.success()).unwrap_or(false);
                assert!(!alive, "oversize server pid {pid} must be killed by daemon");
            }
        }
    }
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn server_ignoring_stdin_times_out_on_write_and_stop_works() {
    let (mut d, base, project, _log) = mock_daemon("silent", vec![("MOCK_LSP_IGNORE_STDIN_AFTER_INIT".into(), "1".into())], vec![]);
    let f = project.join("src/big.rs");
    // >64 KiB so the didOpen write blocks on a full pipe.
    let mut text = String::from("fn main() { let x = 1; }\n");
    while text.len() < 200_000 {
        text.push_str("// padding padding padding padding padding padding\n");
    }
    std::fs::write(&f, &text).unwrap();
    let t = Instant::now();
    let r = d.call("hover", json!({"file": f.to_string_lossy(), "line": 0, "character": 3}));
    assert!(r.is_err(), "blocked write must error: {r:?}");
    assert!(t.elapsed() < Duration::from_secs(25), "write timeout must bound the call, took {:?}", t.elapsed());
    let t2 = Instant::now();
    let stopped = d.call("stop", json!({"serverId": "rust-analyzer"})).expect("stop must answer");
    assert!(t2.elapsed() < Duration::from_secs(10), "stop must not hang: {:?}", t2.elapsed());
    assert!(stopped["text"].as_str().unwrap().to_lowercase().contains("stopped"));
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn daemon_env_secrets_do_not_reach_servers() {
    let base = unique_dir("envleak");
    let dump = base.join("envdump.txt");
    let (mut d, base2, project, _log) = mock_daemon(
        "envleak2",
        vec![("MOCK_LSP_DUMP_ENV".into(), dump.to_string_lossy().into_owned())],
        vec![("MY_SUPER_SECRET".into(), "should-not-leak-123".into())],
    );
    let _ = &base2;
    let f = project.join("src/main.rs");
    std::fs::write(&f, "fn main() {}\n").unwrap();
    let _ = d.call("hover", json!({"file": f.to_string_lossy(), "line": 0, "character": 3}));
    let dumped = std::fs::read_to_string(&dump).expect("mock must dump its env");
    assert!(!dumped.contains("should-not-leak-123"), "secret leaked into server env:\n{dumped}");
    assert!(!dumped.contains("MY_SUPER_SECRET"), "secret var name leaked:\n{dumped}");
    assert!(dumped.contains("PATH="), "allowlisted PATH must be present:\n{dumped}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
    let _ = std::fs::remove_dir_all(&base2);
}

#[test]
fn check_diagnostics_on_unsupported_extension_is_empty_ok() {
    // Regression: write/edit of a .txt (or any unmapped) file made the
    // daemon answer NOT_FOUND, which the shim warned about on every
    // non-code file write. Auto-diagnostics must be empty-ok instead.
    let (mut d, base, project, log) = mock_daemon("txt", vec![], vec![]);
    let f = project.join("notes.txt");
    std::fs::write(&f, "just some notes\n").unwrap();
    let r = d.call("checkDiagnostics", json!({"file": f.to_string_lossy(), "waitMs": 100}))
        .expect("unsupported extension must be empty-ok, not an error");
    assert_eq!(r["text"], "", "expected empty diagnostics text: {r}");
    assert_eq!(r["details"]["skipped"], true, "expected skipped flag: {r}");
    // and no server must have been spawned for it
    let log_text = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(!log_text.contains("initialize"), "no server may start for .txt:\n{log_text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

// ---------------------------------------------------------------------------
// codeSearch routing: semantic-by-name, text, candidates, empty vs unavailable
// ---------------------------------------------------------------------------

fn write_main_and_refs(project: &Path) -> (PathBuf, PathBuf) {
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    let refs_rs = project.join("src/refs.rs");
    let mut refs_text = String::new();
    for _ in 0..60 {
        refs_text.push_str("fn call_it() { hello(); }\n");
    }
    std::fs::write(&refs_rs, &refs_text).unwrap();
    (main_rs, refs_rs)
}

#[test]
fn code_search_references_by_name_uses_lsp_once() {
    let (mut d, base, project, _log) = mock_daemon("csrefs", vec![], vec![]);
    let (main_rs, refs_rs) = write_main_and_refs(&project);
    // Open both docs so the mock's workspace symbol + references can see them.
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    d.call("documentSymbols", json!({"file": refs_rs.to_string_lossy()})).expect("open refs");

    let r = d.call("codeSearch", json!({"query": "where is hello used", "file": main_rs.to_string_lossy()}))
        .expect("code_search references by name");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["resolvedMode"], "references", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "ok", "{r}");
    assert_eq!(r["details"]["fallback"]["used"], false, "{r}");
    let total = r["details"]["total"].as_u64().unwrap_or(0);
    assert!(total >= 60, "expected >=60 references, got {total}: {r}");
    for it in r["details"]["items"].as_array().expect("items") {
        assert_eq!(it["source"], "lsp:references", "no text items may be merged in: {it}");
    }
    // Pagination still works through lsp_more for code_search results.
    assert_eq!(r["details"]["shown"], 25, "{r}");
    let rid = r["details"]["resultId"].as_str().expect("resultId on multi-page").to_string();
    let p2 = d.call("more", json!({"resultId": rid})).expect("more page 2");
    assert_eq!(p2["details"]["page"]["start"], 26, "{p2}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_positional_anchor_skips_name_resolution() {
    let (mut d, base, project, _log) = mock_daemon("cspos", vec![], vec![]);
    let (main_rs, refs_rs) = write_main_and_refs(&project);
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    d.call("documentSymbols", json!({"file": refs_rs.to_string_lossy()})).expect("open refs");
    // 0-based daemon protocol: line 1, char 12 is `hello` in `fn main() { hello(); }`.
    let r = d.call("codeSearch", json!({"query": "hello", "mode": "references", "file": main_rs.to_string_lossy(), "line": 1, "character": 12}))
        .expect("positional code_search");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "ok", "{r}");
    assert!(r["details"]["total"].as_u64().unwrap_or(0) >= 60, "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_definition_by_name() {
    let (mut d, base, project, _log) = mock_daemon("csdef", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");

    // Bare name (auto) defaults to definition.
    let r = d.call("codeSearch", json!({"query": "hello", "file": main_rs.to_string_lossy()}))
        .expect("definition by name");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["resolvedMode"], "definition", "{r}");
    assert_eq!(r["details"]["total"], 1, "{r}");
    assert_eq!(r["details"]["items"][0]["source"], "lsp:definition", "{r}");
    assert!(r["text"].as_str().unwrap_or("").contains("main.rs"), "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_text_route_starts_no_server() {
    let (mut d, base, project, log) = mock_daemon("cstext", vec![], vec![]);
    let f = project.join("src/main.rs");
    std::fs::write(&f, "// TODO fix this parser\nfn main() {}\n").unwrap();
    let r = d.call("codeSearch", json!({"query": "TODO fix this"}))
        .expect("text route");
    assert_eq!(r["details"]["route"], "text", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "not_applicable", "{r}");
    assert!(r["text"].as_str().unwrap_or("").contains("TODO fix this parser"), "{r}");
    let log_text = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(!log_text.contains("initialize"), "text route must not start a server:\n{log_text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_ambiguous_name_returns_candidates_not_a_guess() {
    let (mut d, base, project, _log) = mock_daemon("csamb", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    let other_rs = project.join("src/other.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    std::fs::write(&other_rs, "fn hello() {}\nfn run() { hello(); }\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    d.call("documentSymbols", json!({"file": other_rs.to_string_lossy()})).expect("open other");

    let r = d.call("codeSearch", json!({"query": "hello", "mode": "references", "file": main_rs.to_string_lossy()}))
        .expect("ambiguous code_search");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "ambiguous", "{r}");
    assert_eq!(r["details"]["ambiguous"], true, "{r}");
    assert_eq!(r["details"]["candidates"], 2, "{r}");
    assert_eq!(r["details"]["fallback"]["used"], false, "{r}");
    let items = r["details"]["items"].as_array().expect("candidate items");
    assert_eq!(items.len(), 2, "{r}");
    for it in items {
        assert_eq!(it["source"], "lsp:workspaceSymbol", "{it}");
    }
    let text = r["text"].as_str().unwrap_or("");
    assert!(text.contains("ambiguous"), "must say ambiguous: {text}");
    assert!(text.contains("filePath + line + column"), "must tell caller how to disambiguate: {text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_symbol_not_found_has_no_text_fallback() {
    let (mut d, base, project, _log) = mock_daemon("csempty", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");

    let r = d.call("codeSearch", json!({"query": "noSuchSymbolXYZ", "mode": "references", "file": main_rs.to_string_lossy()}))
        .expect("empty LSP must be a successful empty answer");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "symbol_not_found", "{r}");
    assert!(r["details"]["lspStatus"].get("code").is_none(), "symbol_not_found must not carry an error code: {r}");
    assert_eq!(r["details"]["fallback"]["used"], false, "{r}");
    assert_eq!(r["details"]["total"], 0, "{r}");
    assert_eq!(r["details"]["items"].as_array().map(|a| a.len()), Some(0), "{r}");
    let text = r["text"].as_str().unwrap_or("");
    assert!(text.contains("empty result from LSP"), "{text}");
    assert!(!text.contains("[fallback:"), "no fallback header allowed on empty: {text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_implementations_route() {
    let (mut d, base, project, _log) = mock_daemon("csimpl", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");

    let r = d.call("codeSearch", json!({"query": "hello", "mode": "implementations", "file": main_rs.to_string_lossy()}))
        .expect("implementations by name");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["resolvedMode"], "implementations", "{r}");
    assert!(r["details"]["total"].as_u64().unwrap_or(0) >= 1, "{r}");

    // Standalone positional tool parity.
    let direct = d.call("implementation", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 4}))
        .expect("positional implementation");
    assert_eq!(direct["details"]["total"], 1, "{direct}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_unavailable_lsp_falls_back_to_labeled_text() {
    // Daemon whose rust server binary does not exist (installMode off):
    // semantic request must degrade to labeled whole-word text matches.
    let base = unique_dir("csunavail");
    let agent = base.join("agent");
    let project = base.join("project");
    std::fs::create_dir_all(agent.join("lsp")).unwrap();
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(project.join("Cargo.toml"), "").unwrap();
    let cfg = json!({
        "installMode": "off",
        "servers": {"rust-analyzer": {"bin": "/nonexistent/definitely-missing-lsp-binary-xyz", "args": []}}
    });
    std::fs::write(agent.join("lsp.json"), serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
    let f = project.join("src/a.rs");
    std::fs::write(&f, "fn hello() {}\nfn main() { hello(); }\nlet helloWorld = 1;\n").unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-lsp-core"))
        .arg("serve").current_dir(&project)
        .env("PI_AGENT_DIR", &agent)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
        .spawn().unwrap();
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if let Ok(l) = line {
                if tx.send(l).is_err() { break; }
            }
        }
    });
    let mut d = Daemon { child, stdin, lines: rx, next_id: 0 };

    let r = d.call("codeSearch", json!({"query": "hello", "mode": "references", "file": f.to_string_lossy()}))
        .expect("unavailable LSP must fall back, not error");
    assert_eq!(r["details"]["route"], "fallback_text", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "not_installed", "{r}");
    assert_eq!(r["details"]["lspStatus"]["code"], "NOT_INSTALLED", "{r}");
    assert_eq!(r["details"]["fallback"]["reason"], "NOT_INSTALLED", "{r}");
    for it in r["details"]["items"].as_array().expect("items") {
        assert_eq!(it["source"], "text", "fallback items are text-sourced: {it}");
    }
    assert!(r["details"]["total"].as_u64().unwrap_or(0) >= 2, "whole-word text hits expected: {r}");
    assert!(r["text"].as_str().unwrap_or("").contains("NOT_INSTALLED"), "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_positional_empty_is_empty_not_symbol_not_found() {
    let (mut d, base, project, _log) = mock_daemon("csposempty", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    // Position on the `fn` keyword: the mock resolves no word there, and a
    // positional request that answers 0 is `empty`, not `symbol_not_found`.
    let r = d.call("codeSearch", json!({"query": "hello", "mode": "definition", "file": main_rs.to_string_lossy(), "line": 0, "character": 0}))
        .expect("positional empty must succeed as empty");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "empty", "{r}");
    assert_eq!(r["details"]["fallback"]["used"], false, "{r}");
    assert_eq!(r["details"]["total"], 0, "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_server_not_ready_falls_back_to_labeled_text() {
    let (mut d, base, project, _log) = mock_daemon("csnotready", vec![], vec![]);
    let f = project.join("src/main.rs");
    std::fs::write(&f, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    // Bare name, no anchor/serverId, nothing running -> SERVER_NOT_READY.
    let r = d.call("codeSearch", json!({"query": "hello", "mode": "references"}))
        .expect("server_not_ready must fall back to labeled text");
    assert_eq!(r["details"]["route"], "fallback_text", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "server_not_ready", "{r}");
    assert_eq!(r["details"]["lspStatus"]["code"], "SERVER_NOT_READY", "{r}");
    assert_eq!(r["details"]["fallback"]["reason"], "SERVER_NOT_READY", "{r}");
    assert!(r["details"]["total"].as_u64().unwrap_or(0) >= 1, "{r}");
    for it in r["details"]["items"].as_array().expect("items") {
        assert_eq!(it["source"], "text", "{it}");
    }
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_skipped_when_no_identifier() {
    let (mut d, base, project, _log) = mock_daemon("csskipped", vec![], vec![]);
    let f = project.join("src/main.rs");
    std::fs::write(&f, "// some phrase here\nfn main() {}\n").unwrap();
    let r = d.call("codeSearch", json!({"query": "some phrase", "mode": "references"}))
        .expect("no identifier -> skipped fallback");
    assert_eq!(r["details"]["route"], "fallback_text", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "skipped", "{r}");
    assert_eq!(r["details"]["fallback"]["reason"], "no_identifier", "{r}");
    assert!(r["text"].as_str().unwrap_or("").contains("some phrase"), "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_unknown_server_propagates_not_found() {
    let (mut d, base, _project, _log) = mock_daemon("csunknown", vec![], vec![]);
    let err = d.call("codeSearch", json!({"query": "hello", "mode": "references", "serverId": "no-such-server"}))
        .expect_err("unknown serverId is a caller error, not a fallback");
    assert!(err.contains("NOT_FOUND"), "expected NOT_FOUND propagation, got: {err}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_cold_workspace_symbol_retries_with_backoff() {
    let (mut d, base, project, _log) = mock_daemon("cscoldws", vec![("MOCK_LSP_EMPTY_WS_CALLS".into(), "2".into())], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\nfn main() { hello(); }\n").unwrap();
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    let r = d.call("codeSearch", json!({"query": "hello", "mode": "definition", "file": main_rs.to_string_lossy()}))
        .expect("cold workspace/symbol must be retried, not declared empty");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["total"], 1, "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_search_cold_references_hop_retries_with_backoff() {
    let (mut d, base, project, _log) = mock_daemon("cscoldhop", vec![("MOCK_LSP_EMPTY_LOC_CALLS".into(), "2".into())], vec![]);
    let (main_rs, refs_rs) = write_main_and_refs(&project);
    d.call("documentSymbols", json!({"file": main_rs.to_string_lossy()})).expect("open main");
    d.call("documentSymbols", json!({"file": refs_rs.to_string_lossy()})).expect("open refs");
    let r = d.call("codeSearch", json!({"query": "hello", "mode": "references", "file": main_rs.to_string_lossy()}))
        .expect("cold references hop must be retried, not declared empty");
    assert_eq!(r["details"]["route"], "lsp", "{r}");
    assert_eq!(r["details"]["lspStatus"]["state"], "ok", "{r}");
    assert!(r["details"]["total"].as_u64().unwrap_or(0) >= 60, "{r}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn rename_preview_and_apply_with_mock() {
    let (mut d, base, project, _log) = mock_daemon("rename", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "hello();\n").unwrap();
    // Preview: nothing written.
    let r = d.call("rename", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 1, "newName": "greet"})).expect("rename preview");
    assert_eq!(r["details"]["applied"], false, "{r}");
    assert!(r["details"]["edit"]["changes"].is_object(), "{r}");
    assert_eq!(std::fs::read_to_string(&main_rs).unwrap(), "hello();\n");
    // Apply: file updated on disk.
    let r = d.call("rename", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 1, "newName": "greet", "apply": true})).expect("rename apply");
    assert_eq!(r["details"]["applied"], true, "{r}");
    assert_eq!(std::fs::read_to_string(&main_rs).unwrap(), "greet();\n");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn code_action_resolve_and_command_with_mock() {
    let (mut d, base, project, _log) = mock_daemon("codeaction", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "x\n").unwrap();
    let list = d.call("codeAction", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 0})).expect("codeAction list");
    assert_eq!(list["details"]["total"], 2, "{list}");
    assert_eq!(list["details"]["actions"][0]["title"], "Fix mock", "{list}");
    // Resolve the data-only action and apply its edit.
    let r = d.call("codeAction", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 0, "action": 0})).expect("codeAction apply 0");
    assert_eq!(r["details"]["applied"], true, "{r}");
    assert_eq!(std::fs::read_to_string(&main_rs).unwrap(), "fixed\nx\n");
    // Run the command action; its WorkspaceEdit response is applied.
    let r = d.call("codeAction", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 0, "action": "Run mock"})).expect("codeAction apply 1");
    assert_eq!(r["details"]["applied"], true, "{r}");
    assert_eq!(std::fs::read_to_string(&main_rs).unwrap(), "cmd\nfixed\nx\n");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn rename_file_moves_and_applies_will_rename_edits() {
    let (mut d, base, project, log) = mock_daemon("renamefile", vec![], vec![]);
    let old_rs = project.join("src/old.rs");
    let new_rs = project.join("src/new.rs");
    std::fs::write(&old_rs, "hello();\n").unwrap();
    let r = d.call("renameFile", json!({"oldPath": old_rs.to_string_lossy(), "newPath": new_rs.to_string_lossy()})).expect("renameFile");
    assert_eq!(r["details"]["applied"], true, "{r}");
    assert!(!old_rs.exists() && new_rs.exists(), "file moved");
    assert_eq!(std::fs::read_to_string(&new_rs).unwrap(), "renamed\nhello();\n");
    let log_text = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(log_text.contains("willRenameFiles"), "server consulted: {log_text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn server_apply_edit_is_applied_to_disk() {
    let (mut d, base, project, _log) = mock_daemon("applyedit", vec![("MOCK_LSP_APPLY_EDIT".into(), "1".into())], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "x\n").unwrap();
    d.call("codeAction", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 0})).expect("codeAction list");
    // The mock sent workspace/applyEdit before answering; it must be on disk.
    assert_eq!(std::fs::read_to_string(&main_rs).unwrap(), "srv\nx\n");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn pull_diagnostics_merge_into_check_diagnostics() {
    let (mut d, base, project, _log) = mock_daemon("pulldiag", vec![("MOCK_LSP_PULL".into(), "1".into())], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "// TODO fix this\nfn hello() {}\n").unwrap();
    let r = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 800})).expect("check");
    let text = r["text"].as_str().unwrap_or("");
    assert!(text.contains("mock todo"), "publish diagnostics present: {text}");
    assert!(text.contains("mock pull warning"), "pull diagnostics merged: {text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn raw_request_and_capabilities_with_mock() {
    let (mut d, base, project, _log) = mock_daemon("rawreq", vec![], vec![]);
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn hello() {}\n").unwrap();
    d.call("hover", json!({"file": main_rs.to_string_lossy(), "line": 0, "character": 4})).expect("hover opens server");
    let r = d.call("request", json!({"method": "textDocument/hover", "filePath": main_rs.to_string_lossy(), "line": 0, "character": 4})).expect("raw hover");
    assert_eq!(r["details"]["method"], "textDocument/hover", "{r}");
    assert!(r["details"]["result"]["contents"].is_object() || r["details"]["result"].get("contents").is_some(), "{r}");
    let caps = d.call("capabilities", json!({"serverId": "rust-analyzer", "root": project.to_string_lossy()})).expect("capabilities");
    assert_eq!(caps["details"]["serverCapabilities"]["hoverProvider"], true, "{caps}");
    // Forbidden methods are refused before reaching the server.
    let err = d.call("request", json!({"method": "$/cancelRequest", "filePath": main_rs.to_string_lossy()})).expect_err("cancel refused");
    assert!(err.contains("not allowed"), "{err}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}


#[test]
fn workspace_checker_runs_in_background_not_blocking() {
    // Fake `cargo` (checker for rust-analyzer) that takes ~3s and emits one
    // compiler-message. PATH is fixed at daemon spawn, so pre-create the dir.
    let fakebase = unique_dir("wscheckbin");
    let fakebin = fakebase.join("fakebin");
    std::fs::create_dir_all(&fakebin).unwrap();
    let count_file = fakebase.join("cargo-count.txt");
    let script = format!(
        "#!/bin/sh\necho run >> {}\nsleep 3\necho '{{\"reason\":\"compiler-message\",\"message\":{{\"level\":\"error\",\"rendered\":\"error: fake workspace error\",\"spans\":[]}}}}'\n",
        count_file.to_string_lossy()
    );
    let cargo = fakebin.join("cargo");
    std::fs::write(&cargo, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let (mut d, base, project, _log) = mock_daemon(
        "wscheck",
        vec![],
        vec![("PATH".into(), format!("{}:/usr/bin:/bin", fakebin.to_string_lossy()))],
    );
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "// TODO fix this\nfn hello() {}\n").unwrap();

    // First check: publish diagnostics return fast; the slow checker must
    // NOT block (regression: it once blocked for up to 65s).
    let t = Instant::now();
    let r = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 800})).expect("check#1");
    let elapsed = t.elapsed();
    assert!(elapsed < Duration::from_secs(8), "check#1 blocked on checker: {elapsed:?}");
    assert!(r["text"].as_str().unwrap_or("").contains("mock todo"), "{r}");

    // Immediate second check: still fast, checker deduped (one run only).
    let t = Instant::now();
    let r = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 800})).expect("check#2");
    assert!(t.elapsed() < Duration::from_secs(8), "check#2 blocked: {:?}", t.elapsed());
    assert!(r["text"].as_str().unwrap_or("").contains("mock todo"), "{r}");

    // After the background run finishes, its result is appended from cache.
    std::thread::sleep(Duration::from_secs(4));
    let runs = std::fs::read_to_string(&count_file).unwrap_or_default();
    assert_eq!(runs.lines().filter(|l| *l == "run").count(), 1, "checker must run exactly once: {runs:?}");
    let r = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 800})).expect("check#3");
    let text = r["text"].as_str().unwrap_or("");
    assert!(text.contains("fake workspace error"), "cached workspace lines appended: {text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
    let _ = std::fs::remove_dir_all(&fakebase);
}

#[test]
fn real_rust_analyzer_survives_initialize() {
    // Regression: strict servers (rust-analyzer) reject InitializeParams
    // whose `codeAction.isPreferredSupport` is an array (spec: boolean)
    // and exit immediately with CRASHED. Skipped when RA is unavailable.
    let ra_ok = Command::new("rust-analyzer")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ra_ok {
        eprintln!("skip: rust-analyzer not on PATH");
        return;
    }
    let base = unique_dir("realra");
    let agent = base.join("agent");
    let project = base.join("project");
    std::fs::create_dir_all(agent.join("lsp")).unwrap();
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(agent.join("lsp.json"), r#"{"installMode":"off"}"#).unwrap();
    std::fs::write(project.join("Cargo.toml"), "[package]\nname=\"x\"\nedition=\"2021\"\n").unwrap();
    let main_rs = project.join("src/main.rs");
    std::fs::write(&main_rs, "fn main() { let _x: u32 = \"s\"; }\n").unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-lsp-core"))
        .arg("serve")
        .current_dir(&project)
        .env("PI_AGENT_DIR", &agent)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn daemon");
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if let Ok(l) = line {
                if tx.send(l).is_err() { break; }
            }
        }
    });
    let mut d = Daemon { child, stdin, lines: rx, next_id: 0 };
    let r = d.call("checkDiagnostics", json!({"file": main_rs.to_string_lossy(), "waitMs": 8000}))
        .expect("real rust-analyzer must survive initialize (no CRASHED)");
    let text = r["text"].as_str().unwrap_or("");
    assert!(text.contains("expected u32") || text.contains("E0308"), "RA diagnostic present: {text}");
    d.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}
