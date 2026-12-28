//! NDJSON daemon protocol (TS shim <-> Rust core), one JSON object per line:
//!   request  {"id":1,"method":"hover","params":{...}}
//!   response {"id":1,"result":{...}} | {"id":1,"error":{"code":"TIMEOUT","message":"..."}}
//! stdout carries protocol only; logs go to stderr.
//!
//! Position params inside the daemon protocol are 0-based LSP positions
//! (the TS shim converts the model's 1-based line/column). Results are
//! returned fully formatted (1-based) as {text, details} so the shim stays thin.

use crate::cache::{CacheConfig, ResultCache};
use crate::config::{agent_dir, load_effective, managed_root, server_for_file};
use crate::diagnostics::{format_diagnostics_block, sort_diagnostics, severity_name};
use crate::error::{LspError, LspResult};
use crate::installer;
use crate::manager::{server_key, Manager, PreparedFile};
use crate::paths;
use crate::trust::TrustStore;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

pub const PROTOCOL_VERSION: u64 = 1;
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const NAV_TIMEOUT_MS: u64 = 15_000;
const WS_TIMEOUT_MS: u64 = 20_000;

/// Cold-start backoff for by-name LSP lookups: a freshly spawned server may
/// answer workspace/symbol and navigation empty until its index catches up
/// with the just-synced document. Re-ask with growing pauses under one
/// total budget, and stop early once the server signals index-readiness.
const COLD_BACKOFF_MS: &[u64] = &[200, 400, 800, 1600];
const COLD_BUDGET_MS: u64 = 4000;

async fn cold_sleep(step: &mut usize, deadline: Instant) -> bool {
    if *step >= COLD_BACKOFF_MS.len() {
        return false;
    }
    let now = Instant::now();
    if now >= deadline {
        return false;
    }
    let d = Duration::from_millis(COLD_BACKOFF_MS[*step]).min(deadline.duration_since(now));
    *step += 1;
    tokio::time::sleep(d).await;
    true
}

/// How an unavailable-LSP outcome is labelled. None = not a fallback case:
/// real errors propagate instead of being masked by text results.
fn fallback_state(code: &str) -> Option<&'static str> {
    match code {
        "NOT_INSTALLED" => Some("not_installed"),
        "SERVER_NOT_READY" => Some("server_not_ready"),
        "UNSUPPORTED" | "NOT_FOUND" => Some("unavailable"),
        _ => None,
    }
}

/// NOT_FOUND is overloaded: "no language server configured for X" is real
/// unavailability (fallback OK), but unknown serverId / missing file are
/// caller errors that must propagate, not be papered over with text hits.
fn is_caller_not_found(e: &LspError) -> bool {
    e.code == "NOT_FOUND" && !e.message.contains("no language server configured")
}

fn total_of(res: &Value) -> u64 {
    res.get("details").and_then(|d| d.get("total")).and_then(|t| t.as_u64()).unwrap_or(0)
}

pub struct Daemon {
    pub manager: Arc<Manager>,
    pub trust: Arc<TrustStore>,
    pub cache: Arc<ResultCache>,
    /// Polling watcher registry: uri -> (path, mtime_ms, len). Only files
    /// already open in a running server are tracked.
    watch: Arc<std::sync::Mutex<HashMap<String, (PathBuf, i64, u64)>>>,
    watch_started: std::sync::atomic::AtomicBool,
    /// Background workspace-checker results: (server, root) -> (finished_at, lines).
    /// Checkers run detached with per-key dedup so a slow `tsc`/`cargo check`
    /// can never block checkDiagnostics (whose caller budgets ~3s total).
    check_cache: Arc<std::sync::Mutex<HashMap<(String, PathBuf), (Instant, Vec<String>)>>>,
    check_inflight: Arc<std::sync::Mutex<HashSet<(String, PathBuf)>>>,
}

impl Daemon {
    pub fn new(cwd: PathBuf) -> Self {
        let trust = Arc::new(TrustStore::new(&agent_dir()));
        let manager = Arc::new(Manager::new(cwd.clone(), trust.clone()));
        let cfg = load_effective(&cwd, &trust);
        let cache = Arc::new(ResultCache::new(CacheConfig {
            max_entries: cfg.pagination.max_entries.max(1),
            max_bytes: cfg.pagination.max_bytes_mb.max(1).saturating_mul(1024 * 1024),
            ttl: Duration::from_millis(cfg.pagination.ttl_ms.max(1000)),
        }));
        manager.clone().spawn_idle_sweep();
        Self {
            manager,
            trust,
            cache,
            watch: Arc::new(std::sync::Mutex::new(HashMap::new())),
            watch_started: std::sync::atomic::AtomicBool::new(false),
            check_cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
            check_inflight: Arc::new(std::sync::Mutex::new(HashSet::new())),
        }
    }

    pub async fn run(self: Arc<Self>) -> i32 {
        self.ensure_watcher();
        // Shared-daemon mode: $PI_LSP_SOCKET set => serve the Unix socket
        // instead of stdio (stdio would be EOF immediately for a detached
        // process). The shim stays connected per session; the daemon
        // lingers $PI_LSP_LINGER_MS (default 5 min) after the last client.
        if let Ok(path) = std::env::var("PI_LSP_SOCKET") {
            if !path.trim().is_empty() {
                let linger_ms: u64 = std::env::var("PI_LSP_LINGER_MS").ok()
                    .and_then(|v| v.parse().ok()).unwrap_or(300_000);
                self.run_socket(path, linger_ms).await;
                return 0;
            }
        }
        self.run_stdio().await
    }

    /// Shared socket daemon: multiple Pi sessions (same cwd) share one
    /// daemon — and therefore one language server per (server, root).
    /// NDJSON lines identical to the stdio protocol. Exits after
    /// `linger_ms` with no connected clients; a `shutdown` request stops
    /// servers and exits immediately.
    async fn run_socket(self: Arc<Self>, path: String, linger_ms: u64) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            use tokio::net::UnixListener;
            let p = PathBuf::from(&path);
            if p.exists() {
                if tokio::net::UnixStream::connect(&p).await.is_ok() {
                    crate::log("socket daemon: another daemon already owns this socket; exiting");
                    return;
                }
                let _ = std::fs::remove_file(&p);
            }
            if let Some(parent) = p.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let listener = match UnixListener::bind(&p) {
                Ok(l) => l,
                Err(e) => {
                    crate::log(&format!("socket daemon: bind {path} failed: {e}"));
                    return;
                }
            };
            let _ = std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600));
            let sock_id = {
                use std::os::unix::fs::MetadataExt;
                std::fs::metadata(&p).map(|m| (m.dev(), m.ino())).ok()
            };
            crate::log(&format!("socket daemon listening on {path} (linger {linger_ms}ms)"));
            let conns = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let last_activity = Arc::new(std::sync::Mutex::new(Instant::now()));
            let force_exit = Arc::new(std::sync::atomic::AtomicBool::new(false));
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        match accept {
                            Ok((stream, _)) => {
                                conns.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                if let Ok(mut g) = last_activity.lock() { *g = Instant::now(); }
                                let daemon = self.clone();
                                let conns2 = conns.clone();
                                let la = last_activity.clone();
                                let fe = force_exit.clone();
                                tokio::spawn(async move {
                                    daemon.serve_socket_conn(stream, fe).await;
                                    conns2.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                                    if let Ok(mut g) = la.lock() { *g = Instant::now(); }
                                });
                            }
                            Err(e) => {
                                crate::log(&format!("socket accept failed: {e}"));
                                break;
                            }
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        let idle = last_activity.lock().map(|g| g.elapsed() >= Duration::from_millis(linger_ms)).unwrap_or(false);
                        if force_exit.load(std::sync::atomic::Ordering::SeqCst)
                            || (conns.load(std::sync::atomic::Ordering::SeqCst) == 0 && idle) {
                            crate::log("socket daemon stopping (linger expired or shutdown)");
                            break;
                        }
                    }
                }
            }
            self.manager.stop_all().await;
            // Only unlink if the socket file is still ours (a successor
            // daemon may have re-bound the same path in the meantime).
            let still_ours = sock_id.is_some() && {
                use std::os::unix::fs::MetadataExt;
                std::fs::metadata(&p).map(|m| Some((m.dev(), m.ino()))).ok().flatten() == sock_id
            };
            if still_ours {
                let _ = std::fs::remove_file(&p);
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (path, linger_ms);
            crate::log("socket daemon unsupported on this platform");
        }
    }

    #[cfg(unix)]
    async fn serve_socket_conn(self: Arc<Self>, stream: tokio::net::UnixStream, force_exit: Arc<std::sync::atomic::AtomicBool>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let (reader, mut writer) = stream.into_split();
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let req: Value = match serde_json::from_str(&line) {
                Ok(v) => v,
                Err(e) => {
                    let resp = json!({"id": null, "error": {"code": "PROTOCOL", "message": format!("invalid JSON line: {e}")}});
                    if write_line_socket(&mut writer, &resp).await.is_err() { break; }
                    continue;
                }
            };
            let id = req.get("id").cloned().unwrap_or(Value::Null);
            let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("").to_string();
            let params = req.get("params").cloned().unwrap_or(json!({}));
            if method == "shutdown" {
                let _ = write_line_socket(&mut writer, &json!({"id": id, "result": {"ok": true}})).await;
                force_exit.store(true, std::sync::atomic::Ordering::SeqCst);
                break;
            }
            let resp = match self.dispatch(&method, &params).await {
                Ok(result) => json!({"id": id, "result": result}),
                Err(e) => json!({"id": id, "error": {"code": e.code, "message": e.message}}),
            };
            if write_line_socket(&mut writer, &resp).await.is_err() {
                break;
            }
        }
    }

    async fn run_stdio(self: Arc<Self>) -> i32 {
        let stdin = tokio::io::stdin();
        let mut lines = BufReader::new(stdin).lines();
        let stdout = Arc::new(Mutex::new(tokio::io::stdout()));
        // Track dispatch tasks: at shutdown we must not let an in-flight
        // request spawn a fresh LSP server after stop_all() (orphans).
        let mut tasks = tokio::task::JoinSet::new();

        // SIGTERM/SIGINT (e.g. the shim's kill after a timeout, or pi being
        // killed) must run the same graceful path as stdin EOF.
        let mut sigterm = signal_stream();
        let mut shutdown_requested = false;
        loop {
            tokio::select! {
                biased;
                _ = sigterm.recv() => {
                    crate::log("daemon received termination signal");
                    shutdown_requested = true;
                    break;
                }
                next = lines.next_line() => {
                    let Some(line) = next.ok().flatten() else { break };
                    let line = line.trim().to_string();
                    if line.is_empty() {
                        continue;
                    }
                    let req: Value = match serde_json::from_str(&line) {
                        Ok(v) => v,
                        Err(e) => {
                            let resp = json!({"id": null, "error": {"code": "PROTOCOL", "message": format!("invalid JSON line: {e}")}});
                            write_line(&stdout, &resp).await;
                            continue;
                        }
                    };
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("").to_string();
                    let params = req.get("params").cloned().unwrap_or(json!({}));
                    if method == "shutdown" {
                        write_line(&stdout, &json!({"id": id, "result": {"ok": true}})).await;
                        shutdown_requested = true;
                        break;
                    }
                    let daemon = self.clone();
                    let out = stdout.clone();
                    tasks.spawn(async move {
                        let resp = match daemon.dispatch(&method, &params).await {
                            Ok(result) => json!({"id": id, "result": result}),
                            Err(e) => json!({"id": id, "error": {"code": e.code, "message": e.message}}),
                        };
                        write_line(&out, &resp).await;
                    });
                }
            }
        }
        let _ = shutdown_requested;
        crate::log("daemon shutting down (stdin EOF, signal, or shutdown request)");
        // Refuse new server spawns from now on, give in-flight requests a
        // bounded chance to finish, then abort leftovers and stop servers.
        self.manager.set_stopping();
        let drain = async {
            while tasks.join_next().await.is_some() {}
        };
        if tokio::time::timeout(Duration::from_secs(3), drain).await.is_err() {
            tasks.abort_all();
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                while tasks.join_next().await.is_some() {}
            }).await;
        }
        self.manager.shutdown_all().await;
        self.cache.clear();
        0
    }

    fn refresh_cache_config(&self) {
        let cfg = self.manager.effective_config();
        self.cache.update_config(CacheConfig {
            max_entries: cfg.pagination.max_entries.max(1),
            max_bytes: cfg.pagination.max_bytes_mb.max(1).saturating_mul(1024 * 1024),
            ttl: Duration::from_millis(cfg.pagination.ttl_ms.max(1000)),
        });
    }

    pub async fn dispatch(&self, method: &str, params: &Value) -> LspResult<Value> {
        if matches!(method, "definition" | "references" | "implementation" | "codeSearch" | "documentSymbols" | "workspaceSymbols" | "diagnostics" | "more") {
            self.refresh_cache_config();
        }
        match method {
            "ping" => Ok(json!({"protocol": PROTOCOL_VERSION, "version": VERSION, "pid": std::process::id()})),
            "status" => self.status().await,
            "catalog" => Ok(json!({"servers": self.catalog_json()})),
            "config" => self.config_json(),
            "doctor" => self.doctor(params).await,
            "install" => self.install(params, false).await,
            "update" => self.install(params, true).await,
            "uninstall" => self.uninstall(params).await,
            "start" => self.start_stop(params, true, false).await,
            "restart" => self.start_stop(params, true, true).await,
            "stop" => self.start_stop(params, false, false).await,
            "trustApprove" => self.trust_approve(params),
            "trustRevoke" => self.trust_revoke(params),
            "diagnostics" => self.diagnostics_tool(params).await,
            "checkDiagnostics" => self.check_diagnostics(params).await,
            "hover" => self.hover(params).await,
            "definition" => self.locations_tool(params, "definition").await,
            "references" => self.locations_tool(params, "references").await,
            "implementation" => self.locations_tool(params, "implementation").await,
            "codeSearch" => self.code_search(params).await,
            "documentSymbols" => self.document_symbols(params).await,
            "workspaceSymbols" => self.workspace_symbols(params).await,
            "more" => self.more(params).await,
            "rename" => self.rename_tool(params).await,
            "codeAction" => self.code_action_tool(params).await,
            "renameFile" => self.rename_file_tool(params).await,
            "request" => self.raw_request(params).await,
            "capabilities" => self.capabilities_tool(params).await,
            "workspaceDiagnostics" => self.check_diagnostics(params).await,
            "warmup" => self.warmup(params).await,
            other => Err(LspError::protocol(format!("unknown method '{other}'"))),
        }
    }

    fn catalog_json(&self) -> Vec<Value> {
        let cfg = self.manager.effective_config();
        let lock = installer::load_lock();
        let mut ids: Vec<&String> = cfg.servers.keys().collect();
        ids.sort();
        ids.iter().map(|id| {
            let def = &cfg.servers[*id];
            let installed = self.manager.resolve_binary_quick(def, &self.manager.cwd).map(|(p, s)| (p.to_string_lossy().into_owned(), s));
            json!({
                "id": def.id,
                "displayName": def.display_name,
                "extensions": def.extensions,
                "rootMarkers": def.root_markers,
                "binary": def.bin,
                "args": def.args,
                "installed": installed.is_some(),
                "resolvedBinary": installed.as_ref().map(|(p, _)| p.clone()),
                "binarySource": installed.as_ref().map(|(_, s)| s.clone()),
                "lockVersion": lock.get(*id).map(|e| e.version.clone()),
                "installer": def.install.as_ref().map(|i| installer_kind_name(i)),
                "lazy": def.lazy,
                "enabled": def.enabled,
                "isLinter": def.is_linter,
            })
        }).collect()
    }

    async fn status(&self) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let running = self.manager.running_handles().await;
        let running_json: Vec<Value> = running.iter().map(|h| json!({
            "serverId": h.key.0,
            "root": h.key.1.to_string_lossy(),
            "state": h.state,
            "pid": h.pid,
            "binary": h.binary,
            "binarySource": h.binary_source,
            "uptimeMs": h.started_at.map(|t| t.elapsed().as_millis() as u64),
            "lastUsedAgoMs": h.last_used.elapsed().as_millis() as u64,
            "requests": h.requests,
            "errors": h.errors,
            "lastError": h.last_error,
        })).collect();
        let locked = installer::load_lock();
        let project = cfg.project.as_ref().map(|p| json!({
            "root": p.root.to_string_lossy(),
            "configPath": p.config_path.to_string_lossy(),
            "sha256": p.sha256,
            "trusted": p.trusted,
        }));
        Ok(json!({
            "protocol": PROTOCOL_VERSION,
            "version": VERSION,
            "pid": std::process::id(),
            "cwd": self.manager.cwd.to_string_lossy(),
            "agentDir": agent_dir().to_string_lossy(),
            "managedDir": managed_root().to_string_lossy(),
            "installMode": cfg.install_mode,
            "warmup": cfg.warmup,
            "idleTimeoutMs": cfg.idle_timeout_ms,
            "diagnostics": {
                "afterWriteEdit": cfg.diagnostics.after_write_edit,
                "waitMs": cfg.diagnostics.wait_ms,
                "debounceMs": cfg.diagnostics.debounce_ms,
                "showClean": cfg.diagnostics.show_clean,
                "maxItems": cfg.diagnostics.max_items,
            },
            "pagination": {
                "pageSize": cfg.pagination.page_size,
                "maxCacheEntries": cfg.pagination.max_entries,
                "maxCacheSizeMb": cfg.pagination.max_bytes_mb,
                "ttlMs": cfg.pagination.ttl_ms,
            },
            "warnings": cfg.warnings,
            "project": project,
            "untrustedProject": cfg.project.as_ref().filter(|p| !p.trusted).map(|p| json!({
                "root": p.root.to_string_lossy(),
                "configPath": p.config_path.to_string_lossy(),
                "sha256": p.sha256,
            })),
            "running": running_json,
            "runningCount": running.iter().filter(|h| h.state == "running").count(),
            "catalog": self.catalog_json(),
            "lockfile": locked.iter().map(|(k, v)| json!({"id": k, "version": v.version, "installer": v.installer})).collect::<Vec<_>>(),
        }))
    }

    fn config_json(&self) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        Ok(json!({
            "installMode": cfg.install_mode,
            "warmup": cfg.warmup,
            "idleTimeoutMs": cfg.idle_timeout_ms,
            "diagnostics": {
                "afterWriteEdit": cfg.diagnostics.after_write_edit,
                "waitMs": cfg.diagnostics.wait_ms,
                "debounceMs": cfg.diagnostics.debounce_ms,
                "showClean": cfg.diagnostics.show_clean,
                "maxItems": cfg.diagnostics.max_items,
            },
            "pagination": {
                "pageSize": cfg.pagination.page_size,
                "maxCacheEntries": cfg.pagination.max_entries,
                "maxCacheSizeMb": cfg.pagination.max_bytes_mb,
                "ttlMs": cfg.pagination.ttl_ms,
            },
            "warnings": cfg.warnings,
            "project": cfg.project.as_ref().map(|p| json!({
                "root": p.root.to_string_lossy(), "configPath": p.config_path.to_string_lossy(),
                "sha256": p.sha256, "trusted": p.trusted,
            })),
        }))
    }

    async fn doctor(&self, params: &Value) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let only = params.get("serverId").and_then(|v| v.as_str()).map(|s| s.to_string());
        let running = self.manager.running_handles().await;
        let lock = installer::load_lock();
        let mut ids: Vec<&String> = cfg.servers.keys().collect();
        ids.sort();
        // Probe versions in parallel: sequentially awaiting 3s timeouts per
        // server made /lsp doctor take N*3s with a misbehaving binary.
        let mut probe_tasks = Vec::new();
        let mut order: Vec<String> = Vec::new();
        for id in &ids {
            if let Some(o) = &only {
                if o.as_str() != id.as_str() {
                    continue;
                }
            }
            let def = &cfg.servers[*id];
            order.push(def.id.clone());
            let resolved = self.manager.resolve_binary_quick(def, &self.manager.cwd);
            let probe_path = match (&resolved, def.id.as_str()) {
                (Some((_, _)), "jdtls") => None,
                (Some((p, _)), _) => Some(p.clone()),
                _ => None,
            };
            let handle = probe_path.map(|p| tokio::spawn(async move { probe_version(&p).await }));
            probe_tasks.push((resolved, handle));
        }
        let mut lines = Vec::new();
        let mut rows = Vec::new();
        let mut probe_tasks = probe_tasks.into_iter();
        for id in &order {
            let def = &cfg.servers[id];
            let (resolved, handle) = probe_tasks.next().expect("probe task per server");
            let probed = match handle {
                Some(h) => h.await.ok().flatten(),
                None => None,
            };
            // Managed installs: fall back to the lockfile version when the
            // binary's --version probe yields nothing usable.
            let version = probed.or_else(|| {
                let managed = resolved
                    .as_ref()
                    .map(|(_, src)| src.contains("managed"))
                    .unwrap_or(false);
                if managed {
                    lock.get(id).map(|e| e.version.clone())
                } else {
                    None
                }
            });
            let (bin_str, source) = match &resolved {
                Some((p, src)) => (Some(p.to_string_lossy().into_owned()), Some(src.clone())),
                None => (None, None),
            };
            let run = running.iter().find(|h| &h.key.0 == id);
            let state = run.map(|h| h.state.clone()).unwrap_or_else(|| "stopped".to_string());
            lines.push(format!(
                "{}: {} [{}]{}",
                def.id,
                state,
                source.clone().unwrap_or_else(|| "missing".to_string()),
                version.as_ref().map(|v| format!(" ({v})")).unwrap_or_default()
            ));
            rows.push(json!({
                "id": def.id,
                "displayName": def.display_name,
                "state": state,
                "binary": bin_str,
                "binarySource": source,
                "version": version,
                "installed": resolved.is_some(),
                "pid": run.and_then(|h| h.pid),
                "lastError": run.and_then(|h| h.last_error.clone()),
                "hint": if resolved.is_none() { format!("/lsp install {id}") } else { String::new() },
            }));
        }
        if only.is_some() && rows.is_empty() {
            return Err(LspError::not_found(format!("unknown server '{}'", only.clone().unwrap())));
        }
        Ok(json!({"text": lines.join("\n"), "servers": rows, "warnings": cfg.warnings}))
    }

    async fn install(&self, params: &Value, is_update: bool) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let server_id = params.get("serverId").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if !server_id.is_empty() && !installer::valid_server_id(&server_id) {
            return Err(LspError::protocol(format!("invalid serverId '{server_id}'")));
        }
        let version = params.get("version").and_then(|v| v.as_str()).map(|s| s.to_string());
        if let Some(v) = &version {
            if !installer::valid_version(v) {
                return Err(LspError::protocol(format!("invalid version '{v}' (allowed: [A-Za-z0-9._+-], no '..')")));
            }
        }
        let all = params.get("all").and_then(|v| v.as_bool()).unwrap_or(false);
        if all || (is_update && server_id == "--all") {
            let mut results = Vec::new();
            let mut ids: Vec<&String> = cfg.servers.keys().collect();
            ids.sort();
            for id in ids {
                let def = cfg.servers[id].clone();
                if def.install.is_none() {
                    continue;
                }
                match installer::install(&def, version.as_deref()).await {
                    Ok(e) => results.push(json!({"id": id, "ok": true, "version": e.version, "installer": e.installer})),
                    Err(e) => results.push(json!({"id": id, "ok": false, "error": e.message})),
                }
            }
            let ok_count = results.iter().filter(|r| r["ok"] == json!(true)).count();
            return Ok(json!({
                "text": format!("Updated {ok_count}/{} servers.", results.len()),
                "results": results,
            }));
        }
        let def = cfg.servers.get(&server_id).ok_or_else(|| LspError::not_found(format!("unknown server '{server_id}'")))?.clone();
        let entry = installer::install(&def, version.as_deref()).await?;
        Ok(json!({
            "text": format!("Installed {} ({}, version {})", def.id, entry.installer, entry.version),
            "entry": json!({"version": entry.version, "installer": entry.installer, "command": entry.command}),
        }))
    }

    async fn uninstall(&self, params: &Value) -> LspResult<Value> {
        let server_id = params.get("serverId").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if server_id.is_empty() {
            return Err(LspError::protocol("serverId is required"));
        }
        if !installer::valid_server_id(&server_id) {
            return Err(LspError::protocol(format!("invalid serverId '{server_id}'")));
        }
        self.manager.stop_server(&server_id, None).await;
        let text = installer::uninstall(&server_id)?;
        Ok(json!({"text": text}))
    }

    async fn start_stop(&self, params: &Value, start: bool, restart: bool) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let server_id = params.get("serverId").and_then(|v| v.as_str()).map(|s| s.to_string());
        let mut affected: Vec<String> = Vec::new();
        if let Some(id) = &server_id {
            if !cfg.servers.contains_key(id) {
                return Err(LspError::not_found(format!("unknown server '{id}'")));
            }
            if restart || !start {
                self.manager.stop_server(id, None).await;
            }
            if start {
                let def = cfg.servers[id].clone();
                self.manager.ensure_client(&def, &self.manager.cwd.clone(), None).await?;
            }
            affected.push(id.clone());
        } else {
            // all: restart/start everything installed (at session cwd), stop = stop all
            if !start {
                self.manager.stop_all().await;
            } else {
                if restart {
                    self.manager.stop_all().await;
                }
                let mut ids: Vec<&String> = cfg.servers.keys().collect();
                ids.sort();
                let mut first_err: Option<LspError> = None;
                for id in ids {
                    let def = cfg.servers[id].clone();
                    if self.manager.resolve_binary_quick(&def, &self.manager.cwd).is_none() {
                        continue;
                    }
                    match self.manager.ensure_client(&def, &self.manager.cwd.clone(), None).await {
                        Ok(_) => affected.push(id.clone()),
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                }
                if affected.is_empty() {
                    if let Some(e) = first_err {
                        return Err(e);
                    }
                }
            }
        }
        let running = self.manager.running_handles().await;
        let text = if start {
            format!("Started: {}", if affected.is_empty() { "(none installed)".into() } else { affected.join(", ") })
        } else {
            format!("Stopped servers for: {}", if affected.is_empty() { "all".into() } else { affected.join(", ") })
        };
        Ok(json!({"text": text, "running": running.iter().filter(|h| h.state == "running").count()}))
    }

    fn trust_approve(&self, params: &Value) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let Some(proj) = &cfg.project else {
            return Err(LspError::not_found("no project .pi/lsp.json found for this session cwd"));
        };
        // The shim passes the hash it *showed* the user. Re-read the file and
        // pin only if it still matches — a file swapped between prompt and
        // click must not be trusted under the old confirmation (TOCTOU).
        if let Some(expected) = params.get("sha256").and_then(|v| v.as_str()) {
            if expected != proj.sha256 {
                return Err(LspError::untrusted(format!(
                    "project config changed since prompt (expected sha256 {expected}, current {}); re-confirm required",
                    proj.sha256
                )));
            }
        }
        if let Some(root_s) = params.get("root").and_then(|v| v.as_str()) {
            if paths::canonical(Path::new(root_s)) != proj.root {
                return Err(LspError::untrusted("root parameter does not match the project config root"));
            }
        }
        let (root, config_path, sha) = (proj.root.clone(), proj.config_path.clone(), proj.sha256.clone());
        let mode = params.get("mode").and_then(|v| v.as_str()).unwrap_or("always");
        if mode == "once" {
            self.trust.trust_once(&root, &sha);
        } else {
            self.trust.trust_always(&root, &config_path, &sha)
                .map_err(|e| LspError::io(format!("could not persist trust: {e}")))?;
        }
        // Servers for this root must restart so the newly trusted config
        // (bin/env/settings) takes effect — fingerprinting in ensure_client
        // would also catch it, but explicit is cheaper and clearer.
        let manager = self.manager.clone();
        let root2 = root.clone();
        tokio::spawn(async move { manager.stop_root(&root2).await });
        Ok(json!({"ok": true, "root": root.to_string_lossy(), "mode": mode, "sha256": sha}))
    }

    fn trust_revoke(&self, params: &Value) -> LspResult<Value> {
        let cfg = self.manager.effective_config();
        let root = match params.get("root").and_then(|v| v.as_str()) {
            Some(r) => paths::canonical(Path::new(r)),
            None => cfg.project.as_ref().map(|p| p.root.clone())
                .ok_or_else(|| LspError::not_found("no project config"))?,
        };
        self.trust.untrust(&root).map_err(|e| LspError::io(e))?;
        let manager = self.manager.clone();
        let root2 = root.clone();
        tokio::spawn(async move { manager.stop_root(&root2).await });
        Ok(json!({"ok": true}))
    }

    async fn warmup(&self, params: &Value) -> LspResult<Value> {
        let file = file_param(params)?;
        self.manager.warmup_file(&file).await?;
        Ok(json!({"ok": true}))
    }

    async fn diagnostics_tool(&self, params: &Value) -> LspResult<Value> {
        let file = file_param(params)?;
        let cfg = self.manager.effective_config();
        let abs = abs_file(&self.manager.cwd, &file);
        let uri = paths::to_file_uri(&abs);
        let (def_id, root) = server_for_file(&cfg, &abs, &self.manager.cwd)
            .map(|(d, r)| (d.id.clone(), r))
            .unwrap_or_else(|| ("unknown".to_string(), self.manager.cwd.clone()));
        let mut groups = self.manager.diagnostics.for_file(&uri);
        if groups.is_empty() {
            let text = format!("✅ no diagnostics recorded for {}", abs.display());
            return Ok(json!({"text": text, "details": details_page("diagnostics", &def_id, &root, &abs, vec![], 0, 0, None)}));
        }
        for (_, items) in &mut groups {
            sort_diagnostics(items);
        }
        let mut flat: Vec<Value> = Vec::new();
        for (sid, items) in &groups {
            for it in items {
                let mut it = it.clone();
                if let Some(o) = it.as_object_mut() {
                    o.insert("_server".to_string(), json!(sid));
                }
                flat.push(it);
            }
        }
        flat.sort_by(|a, b| diag_cmp(a, b));
        let page_size = 50usize;
        let (result_id, first) = self.cache.store_first_page(flat.clone(), page_size, "diagnostics", &def_id, &root.to_string_lossy(), &abs.to_string_lossy());
        let total = flat.len();
        let mut text = format!("Diagnostics for {}:\n", rel(&abs, &root));
        text.push_str(&format_diagnostic_lines(&first, &root));
        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
        Ok(json!({"text": text, "details": details_page("diagnostics", &def_id, &root, &abs, first, total, page_size.min(total), result_id)}))
    }

    /// Start the polling watcher exactly once (called from run()).
    fn ensure_watcher(self: &Arc<Self>) {
        if self.watch_started.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let daemon = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                daemon.poll_once().await;
            }
        });
    }

    /// For every document open in a running server, stat the file; when it
    /// changed on disk behind our back, re-sync (didChange/didOpen) so the
    /// server index tracks external edits without a probe request.
    async fn poll_once(&self) {
        let clients = self.manager.running_clients().await;
        if clients.is_empty() {
            return;
        }
        let mut open_uris: Vec<String> = Vec::new();
        for (_sid, _root, client) in &clients {
            for uri in client.open_documents().await {
                open_uris.push(uri);
            }
        }
        // Prune registry entries no longer open anywhere.
        {
            let Ok(mut g) = self.watch.lock() else { return };
            g.retain(|uri, _| open_uris.contains(uri));
        }
        for uri in open_uris {
            let Some(path) = paths::from_file_uri(&uri) else { continue };
            let Ok(md) = std::fs::metadata(&path) else { continue };
            if !md.is_file() {
                continue;
            }
            let mtime_ms = md.modified().ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let len = md.len();
            let changed = {
                let Ok(mut g) = self.watch.lock() else { continue };
                match g.get(&uri) {
                    Some((_, m, l)) => {
                        let c = *m != mtime_ms || *l != len;
                        if c {
                            g.insert(uri.clone(), (path.clone(), mtime_ms, len));
                        }
                        c
                    }
                    None => {
                        g.insert(uri.clone(), (path.clone(), mtime_ms, len));
                        false
                    }
                }
            };
            if changed {
                if let Ok(prep) = self.manager.prepare_file(&path).await {
                    let _ = self.manager.sync_prepared(&prep, true).await;
                }
            }
        }
    }

    /// Merge server-side effects into a fresh diagnostics answer: re-sync
    /// documents the server edited via workspace/applyEdit, and merge
    /// pull-diagnostics (textDocument/diagnostic) when supported.
    async fn enrich_diagnostics(&self, prep: &PreparedFile, file: &Path, mut items: Vec<Value>, started: Instant) -> Vec<Value> {
        for ex in self.manager.drain_apply_log(&prep.root) {
            if let Some(p) = paths::from_file_uri(&ex.uri) {
                if p != *file {
                    if let Ok(p2) = self.manager.prepare_file(&p).await {
                        let _ = self.manager.sync_prepared(&p2, true).await;
                    }
                }
            }
        }
        // Pull diagnostics share the caller's overall ~3s budget with the
        // publish wait that already happened: only ask when time remains.
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let pull_timeout_ms = if elapsed_ms > 2000 { 0 } else { (2500 - elapsed_ms).min(10_000) };
        if pull_timeout_ms >= 300 {
            for it in self.pull_diagnostics(prep, pull_timeout_ms).await {
                if !items.iter().any(|o| diag_same(o, &it)) {
                    items.push(it);
                }
            }
        }
        items
    }

    async fn pull_diagnostics(&self, prep: &PreparedFile, timeout_ms: u64) -> Vec<Value> {
        let caps = prep.client.caps();
        if caps.get("textDocument").and_then(|t| t.get("diagnostic")).is_none() {
            return Vec::new();
        }
        match prep.client.request("textDocument/diagnostic", json!({"textDocument": {"uri": prep.uri}}), timeout_ms).await {
            Ok(resp) => resp.get("items").and_then(|v| v.as_array()).cloned().unwrap_or_default()
                .into_iter().filter_map(normalize_pull_diag).collect(),
            Err(e) => {
                crate::log(&format!("pull diagnostics via {} failed: {e}", prep.def.id));
                Vec::new()
            }
        }
    }

    /// Start a background workspace check unless one is already running
    /// for this (server, root). Result lands in check_cache.
    fn kick_workspace_checker(&self, def: crate::config::EffectiveServer, root: PathBuf) {
        let key = (def.id.clone(), root.clone());
        {
            let Ok(mut g) = self.check_inflight.lock() else { return };
            if !g.insert(key.clone()) {
                return;
            }
        }
        let cache = self.check_cache.clone();
        let inflight = self.check_inflight.clone();
        let manager = self.manager.clone();
        tokio::spawn(async move {
            let res = tokio::time::timeout(Duration::from_secs(30), Self::run_workspace_checker(&manager, &def, &root)).await;
            let lines = match res {
                Ok(Some(lines)) => lines,
                _ => Vec::new(),
            };
            if let Ok(mut g) = cache.lock() {
                if g.len() > 64 {
                    g.clear();
                }
                g.insert(key.clone(), (Instant::now(), lines));
            }
            if let Ok(mut g) = inflight.lock() {
                g.remove(&key);
            }
        });
    }

    /// Spawn the real toolchain checker for the workspace. Returns capped
    /// human-readable error lines; None when no checker maps to the server.
    async fn run_workspace_checker(manager: &Arc<Manager>, def: &crate::config::EffectiveServer, root: &Path) -> Option<Vec<String>> {
        let (bin, args): (PathBuf, Vec<String>) = match def.id.as_str() {
            "rust-analyzer" => (PathBuf::from("cargo"), vec!["check".into(), "--message-format=json".into()]),
            "vtsls" | "typescript-language-server" | "typescript-native" => (PathBuf::from("npx"), vec!["tsc".into(), "--noEmit".into(), "--pretty".into(), "false".into()]),
            "gopls" => (PathBuf::from("go"), vec!["vet".into(), "./...".into()]),
            "pyright" | "basedpyright" => {
                let (path, _) = manager.resolve_binary_quick(def, root)?;
                (path, Vec::new())
            }
            _ => return None,
        };
        let out = tokio::process::Command::new(&bin)
            .args(&args)
            .current_dir(root)
            .env_clear()
            .envs(crate::client::allowed_env())
            .kill_on_drop(true)
            .output()
            .await
            .ok()?;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        let lines: Vec<String> = match def.id.as_str() {
            "rust-analyzer" => {
                let parsed = parse_cargo_messages(&stdout);
                if parsed.is_empty() {
                    stderr.lines().filter(|l| l.contains("error")).take(20).map(|l| l.trim().to_string()).collect()
                } else {
                    parsed
                }
            }
            "vtsls" | "typescript-language-server" | "typescript-native" =>
                stdout.lines().filter(|l| l.contains(": error TS")).take(20).map(|l| l.trim().to_string()).collect(),
            "gopls" =>
                stderr.lines().take(20).map(|l| l.trim().to_string()).filter(|l| !l.is_empty()).collect(),
            _ => stdout.lines().filter(|l| l.contains(": error:")).take(20).map(|l| l.trim().to_string()).collect(),
        };
        Some(lines)
    }

    async fn check_diagnostics(&self, params: &Value) -> LspResult<Value> {
        let started = Instant::now();
        let file = file_param(params)?;
        let cfg = self.manager.effective_config();
        if !cfg.diagnostics.after_write_edit {
            return Ok(json!({"text": "", "details": {"ok": true, "skipped": true}}));
        }
        let wait_ms = params.get("waitMs").and_then(|v| v.as_u64()).map(|n| n.min(30_000));
        let prep = match self.manager.prepare_file(&file).await {
            Ok(p) => p,
            // Unsupported file type (e.g. .txt): auto-diagnostics simply
            // does not apply. This internal method must answer empty-ok
            // instead of an error the shim would warn about on every
            // write/edit of a non-code file.
            Err(e) if e.code == "NOT_FOUND" && e.message.contains("no language server configured") => {
                return Ok(json!({"text": "", "details": {"ok": true, "skipped": true, "reason": "unsupported file type"}}));
            }
            Err(e) => return Err(e),
        };
        let wait_ms = wait_ms.unwrap_or_else(|| prep.def.diagnostics_wait_ms_opt.unwrap_or(cfg.diagnostics.wait_ms));
        let seq_before = self.manager.diag_seq(&prep.def.id, &prep.root, &prep.uri);
        self.manager.sync_prepared(&prep, true).await?;
        let items = self.manager.wait_for_diagnostics(&prep.def.id, &prep.root, &prep.uri, seq_before, wait_ms).await;
        let items = self.enrich_diagnostics(&prep, &file, items, started).await;
        let _ = server_key(&prep.def.id, &prep.root);
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let groups = vec![(prep.def.id.clone(), crate::diagnostics::with_uri(items.clone(), &prep.uri))];
        let block = format_diagnostics_block(&groups, &prep.root, cfg.diagnostics.max_items, cfg.diagnostics.show_clean, Some(&format!("{}: no diagnostics", prep.def.id)));
        // Whole-workspace check via the real toolchain checker. Runs in
        // the BACKGROUND (deduped per server+root, cached 45s): a full
        // `tsc`/`cargo check` can take a minute, and this call must return
        // within the shim's ~3s budget. A fresh cached result is appended;
        // otherwise the checker is kicked and applies to the NEXT check.
        let mut workspace_note: Option<String> = None;
        if cfg.diagnostics.workspace_check && !items.is_empty() {
            let key = (prep.def.id.clone(), prep.root.clone());
            let cached: Option<Vec<String>> = self.check_cache.lock().ok().and_then(|g| {
                g.get(&key).and_then(|(t, lines)| if t.elapsed() < Duration::from_secs(45) { Some(lines.clone()) } else { None })
            });
            match cached {
                Some(lines) => {
                    if !lines.is_empty() {
                        workspace_note = Some(lines.join("\n"));
                    }
                }
                None => self.kick_workspace_checker(prep.def.clone(), prep.root.clone()),
            }
        }
        let mut text = block.unwrap_or_default();
        if let Some(note) = &workspace_note {
            let capped: Vec<&str> = note.lines().take(20).collect();
            if !text.is_empty() {
                text.push('\n');
            }
            text.push_str(&format!("\nWorkspace check ({}):\n{}", prep.def.id, capped.join("\n")));
        }
        Ok(json!({
            "text": text,
            "details": {"ok": true, "serverId": prep.def.id, "rootDir": prep.root.to_string_lossy(), "filePath": prep.uri, "items": items, "workspaceCheck": workspace_note.as_ref().map(|n| json!(n.lines().count())).unwrap_or(Value::Null)},
        }))
    }

    async fn hover(&self, params: &Value) -> LspResult<Value> {
        let (file, line, character) = file_pos_params(params)?;
        let prep = self.manager.prepare_file(&file).await?;
        crate::manager::validate(&prep.text, line, character)?;
        require_capability(&prep.client, "hoverProvider", "hover")?;
        self.manager.sync_prepared(&prep, false).await?;
        let result = prep.client.request("textDocument/hover", json!({
            "textDocument": {"uri": prep.uri},
            "position": {"line": line, "character": character},
        }), NAV_TIMEOUT_MS).await?;
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let markdown = hover_text(&result);
        let text = if markdown.trim().is_empty() {
            "No hover information at this position.".to_string()
        } else {
            markdown
        };
        Ok(json!({
            "text": text,
            "details": {"ok": true, "kind": "hover", "serverId": prep.def.id, "rootDir": prep.root.to_string_lossy(), "filePath": file.to_string_lossy(), "range": result.get("range").cloned()},
        }))
    }

    async fn locations_tool(&self, params: &Value, kind: &str) -> LspResult<Value> {
        let (file, line, character) = file_pos_params(params)?;
        let prep = self.manager.prepare_file(&file).await?;
        crate::manager::validate(&prep.text, line, character)?;
        let (lsp_method, cap) = match kind {
            "definition" => ("textDocument/definition", "definitionProvider"),
            "implementation" => ("textDocument/implementation", "implementationProvider"),
            _ => ("textDocument/references", "referencesProvider"),
        };
        require_capability(&prep.client, cap, kind)?;
        self.manager.sync_prepared(&prep, false).await?;
        let mut p = json!({
            "textDocument": {"uri": prep.uri},
            "position": {"line": line, "character": character},
        });
        if kind == "references" {
            let inc = params.get("includeDeclaration").and_then(|v| v.as_bool()).unwrap_or(false);
            p["context"] = json!({"includeDeclaration": inc});
        }
        let result = prep.client.request(lsp_method, p, NAV_TIMEOUT_MS).await?;
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let mut items = normalize_locations(&result);
        sort_locations(&mut items, &prep.uri);
        let page_size = self.manager.effective_config().pagination.page_size.max(1);
        let (result_id, first) = self.cache.store_first_page(items.clone(), page_size, kind, &prep.def.id, &prep.root.to_string_lossy(), &file.to_string_lossy());
        let total = items.len();
        let title = match kind {
            "definition" => "definitions",
            "implementation" => "implementations",
            _ => "references",
        };
        let mut text = format!("Found {total} {title}.\n\nShowing {}-{} of {total}.\n", if total == 0 { 0 } else { 1 }, first.len());
        text.push_str(&format_location_lines(&first, &prep.root));
        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
        Ok(json!({"text": text.trim_end().to_string(), "details": details_page(kind, &prep.def.id, &prep.root, &file, first, total, first_len_hint(total, page_size), result_id)}))
    }

    /// Re-sync documents touched by an applied edit (best effort).
    async fn resync_executed(&self, executed: &[crate::edits::ExecutedChange]) {
        for ex in executed {
            if let Some(p) = paths::from_file_uri(&ex.uri) {
                if let Ok(prep) = self.manager.prepare_file(&p).await {
                    let _ = self.manager.sync_prepared(&prep, true).await;
                }
            }
            if let Some(old) = &ex.old_uri {
                if let Some(p) = paths::from_file_uri(old) {
                    if let Ok(prep) = self.manager.prepare_file(&p).await {
                        let _ = self.manager.sync_prepared(&prep, true).await;
                    }
                }
            }
        }
    }

    /// Execute one LSP Command, applying a WorkspaceEdit-shaped response.
    /// workDoneToken-carrying commands are refused (no progress plumbing).
    async fn execute_command_apply(
        &self,
        client: &Arc<crate::client::LspClient>,
        command: &Value,
        cap: u64,
        executed: &mut Vec<crate::edits::ExecutedChange>,
    ) -> LspResult<String> {
        let (title, cmd_name, arguments) = match command {
            Value::String(s) => (s.clone(), s.clone(), json!([])),
            Value::Object(_) => {
                if command.get("workDoneToken").is_some() {
                    return Err(LspError::protocol("command carries a workDoneToken; refusing to execute"));
                }
                (
                    command.get("title").and_then(|t| t.as_str()).unwrap_or("").to_string(),
                    command.get("command").and_then(|c| c.as_str()).unwrap_or("").to_string(),
                    command.get("arguments").cloned().unwrap_or(json!([])),
                )
            }
            _ => return Err(LspError::protocol("command is neither a string nor an object")),
        };
        if cmd_name.is_empty() {
            return Err(LspError::protocol("command has no 'command' name"));
        }
        let resp = client.request("workspace/executeCommand", json!({"command": cmd_name, "arguments": arguments}), 30_000).await?;
        if resp.is_object() && (resp.get("changes").is_some() || resp.get("documentChanges").is_some()) {
            crate::edits::apply_workspace_edit(&resp, cap, executed)?;
        }
        Ok(title)
    }

    async fn rename_tool(&self, params: &Value) -> LspResult<Value> {
        let (file, line, character) = file_pos_params(params)?;
        let new_name = params.get("newName").or_else(|| params.get("name")).and_then(|v| v.as_str())
            .ok_or_else(|| LspError::protocol("missing 'newName'"))?.to_string();
        let apply = params.get("apply").and_then(|v| v.as_bool()).unwrap_or(false);
        let prep = self.manager.prepare_file(&file).await?;
        crate::manager::validate(&prep.text, line, character)?;
        require_capability(&prep.client, "renameProvider", "rename")?;
        self.manager.sync_prepared(&prep, false).await?;
        let pp = pos_params(&prep.uri, line, character);
        // prepareRename when the server supports it: null/false = not renameable here.
        let caps = prep.client.caps();
        let prepare_supported = caps.get("renameProvider").and_then(|r| r.get("prepareSupport")).and_then(|v| v.as_bool()).unwrap_or(false);
        if prepare_supported {
            let pr = prep.client.request("textDocument/prepareRename", pp.clone(), NAV_TIMEOUT_MS).await?;
            if pr.is_null() || pr == Value::Bool(false) {
                return Err(LspError::protocol("prepareRename: this position does not reference a renameable symbol"));
            }
        }
        let mut req = pp;
        req["newName"] = json!(new_name);
        let edit = prep.client.request("textDocument/rename", req, 30_000).await?;
        if !edit.is_object() {
            return Err(LspError::protocol("rename returned a non-object WorkspaceEdit"));
        }
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let cap = prep.def.max_file_size_bytes;
        let mut executed: Vec<crate::edits::ExecutedChange> = Vec::new();
        let mut applied = false;
        let mut apply_error: Option<String> = None;
        if apply {
            match crate::edits::apply_workspace_edit(&edit, cap, &mut executed) {
                Ok(()) => {
                    applied = true;
                    self.resync_executed(&executed).await;
                }
                Err(e) => apply_error = Some(e.to_string()),
            }
        }
        let preview = crate::edits::format_workspace_edit(&edit, &prep.root);
        let mut text = if apply {
            if applied {
                format!("Renamed to '{new_name}'. Applied {} change(s).\n\n{preview}", executed.len())
            } else {
                format!("Rename computed but NOT applied ({})\n\n{preview}", apply_error.as_deref().unwrap_or("unknown error"))
            }
        } else {
            format!("Rename preview for '{new_name}' (apply=false; nothing written).\n\n{preview}")
        };
        let executed_json: Vec<Value> = executed.iter().map(|e| json!({"kind": e.kind, "uri": e.uri})).collect();
        Ok(json!({
            "text": text.trim_end().to_string(),
            "details": {
                "ok": true, "kind": "rename", "serverId": prep.def.id, "rootDir": prep.root.to_string_lossy(),
                "filePath": file.to_string_lossy(), "newName": new_name, "applied": applied,
                "applyError": apply_error, "changes": executed_json,
                "edit": if applied { Value::Null } else { edit },
            }
        }))
    }

    async fn code_action_tool(&self, params: &Value) -> LspResult<Value> {
        let (file, line, character) = file_pos_params(params)?;
        let prep = self.manager.prepare_file(&file).await?;
        crate::manager::validate(&prep.text, line, character)?;
        require_capability(&prep.client, "codeActionProvider", "codeAction")?;
        self.manager.sync_prepared(&prep, false).await?;
        let range = params.get("range").cloned().unwrap_or_else(|| json!({
            "start": {"line": line, "character": character},
            "end": {"line": line, "character": character},
        }));
        let (_, recorded) = self.manager.diagnostics.snapshot(&(prep.def.id.clone(), prep.root.clone(), prep.uri.clone()));
        let mut ctx = json!({"diagnostics": recorded});
        if let Some(only) = params.get("only") {
            ctx["only"] = only.clone();
        }
        let resp = prep.client.request("textDocument/codeAction", json!({
            "textDocument": {"uri": prep.uri},
            "range": range,
            "context": ctx,
        }), NAV_TIMEOUT_MS).await?;
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        // Normalize CodeAction | Command union items.
        #[derive(Clone)]
        struct Action { title: String, kind: Option<String>, edit: Option<Value>, command: Option<Value> }
        let mut actions: Vec<Action> = Vec::new();
        for item in resp.as_array().cloned().unwrap_or_default() {
            if let Some(cmd) = item.get("command").and_then(|c| c.as_str()) {
                if item.get("kind").is_none() && item.get("edit").is_none() {
                    actions.push(Action {
                        title: item.get("title").and_then(|t| t.as_str()).unwrap_or(cmd).to_string(),
                        kind: None, edit: None, command: Some(item.clone()),
                    });
                    continue;
                }
            }
            actions.push(Action {
                title: item.get("title").and_then(|t| t.as_str()).unwrap_or("").to_string(),
                kind: item.get("kind").and_then(|k| k.as_str()).map(|s| s.to_string()),
                edit: item.get("edit").cloned(),
                command: item.get("command").cloned(),
            });
        }
        // Resolve unresolved actions when the server supports it.
        let caps = prep.client.caps();
        let resolve_ok = caps.get("codeActionProvider").and_then(|c| c.get("resolveProvider")).and_then(|v| v.as_bool()).unwrap_or(false);
        if resolve_ok {
            let raw_items = resp.as_array().cloned().unwrap_or_default();
            for (i, raw) in raw_items.iter().enumerate() {
                if i >= actions.len() {
                    break;
                }
                if raw.get("data").is_some() && actions[i].edit.is_none() && actions[i].command.is_none() {
                    if let Ok(resolved) = prep.client.request("codeAction/resolve", raw.clone(), NAV_TIMEOUT_MS).await {
                        if let Some(e) = resolved.get("edit").cloned() {
                            actions[i].edit = Some(e);
                        }
                        if let Some(c) = resolved.get("command").cloned() {
                            actions[i].command = Some(c);
                        }
                        if let Some(t) = resolved.get("title").and_then(|v| v.as_str()) {
                            actions[i].title = t.to_string();
                        }
                    }
                }
            }
        }
        let summaries: Vec<Value> = actions.iter().enumerate().map(|(i, a)| json!({
            "index": i, "title": a.title, "kind": a.kind,
            "hasEdit": a.edit.is_some(), "hasCommand": a.command.is_some(),
        })).collect();
        let total = actions.len();
        // Selection: params.action (number index | title substring) or params.index.
        let selector = params.get("action").or_else(|| params.get("index")).cloned();
        let selected: Option<usize> = match &selector {
            Some(Value::Number(n)) => n.as_u64().and_then(|u| usize::try_from(u).ok()),
            Some(Value::String(q)) => {
                let ql = q.to_lowercase();
                actions.iter().position(|a| a.title.to_lowercase().contains(&ql))
            }
            _ => None,
        };
        let cap = prep.def.max_file_size_bytes;
        let mut executed: Vec<crate::edits::ExecutedChange> = Vec::new();
        let mut applied = false;
        let mut selected_title: Option<String> = None;
        let mut errors: Vec<String> = Vec::new();
        if let Some(idx) = selected {
            if idx >= actions.len() {
                return Err(LspError::protocol(format!("action index {idx} out of range ({total} actions)")));
            }
            let action = actions[idx].clone();
            selected_title = Some(action.title.clone());
            if let Some(edit) = &action.edit {
                if let Err(e) = crate::edits::apply_workspace_edit(edit, cap, &mut executed) {
                    errors.push(e.to_string());
                }
            }
            if let Some(cmd) = &action.command {
                match self.execute_command_apply(&prep.client, cmd, cap, &mut executed).await {
                    Ok(_) => {}
                    Err(e) => errors.push(e.to_string()),
                }
            }
            applied = errors.is_empty();
            if applied {
                self.resync_executed(&executed).await;
            }
        }
        let mut text = if let Some(title) = &selected_title {
            if applied {
                format!("Ran code action '{title}'. Applied {} change(s).", executed.len())
            } else {
                format!("Code action '{title}' failed: {}", errors.join("; "))
            }
        } else {
            let mut t = format!("Found {total} code actions");
            for s in &summaries {
                t.push_str(&format!("\n[{}] {} ({}){}", s["index"], s["title"], s["kind"].as_str().unwrap_or("-"), if s["hasEdit"].as_bool().unwrap_or(false) { " [edit]" } else { "" }));
            }
            t.push_str("\nCall again with action=<index or title substring> to run one.");
            t
        };
        let executed_json: Vec<Value> = executed.iter().map(|e| json!({"kind": e.kind, "uri": e.uri})).collect();
        Ok(json!({
            "text": text.trim_end().to_string(),
            "details": {
                "ok": true, "kind": "codeAction", "serverId": prep.def.id, "rootDir": prep.root.to_string_lossy(),
                "filePath": file.to_string_lossy(), "total": total, "actions": summaries,
                "selectedIndex": selected, "selectedTitle": selected_title, "applied": applied,
                "errors": errors, "changes": executed_json,
            }
        }))
    }

    async fn rename_file_tool(&self, params: &Value) -> LspResult<Value> {
        let old_s = params.get("oldPath").or_else(|| params.get("filePath")).or_else(|| params.get("path")).and_then(|v| v.as_str())
            .ok_or_else(|| LspError::protocol("missing 'oldPath'"))?.to_string();
        let new_s = params.get("newPath").and_then(|v| v.as_str())
            .ok_or_else(|| LspError::protocol("missing 'newPath'"))?.to_string();
        let old_abs = abs_file(&self.manager.cwd, Path::new(&old_s));
        let new_abs = if Path::new(&new_s).is_absolute() {
            paths::canonical(Path::new(&new_s))
        } else {
            abs_file(&self.manager.cwd, Path::new(&new_s))
        };
        if old_abs == new_abs {
            return Ok(json!({"text": "Path unchanged.", "details": {"ok": true, "kind": "renameFile", "applied": false, "noop": true}}));
        }
        if !old_abs.exists() {
            return Err(LspError::new("NOT_FOUND", format!("source path does not exist: {}", old_abs.display())));
        }
        let prep = self.manager.prepare_file(&old_abs).await?;
        let old_uri = paths::to_file_uri(&old_abs);
        let new_uri = paths::to_file_uri(&new_abs);
        // willRename fan-out: the file's server plus other running servers
        // on the same root that advertise file operations.
        let mut candidates: Vec<(String, Arc<crate::client::LspClient>)> = vec![(prep.def.id.clone(), prep.client.clone())];
        for (sid, rroot, c) in self.manager.running_clients().await {
            if rroot == prep.root && sid != prep.def.id {
                candidates.push((sid, c));
            }
        }
        let mut edit_values: Vec<Value> = Vec::new();
        for (sid, c) in &candidates {
            let caps = c.caps();
            let Some(fo) = caps.get("fileOperationProvider") else { continue };
            if fo.get("willRename").is_none() && fo.get("rename").is_none() {
                continue;
            }
            match c.request("workspace/willRenameFiles", json!({"files": [{"oldUri": old_uri, "newUri": new_uri}]}), 30_000).await {
                Ok(v) if !v.is_null() => edit_values.push(v),
                Ok(_) => {}
                Err(e) => crate::log(&format!("willRenameFiles via {sid} failed: {e}")),
            }
        }
        let coalesced = crate::edits::coalesce_workspace_edits(&edit_values);
        let ops = crate::edits::plan_document_changes(&coalesced)?;
        let mut pre_ops: Vec<crate::edits::ExecOp> = Vec::new();
        let mut post_ops: Vec<crate::edits::ExecOp> = Vec::new();
        for op in ops {
            match op {
                crate::edits::ExecOp::TextEdits { uri, edits } => {
                    match paths::from_file_uri(&uri) {
                        Some(p) if p.starts_with(&old_abs) => {
                            let remapped = p.strip_prefix(&old_abs).map(|r| new_abs.join(r)).unwrap_or(new_abs.clone());
                            post_ops.push(crate::edits::ExecOp::TextEdits { uri: paths::to_file_uri(&remapped), edits });
                        }
                        _ => pre_ops.push(crate::edits::ExecOp::TextEdits { uri, edits }),
                    }
                }
                other => pre_ops.push(other),
            }
        }
        // Snapshot every pre-rename target for rollback.
        let mut snap_paths: Vec<PathBuf> = Vec::new();
        for op in pre_ops.iter().chain(post_ops.iter()) {
            if let crate::edits::ExecOp::TextEdits { uri, .. } = op {
                if let Some(p) = paths::from_file_uri(uri) {
                    snap_paths.push(p);
                }
            }
        }
        // Post-rename targets live under new_abs now; snapshot their
        // current (pre-move) locations explicitly via old_abs mapping.
        if old_abs.is_file() {
            snap_paths.push(old_abs.clone());
        }
        let snaps = crate::edits::snapshot_files(&snap_paths);
        let cap = prep.def.max_file_size_bytes;
        let mut executed: Vec<crate::edits::ExecutedChange> = Vec::new();
        if let Err(e) = crate::edits::apply_ops(&pre_ops, cap, &mut executed) {
            crate::edits::restore_files(&snaps);
            return Err(e);
        }
        if let Some(parent) = new_abs.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if new_abs.exists() {
            crate::edits::restore_files(&snaps);
            return Err(LspError::protocol(format!("rename target already exists: {}", new_abs.display())));
        }
        if let Err(e) = std::fs::rename(&old_abs, &new_abs) {
            crate::edits::restore_files(&snaps);
            return Err(LspError::io(format!("rename {} -> {}: {e}", old_abs.display(), new_abs.display())));
        }
        if let Err(e) = crate::edits::apply_ops(&post_ops, cap, &mut executed) {
            let _ = std::fs::rename(&new_abs, &old_abs);
            crate::edits::restore_files(&snaps);
            return Err(e);
        }
        executed.push(crate::edits::ExecutedChange { kind: "rename", uri: new_uri.clone(), old_uri: Some(old_uri.clone()) });
        // didRename notifications (best effort).
        for (_sid, c) in &candidates {
            let _ = c.notify("workspace/didRenameFiles", json!({"files": [{"oldUri": old_uri, "newUri": new_uri}]})).await;
        }
        self.resync_executed(&executed).await;
        if let Ok(p2) = self.manager.prepare_file(&new_abs).await {
            let _ = self.manager.sync_prepared(&p2, false).await;
        }
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let preview = crate::edits::format_workspace_edit(&coalesced, &prep.root);
        let mut text = format!("Renamed {} -> {}\n", old_abs.display(), new_abs.display());
        if executed.len() > 1 {
            text.push_str(&format!("\n{preview}"));
        }
        let executed_json: Vec<Value> = executed.iter().map(|e| json!({"kind": e.kind, "uri": e.uri, "oldUri": e.old_uri})).collect();
        Ok(json!({
            "text": text.trim_end().to_string(),
            "details": {
                "ok": true, "kind": "renameFile", "serverId": prep.def.id, "rootDir": prep.root.to_string_lossy(),
                "oldPath": old_abs.to_string_lossy(), "newPath": new_abs.to_string_lossy(),
                "applied": true, "changes": executed_json,
            }
        }))
    }

    async fn raw_request(&self, params: &Value) -> LspResult<Value> {
        let method = params.get("method").and_then(|v| v.as_str())
            .ok_or_else(|| LspError::protocol("missing 'method'"))?.to_string();
        if method.starts_with("$/") || method == "shutdown" || method == "exit" || method == "initialize" || method == "initialized" {
            return Err(LspError::protocol(format!("method '{method}' is not allowed via the raw request tool")));
        }
        let timeout_ms = params.get("timeoutMs").and_then(|v| v.as_u64()).map(|n| n.clamp(1_000, 120_000)).unwrap_or(30_000);
        let mut req_params = params.get("params").cloned().unwrap_or(json!({}));
        let explicit_server = params.get("serverId").and_then(|v| v.as_str()).map(|s| s.to_string());
        let (client, server_id) = if let Some(fp) = params.get("filePath").or_else(|| params.get("file")).and_then(|v| v.as_str()) {
            let file = abs_file(&self.manager.cwd, Path::new(fp));
            let prep = self.manager.prepare_file(&file).await?;
            if let Some(want) = &explicit_server {
                if want != &prep.def.id {
                    return Err(LspError::unsupported(format!("raw request serverId '{}' does not match file server '{}'; omit filePath to target a server directly", want, prep.def.id)));
                }
            }
            self.manager.sync_prepared(&prep, false).await?;
            if method.starts_with("textDocument/") && req_params.get("textDocument").is_none() {
                req_params["textDocument"] = json!({"uri": prep.uri});
            }
            if req_params.get("position").is_none() {
                if let (Some(l), Some(c)) = (params.get("line").and_then(|v| v.as_u64()), params.get("character").and_then(|v| v.as_u64())) {
                    req_params["position"] = json!({"line": l, "character": c});
                }
            }
            (prep.client.clone(), prep.def.id.clone())
        } else if let Some(sid) = explicit_server {
            let cfg = self.manager.effective_config();
            let def = cfg.servers.get(&sid).cloned()
                .ok_or_else(|| LspError::new("NOT_FOUND", format!("unknown server '{sid}'")))?;
            let root = params.get("root").and_then(|v| v.as_str()).map(|r| abs_file(&self.manager.cwd, Path::new(r)))
                .unwrap_or_else(|| paths::canonical(&self.manager.cwd));
            let c = self.manager.ensure_client(&def, &root, None).await?;
            (c, sid)
        } else {
            return Err(LspError::protocol("raw request needs filePath (with optional serverId) or serverId (+ optional root)"));
        };
        let result = client.request(&method, req_params, timeout_ms).await?;
        let pretty = serde_json::to_string_pretty(&result).unwrap_or_default();
        let truncated: String = pretty.chars().take(8000).collect();
        let mut text = format!("{method} via {server_id}:\n{truncated}");
        if pretty.chars().count() > 8000 {
            text.push_str("\n(truncated to 8000 chars)");
        }
        Ok(json!({
            "text": text,
            "details": {"ok": true, "kind": "rawRequest", "method": method, "serverId": server_id, "result": result},
        }))
    }

    async fn capabilities_tool(&self, params: &Value) -> LspResult<Value> {
        let (client, server_id) = if let Some(fp) = params.get("filePath").or_else(|| params.get("file")).and_then(|v| v.as_str()) {
            let file = abs_file(&self.manager.cwd, Path::new(fp));
            let prep = self.manager.prepare_file(&file).await?;
            (prep.client.clone(), prep.def.id.clone())
        } else if let Some(sid) = params.get("serverId").and_then(|v| v.as_str()) {
            let root = params.get("root").and_then(|v| v.as_str()).map(|r| abs_file(&self.manager.cwd, Path::new(r)))
                .unwrap_or_else(|| paths::canonical(&self.manager.cwd));
            match self.manager.client_for(sid, &root).await {
                Some(c) => (c, sid.to_string()),
                None => return Err(LspError::server_not_ready(format!("server '{sid}' is not running; capabilities are only available for a live server (call an LSP tool first)"))),
            }
        } else {
            return Err(LspError::protocol("capabilities needs filePath or serverId"));
        };
        let server_caps = client.caps();
        let keys: Vec<String> = server_caps.as_object().map(|o| o.keys().cloned().collect()).unwrap_or_default();
        let text = format!(
            "{server_id} capabilities ({} top-level): {}",
            keys.len(), keys.join(", ")
        );
        Ok(json!({
            "text": text,
            "details": {
                "ok": true, "kind": "capabilities", "serverId": server_id,
                "serverInfo": client.server_info(),
                "serverCapabilities": server_caps,
                "clientCapabilities": client.client_capabilities(),
            }
        }))
    }

    async fn document_symbols(&self, params: &Value) -> LspResult<Value> {
        let file = file_param(params)?;
        let prep = self.manager.prepare_file(&file).await?;
        require_capability(&prep.client, "documentSymbolProvider", "document symbols")?;
        self.manager.sync_prepared(&prep, false).await?;
        let result = prep.client.request("textDocument/documentSymbol", json!({
            "textDocument": {"uri": prep.uri},
        }), NAV_TIMEOUT_MS).await?;
        self.manager.note_request(&server_key(&prep.def.id, &prep.root)).await;
        let mut flat = Vec::new();
        flatten_doc_symbols(&result, &prep.uri, 0, &mut flat);
        let page_size = 80usize;
        let (result_id, first) = self.cache.store_first_page(flat.clone(), page_size, "documentSymbols", &prep.def.id, &prep.root.to_string_lossy(), &file.to_string_lossy());
        let total = flat.len();
        let mut text = format!("{} symbols in {}:\n\n", total, rel(&file, &prep.root));
        text.push_str(&format_symbol_lines(&first));
        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
        Ok(json!({"text": text.trim_end().to_string(), "details": details_page("documentSymbols", &prep.def.id, &prep.root, &file, first, total, first_len_hint(total, page_size), result_id)}))
    }

    async fn workspace_symbols(&self, params: &Value) -> LspResult<Value> {
        let query = params.get("query").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let cfg = self.manager.effective_config();
        let mut all: Vec<Value> = Vec::new();
        let mut used_server = String::new();
        let mut root_used = self.manager.cwd.clone();
        if let Some(sid) = params.get("serverId").and_then(|v| v.as_str()) {
            let def = cfg.servers.get(sid).ok_or_else(|| LspError::not_found(format!("unknown server '{sid}'")))?.clone();
            require_capability_name(&def)?;
            let client = self.manager.ensure_client(&def, &self.manager.cwd.clone(), None).await?;
            if !client.capability("workspaceSymbolProvider") {
                return Err(LspError::unsupported(format!("server '{sid}' does not support workspace symbols")));
            }
            used_server = def.id.clone();
            let result = client.request("workspace/symbol", json!({"query": query}), WS_TIMEOUT_MS).await?;
            all = normalize_workspace_symbols(&result);
        } else {
            // Only already-running servers (lazy: never wake a server for a global search).
            for h in self.manager.running_handles().await {
                if h.state != "running" {
                    continue;
                }
                let def = match cfg.servers.get(&h.key.0) {
                    Some(d) => d.clone(),
                    None => continue,
                };
                let client = match self.manager.ensure_client(&def, &h.key.1, None).await {
                    Ok(c) => c,
                    Err(_) => continue,
                };
                if !client.capability("workspaceSymbolProvider") {
                    continue;
                }
                used_server = def.id.clone();
                root_used = h.key.1.clone();
                if let Ok(result) = client.request("workspace/symbol", json!({"query": query}), WS_TIMEOUT_MS).await {
                    all.extend(normalize_workspace_symbols(&result));
                }
            }
            if used_server.is_empty() {
                return Err(LspError::server_not_ready("no running language servers; call a file-scoped LSP tool first or pass serverId".to_string()));
            }
        }
        sort_workspace_symbols(&mut all, &query);
        let page_size = 50usize;
        let (result_id, first) = self.cache.store_first_page(all.clone(), page_size, "workspaceSymbols", &used_server, &root_used.to_string_lossy(), "");
        let total = all.len();
        let mut text = format!("Found {total} workspace symbols matching \"{query}\".\n\nShowing {}-{} of {total}.\n", if total == 0 { 0 } else { 1 }, first.len());
        text.push_str(&format_symbol_lines(&first));
        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
        Ok(json!({"text": text.trim_end().to_string(), "details": details_page("workspaceSymbols", &used_server, &root_used, Path::new(""), first, total, first_len_hint(total, page_size), result_id)}))
    }


    /// Unified intent-routed code search. Exactly one route runs per call:
    /// LSP (definition/references/implementations) or bounded text search.
    /// An LSP empty result or error falls back to *labeled* text matches —
    /// never merged with LSP results, never masked as an LSP success.
    async fn code_search(&self, params: &Value) -> LspResult<Value> {
        let query = params.get("query").and_then(|v| v.as_str())
            .map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
            .ok_or_else(|| LspError::protocol("missing 'query' parameter"))?;
        let mode = params.get("mode").and_then(|v| v.as_str()).unwrap_or("auto");
        if !matches!(mode, "auto" | "definition" | "references" | "implementations" | "implementation" | "text") {
            return Err(LspError::protocol(format!("invalid mode '{mode}'")));
        }
        let opt_file = params.get("file").or_else(|| params.get("filePath")).or_else(|| params.get("path"))
            .and_then(|v| v.as_str()).map(PathBuf::from);
        let opt_line = params.get("line").and_then(|v| v.as_u64());
        let opt_char = params.get("character").and_then(|v| v.as_u64());
        if opt_line.is_some() != opt_char.is_some() {
            return Err(LspError::protocol("line and character must be given together"));
        }
        let server_id_req = params.get("serverId").and_then(|v| v.as_str()).map(str::to_string);
        let text_root = params.get("scopePath").and_then(|v| v.as_str())
            .map(|s| { let p = PathBuf::from(s); if p.is_absolute() { p } else { self.manager.cwd.join(p) } })
            .or_else(|| opt_file.as_ref().map(|f| {
                // Anchor on the file's project root so text search (and its
                // fallback) covers the right tree even when the session cwd
                // is somewhere else entirely.
                let abs = abs_file(&self.manager.cwd, f);
                let dir = abs.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| self.manager.cwd.clone());
                const MARKERS: &[&str] = &[".git", "Cargo.toml", "package.json", "pyproject.toml", "pyrightconfig.json", "go.mod", "pom.xml", "build.gradle", "tsconfig.json", "composer.json"];
                paths::find_project_root(&dir, MARKERS).unwrap_or(dir)
            }))
            .unwrap_or_else(|| self.manager.cwd.clone());
        let include_decl_param = params.get("includeDeclaration").and_then(|v| v.as_bool());
        let (resolved, identifier, fallback_query) = crate::search::classify(&query, mode);
        let resolved_name = resolved.mode_name().to_string();
        let cfg = self.manager.effective_config();

        // Pure text route: no server is started for literal text.
        if resolved == crate::search::Resolved::Text {
            let items = self.run_text_search(&text_root, &query, false).await;
            return self.code_search_text_result(items, &text_root, &query, &identifier, &resolved_name,
                "[route: text]", json!({"state": "not_applicable"}), json!({"used": false}), false, 0);
        }

        let kind = resolved.locations_kind().unwrap();
        let include_decl = match &resolved {
            crate::search::Resolved::References { include_declaration } => include_decl_param.unwrap_or(*include_declaration),
            _ => false,
        };
        let mut server_known = String::new();
        let mut ambiguous = false;
        let mut candidates = 0usize;
        let mut lsp_result: Option<Value> = None;
        let mut lsp_error: Option<LspError> = None;
        let mut lsp_empty = false;
        let mut lsp_symbol_not_found = false;
        let mut lsp_skipped = false;
        let cold_deadline = Instant::now() + Duration::from_millis(COLD_BUDGET_MS);
        let mut empty_root = text_root.clone();

        if let (Some(file), Some(line), Some(ch)) = (&opt_file, opt_line, opt_char) {
            // Direct positional request: the model named the exact spot.
            let p2 = json!({"file": file, "line": line, "character": ch, "includeDeclaration": include_decl});
            match self.locations_tool(&p2, kind).await {
                Ok(res) => {
                    if res.get("details").and_then(|d| d.get("total")).and_then(|t| t.as_u64()).unwrap_or(0) == 0 {
                        server_known = res.get("details").and_then(|d| d.get("serverId")).and_then(|v| v.as_str()).unwrap_or("").to_string();
                        empty_root = res.get("details").and_then(|d| d.get("rootDir")).and_then(|v| v.as_str()).map(PathBuf::from).unwrap_or_else(|| text_root.clone());
                        lsp_empty = true;
                    } else {
                        server_known = res.get("details").and_then(|d| d.get("serverId")).and_then(|v| v.as_str()).unwrap_or("").to_string();
                        lsp_result = Some(res);
                    }
                }
                Err(e) => lsp_error = Some(e),
            }
        } else if identifier.is_none() {
            lsp_skipped = true;
        } else {
            let ident = identifier.clone().unwrap();
            match self.resolve_symbol_by_name(&ident, server_id_req.as_deref(), opt_file.as_deref(), cold_deadline).await {
                Err(e) => lsp_error = Some(e),
                Ok((cands, server, root)) => {
                    server_known = server.clone();
                    candidates = cands.len();
                    if cands.is_empty() {
                        empty_root = root.clone();
                        lsp_symbol_not_found = true;
                    } else if kind == "definition" {
                        // Workspace-symbol locations already ARE the definitions.
                        let mut items = cands.clone();
                        for it in &mut items {
                            it["source"] = json!("lsp:definition");
                        }
                        let page_size = cfg.pagination.page_size.max(1);
                        let total = items.len();
                        let (result_id, first) = self.cache.store_first_page(items.clone(), page_size, "definition", &server, &root.to_string_lossy(), "");
                        let mut text = format!("Found {total} definitions.\n\nShowing {}-{} of {total}.\n", if total == 0 { 0 } else { 1 }, first.len());
                        text.push_str(&format_location_lines(&first, &root));
                        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
                        let details = details_page("definition", &server, &root, Path::new(""), first, total, first_len_hint(total, page_size), result_id);
                        lsp_result = Some(json!({"text": text.trim_end().to_string(), "details": details}));
                    } else if cands.len() > 1 {
                        // Ambiguous by-name lookup: LSP navigation needs an exact
                        // position, and guessing a candidate would silently answer
                        // for the wrong symbol. Return the candidates; the caller
                        // re-runs with filePath+line+column of the intended one.
                        let total = cands.len();
                        let mut items = cands.clone();
                        for it in &mut items {
                            it["source"] = json!("lsp:workspaceSymbol");
                        }
                        let page_size = cfg.pagination.page_size.max(1);
                        let (result_id, first) = self.cache.store_first_page(items.clone(), page_size, "workspaceSymbols", &server, &root.to_string_lossy(), "");
                        let mut text = format!("[route: lsp/{kind} via {server}] {total} candidates named \"{ident}\" — ambiguous, choosing none. Re-run code_search with filePath + line + column of the candidate you mean:\n\nShowing {}-{} of {total}.\n", if total == 0 { 0 } else { 1 }, first.len());
                        text.push_str(&format_symbol_lines(&first));
                        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
                        let mut details = details_page("codeSearch", &server, &root, Path::new(""), first, total, first_len_hint(total, page_size), result_id);
                        if let Some(obj) = details.as_object_mut() {
                            obj.insert("route".to_string(), json!("lsp"));
                            obj.insert("resolvedMode".to_string(), json!(resolved_name));
                            obj.insert("query".to_string(), json!(query));
                            obj.insert("identifier".to_string(), json!(ident));
                            obj.insert("serverId".to_string(), json!(server));
                            obj.insert("lspStatus".to_string(), json!({"state": "ambiguous", "serverId": server}));
                            obj.insert("fallback".to_string(), json!({"used": false}));
                            obj.insert("ambiguous".to_string(), json!(true));
                            obj.insert("candidates".to_string(), json!(total));
                        }
                        return Ok(json!({"text": text.trim_end().to_string(), "details": details}));
                    } else {
                        let first = &cands[0];
                        let uri = first.get("uri").and_then(|u| u.as_str()).unwrap_or("");
                        let (line, ch) = match candidate_pos(first) {
                            Some((l, c)) => (Some(l), Some(c)),
                            None => (None, None),
                        };
                        match (paths::from_file_uri(uri), line, ch) {
                            (Some(fpath), Some(line), Some(ch)) => {
                                let p2 = json!({"file": fpath, "line": line, "character": ch, "includeDeclaration": include_decl});
                                match self.locations_tool(&p2, kind).await {
                                    Ok(first) if total_of(&first) == 0 => {
                                        // Cold-start backoff: a freshly spawned server
                                        // may not have indexed the synced document yet.
                                        // Re-ask with growing pauses until the server
                                        // signals readiness or the budget runs out;
                                        // only then is empty a genuine answer.
                                        let mut step = 0usize;
                                        let mut current = first;
                                        while total_of(&current) == 0 {
                                            let ready = self.manager.index_ready(&server, &root).await.unwrap_or(false);
                                            if ready || !cold_sleep(&mut step, cold_deadline).await {
                                                break;
                                            }
                                            match self.locations_tool(&p2, kind).await {
                                                Ok(r2) if total_of(&r2) > 0 => {
                                                    server_known = r2.get("details").and_then(|d| d.get("serverId")).and_then(|v| v.as_str()).unwrap_or(&server).to_string();
                                                    lsp_result = Some(r2);
                                                    break;
                                                }
                                                Ok(r2) => current = r2,
                                                Err(e) => {
                                                    lsp_error = Some(e);
                                                    break;
                                                }
                                            }
                                        }
                                        if lsp_result.is_none() && lsp_error.is_none() {
                                            lsp_empty = true;
                                        }
                                    }
                                    Ok(res) => {
                                        server_known = res.get("details").and_then(|d| d.get("serverId")).and_then(|v| v.as_str()).unwrap_or(&server).to_string();
                                        lsp_result = Some(res);
                                    }
                                    Err(e) => lsp_error = Some(e),
                                }
                                }
                            _ => lsp_empty = true,
                        }
                    }
                }
            }
        }

        if let Some(res) = lsp_result {
            let mut details = res.get("details").cloned().unwrap_or(json!({}));
            let source_tag = format!("lsp:{kind}");
            if let Some(items) = details.get_mut("items").and_then(|v| v.as_array_mut()) {
                for it in items.iter_mut() {
                    it["source"] = json!(source_tag);
                }
            }
            if let Some(obj) = details.as_object_mut() {
                obj.insert("kind".to_string(), json!("codeSearch"));
                obj.insert("route".to_string(), json!("lsp"));
                obj.insert("resolvedMode".to_string(), json!(resolved_name));
                obj.insert("query".to_string(), json!(query));
                obj.insert("identifier".to_string(), identifier.as_ref().map(|i| json!(i)).unwrap_or(Value::Null));
                obj.insert("serverId".to_string(), json!(server_known));
                obj.insert("lspStatus".to_string(), json!({"state": "ok", "serverId": server_known}));
                obj.insert("fallback".to_string(), json!({"used": false}));
                obj.insert("ambiguous".to_string(), json!(ambiguous));
                obj.insert("candidates".to_string(), json!(candidates));
            }
            let header = format!("[route: lsp/{kind} via {server_known}] ");
            let body = res.get("text").and_then(|t| t.as_str()).unwrap_or("");
            return Ok(json!({"text": format!("{header}{body}"), "details": details}));
        }

        // Empty LSP result is a valid answer, not a failure: return it as-is
        // (state=empty) and do NOT run text search behind the caller's back.
        if lsp_empty || lsp_symbol_not_found {
            let file_for_details = opt_file.clone().unwrap_or_default();
            let mut details = details_page("codeSearch", &server_known, &empty_root, &file_for_details, vec![], 0, 0, None);
            let shown_name = identifier.clone().unwrap_or_else(|| query.clone());
            if let Some(obj) = details.as_object_mut() {
                obj.insert("route".to_string(), json!("lsp"));
                obj.insert("resolvedMode".to_string(), json!(resolved_name));
                obj.insert("query".to_string(), json!(query));
                obj.insert("identifier".to_string(), identifier.as_ref().map(|i| json!(i)).unwrap_or(Value::Null));
                obj.insert("serverId".to_string(), json!(server_known));
                obj.insert("lspStatus".to_string(), json!({"state": if lsp_symbol_not_found { "symbol_not_found" } else { "empty" }, "serverId": server_known}));
                obj.insert("fallback".to_string(), json!({"used": false}));
                obj.insert("ambiguous".to_string(), json!(false));
                obj.insert("candidates".to_string(), json!(candidates));
            }
            let text = if lsp_symbol_not_found {
                format!("[route: lsp/{kind} via {server_known}] Found 0 {kind} results for \"{shown_name}\" (symbol_not_found — no exact workspace-symbol candidate; empty result from LSP, a valid answer, not an error; no text fallback was run).")
            } else {
                format!("[route: lsp/{kind} via {server_known}] Found 0 {kind} results for \"{shown_name}\" (empty result from LSP — a valid answer, not an error; no text fallback was run).")
            };
            return Ok(json!({"text": text, "details": details}));
        }

        // Real LSP errors (timeout/crash/protocol/invalid position) and
        // caller NOT_FOUNDs (unknown server, missing file) propagate
        // honestly. Only *unavailable* LSP (not installed, not ready within
        // the cold-start budget, no server for the file, capability
        // missing) may fall back to labeled text. Symbol absence never
        // reaches here: it returned above as symbol_not_found/empty.
        if !lsp_skipped {
            if let Some(e) = &lsp_error {
                if is_caller_not_found(e) || fallback_state(e.code).is_none() {
                    return Err(lsp_error.take().unwrap());
                }
            }
        }

        // LSP unavailable (or no identifier extracted): labeled text fallback.
        let (_state, lsp_status, fallback, header) = if lsp_skipped {
            (
                "skipped",
                json!({"state": "skipped", "serverId": server_known, "message": "no identifier could be extracted from the query"}),
                json!({"used": true, "reason": "no_identifier"}),
                "[fallback: text — no identifier could be extracted from the query; matches are unverified text hits]".to_string(),
            )
        } else {
            let e = match &lsp_error {
                Some(e) => e,
                None => return Err(LspError::protocol("code_search: internal outcome without error, result, or empty marker")),
            };
            let st = fallback_state(e.code).unwrap_or("unavailable");
            let code = e.code.to_string();
            let message = e.message.clone();
            (
                st,
                json!({"state": st, "code": code, "message": message, "serverId": server_known}),
                json!({"used": true, "reason": code.clone()}),
                format!("[fallback: text — LSP unavailable ({st}): {code} {message}; matches are unverified text hits]"),
            )
        };
        let needle = identifier.clone().unwrap_or_else(|| fallback_query.clone());
        let items = self.run_text_search(&text_root, &needle, identifier.is_some()).await;
        self.code_search_text_result(items, &text_root, &query, &identifier, &resolved_name,
            &header, lsp_status, fallback, ambiguous, candidates)
    }

    async fn run_text_search(&self, root: &Path, needle: &str, whole_word: bool) -> Vec<Value> {
        let root = root.to_path_buf();
        let needle = needle.to_string();
        tokio::task::spawn_blocking(move || crate::search::text_search(&root, &needle, whole_word))
            .await
            .unwrap_or_default()
    }

    /// Build a paginated text-route (or fallback) codeSearch response.
    #[allow(clippy::too_many_arguments)]
    fn code_search_text_result(
        &self,
        items: Vec<Value>,
        root: &Path,
        query: &str,
        identifier: &Option<String>,
        resolved_name: &str,
        header: &str,
        lsp_status: Value,
        fallback: Value,
        ambiguous: bool,
        candidates: usize,
    ) -> LspResult<Value> {
        let page_size = self.manager.effective_config().pagination.page_size.max(1);
        let total = items.len();
        let (result_id, first) = self.cache.store_first_page(items.clone(), page_size, "codeSearchText", "", &root.to_string_lossy(), "");
        let mut text = format!("{header}\nFound {total} text matches for \"{query}\".\n\nShowing {}-{} of {total}.\n", if total == 0 { 0 } else { 1 }, first.len());
        text.push_str(&format_text_lines(&first, root));
        text.push_str(&page_footer(first.len(), total, result_id.as_deref()));
        let mut details = details_page("codeSearch", "", root, Path::new(""), first, total, first_len_hint(total, page_size), result_id);
        if let Some(obj) = details.as_object_mut() {
            obj.insert("route".to_string(), json!(if fallback.get("used").and_then(|v| v.as_bool()).unwrap_or(false) { "fallback_text" } else { "text" }));
            obj.insert("resolvedMode".to_string(), json!(resolved_name));
            obj.insert("query".to_string(), json!(query));
            obj.insert("identifier".to_string(), identifier.as_ref().map(|i| json!(i)).unwrap_or(Value::Null));
            obj.insert("serverId".to_string(), json!(""));
            obj.insert("lspStatus".to_string(), lsp_status);
            obj.insert("fallback".to_string(), fallback);
            obj.insert("ambiguous".to_string(), json!(ambiguous));
            obj.insert("candidates".to_string(), json!(candidates));
        }
        Ok(json!({"text": text.trim_end().to_string(), "details": details}))
    }

    /// workspace/symbol with one cold-start retry: a freshly spawned server
    /// that just received didOpen may not have indexed the document yet and
    /// answers empty; a short wait + one retry avoids a false "empty".
    async fn workspace_symbol_query(&self, client: &crate::client::LspClient, identifier: &str, deadline: Instant) -> LspResult<Vec<Value>> {
        let result = client.request("workspace/symbol", json!({"query": identifier}), WS_TIMEOUT_MS).await?;
        let mut items = normalize_workspace_symbols(&result);
        let mut step = 0usize;
        while items.is_empty() && !client.index_ready() {
            if !cold_sleep(&mut step, deadline).await {
                break;
            }
            let result = client.request("workspace/symbol", json!({"query": identifier}), WS_TIMEOUT_MS).await?;
            items = normalize_workspace_symbols(&result);
        }
        Ok(items)
    }

    /// Resolve a symbol name to candidate locations via workspace symbols.
    /// Never spawns a server for a bare name (no serverId, no anchor file):
    /// only already-running servers are asked. Returns exact-name matches
    /// (case-insensitive fallback) that carry a usable range.
    async fn resolve_symbol_by_name(&self, identifier: &str, server_id: Option<&str>, anchor: Option<&Path>, deadline: Instant) -> LspResult<(Vec<Value>, String, PathBuf)> {
        let cfg = self.manager.effective_config();
        let mut all: Vec<Value> = Vec::new();
        let mut used_server = String::new();
        let mut root_used = self.manager.cwd.clone();
        if let Some(sid) = server_id {
            let def = cfg.servers.get(sid).ok_or_else(|| LspError::not_found(format!("unknown server '{sid}'")))?.clone();
            require_capability_name(&def)?;
            let client = self.manager.ensure_client(&def, &self.manager.cwd.clone(), None).await?;
            if !client.capability("workspaceSymbolProvider") {
                return Err(LspError::unsupported(format!("server '{sid}' does not support workspace symbols")));
            }
            used_server = def.id.clone();
            all = self.workspace_symbol_query(&client, identifier, deadline).await?;
        } else if let Some(file) = anchor {
            let prep = self.manager.prepare_file(file).await?;
            if !prep.client.capability("workspaceSymbolProvider") {
                return Err(LspError::unsupported(format!("server '{}' does not support workspace symbols", prep.def.id)));
            }
            // Sync so the anchor document is indexed/open for the query.
            self.manager.sync_prepared(&prep, false).await?;
            used_server = prep.def.id.clone();
            root_used = prep.root.clone();
            all = self.workspace_symbol_query(&prep.client, identifier, deadline).await?;
        } else {
            let mut any_running = false;
            let mut last_err: Option<LspError> = None;
            for h in self.manager.running_handles().await {
                if h.state != "running" {
                    continue;
                }
                any_running = true;
                let def = match cfg.servers.get(&h.key.0) {
                    Some(d) => d.clone(),
                    None => continue,
                };
                let client = match self.manager.ensure_client(&def, &h.key.1, None).await {
                    Ok(c) => c,
                    Err(e) => { last_err = Some(e); continue; }
                };
                if !client.capability("workspaceSymbolProvider") {
                    continue;
                }
                match self.workspace_symbol_query(&client, identifier, deadline).await {
                    Ok(items) => {
                        used_server = def.id.clone();
                        root_used = h.key.1.clone();
                        all.extend(items);
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if used_server.is_empty() {
                return Err(match last_err {
                    Some(e) => e,
                    None if any_running => LspError::server_not_ready("no running language server supports workspace symbols".to_string()),
                    None => LspError::server_not_ready("no running language servers; pass filePath/serverId or call a file-scoped LSP tool first".to_string()),
                });
            }
        }
        sort_workspace_symbols(&mut all, identifier);
        let positionable = |it: &Value| candidate_pos(it).is_some();
        let name_of = |it: &Value| it.get("name").and_then(|n| n.as_str()).unwrap_or("").to_string();
        let mut chosen: Vec<Value> = all.iter().filter(|it| positionable(it) && name_of(it) == identifier).cloned().collect();
        if chosen.is_empty() {
            chosen = all.iter().filter(|it| positionable(it) && name_of(it).eq_ignore_ascii_case(identifier)).cloned().collect();
        }
        chosen.truncate(50);
        // Dedupe identical (name, uri, line, character) candidates — some
        // servers report the same symbol twice.
        let mut seen = std::collections::HashSet::new();
        chosen.retain(|it| {
            let key = (
                name_of(it),
                it.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
                candidate_pos(it).map(|(l, _)| l),
                candidate_pos(it).map(|(_, c)| c),
            );
            seen.insert(key)
        });
        Ok((chosen, used_server, root_used))
    }

    async fn more(&self, params: &Value) -> LspResult<Value> {
        let id = params.get("resultId").and_then(|v| v.as_str()).unwrap_or("");
        if id.is_empty() || !id.starts_with("lspres_") {
            return Err(LspError::invalid_result_id(format!("invalid resultId '{id}'")));
        }
        let page = match self.cache.next_page(id) {
            Ok(Some(p)) => p,
            Ok(None) => {
                return Ok(json!({
                    "text": "No more results.",
                    "details": {"ok": true, "kind": "more", "done": true, "items": [], "total": 0, "shown": 0},
                }));
            }
            Err(()) => return Err(LspError::invalid_result_id("resultId not found or expired; re-run the original query")),
        };
        let kind = page.get("kind").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let root = PathBuf::from(page.get("rootDir").and_then(|v| v.as_str()).unwrap_or(""));
        let items = page.get("items").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let total = page.get("total").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let range = page.get("page").cloned().unwrap_or(json!(null));
        let start = range.get("start").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let end = range.get("end").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let result_id = page.get("resultId").and_then(|v| v.as_str()).map(|s| s.to_string());
        let body = match kind.as_str() {
            "diagnostics" => format_diagnostic_lines(&items, &root),
            "documentSymbols" | "workspaceSymbols" => format_symbol_lines(&items),
            "codeSearchText" => format_text_lines(&items, &root),
            _ => format_location_lines(&items, &root),
        };
        let mut text = format!("Showing {start}-{end} of {total}.\n\n{body}");
        text.push_str(&page_footer(items.len(), total, result_id.as_deref()));
        let mut details = page.clone();
        if let Some(d) = details.as_object_mut() {
            d.insert("ok".to_string(), json!(true));
        }
        Ok(json!({"text": text.trim_end().to_string(), "details": details}))
    }
}

fn installer_kind_name(spec: &crate::catalog::InstallSpec) -> &'static str {
    match &spec.kind {
        crate::catalog::InstallerKind::Npm { .. } => "npm",
        crate::catalog::InstallerKind::Go { .. } => "go",
        crate::catalog::InstallerKind::Github { .. } => "github",
        crate::catalog::InstallerKind::System { .. } => "system",
    }
}

fn require_capability_name(def: &crate::config::EffectiveServer) -> LspResult<()> {
    let _ = def;
    Ok(())
}

fn require_capability(client: &crate::client::LspClient, field: &str, what: &str) -> LspResult<()> {
    if !client.capability(field) {
        return Err(LspError::unsupported(format!("server '{}' does not support {what} ({field} not advertised)", client.server_id)));
    }
    Ok(())
}

/// Extract a plausible version string from `--version` output.
///
/// Some LSP binaries (e.g. pyright-langserver) treat `--version` as an LSP
/// invocation, print errors like "Connection input stream is not set. Use
/// '--stdio' ..." to stderr and exit non-zero. Surfacing that as the
/// "version" in `doctor` is misleading, so we only accept lines containing
/// a digit.digit version shape, and we only consult stderr on success.
fn extract_version(text: &str) -> Option<String> {
    fn version_like(line: &str) -> bool {
        let b = line.as_bytes();
        b.windows(3).any(|w| w[0].is_ascii_digit() && w[1] == b'.' && w[2].is_ascii_digit())
    }
    let line = text.lines().map(|l| l.trim()).find(|l| !l.is_empty() && version_like(l))?;
    Some(line.chars().take(80).collect())
}

async fn probe_version(bin: &Path) -> Option<String> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.arg("--version").stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(3), cmd.output()).await.ok()?.ok()?;
    let text = if !out.stdout.is_empty() {
        String::from_utf8_lossy(&out.stdout).into_owned()
    } else if out.status.success() {
        String::from_utf8_lossy(&out.stderr).into_owned()
    } else {
        // Non-zero exit with only stderr noise (pyright-langserver case):
        // still scan it — a real version line may be there — but
        // extract_version rejects non-version-shaped lines.
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    extract_version(&text)
}

#[cfg(test)]
mod probe_tests {
    use super::extract_version;

    #[test]
    fn rejects_pyright_stdio_error_line() {
        let err = "Error: Connection input stream is not set. Use arguments of createConnection or set command line parameters: '--node-ipc', '--stdio' or '--socket={number}'";
        assert_eq!(extract_version(err), None);
    }

    #[test]
    fn accepts_plain_version_lines() {
        assert_eq!(extract_version("pyright 1.1.410\n").as_deref(), Some("pyright 1.1.410"));
        assert_eq!(
            extract_version("rust-analyzer 1.98.1 (48a229ce 2026-09-01)\n").as_deref(),
            Some("rust-analyzer 1.98.1 (48a229ce 2026-09-01)")
        );
        assert_eq!(extract_version("garbage line\nclangd version 22.1.6\n").as_deref(), Some("clangd version 22.1.6"));
    }
}

#[cfg(unix)]
fn signal_stream() -> tokio::sync::mpsc::Receiver<()> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let tx2 = tx.clone();
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        let _ = term.recv().await;
        let _ = tx.send(()).await;
    });
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx2.send(()).await;
    });
    rx
}
#[cfg(not(unix))]
fn signal_stream() -> tokio::sync::mpsc::Receiver<()> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(()).await;
    });
    rx
}

async fn write_line(stdout: &Arc<Mutex<tokio::io::Stdout>>, v: &Value) {
    let mut s = serde_json::to_string(v).unwrap_or_else(|_| "{}".into());
    s.push('\n');
    let mut g = stdout.lock().await;
    let _ = g.write_all(s.as_bytes()).await;
    let _ = g.flush().await;
}

#[cfg(unix)]
async fn write_line_socket(w: &mut tokio::net::unix::OwnedWriteHalf, v: &Value) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let line = format!("{v}\n");
    w.write_all(line.as_bytes()).await?;
    w.flush().await
}

fn file_param(params: &Value) -> LspResult<PathBuf> {
    let f = params.get("file").or_else(|| params.get("filePath")).or_else(|| params.get("path"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| LspError::protocol("missing 'file' parameter"))?;
    Ok(PathBuf::from(f))
}

fn file_pos_params(params: &Value) -> LspResult<(PathBuf, u64, u64)> {
    let file = file_param(params)?;
    let (line, character) = if let Some(pos) = params.get("position") {
        (
            pos.get("line").and_then(|v| v.as_u64()).unwrap_or(0),
            pos.get("character").and_then(|v| v.as_u64()).unwrap_or(0),
        )
    } else {
        (
            params.get("line").and_then(|v| v.as_u64()).ok_or_else(|| LspError::protocol("missing 'line'"))?,
            params.get("character").and_then(|v| v.as_u64()).ok_or_else(|| LspError::protocol("missing 'character'"))?,
        )
    };
    Ok((file, line, character))
}

fn pos_params(uri: &str, line: u64, character: u64) -> Value {
    json!({"textDocument": {"uri": uri}, "position": {"line": line, "character": character}})
}

fn normalize_pull_diag(mut v: Value) -> Option<Value> {
    let o = v.as_object_mut()?;
    if o.get("range").is_none() || o.get("message").is_none() {
        return None;
    }
    o.entry("severity".to_string()).or_insert(json!(1));
    Some(v)
}

fn diag_same(a: &Value, b: &Value) -> bool {
    a.get("range") == b.get("range") && a.get("message") == b.get("message") && a.get("severity") == b.get("severity")
}

/// Parse `cargo check --message-format=json` output into capped error lines.
fn parse_cargo_messages(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for line in text.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else { continue };
        if v.get("reason").and_then(|r| r.as_str()) != Some("compiler-message") {
            continue;
        }
        let Some(msg) = v.get("message") else { continue };
        if msg.get("level").and_then(|l| l.as_str()) != Some("error") {
            continue;
        }
        let rendered = msg.get("rendered").and_then(|r| r.as_str()).unwrap_or("");
        let first = rendered.lines().next().unwrap_or("").trim();
        let loc = msg.get("spans").and_then(|s| s.as_array()).and_then(|a| a.first()).map(|sp| {
            format!("{}:{}:{}",
                sp.get("file_name").and_then(|f| f.as_str()).unwrap_or(""),
                sp.get("line_start").and_then(|n| n.as_u64()).unwrap_or(0),
                sp.get("column_start").and_then(|n| n.as_u64()).unwrap_or(0))
        });
        let line_text = match loc {
            Some(loc) if !loc.starts_with(':') => format!("{loc} - {first}"),
            _ => first.to_string(),
        };
        if !line_text.is_empty() {
            out.push(line_text);
        }
        if out.len() >= 20 {
            break;
        }
    }
    out
}

fn abs_file(cwd: &Path, f: &Path) -> PathBuf {
    let raw = if f.is_absolute() { f.to_path_buf() } else { cwd.join(f) };
    paths::canonical(&raw)
}

fn rel(p: &Path, root: &Path) -> String {
    // p may be an LSP uri-less path already; strip root prefix when possible.
    match p.strip_prefix(root) {
        Ok(r) => r.to_string_lossy().into_owned(),
        Err(_) => p.to_string_lossy().into_owned(),
    }
}

fn rel_from_uri(uri: &str, root: &Path) -> String {
    match paths::from_file_uri(uri) {
        Some(p) => rel(&p, root),
        None => uri.to_string(),
    }
}

fn first_len_hint(total: usize, page_size: usize) -> usize {
    total.min(page_size)
}

fn details_page(kind: &str, server: &str, root: &Path, file: &Path, items: Vec<Value>, total: usize, shown_hint: usize, result_id: Option<String>) -> Value {
    let shown = items.len();
    let start = if total == 0 { 0 } else { 1 };
    let mut d = json!({
        "ok": true,
        "kind": kind,
        "serverId": server,
        "rootDir": root.to_string_lossy(),
        "filePath": file.to_string_lossy(),
        "total": total,
        "shown": shown,
        "page": {"start": if shown == 0 { 0 } else { start }, "end": shown},
        "hasMore": total > shown,
        "omitted": total.saturating_sub(shown),
        "items": items,
    });
    let _ = shown_hint;
    if let Some(id) = result_id {
        d["resultId"] = json!(id);
    }
    d
}

fn page_footer(shown: usize, total: usize, result_id: Option<&str>) -> String {
    if total <= shown {
        return String::new();
    }
    match result_id {
        Some(id) => format!("\nMore results available.\nUse lsp_more with resultId: {id}\n"),
        None => "\nMore results omitted (pagination cache full).\n".to_string(),
    }
}

fn diag_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    let sev = |v: &Value| v.get("severity").and_then(|s| s.as_u64()).unwrap_or(1);
    let pos = |v: &Value, k: &str| v.get("range").and_then(|r| r.get("start")).and_then(|s| s.get(k)).and_then(|n| n.as_u64()).unwrap_or(0);
    sev(a).cmp(&sev(b)).then(pos(a, "line").cmp(&pos(b, "line"))).then(pos(a, "character").cmp(&pos(b, "character")))
}

fn format_diagnostic_lines(items: &[Value], root: &Path) -> String {
    let mut out = String::new();
    for d in items {
        let uri = d.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let line = d.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let ch = d.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let sev = severity_name(d.get("severity").and_then(|s| s.as_u64()).unwrap_or(1));
        let msg = d.get("message").and_then(|m| m.as_str()).unwrap_or("");
        let code = d.get("code").and_then(|c| c.as_str().map(|s| s.to_string()).or_else(|| c.as_u64().map(|n| n.to_string())));
        out.push_str(&format!("{}:{}:{} - {}: {}{}\n", rel_from_uri(uri, root), line, ch, sev, msg, code.map(|c| format!(" [{c}]")).unwrap_or_default()));
    }
    out
}

fn normalize_locations(result: &Value) -> Vec<Value> {
    let arr: Vec<Value> = match result {
        Value::Array(a) => a.clone(),
        Value::Object(_) => vec![result.clone()],
        _ => vec![],
    };
    arr.iter().filter_map(|it| {
        if let Some(uri) = it.get("uri").and_then(|u| u.as_str()) {
            Some(json!({"uri": uri, "range": it.get("range").cloned().unwrap_or(json!(null))}))
        } else if let Some(uri) = it.get("targetUri").and_then(|u| u.as_str()) {
            Some(json!({"uri": uri, "range": it.get("targetRange").cloned().unwrap_or(it.get("targetSelectionRange").cloned().unwrap_or(json!(null)))}))
        } else {
            None
        }
    }).collect()
}

fn is_low_signal(uri: &str) -> bool {
    ["node_modules", "/dist/", "/build/", "/coverage/", "/fixtures/", "/.next/", "/generated/", "/vendor/", "/.git/"]
        .iter().any(|p| uri.contains(p))
}

fn sort_locations(items: &mut [Value], own_uri: &str) {
    items.sort_by(|a, b| {
        let ua = a.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let ub = b.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let rank = |u: &str| -> i32 {
            (if u == own_uri { 0 } else { 1 }) + if is_low_signal(u) { 10 } else { 0 }
        };
        rank(ua).cmp(&rank(ub)).then(ua.cmp(ub))
    });
}

fn format_location_lines(items: &[Value], root: &Path) -> String {
    let mut out = String::new();
    for it in items {
        let uri = it.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let line = it.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let ch = it.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        out.push_str(&format!("{}:{}:{}\n", rel_from_uri(uri, root), line, ch));
    }
    out
}


fn format_text_lines(items: &[Value], root: &Path) -> String {
    let mut out = String::new();
    for it in items {
        let uri = it.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let line = it.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let ch = it.get("range").and_then(|r| r.get("start")).and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let snippet = it.get("text").and_then(|t| t.as_str()).unwrap_or("");
        let trimmed = snippet.trim();
        if trimmed.is_empty() {
            out.push_str(&format!("{}:{}:{}\n", rel_from_uri(uri, root), line, ch));
        } else {
            out.push_str(&format!("{}:{}:{} {}\n", rel_from_uri(uri, root), line, ch, trimmed));
        }
    }
    out
}
fn hover_text(result: &Value) -> String {
    let contents = result.get("contents").cloned().unwrap_or(Value::Null);
    match contents {
        Value::String(s) => s,
        Value::Array(a) => a.iter().filter_map(|c| match c {
            Value::String(s) => Some(s.clone()),
            Value::Object(o) => o.get("value").and_then(|v| v.as_str()).map(|s| s.to_string()),
            _ => None,
        }).collect::<Vec<_>>().join("\n\n"),
        Value::Object(o) => o.get("value").and_then(|v| v.as_str()).map(|s| s.to_string()).unwrap_or_default(),
        _ => String::new(),
    }
}

fn symbol_kind_name(k: u64) -> &'static str {
    match k {
        5 | 23 => "class",
        6 => "method",
        12 => "function",
        13 => "variable",
        14 => "constant",
        11 => "interface",
        10 => "enum",
        4 => "constructor",
        7 => "field",
        2 => "namespace",
        3 => "package",
        9 => "module",
        22 => "struct",
        26 => "trait",
        _ => "symbol",
    }
}

fn flatten_doc_symbols(result: &Value, uri: &str, depth: usize, out: &mut Vec<Value>) {
    // Depth cap: a pathological server response nested thousands deep must
    // not overflow the stack (unrecoverable abort of the daemon).
    if depth > 256 {
        return;
    }
    let arr: Vec<Value> = match result {
        Value::Array(a) => a.clone(),
        Value::Object(_) => vec![result.clone()],
        _ => vec![],
    };
    for it in &arr {
        // Hierarchical DocumentSymbol
        if it.get("location").is_none() && it.get("range").is_some() {
            let name = it.get("name").and_then(|n| n.as_str()).unwrap_or("");
            let kind = it.get("kind").and_then(|k| k.as_u64()).unwrap_or(0);
            out.push(json!({
                "name": name, "kind": kind, "kindName": symbol_kind_name(kind),
                "uri": uri, "range": it.get("range").cloned(),
                "selectionRange": it.get("selectionRange").cloned(),
                "depth": depth,
            }));
            if let Some(children) = it.get("children").and_then(|c| c.as_array()) {
                flatten_doc_symbols(&Value::Array(children.clone()), uri, depth + 1, out);
            }
        } else {
            // Flat SymbolInformation
            let name = it.get("name").and_then(|n| n.as_str()).unwrap_or("");
            let kind = it.get("kind").and_then(|k| k.as_u64()).unwrap_or(0);
            let loc = it.get("location").cloned().unwrap_or(json!(null));
            out.push(json!({
                "name": name, "kind": kind, "kindName": symbol_kind_name(kind),
                "uri": loc.get("uri").cloned().unwrap_or(json!(uri)),
                "range": loc.get("range").cloned(),
                "depth": depth,
            }));
        }
    }
}

fn format_symbol_lines(items: &[Value]) -> String {
    let mut out = String::new();
    for it in items {
        let depth = it.get("depth").and_then(|d| d.as_u64()).unwrap_or(0) as usize;
        let indent = "  ".repeat(depth);
        let name = it.get("name").and_then(|n| n.as_str()).unwrap_or("");
        let kind_name = it.get("kindName").and_then(|n| n.as_str()).unwrap_or("symbol");
        let range = it.get("selectionRange").cloned().unwrap_or_else(|| it.get("range").cloned().unwrap_or(json!(null)));
        let line = range.get("start").and_then(|s| s.get("line")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let ch = range.get("start").and_then(|s| s.get("character")).and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        let uri = it.get("uri").and_then(|u| u.as_str()).unwrap_or("");
        let loc = if uri.is_empty() { format!("{line}:{ch}") } else { format!("{}:{line}:{ch}", rel_from_uri(uri, Path::new(""))) };
        // NOTE: workspace symbols carry absolute-ish uris; rel_from_uri with empty root keeps full path tail readable.
        out.push_str(&format!("{indent}{kind_name} {name}  ({loc})\n"));
    }
    out
}

/// Best (line, character) to navigate to for a workspace symbol: the
/// selectionRange (name span) when present, else the full range start.
/// Some servers report the full range starting at the `def`/`fn` keyword,
/// where references/definition lookups resolve nothing.
fn candidate_pos(it: &Value) -> Option<(u64, u64)> {
    for key in ["selectionRange", "range"] {
        if let (Some(l), Some(c)) = (
            it.get(key).and_then(|r| r.get("start")).and_then(|x| x.get("line")).and_then(|n| n.as_u64()),
            it.get(key).and_then(|r| r.get("start")).and_then(|x| x.get("character")).and_then(|n| n.as_u64()),
        ) {
            return Some((l, c));
        }
    }
    None
}

fn normalize_workspace_symbols(result: &Value) -> Vec<Value> {
    let arr: Vec<Value> = match result {
        Value::Array(a) => a.clone(),
        Value::Object(_) => vec![result.clone()],
        _ => vec![],
    };
    arr.iter().map(|it| {
        let (uri, range) = if let Some(loc) = it.get("location") {
            (
                loc.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
                loc.get("range").cloned().unwrap_or(json!(null)),
            )
        } else {
            (
                it.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string(),
                it.get("range").cloned().unwrap_or(json!(null)),
            )
        };
        let kind = it.get("kind").and_then(|k| k.as_u64()).unwrap_or(0);
        json!({
            "name": it.get("name").and_then(|n| n.as_str()).unwrap_or(""),
            "kind": kind, "kindName": symbol_kind_name(kind),
            "uri": uri, "range": range,
            "selectionRange": it.get("selectionRange").cloned().unwrap_or(json!(null)),
            "containerName": it.get("containerName").cloned().unwrap_or(json!("")),
            "depth": 0,
        })
    }).collect()
}

fn sort_workspace_symbols(items: &mut [Value], query: &str) {
    let q = query.to_ascii_lowercase();
    items.sort_by(|a, b| {
        let na = a.get("name").and_then(|n| n.as_str()).unwrap_or("").to_ascii_lowercase();
        let nb = b.get("name").and_then(|n| n.as_str()).unwrap_or("").to_ascii_lowercase();
        let score = |n: &str| -> i32 {
            if n == q { 0 } else if n.starts_with(&q) { 1 } else if n.contains(&q) { 2 } else { 3 }
        };
        score(&na).cmp(&score(&nb)).then(na.cmp(&nb))
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hover_variants() {
        assert_eq!(hover_text(&json!({"contents": "hi"})), "hi");
        assert_eq!(hover_text(&json!({"contents": {"kind": "markdown", "value": "x"}})), "x");
        assert_eq!(hover_text(&json!({"contents": [{"value": "a"}, {"value": "b"}]})), "a\n\nb");
    }
    #[test]
    fn locations_normalized() {
        let v = json!([{"uri": "file:///a.rs", "range": {"start": {"line": 0, "character": 0}}}]);
        assert_eq!(normalize_locations(&v).len(), 1);
        let v2 = json!([{"targetUri": "file:///a.rs", "targetRange": {"start": {"line": 1, "character": 2}}}]);
        assert_eq!(normalize_locations(&v2)[0]["uri"], "file:///a.rs");
    }
    #[test]
    fn symbols_flatten() {
        let v = json!([{"name": "Foo", "kind": 5, "range": {"start": {"line": 0, "character": 0}}, "selectionRange": {"start": {"line": 0, "character": 0}}, "children": [{"name": "bar", "kind": 6, "range": {"start": {"line": 1, "character": 2}}, "selectionRange": {"start": {"line": 1, "character": 2}}}]}]);
        let mut out = Vec::new();
        flatten_doc_symbols(&v, "file:///a.rs", 0, &mut out);
        assert_eq!(out.len(), 2);
        assert_eq!(out[1]["depth"], 1);
    }
}
