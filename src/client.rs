//! One LSP server process: spawn (argv only, never shell), Content-Length
//! framing, JSON-RPC with pending-map, server->client request handling,
//! document sync (full), crash detection via reader EOF.

use crate::diagnostics::{with_uri, DiagnosticsStore};
use crate::error::{LspError, LspResult};
use crate::framing::{encode_frame, read_frame};
use crate::paths;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin};
use tokio::sync::{oneshot, Mutex};

pub struct DocState {
    pub text: String,
    pub version: i64,
    pub language_id: String,
}

/// Index-readiness signals observed from a server: generic $/progress
/// tokens and rust-analyzer's serverStatus (authoritative when present).
#[derive(Default)]
struct Readiness {
    tokens: std::collections::HashSet<String>,
    progress_seen: bool,
    progress_ready: bool,
    ra_seen: bool,
    ra_ready: bool,
}

impl Readiness {
    fn note_progress(&mut self, token: &str, kind: &str) {
        match kind {
            "begin" | "report" => {
                self.tokens.insert(token.to_string());
                self.progress_seen = true;
                self.progress_ready = false;
            }
            "end" => {
                self.tokens.remove(token);
                self.progress_seen = true;
                if self.tokens.is_empty() {
                    self.progress_ready = true;
                }
            }
            _ => {}
        }
    }

    fn note_server_status(&mut self, health: &str, quiescent: bool) {
        self.ra_seen = true;
        self.ra_ready = health == "ok" && quiescent;
    }

    /// Indexation is in flight: progress started but not finished (or
    /// rust-analyzer reported not quiescent). Servers that never signal
    /// progress are neither loading nor ready — callers must not wait.
    fn loading(&self) -> bool {
        if self.ra_seen {
            !self.ra_ready
        } else {
            self.progress_seen && !self.progress_ready
        }
    }

    fn ready(&self) -> bool {
        (self.ra_seen && self.ra_ready) || (!self.ra_seen && self.progress_seen && self.progress_ready)
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

fn token_str(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

pub struct ClientInner {
    stdin: Mutex<Option<ChildStdin>>,
    pending: Mutex<HashMap<i64, oneshot::Sender<LspResult<Value>>>>,
    next_id: AtomicI64,
    docs: Mutex<HashMap<String, DocState>>,
    doc_order: Mutex<std::collections::VecDeque<String>>,
    task_handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    alive: AtomicBool,
    stderr_tail: Arc<std::sync::Mutex<String>>,
    child: Mutex<Option<Child>>,
    pub pid: u32,
    readiness: std::sync::Mutex<Readiness>,
    /// Applies server-initiated workspace/applyEdit requests (set by the
    /// manager right after spawn). Returns whether the edit was applied.
    apply_edit_handler: std::sync::Mutex<Option<std::sync::Arc<dyn Fn(Value) -> bool + Send + Sync>>>,
    client_caps: std::sync::Mutex<Value>,
    server_info: std::sync::Mutex<Option<Value>>,
}

pub struct LspClient {
    caps_cell: std::sync::Mutex<Option<Value>>,
    inner: Arc<ClientInner>,
    pub server_id: String,
    pub root: PathBuf,
    pub capabilities: Value,
    diagnostics: Arc<DiagnosticsStore>,
    settings: Option<Value>,
}

impl LspClient {
    pub fn pid(&self) -> u32 { self.inner.pid }
    pub fn is_alive(&self) -> bool { self.inner.alive.load(Ordering::SeqCst) }

    /// True when the server has signalled that its workspace index is ready
    /// ($/progress completed, or rust-analyzer serverStatus healthy+quiescent).
    /// False also means "never signalled" — callers bound retries by time.
    pub fn index_ready(&self) -> bool {
        self.is_alive() && self.inner.readiness.lock().unwrap().ready()
    }

    /// True only while the server has signalled in-progress indexation.
    pub fn index_loading(&self) -> bool {
        self.is_alive() && self.inner.readiness.lock().unwrap().loading()
    }

    pub async fn open_documents(&self) -> Vec<String> {
        self.inner.docs.lock().await.keys().cloned().collect()
    }

    pub fn client_capabilities(&self) -> Value {
        self.inner.client_caps.lock().unwrap().clone()
    }

    pub fn server_info(&self) -> Option<Value> {
        self.inner.server_info.lock().unwrap().clone()
    }

    fn note_progress(&self, token: &str, kind: &str) {
        self.inner.readiness.lock().unwrap().note_progress(token, kind);
    }

    fn note_server_status(&self, health: &str, quiescent: bool) {
        self.inner.readiness.lock().unwrap().note_server_status(health, quiescent);
    }
    pub fn stderr_tail(&self) -> String {
        self.inner.stderr_tail.lock().unwrap().clone()
    }

    async fn write_msg(&self, msg: &Value) -> LspResult<()> {
        let body = serde_json::to_vec(msg)?;
        let frame = encode_frame(&body);
        let write = async {
            let mut guard = self.inner.stdin.lock().await;
            let stdin = guard.as_mut().ok_or_else(|| LspError::crashed("server stdin closed"))?;
            stdin.write_all(&frame).await
                .map_err(|e| LspError::crashed(format!("write to server failed: {e}")))?;
            stdin.flush().await.ok();
            Ok::<(), LspError>(())
        };
        // A server that stopped reading stdin must not pin every writer (and
        // shutdown) forever on a full pipe buffer.
        match tokio::time::timeout(Duration::from_secs(5), write).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                self.kill_child().await;
                Err(e)
            }
            Err(_) => {
                self.kill_child().await;
                Err(LspError::crashed("write to server timed out (server not reading stdin); process killed"))
            }
        }
    }

    /// Kill + reap the child (if still held) and fail all pending requests.
    pub async fn kill_child(&self) {
        self.inner.readiness.lock().unwrap().reset();
        self.inner.alive.store(false, Ordering::SeqCst);
        let child = { self.inner.child.lock().await.take() };
        if let Some(mut c) = child {
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                let _ = c.kill().await;
                let _ = c.wait().await;
            }).await;
        }
        self.fail_all_pending("server process killed").await;
    }

    pub async fn notify(&self, method: &str, params: Value) -> LspResult<()> {
        if !self.is_alive() {
            return Err(LspError::crashed("server process is not running"));
        }
        self.write_msg(&json!({"jsonrpc":"2.0","method":method,"params":params})).await
    }

    pub async fn request(&self, method: &str, params: Value, timeout_ms: u64) -> LspResult<Value> {
        if !self.is_alive() {
            return Err(LspError::crashed(format!("server '{}' is not running (stderr: {})", self.server_id, trunc_tail(&self.stderr_tail()))));
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().await.insert(id, tx);
        if !self.is_alive() {
            // Reader hit EOF between the first check and the insert; don't
            // strand this request until the full timeout.
            self.inner.pending.lock().await.remove(&id);
            return Err(LspError::crashed(format!("server '{}' exited (stderr: {})", self.server_id, trunc_tail(&self.stderr_tail()))));
        }
        let send = self.write_msg(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})).await;
        if let Err(e) = send {
            self.inner.pending.lock().await.remove(&id);
            return Err(e);
        }
        match tokio::time::timeout(Duration::from_millis(timeout_ms.max(1)), rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(LspError::crashed("pending request dropped (server died)")),
            Err(_) => {
                self.inner.pending.lock().await.remove(&id);
                let _ = self.notify("$/cancelRequest", json!({"id": id})).await;
                Err(LspError::timeout(format!("{method} timed out after {timeout_ms}ms")))
            }
        }
    }

    pub fn supports_save(&self) -> bool {
        let caps = self.caps();
        let sync = caps.get("textDocumentSync");
        match sync {
            Some(Value::Bool(_)) => false,
            Some(v) => v.get("save").map(|s| !s.is_null() && s != &Value::Bool(false)).unwrap_or(false),
            None => false,
        }
    }

    pub fn capability(&self, field: &str) -> bool {
        let caps = self.caps();
        match caps.get(field) {
            Some(Value::Bool(b)) => *b,
            Some(Value::Null) => false,
            Some(_) => true,
            None => false,
        }
    }

    /// Full-sync document. Returns true if text was (re)sent.
    ///
    /// The docs lock is held across the notify: concurrent syncs of the same
    /// uri (daemon dispatches per-request tasks) must not reorder
    /// didOpen/didChange. On notify failure the cached state is rolled back
    /// so a later sync re-sends instead of believing the server is current.
    pub async fn sync_document(&self, uri: &str, text: &str, language_id: &str) -> LspResult<bool> {
        const MAX_DOCS: usize = 256;
        let mut docs = self.inner.docs.lock().await;
        let mut order = self.inner.doc_order.lock().await;
        order.retain(|u| u != uri);
        order.push_back(uri.to_string());
        match docs.get_mut(uri) {
            Some(doc) => {
                if doc.text == text {
                    return Ok(false);
                }
                let prev_text = std::mem::replace(&mut doc.text, text.to_string());
                let prev_version = doc.version;
                doc.version += 1;
                let version = doc.version;
                drop(order);
                let notify = self.notify("textDocument/didChange", json!({
                    "textDocument": {"uri": uri, "version": version},
                    "contentChanges": [{"text": text}]
                })).await;
                match notify {
                    Ok(()) => Ok(true),
                    Err(e) => {
                        if let Some(d) = docs.get_mut(uri) {
                            d.text = prev_text;
                            d.version = prev_version;
                        }
                        Err(e)
                    }
                }
            }
            None => {
                // Evict least-recently-used other documents beyond the cap so
                // the full-text cache cannot grow without bound in a long
                // session (didClose was previously never sent).
                let mut evicted: Vec<String> = Vec::new();
                while docs.len() >= MAX_DOCS {
                    match order.pop_front() {
                        Some(old) if old != uri => {
                            if docs.remove(&old).is_some() {
                                evicted.push(old);
                            }
                        }
                        Some(_) => continue,
                        None => break,
                    }
                }
                docs.insert(uri.to_string(), DocState { text: text.to_string(), version: 1, language_id: language_id.to_string() });
                drop(order);
                let opened = self.notify("textDocument/didOpen", json!({
                    "textDocument": {"uri": uri, "languageId": language_id, "version": 1, "text": text}
                })).await;
                match opened {
                    Ok(()) => {
                        for old in evicted {
                            let _ = self.notify("textDocument/didClose", json!({"textDocument": {"uri": old}})).await;
                        }
                        Ok(true)
                    }
                    Err(e) => {
                        docs.remove(uri);
                        Err(e)
                    }
                }
            }
        }
    }

    pub async fn close_document(&self, uri: &str) {
        let mut docs = self.inner.docs.lock().await;
        docs.remove(uri);
        let _ = self.notify("textDocument/didClose", json!({"textDocument": {"uri": uri}})).await;
    }

    pub async fn shutdown(&self) {
        let _was_alive = self.inner.alive.swap(false, Ordering::SeqCst);
        // Graceful exchange first (bounded), then fail everyone else fast —
        // in-flight requests must not wait out the whole kill ladder.
        let _ = tokio::time::timeout(Duration::from_millis(1200), self.request_raw_shutdown()).await;
        self.fail_all_pending("server shutting down").await;
        let _ = tokio::time::timeout(Duration::from_millis(300),
            self.write_msg(&json!({"jsonrpc":"2.0","method":"exit"}))).await;
        // wait briefly, then kill unconditionally
        let deadline = std::time::Instant::now() + Duration::from_millis(1500);
        loop {
            let done = {
                let mut child = self.inner.child.lock().await;
                match child.as_mut() {
                    Some(c) => matches!(c.try_wait(), Ok(Some(_))),
                    None => true,
                }
            };
            if done || std::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.kill_child().await;
        // Abort reader/stderr tasks so grandchild-held pipes cannot leak them.
        let handles = self.inner.task_handles.lock().await.drain(..).collect::<Vec<_>>();
        for h in handles {
            h.abort();
        }
    }

    async fn request_raw_shutdown(&self) {
        // bypass alive check (we just flipped it)
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().await.insert(id, tx);
        let _ = self.write_msg(&json!({"jsonrpc":"2.0","id":id,"method":"shutdown","params":null})).await;
        let _ = tokio::time::timeout(Duration::from_millis(1800), rx).await;
    }

    async fn fail_all_pending(&self, reason: &str) {
        let mut pending = self.inner.pending.lock().await;
        let drained: Vec<_> = pending.drain().collect();
        drop(pending);
        for (_, tx) in drained {
            let _ = tx.send(Err(LspError::crashed(reason.to_string())));
        }
    }
}

fn trunc_tail(t: &str) -> String {
    let t = t;
    let chars: Vec<char> = t.chars().collect();
    let start = chars.len().saturating_sub(500);
    chars[start..].iter().collect::<String>().trim().to_string()
}

pub struct SpawnSpec {
    pub bin: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub env: HashMap<String, String>,
    pub root: PathBuf,
    pub server_id: String,
    pub settings: Option<Value>,
    pub initialization_options: Option<Value>,
    pub startup_timeout_ms: u64,
}

/// Environment handed to LSP servers / installer subprocesses: an allowlist
/// of harmless variables plus the server's own configured env. The daemon's
/// full environment (which may contain API keys for the model provider)
/// must never reach third-party server processes.
pub fn allowed_env() -> Vec<(String, String)> {
    const ALLOW: &[&str] = &[
        "PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE", "TERM", "TMPDIR", "USER", "LOGNAME",
        "SystemRoot", "windir", "PATHEXT", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP",
        "RUST_BACKTRACE", "RUST_LOG",
    ];
    ALLOW.iter().filter_map(|k| std::env::var(k).ok().map(|v| (k.to_string(), v))).collect()
}

pub async fn spawn_client(spec: SpawnSpec, diagnostics: Arc<DiagnosticsStore>) -> LspResult<Arc<LspClient>> {
    let mut cmd = tokio::process::Command::new(&spec.bin);
    cmd.args(&spec.args)
        .current_dir(&spec.cwd)
        .env_clear()
        .envs(allowed_env())
        .envs(spec.env.iter())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(false);
    let mut child = cmd.spawn()
        .map_err(|e| LspError::not_installed(format!("failed to spawn {}: {e}", spec.bin.display())))?;
    let pid = child.id().unwrap_or(0);
    let stdin = child.stdin.take().ok_or_else(|| LspError::protocol("no stdin"))?;
    let mut stdout = tokio::io::BufReader::with_capacity(64 * 1024, child.stdout.take().ok_or_else(|| LspError::protocol("no stdout"))?);
    let mut stderr = child.stderr.take();

    let stderr_tail = Arc::new(std::sync::Mutex::new(String::new()));
    let stderr_handle = {
        let tail_clone = stderr_tail.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            if let Some(se) = stderr.as_mut() {
                loop {
                    match se.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                            let mut g = tail_clone.lock().unwrap();
                            g.push_str(&text);
                            if g.len() > 8192 {
                                let cut = g.len() - 8192;
                                let cut2 = g.char_indices().nth(cut).map(|(i, _)| i).unwrap_or(0);
                                g.drain(..cut2);
                            }
                        }
                    }
                }
            }
        })
    };

    let inner = Arc::new(ClientInner {
        stdin: Mutex::new(Some(stdin)),
        pending: Mutex::new(HashMap::new()),
        next_id: AtomicI64::new(1),
        docs: Mutex::new(HashMap::new()),
        doc_order: Mutex::new(std::collections::VecDeque::new()),
        task_handles: Mutex::new(Vec::new()),
        alive: AtomicBool::new(true),
        stderr_tail: stderr_tail.clone(),
        child: Mutex::new(Some(child)),
        pid,
        readiness: std::sync::Mutex::new(Readiness::default()),
        apply_edit_handler: std::sync::Mutex::new(None),
        client_caps: std::sync::Mutex::new(Value::Null),
        server_info: std::sync::Mutex::new(None),
    });
    let client = Arc::new(LspClient {
        caps_cell: std::sync::Mutex::new(None),
        inner: inner.clone(),
        server_id: spec.server_id.clone(),
        root: spec.root.clone(),
        capabilities: json!({}),
        diagnostics: diagnostics.clone(),
        settings: spec.settings.clone(),
    });
    let reader_handle = {
        let weak = Arc::downgrade(&client);
        tokio::spawn(async move {
            let mut bad_json = 0u32;
            loop {
                let frame = match read_frame(&mut stdout).await {
                    Ok(Some(f)) => f,
                    Ok(None) => break,
                    Err(e) => {
                        crate::log(&format!("reader error: {e}"));
                        break;
                    }
                };
                let Some(c) = weak.upgrade() else { break };
                match serde_json::from_slice::<Value>(&frame) {
                    Ok(msg) => {
                        bad_json = 0;
                        handle_message(&c, msg).await;
                    }
                    Err(e) => {
                        bad_json += 1;
                        crate::log(&format!("unparseable frame from server ({e}); strike {bad_json}/3"));
                        if bad_json >= 3 {
                            break;
                        }
                    }
                }
            }
            let Some(c) = weak.upgrade() else { return };
            // EOF or protocol death: fail everyone NOW (unconditionally —
            // shutdown() may have flipped alive already) and make sure the
            // process itself is dead, so the manager never ends up with two
            // live instances of one server on the same root.
            let was_alive = c.inner.alive.swap(false, Ordering::SeqCst);
            c.fail_all_pending(&format!("server '{}' exited (stderr: {})", c.server_id, tail_str(&c.inner.stderr_tail))).await;
            if was_alive {
                c.kill_child().await;
            }
        })
    };
    inner.task_handles.lock().await.push(stderr_handle);
    inner.task_handles.lock().await.push(reader_handle);

    // initialize — capabilities stored via interior cell set after.
    let root_uri = paths::to_file_uri(&spec.root);
    let root_name = spec.root.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "workspace".to_string());
    let mut init_params = json!({
        "processId": std::process::id(),
        "rootUri": root_uri,
        "rootPath": spec.root.to_string_lossy(),
        "workspaceFolders": [{"uri": root_uri, "name": root_name}],
        "capabilities": {
            "textDocument": {
                "synchronization": {"dynamicRegistration": true, "didSave": true, "willSave": true, "willSaveWaitUntil": true},
                "publishDiagnostics": {"relatedInformation": true, "versionSupport": true},
                "documentSymbol": {"hierarchicalDocumentSymbolSupport": true, "dynamicRegistration": true},
                "definition": {"linkSupport": true, "dynamicRegistration": true},
                "implementation": {"linkSupport": true, "dynamicRegistration": true},
                "rename": {"dynamicRegistration": true, "prepareSupport": true},
                "codeAction": {"dynamicRegistration": true, "isPreferredSupport": ["quickfix", "refactor", "source.organizeImports"], "dataSupport": true, "resolveSupport": {"properties": ["edit", "command", "title"]}},
                "hover": {"contentFormat": ["markdown", "plaintext"]},
                "references": {"dynamicRegistration": true},
                "general": {"positionEncodings": ["utf-16"]}
            },
            "workspace": {
                "configuration": true,
                "workspaceFolders": true,
                "applyEdit": true,
                "workspaceEdit": {"documentChanges": true, "resourceOperations": ["create", "rename", "delete"], "failureHandling": "transactional"},
                "didChangeConfiguration": {"dynamicRegistration": true},
                "didChangeWatchedFiles": {"dynamicRegistration": true},
                "symbol": {"dynamicRegistration": true, "symbolKind": {"valueSet": [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26]}},
                "fileOperations": {"dynamicRegistration": true, "didCreate": true, "didRename": true, "didDelete": true, "willCreate": true, "willRename": true, "willDelete": true},
                "codeLens": {"refreshSupport": false}
            },
            "window": {"workDoneProgress": true}
        },
        "trace": "off"
    });
    if let Some(opts) = &spec.initialization_options {
        init_params["initializationOptions"] = opts.clone();
    }
    if let Ok(mut g) = client.inner.client_caps.lock() {
        *g = init_params.get("capabilities").cloned().unwrap_or(Value::Null);
    }
    let init_result = match client.request("initialize", init_params, spec.startup_timeout_ms).await {
        Ok(r) => r,
        Err(e) => {
            client.kill_child().await;
            return Err(e);
        }
    };
    if !init_result.is_object() {
        client.kill_child().await;
        return Err(LspError::protocol(format!("'{}' returned a non-object initialize result", spec.server_id)));
    }
    client.set_capabilities(init_result.get("capabilities").cloned().unwrap_or(json!({})));
    if let Ok(mut g) = client.inner.server_info.lock() {
        *g = init_result.get("serverInfo").cloned();
    }
    let _ = client.notify("initialized", json!({})).await;
    if client.caps().get("fileOperationProvider").is_some() {
        let reg = json!({"registrations": [{"id": "pi-lsp-unified-will-rename", "method": "workspace/willRenameFiles", "registerOptions": {"filters": [{"scheme": "file"}]}}]});
        let _ = client.request("client/registerCapability", reg, 2000).await;
    }
    if let Some(settings) = &spec.settings {
        let _ = client.notify("workspace/didChangeConfiguration", json!({"settings": settings})).await;
    }
    Ok(client)
}

fn tail_str(s: &Arc<std::sync::Mutex<String>>) -> String {
    let t = s.lock().unwrap();
    let chars: Vec<char> = t.chars().collect();
    let start = chars.len().saturating_sub(500);
    chars[start..].iter().collect::<String>().trim().to_string()
}

// capabilities need interior mutability: LspClient is shared across tasks.
impl LspClient {
    pub fn set_apply_edit_handler(&self, h: std::sync::Arc<dyn Fn(Value) -> bool + Send + Sync>) {
        if let Ok(mut g) = self.inner.apply_edit_handler.lock() {
            *g = Some(h);
        }
    }

    fn set_capabilities(&self, caps: Value) {
        // capabilities field is set through a separate cell below.
        self.caps_cell.lock().unwrap().replace(caps);
    }
    pub fn caps(&self) -> Value {
        self.caps_cell.lock().unwrap().as_ref().cloned().unwrap_or_else(|| self.capabilities.clone())
    }
}

async fn handle_message(client: &Arc<LspClient>, msg: Value) {
    let method = msg.get("method").and_then(|m| m.as_str()).map(|s| s.to_string());
    let id = msg.get("id").cloned();
    match (method.as_deref(), id) {
        (Some(m), Some(id)) => {
            // Server -> client request.
            match server_request_result(client, m, &msg) {
                Some(result) => {
                    let resp = json!({"jsonrpc":"2.0","id":id,"result":result});
                    let _ = client.write_msg(&resp).await;
                }
                None => {
                    let resp = json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":format!("method not supported by client: {m}")}});
                    let _ = client.write_msg(&resp).await;
                }
            }
        }
        (Some(m), None) => {
            if m == "textDocument/publishDiagnostics" {
                if let Some(params) = msg.get("params") {
                    let uri = params.get("uri").and_then(|u| u.as_str()).unwrap_or("").to_string();
                    let diags = params.get("diagnostics").and_then(|d| d.as_array()).cloned().unwrap_or_default();
                    client.diagnostics.publish(&client.server_id, &client.root, &uri, with_uri(diags, &uri));
                }
            } else if m == "$/progress" {
                if let Some(params) = msg.get("params") {
                    let kind = params.get("value").and_then(|v| v.get("kind")).and_then(|k| k.as_str()).unwrap_or("");
                    if let Some(tok) = token_str(params.get("token")) {
                        client.note_progress(&tok, kind);
                    }
                }
            } else if m == "rust-analyzer/serverStatus" {
                if let Some(params) = msg.get("params") {
                    let health = params.get("health").and_then(|h| h.as_str()).unwrap_or("");
                    let quiescent = params.get("quiescent").and_then(|q| q.as_bool()).unwrap_or(false);
                    client.note_server_status(health, quiescent);
                }
            } else if m == "window/logMessage" {
                if let Some(p) = msg.get("params").and_then(|p| p.get("message")).and_then(|m| m.as_str()) {
                    crate::log(&format!("[{}] {p}", client.server_id));
                }
            }
            // everything else: ignore (progress, telemetry, ...)
        }
        (None, Some(id)) => {
            // Response.
            let key = id.as_i64().or_else(|| id.as_str().and_then(|s| s.parse().ok()));
            if let Some(k) = key {
                let tx = client.inner.pending.lock().await.remove(&k);
                if let Some(tx) = tx {
                    let res = if let Some(err) = msg.get("error") {
                        let em = err.get("message").and_then(|x| x.as_str()).unwrap_or("LSP error");
                        let ec = err.get("code").and_then(|x| x.as_i64()).unwrap_or(-32603);
                        if ec == -32800 {
                            Err(LspError::timeout(format!("request cancelled: {em}")))
                        } else {
                            Err(LspError::new("SERVER_ERROR", format!("{em} (code {ec})")).with_rpc_code(ec))
                        }
                    } else if msg.get("result").is_some() {
                        Ok(msg.get("result").cloned().unwrap_or(Value::Null))
                    } else {
                        Err(LspError::protocol("malformed response: neither result nor error"))
                    };
                    let _ = tx.send(res);
                }
            }
        }
        _ => {}
    }
}

fn server_request_result(client: &LspClient, method: &str, msg: &Value) -> Option<Value> {
    match method {
        "workspace/configuration" => {
            let items = msg.get("params").and_then(|p| p.get("items")).and_then(|i| i.as_array()).cloned().unwrap_or_default();
            let settings = client.settings.clone().unwrap_or_else(|| json!({}));
            Some(Value::Array(items.iter().map(|item| {
                let section = item.get("section").and_then(|s| s.as_str()).unwrap_or("");
                if section.is_empty() {
                    return settings.clone();
                }
                let mut cur = &settings;
                for part in section.split('.') {
                    cur = match cur.get(part) {
                        Some(v) => v,
                        None => return json!(null),
                    };
                }
                cur.clone()
            }).collect()))
        }
        "workspace/workspaceFolders" => {
            Some(json!([{"uri": paths::to_file_uri(&client.root), "name": client.root.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "workspace".to_string())}]))
        }
        // Known no-op requests some servers send despite dynamicRegistration:false.
        "window/workDoneProgress/create" => {
            if let Some(tok) = token_str(msg.get("params").and_then(|p| p.get("token"))) {
                client.note_progress(&tok, "begin");
            }
            Some(Value::Null)
        }
        "client/registerCapability" | "client/unregisterCapability" => Some(Value::Null),
        "workspace/applyEdit" => {
            let edit = msg.get("params").and_then(|p| p.get("edit")).cloned().unwrap_or(Value::Null);
            let handler = client.inner.apply_edit_handler.lock().ok().and_then(|g| g.clone());
            let applied = handler.map(|h| h(edit)).unwrap_or(false);
            Some(json!({"applied": applied}))
        }
        _ => None,
    }
}

/// Validate a 0-based LSP position against document text (UTF-16 columns).
pub fn validate_position(text: &str, line: u64, character: u64) -> LspResult<()> {
    let line_text = match text.lines().nth(line as usize) {
        Some(l) => l,
        None => {
            if line == 0 && text.is_empty() {
                ""
            } else {
                return Err(LspError::invalid_position(format!("line {} out of range", line + 1)));
            }
        }
    };
    let max_col = paths::utf16_len(line_text) as u64;
    if character > max_col {
        return Err(LspError::invalid_position(format!(
            "column {} out of range on line {} (line length {} UTF-16 units)",
            character + 1, line + 1, max_col
        )));
    }
    Ok(())
}

#[cfg(test)]
mod readiness_tests {
    use super::Readiness;

    #[test]
    fn readiness_state_machine() {
        let mut r = Readiness::default();
        assert!(!r.ready(), "never signalled = not ready (unknown)");
        r.note_progress("t1", "begin");
        assert!(!r.ready());
        r.note_progress("t1", "report");
        assert!(!r.ready());
        r.note_progress("t1", "end");
        assert!(r.ready(), "progress end with no tokens left = ready");
        r.note_progress("t2", "begin");
        assert!(!r.ready(), "new progress invalidates readiness");
        r.note_progress("unknown-token", "end");
        assert!(!r.ready(), "t2 still outstanding");
        r.note_progress("t2", "end");
        assert!(r.ready());
        // rust-analyzer serverStatus overrides generic progress.
        r.note_server_status("error", false);
        assert!(!r.ready(), "RA error health is authoritative over progress-ready");
        r.note_server_status("ok", false);
        assert!(!r.ready(), "ok but not quiescent = still indexing");
        r.note_server_status("ok", true);
        assert!(r.ready());
        r.reset();
        assert!(!r.ready());
    }
}
