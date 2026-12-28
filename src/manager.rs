//! Process manager: one client per `(serverId, canonicalRoot)`, lazy start
//! (nothing spawns at session start), per-key start deduplication, crash
//! backoff, idle shutdown, binary resolution
//! (explicit config > lockfile > managed > PATH), never via shell.

use crate::client::{spawn_client, validate_position, LspClient, SpawnSpec};
use crate::config::{agent_dir, language_id_for, load_effective, managed_root, server_for_file, EffectiveConfig, EffectiveServer};
use crate::diagnostics::DiagnosticsStore;
use crate::error::{LspError, LspResult};
use crate::installer;
use crate::paths;
use crate::trust::TrustStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub type ServerKey = (String, PathBuf);

#[derive(Clone)]
pub struct HandleInfo {
    pub key: ServerKey,
    pub state: String,
    pub pid: Option<u32>,
    pub binary: Option<String>,
    pub binary_source: String,
    pub started_at: Option<Instant>,
    pub last_used: Instant,
    pub requests: u64,
    pub errors: u64,
    pub last_error: Option<String>,
    pub index_ready: bool,
}

struct Handle {
    client: Option<Arc<LspClient>>,
    state: String,
    binary: Option<String>,
    binary_source: String,
    started_at: Option<Instant>,
    last_used: Instant,
    requests: u64,
    errors: u64,
    fail_count: u32,
    retry_at: Option<Instant>,
    last_error: Option<String>,
    fingerprint: Option<String>,
}

impl Handle {
    fn new() -> Self {
        Self {
            client: None,
            state: "stopped".to_string(),
            binary: None,
            binary_source: String::new(),
            started_at: None,
            last_used: Instant::now(),
            requests: 0,
            errors: 0,
            fail_count: 0,
            retry_at: None,
            last_error: None,
            fingerprint: None,
        }
    }
}

pub struct Manager {
    pub cwd: PathBuf,
    pub trust: Arc<TrustStore>,
    pub diagnostics: Arc<DiagnosticsStore>,
    handles: Mutex<HashMap<ServerKey, Arc<Mutex<Handle>>>>,
    /// Set when the daemon is shutting down: ensure_client must not spawn
    /// new servers after stop_all() took its snapshot (orphan prevention).
    stopping: std::sync::atomic::AtomicBool,
    /// Server-initiated applyEdit executions, drained by the daemon to
    /// re-sync affected documents. Bounded ring (128 entries).
    apply_log: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<(std::path::PathBuf, crate::edits::ExecutedChange)>>>,
}

pub struct ResolvedBinary {
    pub path: PathBuf,
    pub args: Vec<String>,
    pub source: String,
}

pub struct PreparedFile {
    pub def: EffectiveServer,
    pub root: PathBuf,
    pub client: Arc<LspClient>,
    pub text: String,
    pub uri: String,
    pub language_id: String,
}

impl Manager {
    pub fn new(cwd: PathBuf, trust: Arc<TrustStore>) -> Self {
        Self {
            cwd,
            trust,
            diagnostics: Arc::new(DiagnosticsStore::new()),
            handles: Mutex::new(HashMap::new()),
            stopping: std::sync::atomic::AtomicBool::new(false),
            apply_log: std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        }
    }

    pub fn set_stopping(&self) {
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn effective_config(&self) -> EffectiveConfig {
        load_effective(&self.cwd, &self.trust)
    }

    async fn handle_for(&self, key: &ServerKey) -> Arc<Mutex<Handle>> {
        let mut map = self.handles.lock().await;
        map.entry(key.clone()).or_insert_with(|| Arc::new(Mutex::new(Handle::new()))).clone()
    }

    fn template_vars(def: &EffectiveServer, root: &Path, file: Option<&Path>) -> HashMap<String, String> {
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("root".into(), root.to_string_lossy().into_owned());
        vars.insert("workspace".into(), root.to_string_lossy().into_owned());
        vars.insert("installBin".into(), installer::managed_bin_dir().to_string_lossy().into_owned());
        vars.insert("pid".into(), std::process::id().to_string());
        vars.insert("installDir".into(), installer::packages_dir(&def.id).to_string_lossy().into_owned());
        if let Some(f) = file {
            vars.insert("file".into(), f.to_string_lossy().into_owned());
            vars.insert("dir".into(), f.parent().map(|p| p.to_string_lossy().into_owned()).unwrap_or_default());
            vars.insert("relFile".into(), f.strip_prefix(root).map(|p| p.to_string_lossy().into_owned()).unwrap_or_else(|_| f.to_string_lossy().into_owned()));
        }
        vars
    }

    fn spawn_fingerprint(def: &EffectiveServer, root: &Path) -> String {
        let mut env_sorted: Vec<(String, String)> = def.env.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        env_sorted.sort();
        // Note: env values can contain secrets; this fingerprint is only
        // ever compared in-process, never serialized or logged.
        format!(
            "{}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{}",
            def.bin, def.args, env_sorted, def.cwd_template,
            def.settings, def.initialization_options, def.startup_timeout_ms,
            root.display()
        )
    }

    /// Resolve the executable for a server definition (no install unless auto mode).
    /// Project-local binaries (node_modules/.bin, .venv/bin, bin/) are only
    /// executed for roots whose project config is trusted by hash — a cloned
    /// repo must never get its planted `node_modules/.bin/<server>` run just
    /// because a file was opened.
    fn local_bin_trusted(&self, root: &Path) -> bool {
        let Some(cfgp) = paths::find_project_config(root) else { return false };
        let Some(proj_root) = cfgp.parent().and_then(|p| p.parent()) else { return false };
        let Ok(bytes) = std::fs::read(&cfgp) else { return false };
        self.trust.is_trusted(&paths::canonical(proj_root), &crate::trust::sha256_hex(&bytes))
    }

    fn find_local_bin(root: &Path, name: &str) -> Option<PathBuf> {
        for cand in [
            root.join("node_modules").join(".bin").join(name),
            root.join(".venv").join("bin").join(name),
            root.join("bin").join(name),
        ] {
            if cand.is_file() {
                return Some(cand);
            }
        }
        None
    }

    pub async fn resolve_binary(&self, def: &EffectiveServer, root: &Path, file: Option<&Path>) -> LspResult<ResolvedBinary> {
        let cfg = self.effective_config();
        self.resolve_binary_with_cfg(def, root, file, &cfg).await
    }

    async fn resolve_binary_with_cfg(&self, def: &EffectiveServer, root: &Path, file: Option<&Path>, cfg: &EffectiveConfig) -> LspResult<ResolvedBinary> {
        let vars = Self::template_vars(def, root, file);
        let bin_tmpl = paths::substitute_templates(&def.bin, &vars);
        let args_tmpl: Vec<String> = def.args.iter().map(|a| paths::substitute_templates(a, &vars)).collect();

        // jdtls managed layout gets a synthesized `java -jar ...` command
        // (only when the user did not configure a custom bin).
        if def.id == "jdtls" && !def.custom_bin {
            if let Some(jar) = installer::find_jdtls_jar() {
                let data = installer::jdtls_data_dir(root);
                let _ = std::fs::create_dir_all(&data);
                let conf = installer::packages_dir("jdtls").join(crate::catalog::platform_config_dirname());
                return Ok(ResolvedBinary {
                    path: PathBuf::from("java"),
                    args: vec![
                        "-jar".to_string(), jar.to_string_lossy().into_owned(),
                        "-configuration".to_string(), conf.to_string_lossy().into_owned(),
                        "-data".to_string(), data.to_string_lossy().into_owned(),
                    ],
                    source: "managed-jdtls".to_string(),
                });
            }
        }

        let lock = installer::load_lock();
        // 1) explicit/configured bin (path-like, or found in PATH later).
        // Relative configured bins resolve against the directory that owns
        // the config entry (bin_base), NOT the opened file's root: trust in
        // project A must never execute ./tools/server planted in some
        // unrelated tree B because a file from B was opened.
        let bin_base = def.bin_base.clone().unwrap_or_else(|| root.to_path_buf());
        let is_pathlike = bin_tmpl.contains('/') || bin_tmpl.contains('\\');
        if is_pathlike {
            if let Some(p) = paths::find_executable(&bin_tmpl, &bin_base) {
                if def.custom_bin && def.from_project && !Path::new(&bin_tmpl).is_absolute() && !paths::canonical(&p).starts_with(paths::canonical(&bin_base)) {
                    return Err(LspError::not_installed(format!(
                        "configured bin for '{}' resolves outside its trusted config root ({}); refusing to execute",
                        def.id, bin_base.display()
                    )));
                }
                return Ok(ResolvedBinary { path: p, args: args_tmpl, source: if def.custom_bin { "config".into() } else { "path".into() } });
            }
            if def.custom_bin {
                // Fail fast: a configured path-like bin that does not exist
                // must not silently fall back to some PATH binary.
                return Err(LspError::not_installed(format!(
                    "configured bin '{}' for server '{}' not found relative to {}",
                    def.bin, def.id, bin_base.display()
                )));
            }
        }
        // 2) managed / lockfile
        if !def.custom_bin || bin_tmpl == def.bin {
            if let Some((p, src)) = installer::resolve_managed(def, &lock) {
                // npm-managed bins might need the configured args appended (e.g. --stdio)
                return Ok(ResolvedBinary { path: p, args: args_tmpl.clone(), source: src.to_string() });
            }
        }
        // 2b) project-local bin for trusted roots (managed > local > PATH)
        if !def.custom_bin && self.local_bin_trusted(root) {
            let lookup_name = Path::new(&bin_tmpl).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| bin_tmpl.clone());
            if let Some(p) = Self::find_local_bin(root, &lookup_name) {
                return Ok(ResolvedBinary { path: p, args: args_tmpl.clone(), source: "local".into() });
            }
        }
        // 3) PATH (substituted bin may still be elaborate: use its file name)
        let lookup_name = Path::new(&bin_tmpl).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| bin_tmpl.clone());
        if let Some(p) = paths::find_in_path(&lookup_name) {
            return Ok(ResolvedBinary { path: p, args: args_tmpl, source: "path".into() });
        }
        if !is_pathlike {
            if let Some(p) = paths::find_executable(&bin_tmpl, &bin_base) {
                return Ok(ResolvedBinary { path: p, args: args_tmpl, source: "config".into() });
            }
        }

        // 4) auto-install only in installMode=auto; prompt handled by the shim.
        if cfg.install_mode == "auto" && def.install.is_some() {
            crate::log(&format!("auto-installing {}", def.id));
            installer::install(def, None).await?;
            return Box::pin(self.resolve_binary_with_cfg(def, root, file, cfg)).await;
        }

        Err(LspError::not_installed(format!(
            "language server '{}' binary '{}' not found (tried config, ~/.pi/agent/lsp managed installs, PATH). \
             Install it with /lsp install {} or set installMode to \"auto\".",
            def.id, def.bin, def.id
        )))
    }

    /// Quick existence check used by doctor/status (no spawn, no install).
    /// Uses the same template + bin_base resolution as the real spawn path
    /// (template-substituted binaries like {installBin}/x must show up here).
    pub fn resolve_binary_quick(&self, def: &EffectiveServer, root: &Path) -> Option<(PathBuf, String)> {
        let vars = Self::template_vars(def, root, None);
        let bin_tmpl = paths::substitute_templates(&def.bin, &vars);
        let bin_base = def.bin_base.clone().unwrap_or_else(|| root.to_path_buf());
        if bin_tmpl.contains('/') || bin_tmpl.contains('\\') {
            if let Some(p) = paths::find_executable(&bin_tmpl, &bin_base) {
                return Some((p, if def.custom_bin { "config".into() } else { "path".into() }));
            }
            if def.custom_bin {
                return None;
            }
        }
        let lock = installer::load_lock();
        if let Some((p, s)) = installer::resolve_managed(def, &lock) {
            return Some((p, s.to_string()));
        }
        if def.id == "jdtls" && !def.custom_bin && installer::find_jdtls_jar().is_some() {
            return Some((PathBuf::from("java"), "managed-jdtls".to_string()));
        }
        if !def.custom_bin && self.local_bin_trusted(root) {
            let lookup_name = Path::new(&bin_tmpl).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| bin_tmpl.clone());
            if let Some(p) = Self::find_local_bin(root, &lookup_name) {
                return Some((p, "local".to_string()));
            }
        }
        paths::find_in_path(&bin_tmpl).map(|p| (p, "path".to_string()))
    }

    pub async fn ensure_client(&self, def: &EffectiveServer, root: &Path, file: Option<&Path>) -> LspResult<Arc<LspClient>> {
        // One fresh snapshot per call: the def that actually spawns is the
        // one from this snapshot, never a caller's possibly-stale clone.
        let cfg = self.effective_config();
        let fresh = cfg.servers.get(&def.id).cloned().unwrap_or_else(|| def.clone());
        self.ensure_client_with_cfg(&fresh, &cfg, root, file).await
    }

    async fn ensure_client_with_cfg(&self, def: &EffectiveServer, cfg: &EffectiveConfig, root: &Path, file: Option<&Path>) -> LspResult<Arc<LspClient>> {
        if self.is_stopping() {
            return Err(LspError::server_not_ready("daemon is shutting down"));
        }
        let root_c = paths::canonical(root);
        let key: ServerKey = (def.id.clone(), root_c.clone());
        let handle = self.handle_for(&key).await;
        let mut h = handle.lock().await; // per-key lock dedups concurrent starts
        if self.is_stopping() {
            return Err(LspError::server_not_ready("daemon is shutting down"));
        }
        let fingerprint = Self::spawn_fingerprint(def, &root_c);

        if let Some(c) = h.client.clone() {
            if c.is_alive() && h.fingerprint.as_deref() == Some(fingerprint.as_str()) {
                h.last_used = Instant::now();
                h.state = "running".to_string();
                return Ok(c);
            }
            // Dead, or config changed (bin/args/env/settings/cwd/trust):
            // reap the old process properly before any respawn so two
            // instances of one server never share a root.
            let uptime = h.started_at.map(|t| t.elapsed()).unwrap_or_default();
            c.shutdown().await;
            h.client = None;
            h.fingerprint = None;
            self.diagnostics.clear_server(&def.id, &root_c);
            if !c.is_alive() && uptime < Duration::from_secs(30) {
                // Crash-looping server: back off instead of respawning on
                // every single request forever.
                h.fail_count += 1;
                let backoff = Duration::from_secs(1u64 << h.fail_count.min(6)).min(Duration::from_secs(60));
                h.retry_at = Some(Instant::now() + backoff);
                h.state = "dead".to_string();
                h.last_error = Some(format!("server exited shortly after start (uptime {}s); backing off", uptime.as_secs()));
            }
        }
        if let Some(retry) = h.retry_at {
            if Instant::now() < retry {
                let secs = retry.duration_since(Instant::now()).as_secs();
                return Err(LspError::server_not_ready(format!(
                    "server '{}' unavailable, retry in {secs}s. Last error: {}",
                    def.id, h.last_error.clone().unwrap_or_else(|| "unknown".into())
                )));
            }
        }
        h.state = "starting".to_string();
        let resolved = match self.resolve_binary_with_cfg(def, &root_c, file, cfg).await {
            Ok(r) => r,
            Err(e) => {
                h.state = "missing".to_string();
                h.last_error = Some(e.message.clone());
                h.errors += 1;
                return Err(e);
            }
        };
        let cwd = match &def.cwd_template {
            Some(t) => {
                if file.is_none() && (t.contains("{file}") || t.contains("{dir}") || t.contains("{relFile}")) {
                    return Err(LspError::protocol(format!(
                        "server '{}' cwd template references {{file}} but no file is associated with this request", def.id
                    )));
                }
                let vars = Self::template_vars(def, &root_c, file);
                let substituted = paths::substitute_templates(t, &vars);
                let p = paths::expand_tilde_path(&substituted).unwrap_or_else(|| PathBuf::from(&substituted));
                let p = if p.is_absolute() { p } else { root_c.join(p) };
                if !p.is_dir() {
                    return Err(LspError::protocol(format!(
                        "server '{}' cwd '{}' does not exist", def.id, p.display()
                    )));
                }
                p
            }
            None => root_c.clone(),
        };
        let spec = SpawnSpec {
            bin: resolved.path.clone(),
            args: resolved.args.clone(),
            cwd,
            env: def.env.clone(),
            root: root_c.clone(),
            server_id: def.id.clone(),
            settings: def.settings.clone(),
            initialization_options: def.initialization_options.clone(),
            startup_timeout_ms: if def.id == "jdtls" { def.startup_timeout_ms.max(60_000) } else { def.startup_timeout_ms },
        };
        match spawn_client(spec, self.diagnostics.clone()).await {
            Ok(client) => {
                {
                    let cap = def.max_file_size_bytes;
                    let apply_log = self.apply_log.clone();
                    let root_for_log = root_c.clone();
                    client.set_apply_edit_handler(std::sync::Arc::new(move |edit: serde_json::Value| {
                        let mut executed = Vec::new();
                        match crate::edits::apply_workspace_edit(&edit, cap, &mut executed) {
                            Ok(()) => {
                                if let Ok(mut g) = apply_log.lock() {
                                    for ex in executed {
                                        g.push_back((root_for_log.clone(), ex));
                                        while g.len() > 128 { g.pop_front(); }
                                    }
                                }
                                true
                            }
                            Err(e) => {
                                crate::log(&format!("server workspace/applyEdit failed: {e}"));
                                false
                            }
                        }
                    }));
                }
                h.client = Some(client.clone());
                h.fingerprint = Some(fingerprint);
                h.state = "running".to_string();
                h.binary = Some(resolved.path.to_string_lossy().into_owned());
                h.binary_source = resolved.source.clone();
                h.started_at = Some(Instant::now());
                h.last_used = Instant::now();
                h.fail_count = 0;
                h.retry_at = None;
                h.last_error = None;
                Ok(client)
            }
            Err(e) => {
                h.fail_count += 1;
                let backoff = Duration::from_secs(1u64 << h.fail_count.min(6));
                let backoff = backoff.min(Duration::from_secs(60));
                h.retry_at = Some(Instant::now() + backoff);
                h.state = "dead".to_string();
                h.last_error = Some(e.message.clone());
                h.errors += 1;
                Err(e)
            }
        }
    }

    /// Resolve server+root for a file, size-check and read it, ensure client.
    pub async fn prepare_file(&self, file: &Path) -> LspResult<PreparedFile> {
        let cfg = self.effective_config();
        let abs_raw = if file.is_absolute() { file.to_path_buf() } else { self.cwd.join(file) };
        let abs = paths::canonical(&abs_raw);
        let (def, root) = server_for_file(&cfg, &abs, &self.cwd)
            .ok_or_else(|| LspError::not_found(format!("no language server configured for {}", abs.display())))?;
        let def = def.clone();
        let max = def.max_file_size_bytes as u64;
        let meta = tokio::fs::metadata(&abs).await.map_err(|e| LspError::not_found(format!("{}: {e}", abs.display())))?;
        if meta.len() > max {
            return Err(LspError::protocol(format!("file too large for LSP sync: {} bytes (limit {max})", meta.len())));
        }
        let bytes = tokio::fs::read(&abs).await?;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let client = self.ensure_client_with_cfg(&def, &cfg, &root, Some(&abs)).await?;
        let uri = paths::to_file_uri(&abs);
        let language_id = language_id_for(&def, &abs);
        Ok(PreparedFile { def, root, client, text, uri, language_id })
    }

    pub async fn sync_prepared(&self, prep: &PreparedFile, save: bool) -> LspResult<()> {
        let changed = prep.client.sync_document(&prep.uri, &prep.text, &prep.language_id).await?;
        if changed && save && prep.client.supports_save() {
            let _ = prep.client.notify("textDocument/didSave", json!({"textDocument": {"uri": prep.uri}})).await;
        }
        Ok(())
    }

    /// Passive lookup of a live client for (serverId, root) — never spawns.
    /// Follows the note_request lock discipline (clone handle, drop the
    /// global map guard before locking the per-key handle).
    pub async fn client_for(&self, server_id: &str, root: &Path) -> Option<Arc<LspClient>> {
        let key = server_key(server_id, root);
        let handle = { self.handles.lock().await.get(&key).cloned() }?;
        let h = handle.lock().await;
        h.client.clone()
    }

    pub async fn index_ready(&self, server_id: &str, root: &Path) -> Option<bool> {
        self.client_for(server_id, root).await.map(|c| c.index_ready())
    }

    pub async fn note_request(&self, key: &ServerKey) {
        // Clone the Arc and drop the map guard BEFORE awaiting the per-key
        // lock: holding the global map lock across that await would block
        // every other key's ensure/status/stop for the whole spawn duration.
        let handle = { self.handles.lock().await.get(key).cloned() };
        if let Some(h) = handle {
            let mut h = h.lock().await;
            h.requests += 1;
            h.last_used = Instant::now();
        }
    }

    /// Wait until a fresh publishDiagnostics arrives for (server,root,uri)
    /// after `seq_before`, or `wait_ms` elapses. Returns current items.
    pub async fn wait_for_diagnostics(&self, server: &str, root: &Path, uri: &str, seq_before: u64, wait_ms: u64) -> Vec<Value> {
        let key = (server.to_string(), root.to_path_buf(), uri.to_string());
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        // Servers like rust-analyzer first publish an *empty* diagnostics set
        // while analysis is still warming up, then publish the real ones.
        // Returning on the first (empty) publish would report "clean" for a
        // broken file. So: exit early only on a non-empty publish; an empty
        // publish means "keep waiting until the deadline", then report clean.
        loop {
            if self.diagnostics.seq_of(&key) > seq_before {
                let items = self.diagnostics.get(&key);
                if !items.is_empty() {
                    return items;
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.diagnostics.get(&key)
    }

    pub fn diag_seq(&self, server: &str, root: &Path, uri: &str) -> u64 {
        self.diagnostics.seq_of(&(server.to_string(), root.to_path_buf(), uri.to_string()))
    }

    pub async fn stop_server(&self, id: &str, root: Option<&Path>) -> usize {
        let mut stopped = 0;
        let keys: Vec<ServerKey> = {
            let map = self.handles.lock().await;
            map.keys()
                .filter(|(s, r)| s == id && root.map(|rp| paths::canonical(rp) == *r).unwrap_or(true))
                .cloned()
                .collect()
        };
        for key in keys {
            let handle = self.handle_for(&key).await;
            let client = {
                let mut h = handle.lock().await;
                h.state = "stopped".to_string();
                h.client.take()
            };
            if let Some(c) = client {
                c.shutdown().await;
                stopped += 1;
            }
            self.diagnostics.clear_server(&key.0, &key.1);
            // Drop the handle entry so the map cannot grow monotonically
            // over a long session (one entry per historical server+root).
            let mut map = self.handles.lock().await;
            let empty = map.get(&key).map(|h| {
                // try_lock: if another task holds it (starting), keep it.
                match h.try_lock() {
                    Ok(g) => g.client.is_none() && g.state != "starting",
                    Err(_) => false,
                }
            }).unwrap_or(false);
            if empty {
                map.remove(&key);
            }
        }
        stopped
    }

    /// Take (and clear) server-initiated applyEdit executions for a root.
    pub fn drain_apply_log(&self, root: &Path) -> Vec<crate::edits::ExecutedChange> {
        let Ok(mut g) = self.apply_log.lock() else { return Vec::new() };
        let mut out = Vec::new();
        let mut keep = std::collections::VecDeque::new();
        while let Some((r, ex)) = g.pop_front() {
            if r == root { out.push(ex); } else { keep.push_back((r, ex)); }
        }
        *g = keep;
        out
    }

    /// Snapshot of currently running clients (never spawns). Used by the
    /// daemon watcher and the renameFile all-servers fan-out.
    pub async fn running_clients(&self) -> Vec<(String, PathBuf, Arc<LspClient>)> {
        let snapshot: Vec<(ServerKey, Arc<Mutex<Handle>>)> = {
            let g = self.handles.lock().await;
            g.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        let mut out = Vec::new();
        for (key, slot) in snapshot {
            if let Ok(h) = slot.try_lock() {
                if let Some(c) = &h.client {
                    if c.is_alive() {
                        out.push((key.0.clone(), key.1.clone(), c.clone()));
                    }
                }
            }
        }
        out
    }

    /// Wait (bounded) for a running server to finish signalling index
    /// readiness. Returns immediately when the server never signalled
    /// loading, so non-progress servers pay no delay.
    pub async fn wait_index_ready(&self, server_id: &str, root: &Path, budget_ms: u64) -> bool {
        let Some(client) = self.client_for(server_id, root).await else { return false };
        if !client.index_loading() {
            return client.index_ready();
        }
        let deadline = Instant::now() + Duration::from_millis(budget_ms);
        loop {
            if client.index_ready() || !client.is_alive() {
                return client.index_ready();
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn stop_all(&self) {
        // Multiple passes: a server started concurrently with the first
        // snapshot must also be stopped (callers set_stopping() first, so
        // ensure_client refuses new starts; passes cover in-flight ones).
        for _ in 0..3 {
            let keys: Vec<ServerKey> = self.handles.lock().await.keys().cloned().collect();
            if keys.is_empty() {
                break;
            }
            let mut any_client = false;
            for key in &keys {
                let handle = self.handle_for(key).await;
                let client = {
                    let mut h = handle.lock().await;
                    h.state = "stopped".to_string();
                    h.client.take()
                };
                if let Some(c) = client {
                    any_client = true;
                    c.shutdown().await;
                }
                self.diagnostics.clear_server(&key.0, &key.1);
            }
            if !any_client {
                break;
            }
        }
        self.diagnostics.clear_all();
    }

    /// Stop every running server for one workspace root (trust changes).
    pub async fn stop_root(&self, root: &Path) {
        let root_c = paths::canonical(root);
        let keys: Vec<ServerKey> = self.handles.lock().await.keys().filter(|(_, r)| *r == root_c).cloned().collect();
        for key in keys {
            self.stop_server(&key.0, Some(&key.1)).await;
        }
    }

    pub async fn shutdown_all(&self) {
        self.stop_all().await;
    }

    pub async fn running_handles(&self) -> Vec<HandleInfo> {
        let mut out = Vec::new();
        let keys: Vec<ServerKey> = self.handles.lock().await.keys().cloned().collect();
        for key in keys {
            let handle = self.handle_for(&key).await;
            // Never block status on a key whose server is mid-start:
            // report it as "starting" via try_lock instead.
            let h = match handle.try_lock() {
                Ok(g) => g,
                Err(_) => {
                    out.push(HandleInfo {
                        state: "starting".to_string(),
                        pid: None,
                        binary: None,
                        binary_source: String::new(),
                        started_at: None,
                        last_used: Instant::now(),
                        requests: 0,
                        errors: 0,
                        last_error: None,
                        index_ready: false,
                        key: key.clone(),
                    });
                    continue;
                }
            };
            let alive = h.client.as_ref().map(|c| c.is_alive()).unwrap_or(false);
            out.push(HandleInfo {
                state: if alive { "running".to_string() } else { h.state.clone() },
                pid: h.client.as_ref().map(|c| c.pid()),
                binary: h.binary.clone(),
                binary_source: h.binary_source.clone(),
                started_at: h.started_at,
                last_used: h.last_used,
                requests: h.requests,
                errors: h.errors,
                last_error: h.last_error.clone(),
                index_ready: h.client.as_ref().map(|c| c.index_ready()).unwrap_or(false),
                key: key.clone(),
            });
        }
        out.sort_by(|a, b| a.key.0.cmp(&b.key.0).then(a.key.1.cmp(&b.key.1)));
        out
    }

    /// Background idle sweep: stop servers idle longer than the configured
    /// timeout (0 = disabled). Spawned once by the daemon.
    pub fn spawn_idle_sweep(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let cfg = self.effective_config();
                if cfg.idle_timeout_ms == 0 {
                    continue;
                }
                let timeout = Duration::from_millis(cfg.idle_timeout_ms);
                let keys: Vec<ServerKey> = self.handles.lock().await.keys().cloned().collect();
                for key in keys {
                    let handle = self.handle_for(&key).await;
                    let idle = {
                        let h = handle.lock().await;
                        h.last_used.elapsed() > timeout
                    };
                    if idle {
                        crate::log(&format!("idle-stopping {} @ {}", key.0, key.1.display()));
                        self.stop_server(&key.0, Some(&key.1)).await;
                    }
                }
            }
        });
    }

    /// Warmup (only when binary already installed): start + sync, no install.
    pub async fn warmup_file(&self, file: &Path) -> LspResult<()> {
        let cfg = self.effective_config();
        let abs = if file.is_absolute() { file.to_path_buf() } else { self.cwd.join(file) };
        let Some((def, root)) = server_for_file(&cfg, &abs, &self.cwd) else {
            return Ok(());
        };
        let def = def.clone();
        if self.resolve_binary_quick(&def, &root).is_none() {
            return Ok(()); // warmup never installs
        }
        let prep = self.prepare_file(&abs).await?;
        let _ = root;
        self.sync_prepared(&prep, false).await?;
        Ok(())
    }
}

pub fn server_key(def_id: &str, root: &Path) -> ServerKey {
    (def_id.to_string(), paths::canonical(root))
}

pub fn validate(prep_text: &str, line: u64, character: u64) -> LspResult<()> {
    validate_position(prep_text, line, character)
}

pub fn agent_lsp_dir() -> PathBuf {
    agent_dir().join("lsp")
}
pub fn mgd_root() -> PathBuf {
    managed_root()
}
