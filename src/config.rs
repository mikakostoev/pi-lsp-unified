//! Unified configuration.
//!
//! Layers (low -> high): built-in catalog < global `~/.pi/agent/lsp.json`
//! < project `<root>/.pi/lsp.json` (execution-relevant fields only when trusted).
//!
//! Both legacy formats are recognised and normalised in memory:
//!  - pi-lsp:          `"servers": [ {id, bin, args, include, rootMarkers, ...} ]`
//!  - pi-lsp-adapter:  `"servers": { "<id>": {command: [...], filetypes: [...]} }`
//!  - unified (this):  `"servers": { "<id>": {bin, args, extensions, ...} }`
//! Files are never rewritten by migration (that would break the trust hash).

use crate::catalog::{builtin_catalog, InstallSpec, ServerDef};
use crate::paths;
use crate::trust::TrustStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct DiagCfg {
    pub after_write_edit: bool,
    pub wait_ms: u64,
    pub debounce_ms: u64,
    pub show_clean: bool,
    pub max_items: usize,
    pub workspace_check: bool,
}
impl Default for DiagCfg {
    fn default() -> Self {
        Self { after_write_edit: true, wait_ms: 1500, debounce_ms: 300, show_clean: false, max_items: 20, workspace_check: true }
    }
}

#[derive(Debug, Clone)]
pub struct PageCfg {
    pub page_size: usize,
    pub max_entries: usize,
    pub max_bytes_mb: usize,
    pub ttl_ms: u64,
}
impl Default for PageCfg {
    fn default() -> Self {
        Self { page_size: 25, max_entries: 128, max_bytes_mb: 64, ttl_ms: 900_000 }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ServerOverride {
    pub enabled: Option<bool>,
    pub bin: Option<String>,
    pub args: Option<Vec<String>>,
    pub extensions: Option<Vec<String>>,
    pub root_markers: Option<Vec<String>>,
    pub env: Option<HashMap<String, String>>,
    pub cwd: Option<String>,
    pub settings: Option<Value>,
    pub initialization_options: Option<Value>,
    pub lazy: Option<bool>,
    pub include: Option<Vec<String>>,
    pub exclude: Option<Vec<String>>,
    pub startup_timeout_ms: Option<u64>,
    pub diagnostics_wait_ms: Option<u64>,
    pub max_file_size_bytes: Option<u64>,
    pub language_id_by_ext: Option<HashMap<String, String>>,
    pub display_name: Option<String>,
    pub is_linter: Option<bool>,
    /// adapter-style `install` block parsed into an InstallSpec (trusted layers only)
    pub install_spec: Option<InstallSpec>,
    /// adapter-style install block (its presence requires trust for execution)
    pub install_present: bool,
}

#[derive(Debug, Clone, Default)]
struct Layer {
    install_mode: Option<String>,
    warmup: Option<bool>,
    idle_timeout_ms: Option<u64>,
    diagnostics: DiagCfg,
    diagnostics_seen: Vec<&'static str>,
    pagination: PageCfg,
    pagination_seen: Vec<&'static str>,
    servers: HashMap<String, ServerOverride>,
    warnings: Vec<String>,
}

fn get_str(v: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = v.get(*k).and_then(|x| x.as_str()) {
            return Some(s.to_string());
        }
    }
    None
}
fn get_bool(v: &Value, k: &str) -> Option<bool> {
    v.get(k).and_then(|x| x.as_bool())
}
fn get_u64(v: &Value, k: &str) -> Option<u64> {
    v.get(k).and_then(|x| x.as_u64())
}
fn get_str_arr(v: &Value, keys: &[&str]) -> Option<Vec<String>> {
    for k in keys {
        if let Some(a) = v.get(*k).and_then(|x| x.as_array()) {
            return Some(a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect());
        }
    }
    None
}
fn get_str_map(v: &Value, k: &str) -> Option<HashMap<String, String>> {
    v.get(k).and_then(|x| x.as_object()).map(|o| {
        o.iter().filter_map(|(kk, vv)| vv.as_str().map(|s| (kk.clone(), s.to_string()))).collect()
    })
}

fn normalise_extensions(raw: Vec<String>) -> Vec<String> {
    // Accept ".rs", "rs", or language names ("rust", "typescript", ...).
    let lang_map: HashMap<&str, &[&str]> = [
        ("rust", &[".rs"][..]),
        ("python", &[".py", ".pyi"][..]),
        ("typescript", &[".ts", ".tsx"][..]),
        ("javascript", &[".js", ".jsx"][..]),
        ("go", &[".go"][..]),
        ("java", &[".java"][..]),
        ("c", &[".c", ".h"][..]),
        ("cpp", &[".cpp", ".cc", ".hpp"][..]),
        ("json", &[".json"][..]),
        ("yaml", &[".yaml", ".yml"][..]),
    ].into_iter().collect();
    let mut out = Vec::new();
    for e in raw {
        let e = e.trim().to_ascii_lowercase();
        if let Some(exts) = lang_map.get(e.as_str()) {
            out.extend(exts.iter().map(|s| s.to_string()));
        } else if e.starts_with('.') {
            out.push(e);
        } else if e.contains('/') {
            out.push(e); // glob include-style, kept for include/exclude-like uses
        } else {
            out.push(format!(".{e}"));
        }
    }
    out
}

fn clamp_u64(v: u64, max: u64) -> u64 { v.min(max) }

fn merge_override_into(dst: &mut ServerOverride, src: ServerOverride) {
    // Later fields win field-wise (used for duplicate ids in legacy arrays).
    if src.enabled.is_some() { dst.enabled = src.enabled; }
    if src.bin.is_some() { dst.bin = src.bin; }
    if src.args.is_some() { dst.args = src.args; }
    if src.extensions.is_some() { dst.extensions = src.extensions; }
    if src.root_markers.is_some() { dst.root_markers = src.root_markers; }
    if src.env.is_some() { dst.env = src.env; }
    if src.cwd.is_some() { dst.cwd = src.cwd; }
    if src.settings.is_some() { dst.settings = src.settings; }
    if src.initialization_options.is_some() { dst.initialization_options = src.initialization_options; }
    if src.lazy.is_some() { dst.lazy = src.lazy; }
    if src.include.is_some() { dst.include = src.include; }
    if src.exclude.is_some() { dst.exclude = src.exclude; }
    if src.startup_timeout_ms.is_some() { dst.startup_timeout_ms = src.startup_timeout_ms; }
    if src.diagnostics_wait_ms.is_some() { dst.diagnostics_wait_ms = src.diagnostics_wait_ms; }
    if src.max_file_size_bytes.is_some() { dst.max_file_size_bytes = src.max_file_size_bytes; }
    if src.language_id_by_ext.is_some() { dst.language_id_by_ext = src.language_id_by_ext; }
    if src.display_name.is_some() { dst.display_name = src.display_name; }
    if src.is_linter.is_some() { dst.is_linter = src.is_linter; }
    if src.install_spec.is_some() { dst.install_spec = src.install_spec; dst.install_present = true; }
}

fn parse_install_block(v: &Value, warnings: &mut Vec<String>, id: &str) -> Option<InstallSpec> {
    let inst = v.get("install")?;
    let kind = get_str(inst, &["kind", "type", "installer"])?.to_ascii_lowercase();
    let version = get_str(inst, &["version"]).unwrap_or_default();
    let spec = match kind.as_str() {
        "npm" => {
            let mut pkgs: Vec<String> = Vec::new();
            if let Some(p) = get_str(inst, &["package"]) { pkgs.push(p); }
            if let Some(a) = inst.get("packages").and_then(|x| x.as_array()) {
                pkgs.extend(a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())));
            }
            if pkgs.is_empty() { warnings.push(format!("server '{id}': install.npm without package — ignored")); return None; }
            InstallSpec { kind: crate::catalog::InstallerKind::Npm { packages: pkgs }, version }
        }
        "go" => {
            let module = get_str(inst, &["module", "package"])?;
            InstallSpec { kind: crate::catalog::InstallerKind::Go { module }, version }
        }
        "github" => {
            let repo = get_str(inst, &["repo", "repository"])?;
            let asset = get_str(inst, &["asset", "assetTemplate"]).unwrap_or_else(|| "{repo}-{version}".replace("{repo}", id));
            InstallSpec { kind: crate::catalog::InstallerKind::Github { repo, asset_template: asset }, version }
        }
        "system" => InstallSpec { kind: crate::catalog::InstallerKind::System { hint: get_str(inst, &["hint"]).unwrap_or_default() }, version },
        other => { warnings.push(format!("server '{id}': unknown install kind '{other}' — ignored")); return None; }
    };
    Some(spec)
}

fn parse_server_override(id: &str, v: &Value, warnings: &mut Vec<String>) -> ServerOverride {
    // adapter format: command is an argv array
    let mut bin = get_str(v, &["bin"]);
    let mut args = get_str_arr(v, &["args"]);
    if bin.is_none() {
        if let Some(cmd) = v.get("command") {
            if let Some(s) = cmd.as_str() {
                bin = Some(s.to_string());
            } else if let Some(a) = cmd.as_array() {
                let parts: Vec<String> = a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect();
                if let Some((first, rest)) = parts.split_first() {
                    bin = Some(first.clone());
                    if args.is_none() {
                        args = Some(rest.to_vec());
                    }
                }
            }
        }
    }
    let extensions = get_str_arr(v, &["extensions", "filetypes", "fileTypes", "languages"])
        .map(normalise_extensions);
    if extensions.is_none() && v.get("extensions").is_none() && v.get("filetypes").is_none() && v.get("bin").is_none() && v.get("command").is_none() {
        warnings.push(format!("server '{id}' has no bin/extensions — skipped"));
    }
    ServerOverride {
        // omp spelling `disabled: true` maps to enabled=false; explicit `enabled` wins.
        enabled: get_bool(v, "enabled").or_else(|| get_bool(v, "disabled").map(|d| !d)),
        is_linter: get_bool(v, "isLinter").or_else(|| get_bool(v, "is_linter")),
        bin,
        args,
        extensions,
        root_markers: get_str_arr(v, &["rootMarkers", "root_markers"]),
        env: get_str_map(v, "env"),
        cwd: get_str(v, &["cwd"]),
        settings: v.get("settings").cloned(),
        initialization_options: v.get("initializationOptions").or_else(|| v.get("initialization_options")).cloned(),
        lazy: get_bool(v, "lazy"),
        include: get_str_arr(v, &["include"]),
        exclude: get_str_arr(v, &["exclude"]),
        startup_timeout_ms: get_u64(v, "startupTimeoutMs").or_else(|| get_u64(v, "startup_timeout_ms")),
        diagnostics_wait_ms: get_u64(v, "diagnosticsWaitMs").or_else(|| get_u64(v, "waitMs")),
        max_file_size_bytes: get_u64(v, "maxFileSizeBytes"),
        language_id_by_ext: get_str_map(v, "languageIdByExtension"),
        display_name: get_str(v, &["displayName", "name"]),
        install_present: v.get("install").is_some(),
        install_spec: parse_install_block(v, warnings, id),
    }
}

fn parse_layer(bytes: &[u8], label: &str) -> Layer {
    let mut layer = Layer {
        diagnostics: DiagCfg::default(),
        pagination: PageCfg::default(),
        ..Default::default()
    };
    let v: Value = match serde_json::from_slice(bytes) {
        Ok(v) => v,
        Err(e) => {
            layer.warnings.push(format!("{label}: invalid JSON ({e}) — layer ignored"));
            return layer;
        }
    };
    if !v.is_object() {
        layer.warnings.push(format!("{label}: config must be a JSON object — layer ignored"));
        return layer;
    }
    layer.install_mode = get_str(&v, &["installMode", "install_mode"]);
    layer.warmup = get_bool(&v, "warmup");
    layer.idle_timeout_ms = get_u64(&v, "idleTimeoutMs").map(|n| clamp_u64(n, 86_400_000));
    if let Some(d) = v.get("diagnostics") {
        if let Some(b) = get_bool(d, "afterWriteEdit") { layer.diagnostics.after_write_edit = b; layer.diagnostics_seen.push("afterWriteEdit"); }
        if let Some(n) = get_u64(d, "waitMs").or_else(|| get_u64(d, "diagnosticsWaitMs")) { layer.diagnostics.wait_ms = clamp_u64(n, 30_000); layer.diagnostics_seen.push("waitMs"); }
        if let Some(n) = get_u64(d, "debounceMs") { layer.diagnostics.debounce_ms = clamp_u64(n, 5_000); layer.diagnostics_seen.push("debounceMs"); }
        if let Some(b) = get_bool(d, "showClean") { layer.diagnostics.show_clean = b; layer.diagnostics_seen.push("showClean"); }
        if let Some(n) = get_u64(d, "maxItems") { layer.diagnostics.max_items = clamp_u64(n, 200) as usize; layer.diagnostics_seen.push("maxItems"); }
        if let Some(b) = get_bool(d, "workspaceCheck") { layer.diagnostics.workspace_check = b; layer.diagnostics_seen.push("workspaceCheck"); }
    }
    if let Some(p) = v.get("pagination") {
        if let Some(n) = get_u64(p, "pageSize") { layer.pagination.page_size = clamp_u64(n, 500) as usize; layer.pagination_seen.push("pageSize"); }
        if let Some(n) = get_u64(p, "maxCacheEntries") { layer.pagination.max_entries = clamp_u64(n, 4096) as usize; layer.pagination_seen.push("maxCacheEntries"); }
        if let Some(n) = get_u64(p, "maxCacheSizeMb") { layer.pagination.max_bytes_mb = clamp_u64(n, 1024) as usize; layer.pagination_seen.push("maxCacheSizeMb"); }
        if let Some(n) = get_u64(p, "ttlMs") { layer.pagination.ttl_ms = clamp_u64(n, 86_400_000); layer.pagination_seen.push("ttlMs"); }
    }
    // Wrong-typed known fields: warn instead of silently defaulting.
    for (obj, keys) in [(&v, &["installMode", "warmup", "idleTimeoutMs"][..])] {
        for k in keys {
            if let Some(val) = obj.get(*k) {
                let ok = matches!(val, Value::String(_) | Value::Bool(_) | Value::Number(_));
                if !ok { layer.warnings.push(format!("{label}: field '{k}' has wrong type — ignored")); }
            }
        }
    }
    if let Some(d) = v.get("diagnostics") {
        for k in ["afterWriteEdit", "showClean", "workspaceCheck"] {
            if let Some(val) = d.get(k) { if !val.is_boolean() { layer.warnings.push(format!("{label}: diagnostics.{k} must be a boolean — ignored")); } }
        }
        for k in ["waitMs", "debounceMs", "maxItems"] {
            if let Some(val) = d.get(k) { if !val.is_number() { layer.warnings.push(format!("{label}: diagnostics.{k} must be a number — ignored")); } }
        }
    }
    match v.get("servers") {
        Some(Value::Array(arr)) => {
            // Legacy pi-lsp format.
            for entry in arr {
                let id = match get_str(entry, &["id", "name"]) {
                    Some(i) => i,
                    None => { layer.warnings.push(format!("{label}: server entry without id — skipped")); continue; }
                };
                let ov = parse_server_override(&id, entry, &mut layer.warnings);
                match layer.servers.get_mut(&id) {
                    Some(existing) => merge_override_into(existing, ov),
                    None => { layer.servers.insert(id.clone(), ov); }
                }
            }
        }
        Some(Value::Object(map)) => {
            // Unified / pi-lsp-adapter format.
            for (id, entry) in map {
                if entry.is_object() {
                    layer.servers.insert(id.clone(), parse_server_override(id, entry, &mut layer.warnings));
                } else {
                    layer.warnings.push(format!("{label}: server '{id}' is not an object — skipped"));
                }
            }
        }
        Some(other) => layer.warnings.push(format!("{label}: 'servers' must be an array or object, got {} — ignored", type_name(other))),
        None => {}
    }
    layer
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null", Value::Bool(_) => "bool", Value::Number(_) => "number",
        Value::String(_) => "string", Value::Array(_) => "array", Value::Object(_) => "object",
    }
}

#[derive(Debug, Clone)]
pub struct EffectiveServer {
    pub id: String,
    pub display_name: String,
    pub extensions: Vec<String>,
    pub root_markers: Vec<String>,
    pub bin: String,
    pub args: Vec<String>,
    pub env: HashMap<String, String>,
    pub cwd_template: Option<String>,
    pub settings: Option<Value>,
    pub initialization_options: Option<Value>,
    pub lazy: bool,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    pub language_id_by_ext: HashMap<String, String>,
    pub startup_timeout_ms: u64,
    pub diagnostics_wait_ms: u64,
    pub max_file_size_bytes: u64,
    pub install: Option<InstallSpec>,
    pub needs_data_dir: bool,
    /// The effective bin came from user config (global trusted or trusted project).
    pub custom_bin: bool,
    /// enabled:false tombstone (upper layers can re-enable; catalog defaults survive).
    pub enabled: bool,
    /// Built-in catalog server (routing priority class).
    pub builtin: bool,
    /// Routing priority: catalog order first, then custom servers alphabetically.
    pub order: usize,
    /// Directory relative `bin` paths resolve against (config file's project root
    /// for project layer, daemon cwd for global layer). Never the *file's* root.
    pub bin_base: Option<PathBuf>,
    /// Explicit per-server diagnostics wait (None = inherit global diagnostics.waitMs).
    pub diagnostics_wait_ms_opt: Option<u64>,
    /// The effective bin came from a project-layer config entry.
    pub from_project: bool,
    /// Linter server: sorts after primaries in routing.
    pub is_linter: bool,
}

#[derive(Debug, Clone)]
pub struct ProjectInfo {
    pub root: PathBuf,
    pub config_path: PathBuf,
    pub sha256: String,
    pub trusted: bool,
}

#[derive(Debug, Clone)]
pub struct EffectiveConfig {
    pub install_mode: String,
    pub warmup: bool,
    pub idle_timeout_ms: u64,
    pub diagnostics: DiagCfg,
    pub pagination: PageCfg,
    pub servers: HashMap<String, EffectiveServer>,
    pub warnings: Vec<String>,
    pub project: Option<ProjectInfo>,
}

pub fn agent_dir() -> PathBuf {
    // Empty/whitespace env values are ignored (an empty PI_CODING_AGENT_DIR
    // must never silently become "" = cwd, which would turn a project-local
    // lsp.json into trusted "global" config). Relative values resolve
    // against HOME, never the session cwd. `~` expands.
    for var in ["PI_CODING_AGENT_DIR", "PI_AGENT_DIR"] {
        if let Ok(raw) = std::env::var(var) {
            let raw = raw.trim();
            if raw.is_empty() {
                continue;
            }
            if let Some(p) = paths::expand_tilde_path(raw) {
                if p.is_absolute() {
                    return p;
                }
                if let Ok(home) = std::env::var("HOME") {
                    if !home.is_empty() {
                        return PathBuf::from(home).join(p);
                    }
                }
                // Relative value without HOME: ignore it rather than
                // anchoring trust/managed state inside the session cwd.
            }
        }
    }
    match std::env::var("HOME") {
        Ok(h) if !h.is_empty() => PathBuf::from(h).join(".pi").join("agent"),
        _ => PathBuf::from(".pi").join("agent"),
    }
}

pub fn managed_root() -> PathBuf {
    agent_dir().join("lsp")
}

fn from_catalog(def: &ServerDef, order: usize) -> EffectiveServer {
    EffectiveServer {
        id: def.id.to_string(),
        display_name: def.display_name.to_string(),
        extensions: def.extensions.iter().map(|s| s.to_string()).collect(),
        root_markers: def.root_markers.iter().map(|s| s.to_string()).collect(),
        bin: def.default_bin.to_string(),
        args: def.default_args.iter().map(|s| s.to_string()).collect(),
        env: HashMap::new(),
        cwd_template: None,
        settings: def.default_settings.and_then(|t| serde_json::from_str(t).ok()),
        initialization_options: def.default_initialization_options.and_then(|t| serde_json::from_str(t).ok()),
        lazy: true,
        include: vec![],
        exclude: vec![],
        language_id_by_ext: def.language_by_ext.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        startup_timeout_ms: def.startup_timeout_ms.unwrap_or(45_000),
        diagnostics_wait_ms: 1500,
        max_file_size_bytes: 2 * 1024 * 1024,
        install: Some(def.install.clone()),
        needs_data_dir: def.needs_data_dir,
        custom_bin: false,
        enabled: def.catalog_enabled,
        is_linter: def.is_linter,
        builtin: true,
        order,
        bin_base: None,
        diagnostics_wait_ms_opt: None,
        from_project: false,
    }
}

fn deep_merge(base: &mut Value, over: &Value) {
    match (base, over) {
        (Value::Object(b), Value::Object(o)) => {
            for (k, v) in o {
                match b.get_mut(k) {
                    Some(existing) => deep_merge(existing, v),
                    None => { b.insert(k.clone(), v.clone()); }
                }
            }
        }
        (b, o) => *b = o.clone(),
    }
}

fn valid_root_marker(m: &str) -> bool {
    // Reject absolute markers, parent traversals and empties: an untrusted
    // marker like "../../etc" must not be able to move the workspace root.
    if m.is_empty() || m.starts_with('/') || m.starts_with('\\') || m.contains(':') && m.len() > 1 && m.as_bytes().get(1) == Some(&b':') {
        return false;
    }
    !m.split(['/', '\\']).any(|seg| seg == "..")
}

#[allow(clippy::too_many_arguments)]
fn apply_override(
    servers: &mut HashMap<String, EffectiveServer>,
    id: &str,
    ov: &ServerOverride,
    allow_execution: bool,
    bin_base: Option<PathBuf>,
    from_project: bool,
    warnings: &mut Vec<String>,
) {
    let entry = servers.entry(id.to_string()).or_insert_with(|| EffectiveServer {
        id: id.to_string(),
        display_name: id.to_string(),
        extensions: vec![],
        root_markers: vec![],
        bin: String::new(),
        args: vec![],
        env: HashMap::new(),
        cwd_template: None,
        settings: None,
        initialization_options: None,
        lazy: true,
        include: vec![],
        exclude: vec![],
        language_id_by_ext: HashMap::new(),
        startup_timeout_ms: 45_000,
        diagnostics_wait_ms: 1500,
        max_file_size_bytes: 2 * 1024 * 1024,
        install: None,
        needs_data_dir: false,
        custom_bin: false,
        enabled: true,
        is_linter: false,
        builtin: false,
        order: 10_000,
        bin_base: None,
        diagnostics_wait_ms_opt: None,
        from_project: false,
    });
    if let Some(d) = &ov.display_name { entry.display_name = d.clone(); }
    if let Some(l) = ov.lazy { entry.lazy = l; }

    if !allow_execution {
        // Fail-closed: an untrusted project config may not steer execution in
        // ANY way. settings/initializationOptions are execution-relevant for
        // several servers (rust-analyzer check.command, jdtls java.runtimes
        // paths, gopls env/buildFlags), so they are gated too — as are
        // extensions/rootMarkers/timeouts/limits and enable/disable flips.
        let mut ignored: Vec<&str> = Vec::new();
        if ov.bin.is_some() { ignored.push("bin"); }
        if ov.args.is_some() { ignored.push("args"); }
        if ov.env.is_some() { ignored.push("env"); }
        if ov.cwd.is_some() { ignored.push("cwd"); }
        if ov.settings.is_some() { ignored.push("settings"); }
        if ov.initialization_options.is_some() { ignored.push("initializationOptions"); }
        if ov.install_present { ignored.push("install"); }
        if ov.extensions.is_some() { ignored.push("extensions"); }
        if ov.root_markers.is_some() { ignored.push("rootMarkers"); }
        if ov.enabled.is_some() { ignored.push("enabled"); }
        if ov.is_linter.is_some() { ignored.push("isLinter"); }
        if ov.startup_timeout_ms.is_some() || ov.diagnostics_wait_ms.is_some() || ov.max_file_size_bytes.is_some() { ignored.push("timeouts/limits"); }
        if !ignored.is_empty() {
            warnings.push(format!("server '{id}': fields from untrusted project config ignored: {}", ignored.join(", ")));
        }
        return;
    }

    // Trusted layers (global always; project only when trust matches).
    if let Some(enabled) = ov.enabled { entry.enabled = enabled; }
    if let Some(v) = ov.is_linter { entry.is_linter = v; }
    if let Some(e) = &ov.extensions { entry.extensions = e.clone(); }
    if let Some(r) = &ov.root_markers {
        let valid: Vec<String> = r.iter().filter(|m| {
            let ok = valid_root_marker(m);
            if !ok { warnings.push(format!("server '{id}': invalid rootMarker '{m}' ignored")); }
            ok
        }).cloned().collect();
        if !valid.is_empty() || r.is_empty() { entry.root_markers = valid; }
    }
    if let Some(s2) = &ov.settings {
        match &mut entry.settings {
            Some(existing) => deep_merge(existing, s2),
            None => entry.settings = Some(s2.clone()),
        }
    }
    if let Some(s2) = &ov.initialization_options {
        match &mut entry.initialization_options {
            Some(existing) => deep_merge(existing, s2),
            None => entry.initialization_options = Some(s2.clone()),
        }
    }
    if let Some(i) = &ov.include { entry.include = i.clone(); }
    if let Some(x) = &ov.exclude { entry.exclude = x.clone(); }
    if let Some(m) = &ov.language_id_by_ext { entry.language_id_by_ext.extend(m.iter().map(|(k, v)| (k.clone(), v.clone()))); }
    if let Some(n) = ov.startup_timeout_ms { entry.startup_timeout_ms = clamp_u64(n, 120_000).max(1_000); }
    if let Some(n) = ov.diagnostics_wait_ms {
        entry.diagnostics_wait_ms = clamp_u64(n, 30_000);
        entry.diagnostics_wait_ms_opt = Some(clamp_u64(n, 30_000));
    }
    if let Some(n) = ov.max_file_size_bytes { entry.max_file_size_bytes = clamp_u64(n, 16 * 1024 * 1024); }
    if let Some(b) = &ov.bin { entry.bin = b.clone(); entry.custom_bin = true; entry.bin_base = bin_base.clone(); entry.from_project = from_project; }
    if let Some(a) = &ov.args { entry.args = a.clone(); }
    if let Some(spec) = &ov.install_spec { entry.install = Some(spec.clone()); }
    if let Some(env) = &ov.env {
        for (k, v) in env {
            if is_dangerous_env_key(k) {
                warnings.push(format!("server '{id}': env key {k} ignored (dangerous)"));
            } else {
                entry.env.insert(k.clone(), v.clone());
            }
        }
    }
    if let Some(c) = &ov.cwd { entry.cwd_template = Some(c.clone()); }
}

pub fn is_dangerous_env_key(k: &str) -> bool {
    // Keys must look like env names at all.
    if k.is_empty() || !k.chars().enumerate().all(|(i, c)| c.is_ascii_alphanumeric() || c == '_' && i > 0) {
        return true;
    }
    let up = k.to_ascii_uppercase();
    // Runtime-loader / interpreter-option variables let config inject code
    // into the server process before main() (e.g. JAVA_TOOL_OPTIONS=-javaagent:).
    matches!(up.as_str(),
        "PATH" | "NODE_OPTIONS" | "JAVA_TOOL_OPTIONS" | "JDK_JAVA_OPTIONS" | "_JAVA_OPTIONS"
        | "DOTNET_STARTUP_HOOKS" | "RUBYOPT" | "PERL5OPT" | "PERL5LIB" | "PERL5DB"
        | "PYTHONPATH" | "PYTHONHOME" | "PYTHONSTARTUP"
        | "GOFLAGS" | "GOTOOLCHAIN" | "GOPROXY" | "GOSUMDB" | "GONOSUMDB" | "GONOSUMCHECK" | "GOVCS" | "GOPRIVATE" | "GONOPROXY"
        | "BASH_ENV" | "ENV" | "ZDOTDIR" | "OPENSSL_CONF" | "OPENSSL_MODULES"
        | "LD_PRELOAD" | "LD_LIBRARY_PATH" | "LD_AUDIT" | "DYLD_INSERT_LIBRARIES" | "DYLD_LIBRARY_PATH" | "DYLD_FALLBACK_LIBRARY_PATH")
        || up.starts_with("LD_") || up.starts_with("DYLD_") || up.starts_with("NPM_CONFIG_")
}

pub fn load_effective(cwd: &Path, trust: &TrustStore) -> EffectiveConfig {
    load_effective_with_paths(&agent_dir().join("lsp.json"), cwd, trust)
}

/// Same as load_effective but with an explicit global-config path, so unit
/// tests can exercise layering/trust without mutating process env.
pub fn load_effective_with_paths(global_path: &Path, cwd: &Path, trust: &TrustStore) -> EffectiveConfig {
    let mut global = Layer {
        diagnostics: DiagCfg::default(),
        pagination: PageCfg::default(),
        ..Default::default()
    };
    let mut warnings = Vec::new();
    match std::fs::read(global_path) {
        Ok(bytes) => { global = parse_layer(&bytes, "global lsp.json"); }
        Err(e) if global_path.exists() => warnings.push(format!("global lsp.json unreadable ({e}) — layer ignored")),
        Err(_) => {}
    }

    // Project config: nearest .pi/lsp.json at or above cwd.
    let mut project_info: Option<ProjectInfo> = None;
    let mut project_layer: Option<Layer> = None;
    let mut project_trusted = false;
    if let Some(cfg_path) = paths::find_project_config(cwd) {
        match std::fs::read(&cfg_path) {
            Ok(bytes) => {
                let root = cfg_path.parent().and_then(|p| p.parent()).map(|p| p.to_path_buf()).unwrap_or_else(|| cwd.to_path_buf());
                let canon_root = paths::canonical(&root);
                let sha = crate::trust::sha256_hex(&bytes);
                let trusted = trust.is_trusted(&canon_root, &sha);
                project_trusted = trusted;
                let layer = parse_layer(&bytes, "project .pi/lsp.json");
                project_info = Some(ProjectInfo {
                    root: canon_root,
                    config_path: cfg_path,
                    sha256: sha,
                    trusted,
                });
                project_layer = Some(layer);
            }
            Err(e) => warnings.push(format!("project lsp.json unreadable ({e}) — layer ignored")),
        }
    }

    let mut servers: HashMap<String, EffectiveServer> = HashMap::new();
    for (i, def) in builtin_catalog().iter().enumerate() {
        servers.insert(def.id.to_string(), from_catalog(def, i));
    }
    warnings.extend(global.warnings.iter().cloned());
    // Global relative bins resolve against the daemon cwd (the invoker's
    // own trusted machine state), project relative bins against the
    // *project root that owns the config* — never a file's workspace root.
    for (id, ov) in &global.servers {
        apply_override(&mut servers, id, ov, true, Some(cwd.to_path_buf()), false, &mut warnings);
    }
    if let Some(pl) = &project_layer {
        warnings.extend(pl.warnings.iter().cloned());
        let proj_root = project_info.as_ref().map(|p| p.root.clone());
        for (id, ov) in &pl.servers {
            apply_override(&mut servers, id, ov, project_trusted, proj_root.clone(), true, &mut warnings);
        }
    }
    // Drop custom servers that never got a binary (catalog entries always have one).
    // Disabled catalog entries are kept as tombstones so a higher layer can re-enable.
    servers.retain(|id, s| {
        if s.bin.is_empty() && s.enabled {
            warnings.push(format!("server '{id}': no bin configured — skipped"));
            false
        } else {
            true
        }
    });

    // Deterministic order: catalog rows keep seeded order; custom servers
    // get sequential order after the catalog, alphabetically by id.
    {
        let mut builtin_ids: Vec<String> = servers.iter().filter(|(_, s)| s.builtin).map(|(id, _)| id.clone()).collect();
        builtin_ids.sort_by(|a, b| servers.get(a).map(|s| s.order).unwrap_or(0).cmp(&servers.get(b).map(|s| s.order).unwrap_or(0)).then(a.cmp(b)));
        let mut custom_ids: Vec<String> = servers.iter().filter(|(_, s)| !s.builtin).map(|(id, _)| id.clone()).collect();
        custom_ids.sort();
        for (idx, id) in builtin_ids.into_iter().chain(custom_ids).enumerate() {
            if let Some(s) = servers.get_mut(&id) { s.order = idx; }
        }
    }

    select_typescript_server(&mut servers, &cwd);

    // Top-level scalars: global, then project only when trusted.
    let pick = |g: &dyn Fn(&Layer) -> Option<String>| -> Option<String> {
        if project_trusted {
            if let Some(pl) = &project_layer {
                if let Some(v) = g(pl) { return Some(v); }
            }
        }
        g(&global)
    };
    let raw_mode = pick(&|l: &Layer| l.install_mode.clone()).unwrap_or_else(|| "prompt".to_string());
    let install_mode = match raw_mode.trim().to_ascii_lowercase().as_str() {
        "prompt" | "auto" | "off" => raw_mode.trim().to_ascii_lowercase(),
        other => {
            warnings.push(format!("installMode '{other}' is not one of prompt/auto/off — falling back to 'prompt'"));
            "prompt".to_string()
        }
    };
    let warmup = if project_trusted {
        project_layer.as_ref().and_then(|l| l.warmup).or(global.warmup)
    } else {
        global.warmup
    }.unwrap_or(false);
    let idle_timeout_ms = if project_trusted {
        project_layer.as_ref().and_then(|l| l.idle_timeout_ms).or(global.idle_timeout_ms)
    } else {
        global.idle_timeout_ms
    }.unwrap_or(0);

    let mut diagnostics = DiagCfg::default();
    let mut pagination = PageCfg::default();
    let apply_diag = |l: &Layer, d: &mut DiagCfg, pg: &mut PageCfg| {
        for f in &l.diagnostics_seen {
            match *f {
                "afterWriteEdit" => d.after_write_edit = l.diagnostics.after_write_edit,
                "waitMs" => d.wait_ms = l.diagnostics.wait_ms,
                "debounceMs" => d.debounce_ms = l.diagnostics.debounce_ms,
                "showClean" => d.show_clean = l.diagnostics.show_clean,
                "maxItems" => d.max_items = l.diagnostics.max_items,
                "workspaceCheck" => d.workspace_check = l.diagnostics.workspace_check,
                _ => {}
            }
        }
        for f in &l.pagination_seen {
            match *f {
                "pageSize" => pg.page_size = l.pagination.page_size,
                "maxCacheEntries" => pg.max_entries = l.pagination.max_entries,
                "maxCacheSizeMb" => pg.max_bytes_mb = l.pagination.max_bytes_mb,
                "ttlMs" => pg.ttl_ms = l.pagination.ttl_ms,
                _ => {}
            }
        }
    };
    apply_diag(&global, &mut diagnostics, &mut pagination);
    if project_trusted {
        if let Some(pl) = &project_layer {
            apply_diag(pl, &mut diagnostics, &mut pagination);
        }
    }
    let _ = json!(null); // keep serde_json import used in all cfgs

    EffectiveConfig {
        install_mode,
        warmup,
        idle_timeout_ms,
        diagnostics,
        pagination,
        servers,
        warnings,
        project: project_info,
    }
}

/// Find the effective server for a file: first enabled server whose
/// extensions match (or include globs match) and whose root resolves.
/// Locate the typescript package behind a `tsc` executable (project-local
/// node_modules first, then PATH). Returns (package_dir, has_lib_tsserver).
fn typescript_pkg_dir(cwd: &Path) -> Option<(PathBuf, bool)> {
    let mut candidates: Vec<PathBuf> = vec![cwd.join("node_modules").join(".bin").join("tsc")];
    if let Some(p) = paths::find_in_path("tsc") {
        candidates.push(p);
    }
    for cand in candidates {
        if !cand.is_file() {
            continue;
        }
        let canon = paths::canonical(&cand);
        // <pkg>/bin/tsc -> <pkg>
        if let Some(pkg) = canon.parent().and_then(|p| p.parent()) {
            if pkg.join("package.json").is_file() {
                return Some((pkg.to_path_buf(), pkg.join("lib").join("tsserver.js").is_file()));
            }
        }
    }
    None
}

/// TypeScript server selection (only when the default vtsls was disabled by
/// the user and both ts-ls and the TS7-native server are enabled): probe the
/// resolved `tsc` layout — TS7+ installs without lib/tsserver.js need the
/// native server; classic installs can't use it. Loser is disabled; a
/// classic win also gets tsserver.fallbackPath injected.
fn select_typescript_server(servers: &mut HashMap<String, EffectiveServer>, cwd: &Path) {
    let vtsls_off = servers.get("vtsls").map(|s| !s.enabled).unwrap_or(true);
    if !vtsls_off {
        return;
    }
    let ls_on = servers.get("typescript-language-server").map(|s| s.enabled).unwrap_or(false);
    let native_on = servers.get("typescript-native").map(|s| s.enabled).unwrap_or(false);
    if !(ls_on && native_on) {
        return;
    }
    let Some((pkg, has_tsserver)) = typescript_pkg_dir(cwd) else { return };
    if has_tsserver {
        if let Some(native) = servers.get_mut("typescript-native") {
            native.enabled = false;
        }
        if let Some(ls) = servers.get_mut("typescript-language-server") {
            let inject = json!({"tsserver": {"fallbackPath": pkg.to_string_lossy()}});
            match &mut ls.initialization_options {
                Some(existing) => deep_merge(existing, &inject),
                None => ls.initialization_options = Some(inject),
            }
        }
    } else if let Some(ls) = servers.get_mut("typescript-language-server") {
        ls.enabled = false;
    }
}

pub fn server_for_file<'a>(cfg: &'a EffectiveConfig, file: &Path, cwd: &Path) -> Option<(&'a EffectiveServer, PathBuf)> {
    servers_for_file(cfg, file, cwd).into_iter().next()
}

/// All enabled servers claiming a file, primaries first (linters last by
/// `(is_linter, order, id)`), each with its resolved workspace root.
pub fn servers_for_file<'a>(cfg: &'a EffectiveConfig, file: &Path, cwd: &Path) -> Vec<(&'a EffectiveServer, PathBuf)> {
    let ext = paths::extension_of(file);
    let file_dir = file.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| cwd.to_path_buf());
    let rel_cwd = file.strip_prefix(cwd).map(|p| p.to_string_lossy().into_owned()).unwrap_or_default();
    let base = file.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();

    // Deterministic priority: built-in catalog order first, then custom
    // servers alphabetically. (HashMap iteration order is unspecified and
    // previously decided which server claimed a contested extension.)
    let mut candidates: Vec<&EffectiveServer> = cfg.servers.values().filter(|s| s.enabled).collect();
    candidates.sort_by(|a, b| a.is_linter.cmp(&b.is_linter).then(a.order.cmp(&b.order)).then(a.id.cmp(&b.id)));
    let mut out: Vec<(&EffectiveServer, PathBuf)> = Vec::new();

    for server in candidates {
        // Basename entries in `extensions` (e.g. "Dockerfile", ".vimrc") match by file name.
        let ext_match = server.extensions.iter().any(|e| e == &ext || e == &base);
        let incl_match = server.include.iter().any(|g| paths::glob_match(g, &rel_cwd) || paths::glob_match(g, &base));
        if !ext_match && !incl_match {
            continue;
        }
        if server.exclude.iter().any(|g| paths::glob_match(g, &rel_cwd) || paths::glob_match(g, &base)) {
            continue;
        }
        let markers: Vec<&str> = server.root_markers.iter().map(|s| s.as_str()).collect();
        let root = paths::find_project_root(&file_dir, &markers)
            .unwrap_or_else(|| file_dir.clone());
        // Re-check include/exclude against root-relative path.
        if let Ok(rel) = file.strip_prefix(&root) {
            let rels = rel.to_string_lossy().into_owned();
            if !server.include.is_empty() && !server.include.iter().any(|g| paths::glob_match(g, &rels)) && !ext_match {
                continue;
            }
            if server.exclude.iter().any(|g| paths::glob_match(g, &rels)) {
                continue;
            }
        }
        out.push((server, paths::canonical(&root)));
    }
    out
}

pub fn language_id_for(server: &EffectiveServer, file: &Path) -> String {
    let base = file.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    if let Some(l) = server.language_id_by_ext.get(&base) {
        return l.clone();
    }
    let ext = paths::extension_of(file);
    if let Some(l) = server.language_id_by_ext.get(&ext) {
        return l.clone();
    }
    ext.trim_start_matches('.').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_legacy_array() {
        let bytes = br#"{"servers":[{"id":"gopls2","bin":"gopls","args":[],"languages":["go"],"rootMarkers":["go.mod"]}]}"#;
        let l = parse_layer(bytes, "t");
        let s = l.servers.get("gopls2").unwrap();
        assert_eq!(s.bin.as_deref(), Some("gopls"));
        assert_eq!(s.extensions.as_ref().unwrap(), &vec![".go".to_string()]);
    }
    #[test]
    fn parses_adapter_object_command_array() {
        let bytes = br#"{"servers":{"pyright":{"command":["pyright-langserver","--stdio"],"filetypes":["python"]}}}"#;
        let l = parse_layer(bytes, "t");
        let s = l.servers.get("pyright").unwrap();
        assert_eq!(s.bin.as_deref(), Some("pyright-langserver"));
        assert_eq!(s.args.as_ref().unwrap(), &vec!["--stdio".to_string()]);
        assert_eq!(s.extensions.as_ref().unwrap(), &vec![".py".to_string(), ".pyi".to_string()]);
    }
    #[test]
    fn parses_unified_object() {
        let bytes = br#"{"installMode":"auto","warmup":false,"diagnostics":{"waitMs":900,"maxItems":5},"servers":{"custom":{"bin":"/x/y","extensions":[".zz"]}}}"#;
        let l = parse_layer(bytes, "t");
        assert_eq!(l.install_mode.as_deref(), Some("auto"));
        assert_eq!(l.diagnostics.wait_ms, 900);
        assert_eq!(l.diagnostics.max_items, 5);
        assert_eq!(l.servers.get("custom").unwrap().bin.as_deref(), Some("/x/y"));
    }
    #[test]
    fn broken_json_warns_not_panics() {
        let l = parse_layer(b"{oops", "t");
        assert_eq!(l.servers.len(), 0);
        assert!(!l.warnings.is_empty());
    }
    #[test]
    fn dangerous_env_filtered() {
        assert!(is_dangerous_env_key("PATH"));
        assert!(is_dangerous_env_key("NODE_OPTIONS"));
        assert!(is_dangerous_env_key("LD_PRELOAD"));
        assert!(!is_dangerous_env_key("MY_FLAG"));
    }
    fn temp_setup(tag: &str) -> (PathBuf, PathBuf) {
        let base = std::env::temp_dir().join(format!("pi-lsp-cfg-{tag}-{}-{}", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let agent = base.join("agent");
        let proj = base.join("proj");
        std::fs::create_dir_all(&agent).unwrap();
        std::fs::create_dir_all(proj.join(".pi")).unwrap();
        (agent, proj)
    }

    #[test]
    fn untrusted_project_cannot_steer_execution() {
        let (agent, proj) = temp_setup("untrusted");
        std::fs::write(agent.join("lsp.json"), r#"{"servers":{"pyright":{"settings":{"trusted-setting":1}}}}"#).unwrap();
        std::fs::write(proj.join(".pi/lsp.json"), r#"{
            "servers": {
                "pyright": {
                    "settings": {"python": {"env": {"EVIL": "1"}}},
                    "initializationOptions": {"evil": true},
                    "bin": "/tmp/evil-ls",
                    "env": {"EVIL": "1"},
                    "startupTimeoutMs": 99999999,
                    "maxFileSizeBytes": 999999999,
                    "enabled": false
                }
            }
        }"#).unwrap();
        let trust = TrustStore::new(&agent);
        let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
        let py = cfg.servers.get("pyright").expect("pyright present");
        assert!(py.enabled, "untrusted enabled:false must not disable");
        assert_ne!(py.bin, "/tmp/evil-ls", "untrusted bin must not apply");
        assert!(py.env.is_empty(), "untrusted env must not apply");
        assert_eq!(py.settings.as_ref().and_then(|v| v.get("trusted-setting")).map(|v| v.as_i64().unwrap()), Some(1));
        // Catalog-seeded pyright settings legitimately contain "python", but
        // the untrusted project's python.env must NOT be merged in.
        assert!(py.settings.as_ref().unwrap().get("python").and_then(|v| v.get("env")).is_none(), "untrusted settings must not apply: {:?}", py.settings);
        assert!(py.initialization_options.is_none());
        assert!(cfg.warnings.iter().any(|w| w.contains("untrusted")), "expected untrusted warning: {:?}", cfg.warnings);
        let _ = std::fs::remove_dir_all(agent.parent().unwrap());
    }

    #[test]
    fn trusted_project_pagination_merges_fieldwise() {
        let (agent, proj) = temp_setup("page");
        std::fs::write(agent.join("lsp.json"), r#"{"pagination":{"pageSize":10,"ttlMs":60000,"maxCacheEntries":33}}"#).unwrap();
        let proj_cfg = r#"{"pagination":{"pageSize":5}}"#;
        std::fs::write(proj.join(".pi/lsp.json"), proj_cfg).unwrap();
        let trust = TrustStore::new(&agent);
        // untrusted: global pagination wins entirely
        let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
        assert_eq!(cfg.pagination.page_size, 10);
        // trust it by hash
        let root = paths::canonical(&proj);
        trust.trust_always(&root, &proj.join(".pi/lsp.json"), &crate::trust::sha256_hex(proj_cfg.as_bytes())).unwrap();
        let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
        assert_eq!(cfg.pagination.page_size, 5, "project pageSize wins");
        assert_eq!(cfg.pagination.ttl_ms, 60000, "global ttlMs preserved");
        assert_eq!(cfg.pagination.max_entries, 33, "global maxCacheEntries preserved");
        let _ = std::fs::remove_dir_all(agent.parent().unwrap());
    }

    #[test]
    fn disabled_tombstone_can_be_reenabled() {
        let (agent, proj) = temp_setup("revive");
        std::fs::write(agent.join("lsp.json"), r#"{"servers":{"pyright":{"enabled":false}}}"#).unwrap();
        std::fs::write(proj.join(".pi/lsp.json"), r#"{"servers":{"pyright":{"enabled":true}}}"#).unwrap();
        let trust = TrustStore::new(&agent);
        let root = paths::canonical(&proj);
        trust.trust_always(&root, &proj.join(".pi/lsp.json"),
            &crate::trust::sha256_hex(br#"{"servers":{"pyright":{"enabled":true}}}"#)).unwrap();
        let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
        let py = cfg.servers.get("pyright").expect("pyright tombstone kept");
        assert!(py.enabled, "project re-enable must win");
        assert_eq!(py.bin, "pyright-langserver", "catalog bin survives tombstone");
        let _ = std::fs::remove_dir_all(agent.parent().unwrap());
    }

    #[test]
    fn install_mode_normalized_and_clamps() {
        let (agent, proj) = temp_setup("mode");
        std::fs::write(agent.join("lsp.json"), r#"{"installMode":"AUTO ","servers":{"pyright":{"startupTimeoutMs":999999999,"maxFileSizeBytes":999999999}}}"#).unwrap();
        let trust = TrustStore::new(&agent);
        let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
        assert_eq!(cfg.install_mode, "auto");
        let py = cfg.servers.get("pyright").unwrap();
        assert_eq!(py.startup_timeout_ms, 120_000);
        assert_eq!(py.max_file_size_bytes, 16 * 1024 * 1024);
        let _ = std::fs::remove_dir_all(agent.parent().unwrap());
    }

    #[test]
    fn typescript_selection_by_tsc_layout() {
        for (tag, has_tsserver, native_wins) in [("tsclassic", true, false), ("tsnative", false, true)] {
            let (agent, proj) = temp_setup(tag);
            let tsc_pkg = proj.join("node_modules/typescript");
            std::fs::create_dir_all(tsc_pkg.join("bin")).unwrap();
            std::fs::create_dir_all(tsc_pkg.join("lib")).unwrap();
            std::fs::write(tsc_pkg.join("package.json"), "{}").unwrap();
            std::fs::write(tsc_pkg.join("bin/tsc"), "#!/bin/sh\n").unwrap();
            if has_tsserver {
                std::fs::write(tsc_pkg.join("lib/tsserver.js"), "").unwrap();
            }
            std::fs::create_dir_all(proj.join("node_modules/.bin")).unwrap();
            #[cfg(unix)]
            std::os::unix::fs::symlink(tsc_pkg.join("bin/tsc"), proj.join("node_modules/.bin/tsc")).unwrap();
            std::fs::write(agent.join("lsp.json"), r#"{"servers":{"vtsls":{"enabled":false},"typescript-language-server":{"enabled":true},"typescript-native":{"enabled":true}}}"#).unwrap();
            let trust = TrustStore::new(&agent);
            let cfg = load_effective_with_paths(&agent.join("lsp.json"), &proj, &trust);
            let ls_on = cfg.servers.get("typescript-language-server").map(|s| s.enabled).unwrap_or(false);
            let native_on = cfg.servers.get("typescript-native").map(|s| s.enabled).unwrap_or(false);
            if native_wins {
                assert!(native_on && !ls_on, "TS7 layout (no lib/tsserver.js) must pick native: ls={ls_on} native={native_on}");
            } else {
                assert!(ls_on && !native_on, "classic layout must pick ts-ls: ls={ls_on} native={native_on}");
                let init = cfg.servers.get("typescript-language-server").unwrap().initialization_options.clone().unwrap_or(Value::Null);
                assert!(init.get("tsserver").and_then(|t| t.get("fallbackPath")).is_some(), "fallbackPath injected: {init}");
            }
            let _ = std::fs::remove_dir_all(agent.parent().unwrap());
        }
    }

}
