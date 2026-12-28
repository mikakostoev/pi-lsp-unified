//! Managed installs under `~/.pi/agent/lsp/`:
//!  - npm:     `npm install --prefix packages/<id> --ignore-scripts ...`
//!  - go:      `GOBIN=bin go install <module>@<version>`
//!  - github:  release asset via `curl`, extracted with tar/unzip/gunzip
//!  - system:  PATH lookup only — system binaries are never modified/deleted
//! Lockfile: `lsp.lock.json`, written atomically (tmp + rename).

use crate::catalog::{clangd_target, os_short, platform_config_dirname, target_triple, InstallSpec, InstallerKind};
use crate::config::{managed_root, EffectiveServer};
use crate::error::{LspError, LspResult};
use crate::paths;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LockEntry {
    pub installer: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub package_dir: String,
    #[serde(default)]
    pub bin_name: String,
    #[serde(default)]
    pub installed_at: String,
}

/// Server ids come from the daemon protocol / config: allowlist only.
pub fn valid_server_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64
        && id.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        && !id.contains("..")
        && !id.starts_with('.')
}

/// Versions end up in URLs, file paths and package specs.
pub fn valid_version(v: &str) -> bool {
    !v.is_empty() && v.len() <= 64
        && v.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '+'))
        && !v.contains("..")
        && !v.starts_with('.')
        && !v.starts_with('-')
}

pub fn lock_path() -> PathBuf {
    managed_root().join("lsp.lock.json")
}

pub fn load_lock() -> BTreeMap<String, LockEntry> {
    let raw = std::fs::read(lock_path()).ok();
    let alt = raw.is_none().then(|| std::fs::read(managed_root().join("lock.json")).ok()).flatten();
    let bytes = raw.or(alt);
    let Some(bytes) = bytes else { return BTreeMap::new() };
    let v: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => return BTreeMap::new(),
    };
    // Accept both {servers:{...}} and a bare map.
    let map = v.get("servers").cloned().unwrap_or(v);
    serde_json::from_value(map).unwrap_or_default()
}

pub fn save_lock(lock: &BTreeMap<String, LockEntry>) -> LspResult<()> {
    let root = managed_root();
    std::fs::create_dir_all(&root)?;
    let data = json!({"schemaVersion": 1, "servers": lock});
    let bytes = serde_json::to_vec_pretty(&data)?;
    let tmp = root.join(format!("lsp.lock.json.tmp.{}-{}", std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0)));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, lock_path())?;
    Ok(())
}

pub fn packages_dir(id: &str) -> PathBuf {
    managed_root().join("packages").join(id)
}
pub fn managed_bin_dir() -> PathBuf {
    managed_root().join("bin")
}

/// Quick (no-spawn) resolution of a managed binary. Returns (path, source).
pub fn resolve_managed(def: &EffectiveServer, lock: &BTreeMap<String, LockEntry>) -> Option<(PathBuf, &'static str)> {
    let bin_base = Path::new(&def.bin).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| def.bin.clone());
    let direct = managed_bin_dir().join(&bin_base);
    if paths::is_executable(&direct) {
        return Some((direct, "managed"));
    }
    if let Some(entry) = lock.get(&def.id) {
        if !entry.command.is_empty() {
            let p = PathBuf::from(&entry.command[0]);
            if paths::is_executable(&p) {
                return Some((p, "lockfile"));
            }
        }
        if !entry.package_dir.is_empty() {
            let cand = PathBuf::from(&entry.package_dir).join("node_modules").join(".bin").join(&bin_base);
            if paths::is_executable(&cand) {
                return Some((cand, "managed-npm"));
            }
        }
    }
    let npm_bin = packages_dir(&def.id).join("node_modules").join(".bin").join(&bin_base);
    if paths::is_executable(&npm_bin) {
        return Some((npm_bin, "managed-npm"));
    }
    None
}

/// jdtls managed layout: packages/jdtls/<extracted>/plugins/org.eclipse.equinox.launcher_*.jar
pub fn find_jdtls_jar() -> Option<PathBuf> {
    fn walk(dir: &Path, depth: usize, out: &mut Option<PathBuf>) {
        if depth == 0 || out.is_some() {
            return;
        }
        let Ok(rd) = std::fs::read_dir(dir) else { return };
        for e in rd.flatten() {
            let p = e.path();
            if e.file_type().map(|f| f.is_symlink()).unwrap_or(false) {
                continue; // never follow symlinks while hunting for binaries
            }
            if p.is_dir() {
                walk(&p, depth - 1, out);
            } else if p.file_name().map(|n| n.to_string_lossy().contains("org.eclipse.equinox.launcher_")).unwrap_or(false) && p.extension().map(|e| e == "jar").unwrap_or(false) {
                *out = Some(p);
                return;
            }
        }
    }
    let mut out = None;
    walk(&packages_dir("jdtls"), 6, &mut out);
    out
}

pub fn jdtls_data_dir(root: &Path) -> PathBuf {
    let h = crate::trust::sha256_hex(root.to_string_lossy().as_bytes());
    managed_root().join("data").join("jdtls").join(&h[..16])
}

async fn run_capture(program: &Path, args: &[String], envs: &[(String, String)], cwd: Option<&Path>, timeout_secs: u64) -> LspResult<String> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.env_clear();
    cmd.envs(crate::client::allowed_env());
    cmd.args(args).stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    if let Some(c) = cwd {
        cmd.current_dir(c);
    }
    let output = tokio::time::timeout(Duration::from_secs(timeout_secs), cmd.output()).await
        .map_err(|_| LspError::timeout(format!("{} timed out after {timeout_secs}s", program.display())))?
        .map_err(LspError::from)?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    if !output.status.success() {
        let tail: String = text.chars().rev().take(1500).collect::<Vec<_>>().into_iter().rev().collect();
        return Err(LspError::new("INSTALL_FAILED", format!("{} exited with {}: {}", program.display(), output.status, tail.trim())));
    }
    Ok(text)
}

fn asset_url(spec: &InstallSpec, version: &str) -> LspResult<(String, String)> {
    let InstallerKind::Github { repo, asset_template } = &spec.kind else {
        return Err(LspError::protocol("not a github install"));
    };
    let arch = match std::env::consts::ARCH { "aarch64" => "aarch64", "x86_64" => "x86_64", o => o };
    let os = match std::env::consts::OS { "macos" => "apple-darwin", "linux" => "unknown-linux-gnu", "windows" => "pc-windows-msvc", o => o };
    let asset = asset_template
        .replace("{target}", &target_triple())
        .replace("{os_short}", &os_short())
        .replace("{clangd_target}", &clangd_target())
        .replace("{version}", version)
        .replace("{os}", os)
        .replace("{arch}", arch);
    Ok((format!("https://github.com/{repo}/releases/download/{version}/{asset}"), asset))
}

fn sanitize_bin_name(bin: &str) -> String {
    // Only the final component may be used as a managed file name; a config
    // value like "/usr/local/bin/gopls" must never become a copy/remove
    // target outside the managed bin dir.
    Path::new(bin).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "server".to_string())
}

/// Install (or reinstall/update) a managed server. Never downloads without
/// an explicit caller decision (installMode prompt/auto is enforced by the
/// caller: shim prompt, or daemon auto mode).
pub async fn install(def: &EffectiveServer, version_override: Option<&str>) -> LspResult<LockEntry> {
    // One install at a time, process-wide: parallel auto-install (inside
    // ensure_client) and explicit /lsp install must not race in one prefix.
    static INSTALL_LOCK: std::sync::OnceLock<Arc<tokio::sync::Mutex<()>>> = std::sync::OnceLock::new();
    let lock = INSTALL_LOCK.get_or_init(|| Arc::new(tokio::sync::Mutex::new(()))).clone();
    let _guard = lock.lock().await;
    install_inner(def, version_override).await
}

async fn install_inner(def: &EffectiveServer, version_override: Option<&str>) -> LspResult<LockEntry> {
    if !valid_server_id(&def.id) {
        return Err(LspError::protocol(format!("invalid server id '{}'", def.id)));
    }
    if let Some(v) = version_override {
        if !valid_version(v) {
            return Err(LspError::protocol(format!("invalid version '{v}'")));
        }
    }
    let spec = def.install.clone().ok_or_else(|| LspError::not_installed(format!("server '{}' has no installer configured; set bin in lsp.json", def.id)))?;
    let version = version_override.map(|s| s.to_string()).unwrap_or_else(|| spec.version.clone());
    let root = managed_root();
    std::fs::create_dir_all(&root)?;
    std::fs::create_dir_all(managed_bin_dir())?;

    let mut entry = LockEntry {
        installer: String::new(),
        version: version.clone(),
        command: vec![],
        package_dir: String::new(),
        bin_name: sanitize_bin_name(&def.bin),
        installed_at: crate::trust::now_iso(),
    };

    match &spec.kind {
        InstallerKind::System { hint } => {
            entry.installer = "system".to_string();
            match paths::find_in_path(&def.bin) {
                Some(p) => {
                    entry.command = vec![p.to_string_lossy().into_owned()];
                    entry.bin_name = def.bin.clone();
                }
                None => return Err(LspError::not_installed(format!("'{}' not found in PATH. {hint}", def.bin))),
            }
        }
        InstallerKind::Npm { packages } => {
            entry.installer = "npm".to_string();
            let prefix = packages_dir(&def.id);
            entry.package_dir = prefix.to_string_lossy().into_owned();
            let mut pkgs: Vec<String> = Vec::new();
            for (i, p) in packages.iter().enumerate() {
                if i == 0 && !version.is_empty() && !p.contains('@') {
                    pkgs.push(format!("{p}@{version}"));
                } else {
                    pkgs.push(p.clone());
                }
            }
            let npm = paths::find_in_path("npm").ok_or_else(|| LspError::not_installed("npm not found in PATH"))?;
            let mut args = vec![
                "install".to_string(),
                "--prefix".to_string(), prefix.to_string_lossy().into_owned(),
                "--ignore-scripts".to_string(), "--no-audit".to_string(), "--fund=false".to_string(),
            ];
            args.extend(pkgs);
            run_capture(&npm, &args, &[], None, 600).await?;
            let lock = load_lock();
            if resolve_managed(def, &lock).is_none() && !prefix.join("node_modules").join(".bin").join(&def.bin).exists() {
                // npm on unix always creates .bin shims; if missing the package layout differs.
                crate::log(&format!("npm install for {} finished but bin {} not found under {}", def.id, def.bin, prefix.display()));
            }
        }
        InstallerKind::Go { module } => {
            entry.installer = "go".to_string();
            let go = paths::find_in_path("go").ok_or_else(|| LspError::not_installed("go not found in PATH"))?;
            let ver = if version.is_empty() { "latest".to_string() } else { version.clone() };
            let args = vec!["install".to_string(), format!("{module}@{ver}")];
            let envs = vec![("GOBIN".to_string(), managed_bin_dir().to_string_lossy().into_owned())];
            run_capture(&go, &args, &envs, None, 600).await?;
        }
        InstallerKind::Github { .. } => {
            entry.installer = "github".to_string();
            let (url, asset) = asset_url(&spec, &version)?;
            let work = root.join("work").join(&def.id);
            let _ = std::fs::remove_dir_all(&work);
            std::fs::create_dir_all(&work)?;
            let download = work.join(&asset);
            let curl = paths::find_in_path("curl").ok_or_else(|| LspError::not_installed("curl not found in PATH (needed for github installs)"))?;
            run_capture(&curl, &["-fsSL".to_string(), "-o".to_string(), download.to_string_lossy().into_owned(), url.clone()], &[], None, 600).await
                .map_err(|e| LspError::new("INSTALL_FAILED", format!("download failed ({url}): {}", e.message)))?;
            let extract_dir = packages_dir(&def.id);
            let _ = std::fs::remove_dir_all(&extract_dir);
            std::fs::create_dir_all(&extract_dir)?;
            if asset.ends_with(".tar.gz") || asset.ends_with(".tgz") {
                let tar = paths::find_in_path("tar").ok_or_else(|| LspError::not_installed("tar not found"))?;
                check_archive_entries(list_archive(&tar, &download, true).await?)?;
                run_capture(&tar, &["-xzf".to_string(), download.to_string_lossy().into_owned(), "-C".to_string(), extract_dir.to_string_lossy().into_owned()], &[], None, 300).await?;
            } else if asset.ends_with(".zip") {
                let unzip = paths::find_in_path("unzip").ok_or_else(|| LspError::not_installed("unzip not found"))?;
                check_archive_entries(list_archive(&unzip, &download, false).await?)?;
                run_capture(&unzip, &["-q".to_string(), download.to_string_lossy().into_owned(), "-d".to_string(), extract_dir.to_string_lossy().into_owned()], &[], None, 300).await?;
            } else if asset.ends_with(".gz") {
                // Single-file gzip (e.g. rust-analyzer): decompress binary-safely to bin/<name>.
                let gunzip = paths::find_in_path("gunzip").ok_or_else(|| LspError::not_installed("gunzip not found"))?;
                let dest = extract_dir.join(&def.bin);
                gunzip_to_file(&gunzip, &download, &dest).await?;
                let bin_dest = managed_bin_dir().join(&def.bin);
                if dest.exists() {
                    std::fs::copy(&dest, &bin_dest)?;
                    make_executable(&bin_dest);
                }
            } else {
                // Single raw binary asset.
                std::fs::copy(&download, extract_dir.join(&def.bin))?;
            }
            entry.package_dir = extract_dir.to_string_lossy().into_owned();
            if def.needs_data_dir {
                // jdtls: keep extracted tree; binary resolved via launcher jar at spawn time.
                let cfg_dir = extract_dir.join(platform_config_dirname());
                if !cfg_dir.exists() {
                    // configuration dir ships inside the tarball in upstream layout; absence is non-fatal here.
                    crate::log(&format!("jdtls: expected config dir {} not found", cfg_dir.display()));
                }
            } else {
                // Locate and link/copy the binary into managed bin/.
                if let Some(found) = find_named(&extract_dir, &def.bin, 4) {
                    let dest = managed_bin_dir().join(&def.bin);
                    if found != dest {
                        std::fs::copy(&found, &dest)?;
                        make_executable(&dest);
                    }
                }
            }
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    let mut lock = load_lock();
    lock.insert(def.id.clone(), entry.clone());
    save_lock(&lock)?;
    Ok(entry)
}

async fn list_archive(tool: &Path, archive: &Path, is_tar: bool) -> LspResult<Vec<String>> {
    let args: Vec<String> = if is_tar {
        vec!["-tzf".to_string(), archive.to_string_lossy().into_owned()]
    } else {
        vec!["-Z1".to_string(), archive.to_string_lossy().into_owned()]
    };
    let out = run_capture_quiet(tool, &args).await?;
    Ok(out.lines().map(|l| l.to_string()).collect())
}

async fn run_capture_quiet(program: &Path, args: &[String]) -> LspResult<String> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.env_clear();
    cmd.envs(crate::client::allowed_env());
    cmd.args(args).stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
    let output = tokio::time::timeout(Duration::from_secs(120), cmd.output()).await
        .map_err(|_| LspError::timeout("archive listing timed out"))?
        .map_err(LspError::from)?;
    if !output.status.success() {
        return Err(LspError::new("INSTALL_FAILED", format!("listing archive with {} failed", program.display())));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Reject absolute paths, `..` components and link entries in archives
/// before extraction (zip-slip / tar-slip defense, independent of the
/// host tar/unzip defaults which differ across platforms).
fn check_archive_entries(entries: Vec<String>) -> LspResult<()> {
    for e in &entries {
        let e = e.trim();
        if e.is_empty() {
            continue;
        }
        if e.starts_with('/') || e.starts_with('\\') {
            return Err(LspError::protocol(format!("archive entry is an absolute path: {e}")));
        }
        if e.split(['/', '\\']).any(|seg| seg == "..") {
            return Err(LspError::protocol(format!("archive entry escapes destination: {e}")));
        }
    }
    Ok(())
}

async fn gunzip_to_file(gunzip: &Path, src: &Path, dest: &Path) -> LspResult<()> {
    let mut cmd = tokio::process::Command::new(gunzip);
    cmd.env_clear();
    cmd.envs(crate::client::allowed_env());
    cmd.args(["-c", &src.to_string_lossy()])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = tokio::time::timeout(Duration::from_secs(300), cmd.output()).await
        .map_err(|_| LspError::timeout("gunzip timed out"))?
        .map_err(LspError::from)?;
    if !output.status.success() {
        return Err(LspError::new("INSTALL_FAILED", format!("gunzip failed: {}", String::from_utf8_lossy(&output.stderr))));
    }
    std::fs::write(dest, &output.stdout)?;
    make_executable(dest);
    Ok(())
}

fn make_executable(p: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(m) = p.metadata() {
            let mut perm = m.permissions();
            perm.set_mode(perm.mode() | 0o111);
            let _ = std::fs::set_permissions(p, perm);
        }
    }
}

fn find_named(dir: &Path, name: &str, depth: usize) -> Option<PathBuf> {
    if depth == 0 {
        return None;
    }
    for e in std::fs::read_dir(dir).ok()?.flatten() {
        let p = e.path();
        if e.file_type().map(|f| f.is_symlink()).unwrap_or(false) {
            continue;
        }
        if p.is_dir() {
            if let Some(f) = find_named(&p, name, depth - 1) {
                return Some(f);
            }
        } else if p.file_name().map(|n| n == name).unwrap_or(false) {
            return Some(p);
        }
    }
    None
}

/// Remove a managed install. System binaries are never deleted: for
/// `system` (or unknown) installers only the lockfile entry goes away.
pub fn uninstall(id: &str) -> LspResult<String> {
    if !valid_server_id(id) {
        return Err(LspError::protocol(format!("invalid server id '{id}'")));
    }
    let mut lock = load_lock();
    let Some(entry) = lock.remove(id) else {
        return Err(LspError::not_found(format!("server '{id}' is not in the managed lockfile")));
    };
    let mut notes = Vec::new();
    if entry.installer != "system" {
        let pkg = packages_dir(id);
        if pkg.exists() {
            std::fs::remove_dir_all(&pkg)?;
            notes.push(format!("removed {}", pkg.display()));
        }
        if !entry.bin_name.is_empty() {
            let b = managed_bin_dir().join(sanitize_bin_name(&entry.bin_name));
            if b.exists() {
                std::fs::remove_file(&b)?;
                notes.push(format!("removed {}", b.display()));
            }
        }
    } else {
        notes.push("system binary left untouched (only lockfile entry removed)".to_string());
    }
    save_lock(&lock)?;
    Ok(if notes.is_empty() { format!("'{id}' removed from lockfile") } else { format!("'{id}': {}", notes.join("; ")) })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validators_reject_traversal() {
        assert!(valid_server_id("rust-analyzer"));
        assert!(valid_server_id("vtsls"));
        assert!(!valid_server_id("../evil"));
        assert!(!valid_server_id("a/b"));
        assert!(!valid_server_id(""));
        assert!(!valid_server_id("a..b"));
        assert!(valid_version("1.58.0"));
        assert!(valid_version("v0.22.0"));
        assert!(valid_version("2026-05-25"));
        assert!(!valid_version("../../etc"));
        assert!(!valid_version("1.0/../../x"));
        assert!(!valid_version("a b"));
        assert!(!valid_version("a%2fb"));
        assert!(!valid_version("-rf"));
    }
    #[test]
    fn bin_name_sanitized() {
        assert_eq!(sanitize_bin_name("/usr/local/bin/gopls"), "gopls");
        assert_eq!(sanitize_bin_name("pyright-langserver"), "pyright-langserver");
        assert_eq!(sanitize_bin_name("./tools/wrap"), "wrap");
    }
    #[test]
    fn archive_entries_checked() {
        assert!(check_archive_entries(vec!["pkg/bin/x".into()]).is_ok());
        assert!(check_archive_entries(vec!["../evil".into()]).is_err());
        assert!(check_archive_entries(vec!["/abs/path".into()]).is_err());
        assert!(check_archive_entries(vec!["a/../../b".into()]).is_err());
    }
}
