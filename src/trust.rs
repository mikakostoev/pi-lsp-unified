//! Project-config trust: sha256 of the *raw bytes* of `.pi/lsp.json`.
//! Store: `~/.pi/agent/lsp/trust.json` = { canonicalRoot: {sha256, configPath, trustedAt} }.
//! Any byte change -> new hash -> trust required again. "once" = in-memory only.

use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TrustRecord {
    pub sha256: String,
    #[serde(default)]
    pub config_path: String,
    #[serde(default)]
    pub trusted_at: String,
}

pub struct TrustStore {
    path: PathBuf,
    records: Mutex<HashMap<String, TrustRecord>>,
    // Serializes write+rename so concurrent persists cannot share one tmp
    // file or let an older snapshot overwrite a newer one. The records lock
    // is NOT held during file I/O (snapshot first, then write).
    persist_lock: Mutex<()>,
    session_once: Mutex<HashMap<String, String>>, // root -> sha256 approved for this session only
}

impl TrustStore {
    pub fn new(agent_dir: &Path) -> Self {
        let path = agent_dir.join("lsp").join("trust.json");
        let records = std::fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        Self {
            path,
            records: Mutex::new(records),
            persist_lock: Mutex::new(()),
            session_once: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_trusted(&self, root: &Path, sha256: &str) -> bool {
        let key = root.to_string_lossy().into_owned();
        if self.session_once.lock().unwrap().get(&key).map(|s| s == sha256).unwrap_or(false) {
            return true;
        }
        self.records.lock().unwrap()
            .get(&key)
            .map(|r| r.sha256 == sha256)
            .unwrap_or(false)
    }

    pub fn trust_once(&self, root: &Path, sha256: &str) {
        self.session_once.lock().unwrap()
            .insert(root.to_string_lossy().into_owned(), sha256.to_string());
    }

    pub fn trust_always(&self, root: &Path, config_path: &Path, sha256: &str) -> Result<(), String> {
        self.trust_once(root, sha256);
        let rec = TrustRecord {
            sha256: sha256.to_string(),
            config_path: config_path.to_string_lossy().into_owned(),
            trusted_at: now_iso(),
        };
        {
            let mut map = self.records.lock().unwrap();
            map.insert(root.to_string_lossy().into_owned(), rec);
        }
        self.persist()
    }

    pub fn untrust(&self, root: &Path) -> Result<(), String> {
        self.session_once.lock().unwrap().remove(&root.to_string_lossy().into_owned());
        self.records.lock().unwrap().remove(&root.to_string_lossy().into_owned());
        self.persist()
    }

    fn persist(&self) -> Result<(), String> {
        let _guard = self.persist_lock.lock().unwrap();
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        // Snapshot under the records lock, then do I/O without holding it,
        // so is_trusted() (called on every config load) never blocks on disk.
        let data = {
            let map = self.records.lock().unwrap();
            serde_json::to_string_pretty(&*map).map_err(|e| e.to_string())?
        };
        let unique = format!("trust.json.tmp.{}-{}", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
        let tmp = self.path.parent().map(|p| p.join(&unique)).unwrap_or_else(|| PathBuf::from(&unique));
        std::fs::write(&tmp, data).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &self.path).map_err(|e| e.to_string())?;
        Ok(())
    }
}

pub fn now_iso() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Civil-from-days (Howard Hinnant algorithm) — no chrono dependency.
    let days = (secs / 86400) as i64;
    let tod = secs % 86400;
    let (h, m, s) = (tod / 3600, (tod % 3600) / 60, tod % 60);
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hash_stable_and_sensitive() {
        assert_eq!(sha256_hex(b"abc"), sha256_hex(b"abc"));
        assert_ne!(sha256_hex(b"abc"), sha256_hex(b"abd"));
        assert_eq!(sha256_hex(b""), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    }
    #[test]
    fn trust_persists_and_detects_change() {
        let dir = std::env::temp_dir().join(format!("pi-lsp-trust-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let root = PathBuf::from("/tmp/some-project");
        let store = TrustStore::new(&dir);
        let h1 = sha256_hex(b"{\"a\":1}");
        assert!(!store.is_trusted(&root, &h1));
        store.trust_always(&root, Path::new("/x/.pi/lsp.json"), &h1).unwrap();
        assert!(store.is_trusted(&root, &h1));
        let h2 = sha256_hex(b"{\"a\":2}");
        assert!(!store.is_trusted(&root, &h2));
        store.untrust(&root).unwrap();
        assert!(!store.is_trusted(&root, &h1));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
