//! Pagination result cache (from pi-lsp-adapter): only multi-page results
//! are stored; strictly sequential paging via `lsp_more`; LRU eviction by
//! entries + estimated bytes; sliding TTL refreshed on access.
//!
//! All state lives behind ONE mutex (`Inner`) so compound operations
//! (purge-then-delete, evict, byte accounting) are atomic — the previous
//! three-lock design could delete a just-refreshed page, leak `order`
//! entries, and desync the byte counter (audit findings).

use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct CacheConfig {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub ttl: Duration,
}
impl Default for CacheConfig {
    fn default() -> Self {
        Self { max_entries: 128, max_bytes: 64 * 1024 * 1024, ttl: Duration::from_secs(900) }
    }
}

struct Entry {
    items: Vec<Value>,
    page_size: usize,
    next_page: usize, // 0-based page index to serve next via `more`
    kind: String,
    server_id: String,
    root: String,
    file_path: String,
    bytes: usize,
    accessed_at: Instant,
}

struct Inner {
    cfg: CacheConfig,
    map: HashMap<String, Entry>,
    order: VecDeque<String>, // front = least recently used; contains exactly map keys
    total_bytes: usize,
}

pub struct ResultCache {
    inner: Mutex<Inner>,
    counter: AtomicU64,
}

// serde_json Value in-memory size is several times its serialized length
// (preserve_order map overhead, allocations per node). Use a multiplier so
// the byte budget tracks RSS, not JSON text length.
const ESTIMATE_MULTIPLIER: usize = 6;

fn estimate_bytes(items: &[Value]) -> usize {
    serde_json::to_string(items).map(|s| s.len() * ESTIMATE_MULTIPLIER).unwrap_or(0)
}

impl Inner {
    fn remove(&mut self, id: &str) {
        if let Some(e) = self.map.remove(id) {
            self.total_bytes = self.total_bytes.saturating_sub(e.bytes);
        }
        self.order.retain(|x| x != id);
    }

    fn purge_expired(&mut self) {
        let now = Instant::now();
        let ttl = self.cfg.ttl;
        let expired: Vec<String> = self.map.iter()
            .filter(|(_, e)| now.duration_since(e.accessed_at) > ttl)
            .map(|(k, _)| k.clone())
            .collect();
        for id in expired {
            self.remove(&id);
        }
    }

    fn evict(&mut self) {
        while self.map.len() > self.cfg.max_entries || self.total_bytes > self.cfg.max_bytes {
            match self.order.pop_front() {
                Some(id) => {
                    if let Some(e) = self.map.remove(&id) {
                        self.total_bytes = self.total_bytes.saturating_sub(e.bytes);
                    }
                    // id was popped from order above; map may or may not have had it.
                }
                None => break,
            }
        }
    }

    fn touch(&mut self, id: &str) {
        self.order.retain(|x| x != id);
        self.order.push_back(id.to_string());
    }
}

impl ResultCache {
    pub fn new(cfg: CacheConfig) -> Self {
        Self {
            inner: Mutex::new(Inner { cfg, map: HashMap::new(), order: VecDeque::new(), total_bytes: 0 }),
            counter: AtomicU64::new(0),
        }
    }

    /// Refresh limits from a fresh config snapshot (the cache must not keep
    /// serving with stale limits after the config file changes).
    pub fn update_config(&self, cfg: CacheConfig) {
        let mut g = self.inner.lock().unwrap();
        g.cfg = cfg;
        g.purge_expired();
        g.evict();
    }

    fn new_id(&self) -> String {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("lspres_{:x}{:x}{n:x}", std::process::id(), t)
    }

    /// Store if multi-page; returns (id, first_page_items) or (None, first page).
    #[allow(clippy::too_many_arguments)]
    pub fn store_first_page(
        &self,
        items: Vec<Value>,
        page_size: usize,
        kind: &str,
        server_id: &str,
        root: &str,
        file_path: &str,
    ) -> (Option<String>, Vec<Value>) {
        let page_size = page_size.max(1);
        let first: Vec<Value> = items.iter().take(page_size).cloned().collect();
        if items.len() <= page_size {
            return (None, items);
        }
        self.purge_expired_inner();
        let bytes = estimate_bytes(&items);
        let id = self.new_id();
        let mut g = self.inner.lock().unwrap();
        g.map.insert(id.clone(), Entry {
            items,
            page_size,
            next_page: 1,
            kind: kind.to_string(),
            server_id: server_id.to_string(),
            root: root.to_string(),
            file_path: file_path.to_string(),
            bytes,
            accessed_at: Instant::now(),
        });
        g.total_bytes += bytes;
        g.touch(&id);
        g.evict();
        if g.map.contains_key(&id) {
            (Some(id), first)
        } else {
            (None, first)
        }
    }

    fn purge_expired_inner(&self) {
        self.inner.lock().unwrap().purge_expired();
    }

    /// Next page. Ok(Some(page)) while pages remain; Ok(None) = exhausted (deleted).
    /// Err(()) = unknown/expired id.
    pub fn next_page(&self, id: &str) -> Result<Option<Value>, ()> {
        let mut g = self.inner.lock().unwrap();
        g.purge_expired();
        let entry = match g.map.get_mut(id) {
            Some(e) => e,
            None => return Err(()),
        };
        let total = entry.items.len();
        let start = entry.next_page * entry.page_size;
        if start >= total {
            g.remove(id);
            return Ok(None);
        }
        let end = (start + entry.page_size).min(total);
        let slice: Vec<Value> = entry.items[start..end].to_vec();
        entry.next_page += 1;
        entry.accessed_at = Instant::now();
        let has_more = end < total;
        let page_json = json!({
            "kind": entry.kind,
            "serverId": entry.server_id,
            "rootDir": entry.root,
            "filePath": entry.file_path,
            "total": total,
            "shown": slice.len(),
            "page": {"start": start + 1, "end": end},
            "hasMore": has_more,
            "items": slice,
            "resultId": if has_more { Value::String(id.to_string()) } else { Value::Null },
            "done": !has_more,
        });
        if has_more {
            g.touch(id);
        } else {
            g.remove(id);
        }
        Ok(Some(page_json))
    }

    pub fn clear(&self) {
        let mut g = self.inner.lock().unwrap();
        g.map.clear();
        g.order.clear();
        g.total_bytes = 0;
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().map.len()
    }

    /// Invariant helper for tests: order must mirror map keys exactly.
    pub fn invariant_ok(&self) -> bool {
        let g = self.inner.lock().unwrap();
        g.order.len() == g.map.len() && g.order.iter().all(|id| g.map.contains_key(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn items(n: usize) -> Vec<Value> {
        (0..n).map(|i| json!({"i": i})).collect()
    }
    fn cache(entries: usize, bytes: usize, ttl: Duration) -> ResultCache {
        ResultCache::new(CacheConfig { max_entries: entries, max_bytes: bytes, ttl })
    }
    #[test]
    fn paging_sequential_and_exhaustion() {
        let c = cache(10, 1 << 20, Duration::from_secs(60));
        let (id, first) = c.store_first_page(items(60), 25, "references", "s", "/r", "f");
        assert_eq!(first.len(), 25);
        let id = id.unwrap();
        let p2 = c.next_page(&id).unwrap().unwrap();
        assert_eq!(p2["page"]["start"], 26);
        assert_eq!(p2["hasMore"], true);
        let p3 = c.next_page(&id).unwrap().unwrap();
        assert_eq!(p3["shown"], 10);
        assert_eq!(p3["done"], true);
        assert!(c.next_page(&id).is_err());
        assert!(c.invariant_ok());
    }
    #[test]
    fn single_page_not_stored() {
        let c = ResultCache::new(CacheConfig::default());
        let (id, first) = c.store_first_page(items(3), 25, "k", "s", "/r", "f");
        assert!(id.is_none());
        assert_eq!(first.len(), 3);
    }
    #[test]
    fn lru_evicts_oldest() {
        let c = cache(2, 1 << 20, Duration::from_secs(60));
        let (a, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        let (b, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        let (cc, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        assert!(c.next_page(&a.unwrap()).is_err());
        assert!(c.next_page(&b.unwrap()).is_ok());
        assert!(c.next_page(&cc.unwrap()).is_ok());
        assert!(c.invariant_ok());
    }
    #[test]
    fn ttl_expires() {
        let c = cache(10, 1 << 20, Duration::from_millis(10));
        let (id, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        std::thread::sleep(Duration::from_millis(30));
        assert!(c.next_page(&id.unwrap()).is_err());
        assert!(c.invariant_ok());
    }
    #[test]
    fn order_does_not_leak_on_exhaustion_cycles() {
        let c = cache(100, 1 << 20, Duration::from_secs(60));
        for _ in 0..50 {
            let (id, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
            let id = id.unwrap();
            let _ = c.next_page(&id).unwrap();
            assert!(c.invariant_ok());
            assert_eq!(c.len(), 0);
        }
    }
    #[test]
    fn byte_budget_evicts() {
        // Each item serializes to ~{"i":123} (8 bytes) *6 = 48; 30 items ~1.4KB.
        let c = cache(1000, 3000, Duration::from_secs(60));
        let (a, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        let (b, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        let (cc, _) = c.store_first_page(items(30), 25, "k", "s", "/r", "f");
        // At most one or two survive the byte budget; oldest must go first.
        let surviving = [a, b, cc].into_iter().filter(|x| x.is_some()).filter(|x| c.next_page(x.as_ref().unwrap()).is_ok()).count();
        assert!(surviving <= 2, "byte budget not enforced");
        assert!(c.invariant_ok());
    }
}
