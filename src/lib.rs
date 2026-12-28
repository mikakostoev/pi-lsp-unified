pub mod cache;
pub mod catalog;
pub mod client;
pub mod config;
pub mod daemon;
pub mod diagnostics;
pub mod edits;
pub mod error;
pub mod framing;
pub mod installer;
pub mod manager;
pub mod paths;
pub mod search;
pub mod trust;

pub use error::{LspError, LspResult};

pub fn log_enabled() -> bool {
    match std::env::var("PI_LSP_LOG") {
        Ok(v) => !(v.is_empty() || v == "0" || v.eq_ignore_ascii_case("false") || v.eq_ignore_ascii_case("no")),
        Err(_) => false,
    }
}
pub fn log(msg: &str) {
    if log_enabled() {
        eprintln!("[pi-lsp-core] {msg}");
    }
}
