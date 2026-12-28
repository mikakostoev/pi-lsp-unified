//! pi-lsp-core binary:
//!   pi-lsp-core serve              NDJSON daemon (default; used by the Pi shim)
//!   pi-lsp-core catalog            print the built-in catalog as JSON
//!   pi-lsp-core status             one-shot status JSON (doctor-lite)
//!   pi-lsp-core doctor [serverId]  human-readable doctor output (probes versions)
//!   pi-lsp-core install <id[@ver]> managed install
//!   pi-lsp-core uninstall <id>     remove managed install
//!   pi-lsp-core check <file>       start server, sync file, print diagnostics

use pi_lsp_unified::config::{load_effective, agent_dir};
use pi_lsp_unified::daemon::Daemon;
use pi_lsp_unified::installer;
use pi_lsp_unified::trust::TrustStore;
use std::path::PathBuf;
use std::sync::Arc;

fn cwd() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(|s| s.as_str()).unwrap_or("serve");
    let code = match cmd {
        "serve" => {
            let daemon = Arc::new(Daemon::new(cwd()));
            daemon.run().await
        }
        "catalog" => {
            let trust = TrustStore::new(&agent_dir());
            let cfg = load_effective(&cwd(), &trust);
            let list: Vec<_> = cfg.servers.values().map(|s| {
                serde_json::json!({
                    "id": s.id, "displayName": s.display_name, "extensions": s.extensions,
                    "rootMarkers": s.root_markers, "binary": s.bin, "args": s.args,
                })
            }).collect();
            println!("{}", serde_json::to_string_pretty(&serde_json::json!({"servers": list})).unwrap());
            0
        }
        "status" => {
            let daemon = Arc::new(Daemon::new(cwd()));
            match daemon.dispatch("status", &serde_json::json!({})).await {
                Ok(v) => {
                    println!("{}", serde_json::to_string_pretty(&v).unwrap());
                    0
                }
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            }
        }
        "doctor" => {
            let daemon = Arc::new(Daemon::new(cwd()));
            let id = args.get(1).cloned().unwrap_or_default();
            let params = if id.is_empty() { serde_json::json!({}) } else { serde_json::json!({"serverId": id}) };
            match daemon.dispatch("doctor", &params).await {
                Ok(v) => {
                    println!("{}", v.get("text").and_then(|t| t.as_str()).unwrap_or(""));
                    for w in v.get("warnings").and_then(|w| w.as_array()).cloned().unwrap_or_default() {
                        println!("warning: {}", w.as_str().unwrap_or(""));
                    }
                    0
                }
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            }
        }
        "install" | "update" => {
            let Some(spec) = args.get(1) else {
                eprintln!("usage: pi-lsp-core install <serverId[@version]>");
                std::process::exit(2);
            };
            let (id, ver) = match spec.rsplit_once('@') {
                Some((i, v)) if !v.is_empty() && !i.is_empty() => (i.to_string(), Some(v.to_string())),
                _ => (spec.clone(), None),
            };
            let trust = TrustStore::new(&agent_dir());
            let cfg = load_effective(&cwd(), &trust);
            let Some(def) = cfg.servers.get(&id).cloned() else {
                eprintln!("unknown server '{id}' (try: pi-lsp-core catalog)");
                std::process::exit(1);
            };
            match installer::install(&def, ver.as_deref()).await {
                Ok(e) => {
                    println!("installed {} ({}, version {})", def.id, e.installer, e.version);
                    0
                }
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            }
        }
        "uninstall" => {
            let Some(id) = args.get(1) else {
                eprintln!("usage: pi-lsp-core uninstall <serverId>");
                std::process::exit(2);
            };
            match installer::uninstall(id) {
                Ok(t) => {
                    println!("{t}");
                    0
                }
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            }
        }
        "check" => {
            let Some(file) = args.get(1) else {
                eprintln!("usage: pi-lsp-core check <file>");
                std::process::exit(2);
            };
            let daemon = Arc::new(Daemon::new(cwd()));
            match daemon.dispatch("checkDiagnostics", &serde_json::json!({"file": file, "waitMs": 3000})).await {
                Ok(v) => {
                    let text = v.get("text").and_then(|t| t.as_str()).unwrap_or("");
                    if text.is_empty() {
                        println!("no diagnostics");
                    } else {
                        println!("{text}");
                    }
                    daemon.manager.shutdown_all().await;
                    0
                }
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            }
        }
        other => {
            eprintln!("unknown command '{other}'\nusage: pi-lsp-core [serve|catalog|status|doctor|install|uninstall|check]");
            2
        }
    };
    std::process::exit(code);
}
