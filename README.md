# pi-lsp-unified

**Unified LSP Extension for [Pi](https://github.com/yannelli/pi-rust) Coding Agent** — one self-contained extension that gives the AI agent full Language Server Protocol integration: lazy language servers, automatic diagnostics after every `write`/`edit`, IDE-grade navigation tools, result pagination, managed server installs, and a strict trust model for project configs.

> **Inspired by two great projects:**
> - [Conte777/pi-lsp](https://github.com/Conte777/pi-lsp) — automatic diagnostics after `write`/`edit`, hash-based project-config trust.
> - [nikmmd/pi-lsp-adapter](https://github.com/nikmmd/pi-lsp-adapter) — server manager, built-in catalog, result pagination cache, installer, `/lsp` commands.
>
> This project is an independent re-implementation (Rust core + thin TypeScript shim) that unifies their best ideas in a single extension. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Why

AI agents working with code waste tokens re-reading files and miss type errors until much later. With a unified LSP extension Pi works "at IDE level":

- after every edit the model **immediately sees compiler/language diagnostics**,
- hover/definition/references/symbols are **one tool call** instead of grep + read pairs,
- language servers start **lazily** (zero servers at session start) and are reused per `(serverId, workspaceRoot)`,
- huge result sets are **paginated** (25 per page + `lsp_more`), so context stays small,
- idle servers consume nothing.

## Architecture

```
┌──────────────────────────── Pi session ────────────────────────────┐
│  extension/index.ts  (thin TS shim, ~430 lines)                    │
│    · registers 7 lsp_* tools + /lsp command                        │
│    · 1-based positions ─► 0-based LSP                              │
│    · tool_result hook: debounce + auto-diagnostics (3s budget)     │
│    · trust & install prompts (fail-closed without UI)              │
└──────────────┬─────────────────────────────────────────────────────┘
               │ NDJSON over stdio: {"id":N,"method":...,"params":...}
┌──────────────▼─────────────────────────────────────────────────────┐
│  pi-lsp-core  (Rust daemon, this repo's core)                      │
│    · process manager: one client per (serverId, root), lazy start  │
│    · LSP client: Content-Length framing, JSON-RPC, timeouts,       │
│      crash detection, write-timeout kill, server→client handlers   │
│    · diagnostics store fed by publishDiagnostics (waits for the    │
│      real publish, not a fixed sleep)                              │
│    · pagination cache: LRU + TTL + byte budget                     │
│    · installer: npm / go / GitHub / system, lockfile, mutex        │
│    · config layering + legacy migration + hash trust               │
└────────────────────────────────────────────────────────────────────┘
```

The daemon is a single 3.2 MB binary with only four public dependencies (`serde`, `serde_json`, `tokio`, `sha2`). No shell is ever used to spawn servers — always `bin + args[]`.

## Install

### From GitHub (recommended)

```bash
pi install git:github.com/mikakostoev/pi-lsp-unified
```

The repository ships a prebuilt `extension/bin/pi-lsp-core` for **macOS ARM64**, so the extension works immediately after install on Apple Silicon. On other platforms build it once from source (next section) — the shim also looks for `$PI_LSP_CORE` and `pi-lsp-core` on `PATH`.

### From source

```bash
git clone https://github.com/mikakostoev/pi-lsp-unified
cd pi-lsp-unified
./scripts/build.sh          # cargo build --release → extension/bin/pi-lsp-core
pi install "$(pwd)"         # or copy the directory to ~/.pi/agent/extensions/
```

### Manual binary placement

The shim resolves the daemon in this order:

1. `$PI_LSP_CORE` environment variable
2. `<extension>/extension/bin/pi-lsp-core`
3. `<extension>/target/release/pi-lsp-core`
4. `pi-lsp-core` on `PATH`

## Tools for the model

| Tool | What it does |
|---|---|
| `lsp_diagnostics` | Recorded errors/warnings for a file (does not wake a server) |
| `lsp_hover` | Type, signature and docs for the symbol at a position |
| `lsp_definition` | Where a symbol is defined |
| `lsp_references` | All usages (paginated, `includeDeclaration` option) |
| `lsp_document_symbols` | File structure: classes, methods, functions, variables |
| `lsp_workspace_symbols` | Search symbols across the project |
| `lsp_implementation` | Implementations of the interface/trait at a position |
| `code_search` | Intent-routed search: semantic lookups (definition / usages / implementations) go to LSP, literal text to bounded text search. `mode` is explicit (`definition`/`references`/`implementations`/`text`); `auto` routes by intent. Name resolution uses `workspace/symbol`; ambiguous names return candidates instead of a guess. An empty LSP answer is returned as empty (no silent grep fallback); only an *unavailable* server falls back to labeled text matches |
| `lsp_more` | Next page of a paginated result (`resultId`) |
| `lsp_rename` | Rename the symbol at a position everywhere; `apply=false` previews the WorkspaceEdit, `apply=true` writes it |
| `lsp_code_action` | List quick-fixes/refactors at a position, or run one by index/title (applies its edit and/or executes its command) |
| `lsp_rename_file` | Move a file/folder and let servers rewrite imports via `workspace/willRenameFiles` (atomic, rollback on failure) |
| `lsp_capabilities` | Capabilities + serverInfo of a live server |
| `lsp_request` | Escape hatch: one raw LSP method (formatting, call hierarchy, type definition…) |

Server-initiated `workspace/applyEdit` requests are applied to disk (validated, size-capped, regular files only) and affected documents are re-synced.

All positions are **1-based** `line`/`column` (UTF-16 code units, LSP-style).

### Automatic diagnostics

After every successful `write`/`edit` the extension syncs the changed file to its language server, waits for the fresh `publishDiagnostics` event (with debounce + configurable timeout), and appends a compact block to the tool result:

```text
LSP diagnostics:

⚠️ pyright:
src/app.py:12:8 - error: Argument of type "str" is not assignable to parameter of type "int" [reportArgumentType]
```

Diagnostics can never fail the `write`/`edit` call, and a hung server cannot stall the agent turn (hard 3 s budget in the hook).

## Slash commands

```text
/lsp                     status overview (catalog, running servers, trust)
/lsp status
/lsp doctor [serverId]   binary resolution + version probe per server
/lsp install <id[@ver]>  managed install (npm/go/GitHub/system)
/lsp update <id[@ver]>   reinstall / update one server
/lsp update --all        update everything managed
/lsp uninstall <id>      remove managed install (system binaries untouched)
/lsp start|restart|stop [serverId]
```

Status line shows `LSP: N running · M/8 installed`.

## Supported languages

| Language | Server | Install backend |
|---|---|---|
| TypeScript / JavaScript | vtsls | npm `@vtsls/language-server` |
| Python | pyright | npm `pyright` |
| Go | gopls | `go install` |
| Rust | rust-analyzer | GitHub Releases (or system/rustup) |
| C / C++ | clangd | GitHub Releases (system preferred) |
| Java | jdtls | GitHub Releases tarball |
| JSON | vscode-json-language-server | npm `vscode-langservers-extracted` |
| YAML | yaml-language-server | npm `yaml-language-server` |

The built-in catalog ships **54 server definitions** (Zig, Haskell, Elixir, Erlang, Dart, Terraform, Svelte, Vue, Astro, Nix, Odin, Lua, PHP, C#, Kotlin, Scala, GraphQL, Prisma, HTML/CSS, shell, Markdown, LaTeX, Swift, Ruby, Helm, Docker, …). Overlapping alternates (deno, typescript-language-server, the TypeScript 7 native server, basedpyright, …) and linters (eslint, ruff, rubocop) ship **disabled by default** — enable them and disable the primary you replace, e.g.:

```json
{ "servers": { "vtsls": { "enabled": false }, "denols": { "enabled": true } } }
```

Most catalog defaults are `system` installs (binary expected on PATH — the managed installer only downloads for the npm/go/GitHub-backed entries). Trusted project roots may also resolve servers from `node_modules/.bin`, `.venv/bin`, or `bin/` before PATH. Custom servers can be added via config — no code changes needed.

## Configuration

Global: `~/.pi/agent/lsp.json` · Project: `<root>/.pi/lsp.json` (requires trust, see below). Full example: [`examples/lsp.json`](examples/lsp.json).

```json
{
  "installMode": "prompt",
  "warmup": false,
  "idleTimeoutMs": 0,
  "diagnostics": {
    "afterWriteEdit": true,
    "waitMs": 1500,
    "debounceMs": 300,
    "showClean": false,
    "maxItems": 20,
    "workspaceCheck": true
  },
  "pagination": {
    "pageSize": 25,
    "maxCacheEntries": 128,
    "maxCacheSizeMb": 64,
    "ttlMs": 900000
  },
  "servers": {
    "pyright": { "env": { "PYTHONPATH": "src" } }
  }
}
```

`diagnostics.workspaceCheck` additionally runs the real toolchain checker (`cargo check`, `tsc --noEmit`, `go vet`, pyright) **in the background** when a file has diagnostics (deduped per server+root, cached 45s), and appends the capped workspace error list to subsequent checks — a slow full-project check can never block the ~3s-budgeted diagnostics call. Pull diagnostics share the same time budget. Pull diagnostics (`textDocument/diagnostic`) are merged when the server supports them, and a polling watcher re-syncs files changed on disk behind the agent's back.

Per-server fields: `bin`, `args`, `extensions`, `rootMarkers`, `env`, `cwd`, `settings`, `initializationOptions`, `enabled`, `lazy`, `include`/`exclude` globs, `startupTimeoutMs`, `diagnosticsWaitMs`, `maxFileSizeBytes`, `languageIdByExtension`. Template placeholders `{root}`, `{workspace}`, `{file}`, `{dir}`, `{relFile}`, `{installBin}`, `{installDir}`, `{pid}` are supported in `bin`/`args`/`cwd`. `isLinter: true` marks a linter server (routed after primaries); `disabled: true` is accepted as an alias for `enabled: false`. Dangerous env keys (`PATH`, `LD_*`, `JAVA_TOOL_OPTIONS`, …) are filtered.

### Legacy config migration

Both upstream formats are recognised and normalised **in memory** (files are never rewritten — that would break trust hashes):

- pi-lsp: `"servers": [ { "id": "gopls", "bin": "gopls", ... } ]`
- pi-lsp-adapter: `"servers": { "pyright": { "command": ["pyright-langserver", "--stdio"], "filetypes": ["python"] } }`

### Trust model

A project `.pi/lsp.json` can execute code (`bin`, `env`, `settings` for servers like rust-analyzer/jdtls/gopls are execution-relevant), so it requires trust pinned to the **sha256 of the raw file**:

- **Trust once** (this session), **Trust always** (stored in `~/.pi/agent/lsp/trust.json`), or **Reject**
- any byte change to the file invalidates trust and re-prompts
- untrusted project configs influence nothing executable — only the built-in catalog runs
- non-interactive sessions fail closed

### Managed installs

Everything managed lives under `~/.pi/agent/lsp/` (`packages/`, `bin/`, `lsp.lock.json`, `trust.json`, logs). System binaries are never modified or deleted. Nothing is downloaded without explicit approval (`installMode: prompt`), except in `auto` mode.

## Standalone CLI

The same binary works without Pi:

```bash
pi-lsp-core serve               # NDJSON daemon (what the shim spawns)
pi-lsp-core catalog             # server catalog as JSON
pi-lsp-core status              # status JSON
pi-lsp-core doctor [serverId]   # resolution + version probes
pi-lsp-core install <id[@ver]>
pi-lsp-core uninstall <id>
pi-lsp-core check <file>        # diagnostics for one file
```

### Shared daemon across sessions

Sessions opened in the same directory share ONE daemon (and therefore one language server process per language) over a Unix socket (`$TMPDIR/pi-lsp-<hash>.sock`, mode 0600). The daemon lingers 5 minutes after the last session disconnects, then stops its servers. If sockets are unavailable, each session falls back to a private stdio daemon. (`PI_LSP_LINGER_MS` overrides the linger; a `shutdown` request over the socket stops everything immediately.)

## Security & reliability notes

- Servers and installers get an **env allowlist** only — model-provider API keys never reach third-party server processes.
- Relative configured binaries resolve against the directory owning the config (never an opened file's tree); project-relative bins must stay inside the project root.
- Write timeouts + kill escalation mean a server that stops reading stdin cannot hang the daemon; framing has size/deadline limits; crash loops back off exponentially; graceful shutdown on EOF, `shutdown` RPC, SIGTERM and SIGINT.
- Archive installs verify entry lists (`..`/absolute entries rejected) before extraction.

## Development

```bash
cargo test        # 40 unit + 6 integration tests
cargo build --release --bin pi-lsp-core
./scripts/build.sh
```

Integration tests run against a purpose-built mock LSP server (`tests/support/mock_lsp.rs`, independent framing implementation) and cover: lazy start, process reuse, all tools, pagination, crash-after-init, oversize frames, stdin-ignoring servers, and env-secret isolation. No real language servers are required for the test suite.

Rust module map: `daemon` (NDJSON dispatch), `manager` (processes), `client` (one LSP process), `framing`, `catalog`, `config`, `trust`, `diagnostics`, `cache` (pagination), `installer`, `paths` (detection/root/URI/glob), `edits` (WorkspaceEdit planning/application), `search` (gitignore-aware text search), `error`.

## Known limitations

- Full-document sync only (no incremental `didChange`, no pull diagnostics).
- `/lsp` panel is textual (status line + notifications), no TUI overlay.
- GitHub-installer asset names are best-effort per platform; system binaries are preferred where available.
- The committed `extension/bin/pi-lsp-core` is a macOS ARM64 build — rebuild with `./scripts/build.sh` on other platforms.

## License

MIT — see [LICENSE](LICENSE). This project was inspired by the MIT-licensed [Conte777/pi-lsp](https://github.com/Conte777/pi-lsp) and [nikmmd/pi-lsp-adapter](https://github.com/nikmmd/pi-lsp-adapter); see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for attribution details.
