# Third-party notices

This project is an independent re-implementation inspired by two MIT-licensed
Pi extensions. No source code was copied verbatim; concepts, configuration
formats, pinned server versions, output formats and protocol behaviours
described below derive from those projects.

- **pi-lsp** — https://github.com/Conte777/pi-lsp (MIT, © Conte777)
  - Automatic diagnostics after `write`/`edit` (`tool_result` hook behaviour).
  - Trust model: sha256 of the raw project `lsp.json`, "trust once / always / reject",
    `enabled:false` removes a global server from a project layer.
  - Legacy `servers: [...]` array config format and placeholder substitution semantics.
  - Diagnostics text format (`⚠️ <server>:`, `path:line:col - severity: message [code]`,
    related information, caps of 20 diagnostics / 3 related).

- **pi-lsp-adapter** — https://github.com/nikmmd/pi-lsp-adapter (MIT, © nikmmd)
  - Built-in server catalog (vtsls, pyright, gopls, rust-analyzer, clangd, jdtls,
    jsonls, yamlls) including pinned installer versions and root markers.
  - Pagination cache semantics: first page + `resultId` (`lspres_…`), strictly
    sequential `lsp_more`, multi-page-only storage, TTL/LRU/byte limits.
  - Managed install layout under `~/.pi/agent/lsp/` (packages/, bin/, lockfile),
    installMode prompt/auto/off, system binaries never deleted.
  - Tool set and page sizes (definition/references 25, workspace symbols 50,
    document symbols 80, diagnostics 50).

Both upstream projects are MIT licensed. Their full license texts are available
in their respective repositories.
