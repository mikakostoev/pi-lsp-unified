#!/usr/bin/env bash
# Build the Rust daemon and place it where the Pi shim looks for it:
#   extension/bin/pi-lsp-core
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release --bin pi-lsp-core
mkdir -p extension/bin
cp target/release/pi-lsp-core extension/bin/pi-lsp-core
chmod +x extension/bin/pi-lsp-core
echo "built extension/bin/pi-lsp-core"
./extension/bin/pi-lsp-core catalog >/dev/null && echo "smoke: catalog ok"
