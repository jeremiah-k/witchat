#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo test --locked --workspace
cargo build --locked -p litchat-app --release
TARGET_DIR="$(cargo metadata --locked --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
cargo run --locked -q -p litchat-xtask -- dist "$TARGET_DIR/release/litchat" dist/linux
chmod +x dist/linux/litchat
ls -l dist/linux
echo "Portable binary: dist/linux/litchat (verify: cd dist/linux && sha256sum -c litchat.sha256)"
