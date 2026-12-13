#!/bin/sh
# Keep build inputs, downloads, and artifacts out of the package workspace.
set -eu
cd "$(dirname "$0")/../.."
dest="$PWD/target/us-core"
mkdir -p "$dest/tmp" "$dest/src"
export TMPDIR="$dest/tmp" CARGO_TARGET_DIR="$dest/target" CARGO_INCREMENTAL=0
export npm_config_cache="$dest/npm-cache"
cp Cargo.lock "$dest/"
cp benches/us-core/worker.toml "$dest/Cargo.toml"
cp benches/us-core/worker.rs "$dest/src/main.rs"
cp benches/us-core/worker.mjs benches/us-core/package*.json "$dest/"
cd "$dest"
npm ci --ignore-scripts --no-audit --no-fund
cargo build --release --jobs 2
