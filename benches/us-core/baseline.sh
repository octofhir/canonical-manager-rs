#!/bin/sh
# Compile the pre-optimization source with the same worker and Cargo profile
# without checking out a different revision or touching the current binary.
set -eu
cd "$(dirname "$0")/../.."
dest="$PWD/target/us-core"
mkdir -p "$dest/tmp"
revision=f19cbc44aa038040e8f8bb6ea312c901e84977f5
source_dir=$(mktemp -d "$dest/tmp/baseline.XXXXXXXX")
trap 'rm -rf "$source_dir"' EXIT
git archive --output="$source_dir/tree.tar" "$revision"
tar -xf "$source_dir/tree.tar" -C "$source_dir"
worker="$source_dir/target/us-core"
mkdir -p "$worker/src"
cp "$source_dir/Cargo.lock" "$worker/"
cp benches/us-core/worker.toml "$worker/Cargo.toml"
cp benches/us-core/worker.rs "$worker/src/main.rs"
export TMPDIR="$dest/tmp" CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$worker/target"
cargo build --manifest-path "$worker/Cargo.toml" --release --jobs 2
cp "$CARGO_TARGET_DIR/release/us-core-worker" "$dest/baseline-$revision"
