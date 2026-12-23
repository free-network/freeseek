#!/usr/bin/env bash
# Builds the browser version of the window into crates/app/web/dist, which freeseekd embeds
# (rust-embed): run it before building freeseekd for release. Needs the wasm32 target and
# wasm-bindgen-cli at the version crates/app/Cargo.toml pins (both in `nix develop`).
set -euo pipefail
cd "$(dirname "$0")/.."
want=$(grep -o 'wasm-bindgen = "=[0-9.]*"' crates/app/Cargo.toml | grep -o '[0-9][0-9.]*')
have=$(wasm-bindgen --version 2>/dev/null | awk '{print $2}' || true)
if [ "$have" != "$want" ]; then
    echo "need wasm-bindgen-cli $want, found ${have:-none} (cargo install wasm-bindgen-cli --version $want)" >&2
    exit 1
fi
cargo build -p freeseek --lib --target wasm32-unknown-unknown --release --locked
out=crates/app/web/dist
rm -rf "$out"
wasm-bindgen --target web --no-typescript --out-dir "$out" --out-name freeseek \
    target/wasm32-unknown-unknown/release/freeseek.wasm
cp crates/app/web/index.html crates/app/web/icon.svg "$out/"
ls -l "$out"
