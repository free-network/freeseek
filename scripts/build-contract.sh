#!/bin/sh
# Rebuilds the Freenet contract that freeseek embeds. The contract's key (where every client
# finds the directory and rooms) is the hash of this wasm: rebuilding it with any change, or with
# another compiler, moves everyone to new contracts. Do it only to change the contract.
set -eu
cd "$(dirname "$0")/.."
# Paths in panic messages would carry the builder's home and checkout: map them away, so the
# wasm (and with it the contract key) doesn't depend on who built it.
RUSTFLAGS="--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo --remap-path-prefix=$(pwd)=/freeseek" \
  cargo build -p freeseek-contract --target wasm32-unknown-unknown --release
cp target/wasm32-unknown-unknown/release/freeseek_contract.wasm crates/core/contract/freeseek_contract.wasm
