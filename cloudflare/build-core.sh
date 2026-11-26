#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
cargo build --locked --release --target wasm32-unknown-unknown -p append-cloudflare-core
wasm-bindgen --target web --no-typescript --out-dir cloudflare/generated \
  --out-name append-core target/wasm32-unknown-unknown/release/append_cloudflare_core.wasm
