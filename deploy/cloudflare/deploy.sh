#!/bin/bash
# Deploys the append API as a Cloudflare Worker, or updates a deployment that
# this script made.
#
#   deploy/cloudflare/deploy.sh NAME [LOCATION]
#
# NAME names the Worker and its R2 bucket. LOCATION is a hint for
# where to keep the bucket and the staged appends: wnam (default), enam, weur,
# eeur or apac.
set -euo pipefail

name=${1:-} location=${2:-wnam}
if [[ -z $name ]]; then
  sed -n '2,8p' "$0" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
export APPEND_WORKER_NAME=$name APPEND_ENABLE_BENCHMARKS=false APPEND_LOCATION=$location

for tool in rustup cargo npm openssl; do
  command -v "$tool" >/dev/null || { echo "install $tool first" >&2; exit 1; }
done
cd "$root"
if [[ $(wasm-bindgen --version 2>/dev/null) != "wasm-bindgen 0.2.130" ]]; then
  cargo install --locked wasm-bindgen-cli --version 0.2.130
fi
rustup target add wasm32-unknown-unknown
sh cloudflare/build-core.sh

cd cloudflare
npm ci
npx cf auth whoami >/dev/null 2>&1 || npx cf auth login
npx cf r2 buckets get "$name" >/dev/null 2>&1 ||
  npx cf r2 buckets create --name "$name" --location-hint "$location"

secrets=$here/$name.env
if [[ ! -f $secrets ]]; then
  (umask 077 && echo "APPEND_BEARER_TOKEN=$(openssl rand -hex 24)" >"$secrets")
fi
npm run deploy -- --secrets-file "$secrets"
echo "Token: ${secrets#"$root"/}"
