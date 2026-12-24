#!/bin/bash
# Runs one node: the append service on loopback, and Caddy in front of it.
#
# APPEND_S3_BUCKET, APPEND_PREFIX, APPEND_BEARER_TOKEN   required
# APPEND_S3_ENDPOINT, AWS_REGION and credentials         as append-proxy reads them
# NODE_ID (or the first argument), RAFT_PEERS,           a voter; leave out for a single node
#   APPEND_RAFT_TOKEN
# TLS_DIR     has ca.crt, node.crt and node.key: serve HTTPS on 8443
# HTTP_PORT   serve HTTP on this port, for a platform that adds TLS itself
# APPEND_ARGS further options of append-proxy. Voters must agree on all limits.
set -euo pipefail

: "${APPEND_S3_BUCKET:?}" "${APPEND_PREFIX:?}" "${APPEND_BEARER_TOKEN:?}"
node=${1:-${NODE_ID:-1}}
tls=${TLS_DIR:-}
mkdir -p /run/append

options=(--ssd-dir "${DATA_DIR:-/data}" --node-id "$node")
if [[ -n ${RAFT_PEERS:-} ]]; then
  : "${APPEND_RAFT_TOKEN:?}" "${tls:?voters need TLS_DIR}"
  options+=(--raft-peers "$RAFT_PEERS")
fi
read -ra more <<<"${APPEND_ARGS:-}"
options+=("${more[@]}")

: >/run/append/listeners
if [[ -n $tls ]]; then
  # Voters check each other against the deployment's own authority.
  cat /etc/ssl/certs/ca-certificates.crt "$tls/ca.crt" >/run/append/ca.crt
  export SSL_CERT_FILE=/run/append/ca.crt
  printf ':8443 {\n\ttls %s %s\n\timport proxy\n}\n' "$tls/node.crt" "$tls/node.key" >>/run/append/listeners
fi
if [[ -n ${HTTP_PORT:-} ]]; then
  printf 'http://:%s {\n\timport proxy\n}\n' "$HTTP_PORT" >>/run/append/listeners
fi
[[ -s /run/append/listeners ]] || { echo "set TLS_DIR or HTTP_PORT" >&2; exit 1; }

# Refuses a bucket without conditional writes, and a node that lost its disk.
append-proxy --prepare "${options[@]}"

append-proxy --listen 127.0.0.1:8787 "${options[@]}" &
service=$!
caddy run --config /etc/caddy/Caddyfile --adapter caddyfile &
front=$!
trap 'kill -TERM $front $service 2>/dev/null' TERM INT
# If either stops, stop both, so that the platform restarts the node.
status=0
wait -n || status=$?
kill -TERM "$front" "$service" 2>/dev/null || true
wait || true
exit "$status"
