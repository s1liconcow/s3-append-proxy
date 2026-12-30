#!/usr/bin/env bash
set -euo pipefail
: "${DEMO_KEY:?}" "${DEMO_PEER_KEY:?}" "${APPEND_BEARER_TOKEN:?}" "${APPEND_RAFT_TOKEN:?}"
: "${APPEND_S3_BUCKET:?}" "${AWS_ACCESS_KEY_ID:?}" "${AWS_SECRET_ACCESS_KEY:?}" "${RAFT_PEERS:?}"
cat /etc/ssl/certs/ca-certificates.crt /etc/append/tls/ca.crt >/run/demo-ca.pem
export SSL_CERT_FILE=/run/demo-ca.pem
caddy run --config Caddyfile --adapter caddyfile &
peer=$!
python3 serve.py "$1" &
gateway=$!
trap 'kill -TERM "$peer" "$gateway" 2>/dev/null || true; wait || true' EXIT
trap 'exit 0' TERM INT
wait -n "$peer" "$gateway" || true
exit 1
