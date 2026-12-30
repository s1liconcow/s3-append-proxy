#!/usr/bin/env bash
# Three real Raft voters, individual disk directories and a local RustFS archive.
set -euo pipefail
cd "$(dirname "$0")/../../.."
export DEMO_DIR=${DEMO_DIR:-"$PWD/.local/sqlite-demo"}
export DEMO_PROXY=${DEMO_PROXY:-"$PWD/target/release/append-proxy"}
export DEMO_VFS=${DEMO_VFS:-"$PWD/target/release/libappend_sqlite.so"}
export APPEND_S3_BUCKET=sqlite-archive APPEND_PREFIX=demo-v1 AWS_REGION=us-east-1
export APPEND_S3_ENDPOINT=http://127.0.0.1:9010
export RUSTFS_CONSOLE_ENABLE=false RUSTFS_ADDRESS=127.0.0.1:9010
RUSTFS_ACCESS_KEY=$(openssl rand -hex 10)
RUSTFS_SECRET_KEY=$(openssl rand -hex 24)
export RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
export AWS_ACCESS_KEY_ID=$RUSTFS_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$RUSTFS_SECRET_KEY
export TOKIO_WORKER_THREADS=2
umask 077
mkdir -p "$DEMO_DIR/archive"
if [[ ! -x $DEMO_PROXY || ! -f $DEMO_VFS ]]; then
  echo 'Build append-proxy and append-sqlite first' >&2
  exit 1
fi
"${RUSTFS_BIN:-rustfs}" server "$DEMO_DIR/archive" >"$DEMO_DIR/rustfs.log" 2>&1 &
archive=$!
trap 'kill "$archive" ${gateway:-} 2>/dev/null || true; wait || true' EXIT
trap 'exit 0' TERM INT
s3() {
  curl -fsS -o /dev/null --max-time 4 --aws-sigv4 "aws:amz:$AWS_REGION:s3" \
    --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "$@"
}
s3 --retry-all-errors --retry 20 --retry-delay 1 "$APPEND_S3_ENDPOINT/"
kill -0 "$archive"
if ! s3 -I "$APPEND_S3_ENDPOINT/$APPEND_S3_BUCKET"; then
  s3 -X PUT --data '' "$APPEND_S3_ENDPOINT/$APPEND_S3_BUCKET"
fi
"${PYTHON:-python3}" deploy/fly/sqlite/serve.py local &
gateway=$!
wait -n "$gateway" "$archive"
