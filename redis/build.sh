#!/usr/bin/env bash
# Build the native server and its matching Redis CLI and benchmark driver.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
reference=false
if [[ ${1:-} == --reference && $# == 1 ]]; then
    reference=true
elif [[ $# != 0 ]]; then
    echo "Usage: redis/build.sh [--reference]" >&2
    exit 2
fi
commit=83937c51afb53e1c69661c8e1533e0e19b896fe1
build="$root/target/redis-engine"
upstream=${REDIS_SOURCE:-"$build/upstream"}
mkdir -p "$build"
if [[ ! -d "$upstream" ]]; then
    git clone --quiet --depth 1 --branch 7.2.17 https://github.com/redis/redis.git "$upstream"
fi
if [[ $(git -C "$upstream" rev-parse HEAD) != "$commit" ]]; then
    echo "Expected Redis 7.2.17 at $commit in $upstream" >&2
    exit 1
fi
cargo build --release --locked --target-dir "$root/target" -p redis-journal
# Keep each patched engine in its own build directory. git archive excludes
# local edits and artifacts even when REDIS_SOURCE is an existing checkout.
patch_hash=$(sha256sum redis/engine.patch | cut -d' ' -f1)
src="$build/$commit-${patch_hash:0:16}"
if [[ ! -e "$src/.patched" ]]; then
    mkdir -p "$src"
    git -C "$upstream" archive "$commit" | tar -x -C "$src"
    patch --batch --fuzz=0 --silent -d "$src" -p1 < redis/engine.patch
    touch "$src/.patched"
fi
# Make the Rust static archive a real link dependency as well as a link input.
lib="$root/target/release/libredis_journal.a"
cat > "$src/src/s3-append.mk" <<'MAKE'
include Makefile
$(REDIS_SERVER_NAME): $(JOURNAL_LIB)
MAKE
make -s -C "$src/src" -f s3-append.mk -j"${JOBS:-4}" \
    MALLOC=libc OPTIMIZATION=-O2 JOURNAL_LIB="$lib" redis-server redis-cli redis-benchmark
install -m 755 "$src/src/redis-server" target/release/s3-redis-server
install -m 755 "$src/src/redis-cli" "$src/src/redis-benchmark" target/release/
install -m 644 "$src/COPYING" target/release/REDIS-COPYING
if [[ "$reference" == true ]]; then
    ref="$build/reference-$commit"
    if [[ ! -e "$ref/.extracted" ]]; then
        mkdir -p "$ref"
        git -C "$upstream" archive "$commit" | tar -x -C "$ref"
        touch "$ref/.extracted"
    fi
    make -s -C "$ref/src" -j"${JOBS:-4}" MALLOC=libc OPTIMIZATION=-O2 redis-server
    install -m 755 "$ref/src/redis-server" target/release/redis-reference-server
fi
