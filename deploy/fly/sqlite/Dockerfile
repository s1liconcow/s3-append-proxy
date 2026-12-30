# Build at the root of s3-append-proxy.
FROM rust:1.100.0-bookworm AS build
ENV RUSTUP_TOOLCHAIN=1.100.0 CARGO_NET_GIT_FETCH_WITH_CLI=true \
    CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_PROFILE_RELEASE_OPT_LEVEL=2
WORKDIR /source
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY third_party third_party
RUN cargo build --release --locked -p append-proxy -p append-sqlite

FROM caddy:2.11.9 AS caddy
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3 tini && rm -rf /var/lib/apt/lists/*
COPY --from=caddy /usr/bin/caddy /usr/local/bin/
COPY --from=build /source/target/release/append-proxy /usr/local/bin/
COPY --from=build /source/target/release/libappend_sqlite.so /usr/local/lib/
WORKDIR /opt/demo
COPY deploy/fly/sqlite/ ./
ENV DEMO_PROXY=/usr/local/bin/append-proxy DEMO_VFS=/usr/local/lib/libappend_sqlite.so \
    PYTHONDONTWRITEBYTECODE=1 TOKIO_WORKER_THREADS=2
RUN python3 -c 'import os,sqlite3; c=sqlite3.connect(":memory:"); c.enable_load_extension(True); c.load_extension(os.environ["DEMO_VFS"])'
EXPOSE 8080 8443
ENTRYPOINT ["/usr/bin/tini", "--", "bash", "start.sh"]
