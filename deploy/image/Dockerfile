# The append service, the filesystem gateway and a TLS listener in one image.
# Build from the root of the repository: docker build -f deploy/image/Dockerfile .
FROM rust:1.100.0-bookworm AS build
# The image already has the pinned toolchain. This skips its lint components.
ENV RUSTUP_TOOLCHAIN=1.100.0 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /source
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY third_party third_party
RUN cargo build --release --locked -p append-proxy -p append-fs --bin append-proxy --bin s3afs

FROM caddy:2.11.9 AS caddy

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates fuse3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /source/target/release/append-proxy /source/target/release/s3afs /usr/local/bin/
COPY --from=caddy /usr/bin/caddy /usr/local/bin/
COPY deploy/image/entrypoint.sh /usr/local/bin/append-node
COPY deploy/image/Caddyfile /etc/caddy/Caddyfile
VOLUME /data
EXPOSE 8080 8443
ENTRYPOINT ["append-node"]
