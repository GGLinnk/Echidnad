FROM rust:1.100-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS rust-build
WORKDIR /src
COPY . .

FROM rust-build AS manager-build
RUN cargo build --locked --release --package echidnad --all-features \
    && install -Dm0755 target/release/echidnad /out/echidnad

FROM rust-build AS worker-build
RUN cargo build --locked --release --manifest-path worker/Cargo.toml --package echidnad-worker \
    && install -Dm0755 worker/target/release/echidnad /out/echidnad

# Chimera requires both Node 20 for legacy actions and maintained Node 24.
FROM node:20-bookworm-slim@sha256:2cf067cfed83d5ea958367df9f966191a942351a2df77d6f0193e162b5febfc0 AS node20
FROM node:24-bookworm-slim@sha256:873f586f3794f52281bd039bf02c048a0be08fde619338f9941bad1eb6b34530 AS node24

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS runtime
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates \
    && rm -rf /var/lib/apt/lists/*
LABEL org.opencontainers.image.source="https://github.com/GGLinnk/echidnad" \
      org.opencontainers.image.licenses="MIT"
ENTRYPOINT ["/usr/local/bin/echidnad"]

FROM runtime AS worker
ARG TARGETARCH
COPY --from=worker-build /out/echidnad /usr/local/bin/echidnad
COPY --from=node20 /usr/local/bin/node /opt/echidnad/bin/node20
COPY --from=node24 /usr/local/bin/node /opt/echidnad/bin/node24
RUN apt-get update \
    && apt-get install --no-install-recommends -y bash curl git gzip libatomic1 libstdc++6 tar unzip xz-utils \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 echidnad \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/echidnad --shell /usr/sbin/nologin echidnad \
    && install -d -m 0700 -o 10001 -g 10001 /run/echidnad /var/lib/echidnad \
    && case "$TARGETARCH" in \
        amd64) node_arch=x64 ;; \
        arm64) node_arch=arm64 ;; \
        *) printf 'Unsupported worker architecture: %s\n' "$TARGETARCH" >&2; exit 1 ;; \
    esac \
    && install -d -m 0755 "/opt/echidnad/externals/node20-linux-$node_arch/bin" "/opt/echidnad/externals/node24-linux-$node_arch/bin" \
    && ln -s /opt/echidnad/bin/node20 "/opt/echidnad/externals/node20-linux-$node_arch/bin/node" \
    && ln -s /opt/echidnad/bin/node24 "/opt/echidnad/externals/node24-linux-$node_arch/bin/node" \
    && ln -s /opt/echidnad/externals /var/lib/echidnad/externals \
    && ln -s /opt/echidnad/bin/node24 /usr/local/bin/node
ENV HOME=/var/lib/echidnad
WORKDIR /var/lib/echidnad
USER 10001:10001
CMD ["worker", "--spec", "/run/echidnad/worker.toml"]

FROM runtime AS manager
COPY --from=manager-build /out/echidnad /usr/local/bin/echidnad
WORKDIR /var/lib/echidnad
CMD ["serve"]
