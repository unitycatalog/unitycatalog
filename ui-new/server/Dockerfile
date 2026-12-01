# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

FROM rust:1.88-bookworm@sha256:af306cfa71d987911a781c37b59d7d67d934f49684058f96cf72079c3626bfe0 AS build

# The buf version web/bun.lock pins, which a local build.rs run uses.
COPY --from=bufbuild/buf:1.72.0@sha256:65bd496a89c762ad7151ca9e7d885a45dacb3671a8e8ec39738b9f844d3405ea \
    /usr/local/bin/buf /usr/local/bin/buf

ARG CARGO_REGISTRY_URL

WORKDIR /app

COPY buf.yaml buf.lock ./
COPY proto ./proto
COPY server/Cargo.toml server/Cargo.lock server/build.rs ./server/
COPY server/src ./server/src

# The optional Cargo config is mounted where Cargo reads it, so it never lands
# in a layer. CARGO_REGISTRY_URL overrides it with --config flags instead of
# writing over the read-only mount.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/server/target \
    --mount=type=secret,id=cargo_config,target=/usr/local/cargo/config.toml,required=false \
    set --; \
    if [ -n "$CARGO_REGISTRY_URL" ]; then \
        set -- --config 'source.crates-io.replace-with="registry-mirror"' \
            --config "source.registry-mirror.registry=\"sparse+$CARGO_REGISTRY_URL\""; \
    fi \
    && cargo "$@" build --locked --release --manifest-path server/Cargo.toml \
    && cp server/target/release/uc-ui-bridge /tmp/uc-ui-bridge

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 unitycatalog \
    && useradd --system --uid 10001 --gid unitycatalog --home-dir /app unitycatalog \
    && mkdir -p /app \
    && chown unitycatalog:unitycatalog /app

# Owned by root, so the unitycatalog user can run the binary but not replace it.
COPY --from=build /tmp/uc-ui-bridge /usr/local/bin/uc-ui-bridge

ENV PORT=8081

USER unitycatalog
WORKDIR /app

EXPOSE 8081

# The bridge shuts down gracefully, finishing in-flight RPCs, on SIGINT.
STOPSIGNAL SIGINT

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=12 \
    CMD ["curl", "--fail", "--silent", "http://localhost:8081/healthz"]

ENTRYPOINT ["uc-ui-bridge"]
