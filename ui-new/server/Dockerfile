# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

# Built from the ui-new directory. The image runs the bridge, which also serves
# the SPA bundle the web stage builds, so one container hosts the whole UI.

# The TypeScript clients are generated from ../proto, which a checkout does not
# contain pre-built (web/src/gen is ignored).
FROM oven/bun:1.3.14-slim@sha256:d56a2534ffd262e92c12fd3249d3924d296d97086da773f821d7d0477435ea04 AS web

# `bun run generate` runs the buf that bun.lock pins, which fetches the
# protovalidate module from the Buf Schema Registry over TLS.
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ARG NPM_REGISTRY_URL

WORKDIR /app/web

COPY web/package.json web/bun.lock ./
# The install's postinstall script runs the bun.lock cleaner.
COPY web/scripts/clean-bun-lock.ts ./scripts/
RUN if [ -n "$NPM_REGISTRY_URL" ]; then \
        bun install --frozen-lockfile --registry "$NPM_REGISTRY_URL"; \
    else \
        bun install --frozen-lockfile; \
    fi

COPY buf.yaml buf.lock buf.gen.yaml /app/
COPY proto /app/proto
COPY web ./
RUN bun run generate && bun run build

# cargo-chef with the Rust release the bridge's rust-version names. It builds
# the dependencies in a layer of their own, which a source change doesn't
# invalidate, also where BuildKit's cache mounts don't persist, as in CI.
FROM lukemathwalker/cargo-chef:0.1.72-rust-1.88-bookworm@sha256:d184d41fd934afd282bf8f04b602aaa952af88341c48b8738b0c0a85ac7a6cec AS chef

ARG CARGO_REGISTRY_URL

WORKDIR /app/server

# cargo chef cook takes no --config flags, so the mirror goes in a config file
# Cargo finds from the working directory. It holds only a URL, and this stage
# never reaches the runtime image. Being closer to the working directory than
# the mounted CARGO_CONFIG_FILE, it takes precedence over it.
RUN if [ -n "$CARGO_REGISTRY_URL" ]; then \
        mkdir -p /app/.cargo \
        && printf '[source.crates-io]\nreplace-with = "registry-mirror"\n\n[source.registry-mirror]\nregistry = "sparse+%s"\n' \
            "$CARGO_REGISTRY_URL" > /app/.cargo/config.toml; \
    fi

FROM chef AS planner

# Only what the image builds, so adding a test or editing this file doesn't
# invalidate the dependency layer.
COPY server/Cargo.toml server/Cargo.lock server/build.rs ./
COPY server/src ./src
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build

COPY --from=planner /app/server/recipe.json ./

# The optional Cargo config is mounted where Cargo reads it, so it never lands
# in a layer. cargo chef cook replaces build.rs with an empty one, so this layer
# needs neither buf nor the protos.
RUN --mount=type=secret,id=cargo_config,target=/usr/local/cargo/config.toml,required=false \
    cargo chef cook --release --locked --recipe-path recipe.json

# The buf version web/bun.lock pins, which build.rs runs.
COPY --from=bufbuild/buf:1.72.0@sha256:65bd496a89c762ad7151ca9e7d885a45dacb3671a8e8ec39738b9f844d3405ea \
    /usr/local/bin/buf /usr/local/bin/buf

COPY buf.yaml buf.lock /app/
COPY proto /app/proto
COPY server/Cargo.toml server/Cargo.lock server/build.rs ./
COPY server/src ./src
RUN --mount=type=secret,id=cargo_config,target=/usr/local/cargo/config.toml,required=false \
    cargo build --release --locked --bin uc-ui-bridge

# The same glibc as the Debian 12 build stages. The bridge needs no OpenSSL or
# system certificates: its HTTP client uses rustls with bundled root
# certificates. The image runs as its nonroot user, uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime

# Owned by root, so the bridge can read them but not replace them.
COPY --from=build /app/server/target/release/uc-ui-bridge /usr/local/bin/uc-ui-bridge
COPY --from=web /app/web/dist /app/web

ENV PORT=8081 \
    WEB_DIST=/app/web

EXPOSE 8081

# The bridge shuts down gracefully, finishing in-flight RPCs, on SIGINT.
STOPSIGNAL SIGINT

# The image has no shell or curl, so the bridge checks itself.
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=12 \
    CMD ["/usr/local/bin/uc-ui-bridge", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/uc-ui-bridge"]
