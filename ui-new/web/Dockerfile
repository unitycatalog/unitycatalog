# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

# Built from the ui-new directory: the TypeScript clients are generated from
# ../proto, which a checkout does not contain pre-built (web/src/gen is ignored).
FROM oven/bun:1.3.14-slim@sha256:d56a2534ffd262e92c12fd3249d3924d296d97086da773f821d7d0477435ea04 AS build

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

FROM nginxinc/nginx-unprivileged:1.30-alpine@sha256:f5116ed4606f3eb015dd4a8e28cb9b351476dc0ad4bc6e9f93b19cec130cdf03 AS runtime

COPY web/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/web/dist /usr/share/nginx/html

EXPOSE 8080
