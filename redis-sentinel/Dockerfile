ARG REDIS_VERSION=7
# The server image the wrapper is layered on. `valkey/valkey` builds the Valkey
# variant: that image ships redis-server, redis-sentinel and redis-cli as
# symlinks to its own binaries, so the wrapper runs on it unchanged.
ARG BASE_IMAGE=redis

# ============================================================
# Rust builder stage
# ============================================================
FROM rust:1.90-alpine AS rust-builder

RUN apk add --no-cache musl-dev openssl-dev openssl-libs-static

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY common ./common
COPY redis-sentinel ./redis-sentinel
COPY haproxy ./haproxy

RUN cargo build --release -p redis-sentinel

FROM scratch AS rust-builder-local-output
COPY --from=rust-builder /build/target/release/redis-wrapper /redis-wrapper

FROM scratch AS rust-binaries
COPY --from=rust-builder-local-output / /

# ============================================================
# Final stage: Redis with colocated Sentinel
# ============================================================
# Bare minor tag on purpose — upstream rebases new minors onto new Debian
# releases (8.6+ are trixie-only), and pinning a codename here + in CI
# discovery froze the published tag set at 8.4 while HA conversions kept
# pinning newer minors. The bare tag always tracks upstream's current
# Debian variant for that minor.
FROM ${BASE_IMAGE}:${REDIS_VERSION}

USER root

# redis-cli is bundled with the redis image; no extra packages needed.
# Install bash for Railway's Database UI SSH tunnel compatibility, and wget for
# the HEALTHCHECK below (this base image, unlike the haproxy alpine one, doesn't
# bundle it).
# CI passes its content key here (see the build workflow's content gate):
# the value only changes when the repo code, the upstream base, or Debian's
# pending-security-fix set moved, so this layer re-runs exactly when there is
# something to pick up — and stays byte-cached (stable digest) otherwise.
# A superseded minor's base never re-mints upstream, so the apt-get upgrade
# below is the only way OS security updates reach a pinned old minor.
ARG PKG_REFRESH=none
RUN echo "refresh key: ${PKG_REFRESH}" \
    && apt-get update && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends bash wget && rm -rf /var/lib/apt/lists/*

# Copy the Rust entrypoint
COPY --from=rust-binaries --chmod=755 /redis-wrapper /usr/local/bin/redis-wrapper

RUN mkdir -p /data

# TODO(security): runs as root. Railway's runtime-mounted volume at /data has its
# own ownership, independent of a build-time `chown`, so a non-root USER here
# was unable to write redis.conf/sentinel.conf to the actual mounted volume.
# The proper fix — matching upstream redis's own docker-entrypoint.sh — is to
# start as root, chown /data to a non-root user at runtime, then drop privileges
# (e.g. via gosu) before exec'ing redis-server/sentinel. Deferred for now.

VOLUME ["/data"]

EXPOSE 6379 26379 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/health || exit 1

# The image config says which Redis patch it bundles. The platform's
# vulnerability monitor reads REDIS_VERSION from the config to match CVEs,
# and not every upstream base sets it: redis:8.2 and later do, redis:8.0 does
# not, so :8.0 was published with no version in its config at all. CI passes
# the patch it read from the base's own `redis-server --version` and checks
# the two agree before publishing. Without the argument (a local build) the
# base's value is kept. Last on purpose: it changes no earlier layer.
ARG REDIS_PATCH_VERSION
ENV REDIS_VERSION=${REDIS_PATCH_VERSION:-${REDIS_VERSION}}

ENTRYPOINT ["redis-wrapper"]
