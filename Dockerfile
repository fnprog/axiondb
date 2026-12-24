# syntax=docker/dockerfile:1
# Base images are ARGs so release pipelines can pin immutable digests, e.g.:
#   docker build --build-arg RUST_IMAGE=rust:1.85-bookworm@sha256:<digest> \
#                --build-arg DEBIAN_IMAGE=debian:bookworm-slim@sha256:<digest> .
ARG RUST_IMAGE=rust:1.85-bookworm
ARG DEBIAN_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS builder
ARG VERSION=0.0.0
ARG REVISION=unknown
ARG CREATED=1970-01-01T00:00:00Z
LABEL org.opencontainers.image.title="AxionDB" \
      org.opencontainers.image.description="Single-node AxionDB PGWire server workspace build stage" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.licenses="NOASSERTION"
WORKDIR /src
# Strip build-host paths from the binary for reproducible builds.
ENV RUSTFLAGS="--remap-path-prefix=/src=/axion"
COPY . .
RUN cargo build --release --locked -p axion-cli --bin axion

FROM ${DEBIAN_IMAGE} AS runtime
ARG VERSION=0.0.0
ARG REVISION=unknown
ARG CREATED=1970-01-01T00:00:00Z
LABEL org.opencontainers.image.title="AxionDB" \
      org.opencontainers.image.description="Single-node AxionDB PGWire server with TLS, SCRAM/JWT auth, encrypted storage, and admin HTTP" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.licenses="NOASSERTION"
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgcc-s1 openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 axion \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin axion \
    && install -d -o axion -g axion -m 0750 /var/lib/axion /etc/axion

COPY --from=builder /src/target/release/axion /usr/local/bin/axion
COPY deploy/healthcheck.sh /usr/local/bin/axion-healthcheck
RUN chmod 0755 /usr/local/bin/axion /usr/local/bin/axion-healthcheck

ENV HOME=/tmp
USER 10001:10001
VOLUME ["/var/lib/axion"]
EXPOSE 5432
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/axion-healthcheck"]

ENTRYPOINT ["axion", "serve", "--config", "/etc/axion/axion.json"]
