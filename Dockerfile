# syntax=docker/dockerfile:1

FROM rust:1.85-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p axion-cli --bin axion

FROM debian:bookworm-slim AS runtime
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
