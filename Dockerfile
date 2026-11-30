# syntax=docker/dockerfile:1

ARG SHAKA_PACKAGER_IMAGE=google/shaka-packager:v3.9.3

FROM ${SHAKA_PACKAGER_IMAGE} AS shaka
RUN mkdir -p /opt/shaka && \
    cp -L /lib/ld-musl-*.so.1 /opt/shaka/ && \
    cp -L /usr/lib/libstdc++.so.6 /opt/shaka/libstdc++.so.6 && \
    cp -L /usr/lib/libgcc_s.so.1 /opt/shaka/libgcc_s.so.1 && \
    cp /usr/bin/packager /opt/shaka/packager && \
    chmod 0755 /opt/shaka/*

FROM rust:1-bookworm AS builder

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release -p stream-server -p streamctl

FROM debian:bookworm-slim AS runtime-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system stream \
    && useradd --system --gid stream --create-home --home-dir /home/stream stream \
    && mkdir -p /data/storage /data/tmp /etc/stream /app \
    && ln -s /data /app/data \
    && chown -R stream:stream /data /app /etc/stream

WORKDIR /app

VOLUME ["/data"]

FROM runtime-base AS control-plane

COPY --from=builder /build/target/release/stream-server /usr/local/bin/stream-server
COPY --from=builder /build/target/release/streamctl /usr/local/bin/streamctl
COPY stream.example.toml /etc/stream/stream.toml
COPY web/ /app/web/

USER stream

EXPOSE 8080

ENTRYPOINT ["stream-server"]
CMD ["--config", "/etc/stream/stream.toml", "--mode", "api"]

FROM runtime-base AS worker

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY --from=shaka /opt/shaka/ /opt/shaka/
RUN LOADER=$(ls /opt/shaka/ld-musl-*.so.1 | head -n 1) && \
    printf '#!/bin/sh\nexec "%s" --library-path /opt/shaka /opt/shaka/packager "$@"\n' "$LOADER" > /usr/local/bin/packager && \
    chmod 0755 /usr/local/bin/packager && \
    ffmpeg -version && ffprobe -version && packager --version
COPY --from=builder /build/target/release/stream-server /usr/local/bin/stream-server
COPY stream.example.toml /etc/stream/stream.toml

USER stream

ENTRYPOINT ["stream-server"]
CMD ["--config", "/etc/stream/stream.toml", "--mode", "worker"]

FROM worker AS all-in-one

COPY --chown=stream:stream --from=builder /build/target/release/streamctl /usr/local/bin/streamctl
COPY --chown=stream:stream web/ /app/web/

EXPOSE 8080

ENTRYPOINT ["stream-server"]
CMD ["--config", "/etc/stream/stream.toml"]
