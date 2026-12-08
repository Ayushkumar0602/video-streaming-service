# syntax=docker/dockerfile:1

ARG SHAKA_PACKAGER_IMAGE=google/shaka-packager:v3.9.3@sha256:3cc287d86a3d291a8b102c636b9c2bdd51f14cdbe7812f79254414e25de897e9

FROM ${SHAKA_PACKAGER_IMAGE} AS shaka
RUN mkdir -p /opt/shaka && \
    cp -L /lib/ld-musl-*.so.1 /opt/shaka/ && \
    cp -L /usr/lib/libstdc++.so.6 /opt/shaka/libstdc++.so.6 && \
    cp -L /usr/lib/libgcc_s.so.1 /opt/shaka/libgcc_s.so.1 && \
    cp /usr/bin/packager /opt/shaka/packager && \
    chmod 0755 /opt/shaka/*

FROM rust:1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS builder

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release -p stream-server -p streamctl

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime-base

# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 stream \
    && useradd --system --uid 10001 --gid 10001 --create-home --home-dir /home/stream stream \
    && mkdir -p /data/storage /data/tmp /etc/stream /app \
    && ln -s /data /app/data \
    && chown -R stream:stream /data /app /etc/stream

WORKDIR /app

FROM runtime-base AS control-plane

COPY --from=builder /build/target/release/stream-control-plane /usr/local/bin/stream-control-plane
COPY --from=builder /build/target/release/streamctl /usr/local/bin/streamctl
COPY stream.example.toml /etc/stream/stream.toml
COPY web/ /app/web/

# hadolint ignore=DL3066
USER 10001:10001

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["stream-control-plane", "--healthcheck"]

ENTRYPOINT ["stream-control-plane"]
CMD ["--config", "/etc/stream/stream.toml"]

FROM runtime-base AS playback

COPY --from=builder /build/target/release/stream-playback /usr/local/bin/stream-playback
COPY stream.example.toml /etc/stream/stream.toml

# hadolint ignore=DL3066
USER 10001:10001

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["stream-playback", "--healthcheck"]

ENTRYPOINT ["stream-playback"]
CMD ["--config", "/etc/stream/stream.toml"]

FROM runtime-base AS worker-base

# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY --from=shaka /opt/shaka/ /opt/shaka/
RUN for f in /opt/shaka/ld-musl-*.so.1; do LOADER="$f"; break; done && \
    test -n "$LOADER" && \
    printf '#!/bin/sh\nexec "%s" --library-path /opt/shaka /opt/shaka/packager "$@"\n' "$LOADER" > /usr/local/bin/packager && \
    chmod 0755 /usr/local/bin/packager && \
    ffmpeg -version && ffprobe -version && packager --version

FROM worker-base AS worker

COPY --from=builder /build/target/release/stream-worker /usr/local/bin/stream-worker
COPY stream.example.toml /etc/stream/stream.toml

# hadolint ignore=DL3066
USER 10001:10001

HEALTHCHECK NONE

ENTRYPOINT ["stream-worker"]
CMD ["--config", "/etc/stream/stream.toml"]

FROM worker-base AS all-in-one

COPY --from=builder /build/target/release/stream-server /usr/local/bin/stream-server
COPY --from=builder /build/target/release/streamctl /usr/local/bin/streamctl
COPY stream.example.toml /etc/stream/stream.toml
COPY web/ /app/web/

VOLUME ["/data"]

# hadolint ignore=DL3066
USER 10001:10001

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["stream-server", "--healthcheck"]

ENTRYPOINT ["stream-server"]
CMD ["--config", "/etc/stream/stream.toml"]
