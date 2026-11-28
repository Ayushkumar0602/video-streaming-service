# syntax=docker/dockerfile:1

ARG SHAKA_PACKAGER_IMAGE=google/shaka-packager:v3.9.3

FROM ${SHAKA_PACKAGER_IMAGE} AS shaka

FROM rust:1-bookworm AS builder

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release -p stream-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system stream \
    && useradd --system --gid stream --create-home --home-dir /home/stream stream \
    && mkdir -p /data/storage /data/tmp /etc/stream /app \
    && ln -s /data /app/data \
    && chown -R stream:stream /data /app /etc/stream

WORKDIR /app

COPY --from=shaka /usr/bin/packager /usr/local/bin/packager
RUN ffmpeg -version && ffprobe -version && packager --version
COPY --from=builder /build/target/release/stream-server /usr/local/bin/stream-server
COPY stream.example.toml /etc/stream/stream.toml
COPY web/ /app/web/

USER stream

VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["stream-server"]
CMD ["--config", "/etc/stream/stream.toml"]
