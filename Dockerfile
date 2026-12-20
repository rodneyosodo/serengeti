FROM rust:1.100-alpine AS builder

WORKDIR /app

RUN apk add --no-cache musl-dev

COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY src/ ./src/
COPY benches/ ./benches/
COPY examples/ ./examples/

ENV RUSTFLAGS="-C target-cpu=native -C link-arg=-s"
RUN cargo build --release --locked

FROM alpine:3.25

ARG VERSION=dev
ARG REVISION=unknown
ARG CREATED=1970-01-01T00:00:00Z

LABEL org.opencontainers.image.source=https://github.com/rodneyosodo/serengeti
LABEL org.opencontainers.image.version=${VERSION}
LABEL org.opencontainers.image.revision=${REVISION}
LABEL org.opencontainers.image.created=${CREATED}
LABEL org.opencontainers.image.title="Serengeti"
LABEL org.opencontainers.image.description="High-performance MQTT 3.1.1 broker built in Rust"
LABEL org.opencontainers.image.url=https://github.com/rodneyosodo/serengeti
LABEL org.opencontainers.image.documentation=https://github.com/rodneyosodo/serengeti
LABEL org.opencontainers.image.licenses=Apache-2.0

RUN apk add --no-cache ca-certificates

WORKDIR /app

COPY --from=builder /app/target/release/serengeti /app/serengeti

ENV SERENGETI_BUFFER_SIZE=524288

EXPOSE 1883

ENTRYPOINT ["/app/serengeti"]
