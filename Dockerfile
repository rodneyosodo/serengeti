FROM rust:1.100-alpine AS builder

WORKDIR /app

RUN apk add --no-cache musl-dev

COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
COPY benches/ ./benches/
COPY examples/ ./examples/

ENV RUSTFLAGS="-C target-cpu=native -C link-arg=-s"
RUN cargo build --release --locked

FROM alpine:3.23

LABEL org.opencontainers.image.source=https://github.com/rodneyosodo/serengeti

RUN apk add --no-cache ca-certificates

WORKDIR /app

COPY --from=builder /app/target/release/serengeti /app/serengeti

ENV SERENGETI_BUFFER_SIZE=524288

EXPOSE 1883

ENTRYPOINT ["/app/serengeti"]
