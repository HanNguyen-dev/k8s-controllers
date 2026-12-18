# Build stage
FROM rust:1.92-slim AS builder
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# Runtime stage: distroless, non-root (matches the Go operator's base image)
FROM gcr.io/distroless/cc-debian12:nonroot
WORKDIR /
COPY --from=builder /workspace/target/release/memcached-operator /manager
USER 65532:65532
ENTRYPOINT ["/manager"]
