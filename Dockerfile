# ─────────────────────────────────────────────
# Stage 1: Build the server binary
# ─────────────────────────────────────────────
# Uses the official Rust image which includes cargo and rustc.
# We compile in release mode for maximum performance.

FROM rust:1.85 AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY src/ src/

# Build in release mode — optimized binary, ~10x faster than debug
RUN cargo build --release --bin Rust-Chat

# ─────────────────────────────────────────────
# Stage 2: Minimal runtime image
# ─────────────────────────────────────────────
# debian:bookworm-slim is ~80MB vs rust image at ~1.5GB.
# We only need glibc and OpenSSL to run the compiled binary.

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy ONLY the compiled binary from the builder stage
COPY --from=builder /app/target/release/Rust-Chat /app/Rust-Chat

# Create data directory for sled database
RUN mkdir -p /app/data

# Server listens on port 8080
EXPOSE 8080

# Environment variables with defaults
ENV RUSTCHAT_DB_PATH=/app/data/chat.db
ENV RUSTCHAT_BIND=0.0.0.0:8080

# The sled database is stored in /app/data — mount a volume here for persistence
VOLUME ["/app/data"]

CMD ["/app/Rust-Chat"]
