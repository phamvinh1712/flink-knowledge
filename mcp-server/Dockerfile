# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder

WORKDIR /app

# Optional: pass --build-arg CARGO_FEATURES=vectors to include LanceDB + fastembed
ARG CARGO_FEATURES=""
# Cap parallel rustc jobs so local laptop builds stay cool
ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cache dependency compilation
COPY mcp-server/Cargo.toml mcp-server/Cargo.lock ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs && \
    if [ -n "$CARGO_FEATURES" ]; then \
      cargo build --release --features "$CARGO_FEATURES"; \
    else \
      cargo build --release; \
    fi && \
    rm -rf src

# Build actual server binary
COPY mcp-server/src ./src
RUN touch src/main.rs && \
    if [ -n "$CARGO_FEATURES" ]; then \
      cargo build --release --features "$CARGO_FEATURES"; \
    else \
      cargo build --release; \
    fi

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /usr/sbin/nologin mcp

WORKDIR /data
RUN mkdir -p /data/docs /data/index /data/cache && chown -R mcp:mcp /data

COPY --from=builder /app/target/release/flink-knowledge-mcp /usr/local/bin/flink-knowledge-mcp

USER mcp

ENV FLINK_DOCS_DIR=/data/docs \
    FLINK_INDEX_DIR=/data/index \
    FASTEMBED_CACHE_DIR=/data/cache \
    RUST_LOG=info

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

ENTRYPOINT ["flink-knowledge-mcp"]
CMD ["serve", "--http", "0.0.0.0:8080"]
