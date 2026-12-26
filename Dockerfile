FROM rust:1-bookworm AS builder
WORKDIR /build

# Cache dependencies first
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs && cargo build --release --locked && rm -rf src

# Build the real binary
COPY src ./src
COPY public/v2 ./public/v2
RUN touch src/main.rs && cargo build --release --locked

FROM node:22-bookworm-slim AS runtime
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && npm install --no-save @heyputer/puter.js \
    && npm cache clean --force

COPY --from=builder /build/target/release/vertice-api /app/vertice-api
COPY public /app/public
COPY puter-helper.mjs /app/puter-helper.mjs

RUN mkdir -p /app/data

ENV HOST=0.0.0.0
ENV PORT=10000

CMD ["/app/vertice-api"]
