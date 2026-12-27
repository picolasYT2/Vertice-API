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

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3 python3-venv python3-pil tesseract-ocr tesseract-ocr-eng tesseract-ocr-spa ffmpeg poppler-utils \
    && rm -rf /var/lib/apt/lists/* \
    && npm install --no-save @heyputer/puter.js \
    && npm cache clean --force \
    && python3 -m venv /opt/vertice-tools \
    && /opt/vertice-tools/bin/pip install --no-cache-dir "yt-dlp[default]==2026.12.12" "gallery-dl==1.32.23" "numpy==2.3.5" "pillow==12.1.1" "onnxruntime==1.32.0"

COPY scripts/fetch-bg-model.py /app/fetch-bg-model.py
RUN /opt/vertice-tools/bin/python /app/fetch-bg-model.py

COPY --from=builder /build/target/release/vertice-api /app/vertice-api
COPY public /app/public
COPY puter-helper.mjs /app/puter-helper.mjs
COPY tools_worker.py /app/tools_worker.py

RUN mkdir -p /app/data

ENV VERTICE_TOOLS_WORKER=/app/tools_worker.py
ENV HOST=0.0.0.0
ENV PORT=10000

CMD ["/app/vertice-api"]
