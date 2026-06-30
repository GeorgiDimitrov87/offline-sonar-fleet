# Dockerfile for NanoT Sonar Fleet — Processing Service
# Multi-stage build: install deps in build stage, copy only runtime into final stage
# Security: runs as non-root (UID 1000), read-only root filesystem

# --- Build stage ---
FROM python:3.12-slim AS builder

WORKDIR /build

# Install build dependencies for compiled packages (snappy, numpy)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        gcc \
        libsnappy-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# --- Final stage ---
FROM python:3.12-slim

# Install runtime library for snappy
RUN apt-get update && \
    apt-get install -y --no-install-recommends libsnappy1v5 && \
    rm -rf /var/lib/apt/lists/*

# Copy installed Python packages from build stage
COPY --from=builder /install /usr/local

# Create non-root user
RUN groupadd -g 1000 appuser && \
    useradd -r -u 1000 -g appuser appuser && \
    mkdir -p /app /tmp/app && \
    chown -R appuser:appuser /app /tmp/app

WORKDIR /app

# Copy application source
COPY src/ ./src/

# Switch to non-root user
USER 1000

# Expose metrics port
EXPOSE 9090

# Entry point for the processing service
ENTRYPOINT ["python", "-m", "src.processing.service"]
