# AutoClip Dockerfile
# Multi-stage build for smaller production image

# =============================================================================
# Build Stage
# =============================================================================
FROM python:3.11-slim AS builder

# Install system dependencies for building
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    git \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Install Python dependencies
COPY pyproject.toml ./
RUN pip install --no-cache-dir --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -e ".[all]"

# =============================================================================
# Runtime Stage
# =============================================================================
FROM python:3.11-slim AS runtime

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    libgl1-mesa-glx \
    libglib2.0-0 \
    libsm6 \
    libxext6 \
    libxrender-dev \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

# Create non-root user
RUN groupadd -r autoclip && useradd -r -g autoclip -d /app -s /bin/bash autoclip

# Set working directory
WORKDIR /app

# Copy Python packages from builder
COPY --from=builder /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin

# Copy application code
COPY --chown=autoclip:autoclip src/ ./src/
COPY --chown=autoclip:autoclip templates/ ./templates/
COPY --chown=autoclip:autoclip config.example.yaml ./config.yaml
COPY --chown=autoclip:autoclip config/ ./config/

# Create storage directories
RUN mkdir -p /app/storage/downloads /app/storage/output /app/storage/temp /app/checkpoints && \
    chown -R autoclip:autoclip /app/storage /app/checkpoints

# Switch to non-root user
USER autoclip

# Environment variables
ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    AUTOCLIP_CONFIG=/app/config.yaml

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import redis; r = redis.from_url('redis://redis:6379/0'); r.ping()" || exit 1

# Default command
ENTRYPOINT ["autoclip"]
CMD ["--help"]