# ==========================================
# Build Stage
# ==========================================
FROM python:3.11-slim AS builder

WORKDIR /opt/app

# Install uv for fast dependency resolution
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

COPY requirements.txt .

# Create virtual environment and install dependencies
RUN uv venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN uv pip install --no-cache -r requirements.txt

# ==========================================
# Run Stage
# ==========================================
FROM python:3.11-slim AS runner

WORKDIR /app

# Create appuser for security (non-root execution)
RUN useradd --create-home --shell /bin/bash appuser

# Copy virtual environment from builder
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Copy source code
COPY app/ /app/app/
COPY pipeline/ /app/pipeline/
COPY run_pipeline.py /app/

# Create data and quarantine folders with permissions for appuser
RUN mkdir -p /app/data /app/data/quarantine /app/data/temp && \
    chown -R appuser:appuser /app

USER appuser

# Set python flags
ENV PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
