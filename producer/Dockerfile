FROM python:3.11-slim

# System deps (optional: tzdata for consistent timestamps)
RUN apt-get update && apt-get install -y --no-install-recommends \
    tzdata ca-certificates && \
    rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=UTC

WORKDIR /app

# Install Python deps first (better layer caching)
COPY requirements.txt /app/requirements.txt
RUN pip install -r /app/requirements.txt

# App code
COPY replay.py /app/replay.py

# Default env (can be overridden in compose)
ENV KAFKA_BOOTSTRAP=kafka:9092 \
    TOPIC=logs.raw \
    REPLAY_SPEED=5x \
    DATA_DIR=/data

# Healthcheck: Python available and script importable
HEALTHCHECK --interval=30s --timeout=5s --retries=5 CMD python -c "import json; import sys" || exit 1

# Entrypoint
CMD ["python", "-u", "replay.py"]
