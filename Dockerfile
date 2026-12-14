FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir ".[bigquery]" \
    && groupadd --system jirapipe \
    && useradd --system --gid jirapipe --create-home --shell /bin/sh jirapipe \
    && mkdir -p /data \
    && chown -R jirapipe:jirapipe /app /data

USER jirapipe
WORKDIR /data

ENTRYPOINT ["jirapipe"]
CMD ["--help"]
