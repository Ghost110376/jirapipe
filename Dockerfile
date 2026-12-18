FROM python:3.12-slim

LABEL org.opencontainers.image.source="https://github.com/theoaklabs/jirapipe" \
      org.opencontainers.image.url="https://www.theoaklabs.com/jirapipe" \
      org.opencontainers.image.vendor="Oak Labs LLC" \
      org.opencontainers.image.description="Zero-egress Customer-VPC Docker runner syncing Jira & JSM Cloud into Postgres, Parquet, S3/R2, BigQuery, and Snowflake." \
      org.opencontainers.image.licenses="LicenseRef-OakLabs-Source-Available"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY sql ./sql

RUN pip install --no-cache-dir ".[bigquery,snowflake]" \
    && groupadd --system jirapipe \
    && useradd --system --gid jirapipe --create-home --shell /bin/sh jirapipe \
    && mkdir -p /data \
    && chown -R jirapipe:jirapipe /app /data

USER jirapipe
WORKDIR /data

ENTRYPOINT ["jirapipe"]
CMD ["--help"]
