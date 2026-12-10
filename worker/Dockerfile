# dbt worker: claims queued runs from PostgreSQL and runs dbt, through the gateway with dbt-limnos
# (named build context `adapter`: the repo's dbt-limnos/) or, with DIRECT_ATTACH, against the lake.
# dbt-core + dbt-duckdb on the same DuckDB as the Quack servers (dbt-oss pins an older
# DuckDB whose DuckLake extension cannot open this lake's catalog).
FROM python:3.12.16-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir --timeout 60 --retries 10 duckdb==2.0.1 dbt-core==1.12.8 dbt-duckdb==1.11.1 \
    "psycopg[binary]==3.3.9" pyarrow==26.0.1 "adbc-driver-flightsql>=1.13.0" \
 && useradd --create-home --uid 10001 worker
COPY --from=adapter . /tmp/dbt-limnos
RUN pip install --no-cache-dir --no-deps /tmp/dbt-limnos && rm -rf /tmp/dbt-limnos

USER worker
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL ducklake; INSTALL httpfs; INSTALL postgres')"

ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DBT_PROFILES_DIR=/app
WORKDIR /app
COPY --chown=worker profiles.yml worker.py smoke_test.py ./
CMD ["python", "worker.py"]
