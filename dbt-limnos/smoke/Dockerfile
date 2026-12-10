# A dbt client with dbt-limnos, for `make dbt-gateway-smoke` and `make dbt-distributed-test`. Build context: dbt-limnos/.
FROM python:3.12.16-slim
# The dependencies first (as in pyproject.toml), so a change to the adapter doesn't download them again.
RUN pip install --no-cache-dir --timeout 60 --retries 10 dbt-core==1.12.8 dbt-duckdb==1.11.1 duckdb==2.0.1 \
    "adbc-driver-flightsql>=1.13.0" pyarrow
COPY . /src
RUN pip install --no-cache-dir --no-deps /src
COPY smoke/*.py /
CMD ["python", "/smoke_test.py"]
