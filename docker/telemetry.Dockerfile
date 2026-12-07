FROM python:3.12.16-slim-bookworm AS python-base

ENV PYTHONPATH=/app/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

FROM python-base AS base
COPY requirements/producer.txt ./requirements/producer.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r requirements/producer.txt \
    && python -m pip check
COPY src/telemetry ./src/telemetry

FROM base AS consumer-base
COPY requirements/consumer.txt ./requirements/consumer.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r requirements/consumer.txt \
    && python -m pip check

FROM consumer-base AS tests
ENV PYTHONPATH=/app:/app/src
COPY requirements/test.txt ./requirements/test.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r requirements/test.txt \
    && python -m pip check
COPY tests/unit ./tests/unit
COPY tests/__init__.py tests/process_helpers.py ./tests/
COPY airflow/healthcheck.py ./airflow/healthcheck.py
COPY tests/integration/*.py ./tests/integration/
COPY sql/migrations/001_initial.sql ./sql/migrations/001_initial.sql
USER 10001:10001
ENTRYPOINT ["python", "-m", "pytest", "-p", "no:cacheprovider"]
CMD ["-q", "tests/unit"]

FROM base AS runtime
USER 10001:10001
ENTRYPOINT ["python", "-m", "telemetry.producer"]

FROM consumer-base AS consumer
USER 10001:10001
ENTRYPOINT ["python", "-m", "telemetry.consumer"]

FROM python-base AS dashboard-base
ENV PYTHONPATH=/app
COPY requirements/dashboard.txt ./requirements/dashboard.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r requirements/dashboard.txt \
    && python -m pip check
COPY dashboard ./dashboard

FROM dashboard-base AS dashboard
WORKDIR /app/dashboard
USER 10001:10001
ENTRYPOINT ["python", "-m", "streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.headless=true"]

FROM dashboard-base AS dashboard-tests
COPY requirements/test.txt ./requirements/test.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r requirements/test.txt \
    && python -m pip check
COPY tests/integration/test_dashboard.py ./tests/integration/
COPY sql/migrations/ ./sql/migrations/
USER 10001:10001
ENTRYPOINT ["python", "-m", "pytest", "-p", "no:cacheprovider", "-q", "tests/integration/test_dashboard.py"]
