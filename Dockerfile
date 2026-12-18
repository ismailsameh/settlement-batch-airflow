# syntax=docker/dockerfile:1
# Image for every Airflow service in docker-compose.yml.
#   runtime: official Airflow image + the pinned providers this project needs
#   dev:     runtime + pytest/ruff/mypy, used by `make test`
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION} AS runtime
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY --chown=airflow:0 requirements/airflow.txt /opt/requirements/airflow.txt
RUN pip install --no-cache-dir -r /opt/requirements/airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Shared settlement code (mounted from ./src at runtime, so edits need no rebuild).
ENV PYTHONPATH=/opt/airflow/src

FROM runtime AS dev
COPY --chown=airflow:0 requirements/dev.txt /opt/requirements/dev.txt
RUN pip install --no-cache-dir -r /opt/requirements/dev.txt
