# Airflow image with the RDA engine installed in its own virtualenv (/opt/rda).
# Airflow 2.x pins SQLAlchemy < 2.0, the engine uses SQLAlchemy 2.x: the DAG file never imports the engine and
# calls `/opt/rda/bin/rda task ...` instead.
FROM apache/airflow:2.10.5-python3.12

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock README.md /opt/rda-src/
COPY src /opt/rda-src/src
RUN cd /opt/rda-src \
 && UV_PROJECT_ENVIRONMENT=/opt/rda uv sync --frozen --no-dev --no-editable --python /usr/local/bin/python3.12 \
 && mkdir -p /work /secrets && chown -R airflow /opt/rda /work /secrets
USER airflow
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
ENV RDA_BIN=/opt/rda/bin/rda
