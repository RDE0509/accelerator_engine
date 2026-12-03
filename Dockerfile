# Engine image: used by the `api` and `worker` services.
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl postgresql-client \
 && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY migrations ./migrations
COPY alembic.ini ./
COPY tools ./tools
RUN uv sync --frozen --no-dev --no-editable

ENV PATH="/app/.venv/bin:${PATH}"
# Same uid/gid as Airflow's `airflow` user (50000:0): the API, the worker and Airflow tasks share the
# /work and /secrets volumes, so they must be the same user or one of them cannot write.
RUN useradd --uid 50000 --gid 0 --create-home rda && mkdir -p /work /secrets /data  && chown -R 50000:0 /work /secrets /data && chmod -R g+rwX /work /secrets /data
USER rda
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --retries=10 CMD curl -fsS http://localhost:8000/health || exit 1
CMD ["uvicorn", "rda.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
