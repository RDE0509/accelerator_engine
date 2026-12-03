# Streamlit demo UI: a thin client of the RDA API (no database or object store access of its own).
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --only-group ui
COPY ui ./ui
ENV PATH="/app/.venv/bin:${PATH}" PYTHONUNBUFFERED=1
RUN useradd --uid 50001 --create-home ui
USER ui
EXPOSE 8501
HEALTHCHECK --interval=15s --timeout=5s --retries=10 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health')"
CMD ["streamlit", "run", "ui/app.py", "--server.address=0.0.0.0", "--server.port=8501", \
     "--server.headless=true", "--browser.gatherUsageStats=false"]
