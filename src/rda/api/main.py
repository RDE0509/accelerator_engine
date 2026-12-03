"""FastAPI application: the REST API that drives the engine (there is no frontend)."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from rda import __version__
from rda.api.routers import admin, runs, tables
from rda.core.config import get_settings
from rda.core.db import get_engine
from rda.core.errors import ConfigError, PermissionFailure, RdaError, StateError, TransientError
from rda.core.logging import configure_logging

DESCRIPTION = """
Config-driven ETL engine for real estate data: **ingest, profile, validate, protect (mask) and publish**.

Flow: register a connection and a dataset (Admin) -> upload a file or start a database run -> read the profile
-> approve mapping and rules (Steward) and PII tags (Privacy reviewer) -> results, quarantine, reports, lineage.
Airflow's UI is the monitoring UI. Authenticate with `POST /auth/token`.
"""


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings.log_level)
    app = FastAPI(title="Real Estate Data Accelerator API", version=__version__, description=DESCRIPTION)
    app.include_router(admin.router)
    app.include_router(runs.router)
    app.include_router(tables.router)

    status_map = {ConfigError: 422, StateError: 409, PermissionFailure: 403, TransientError: 503}

    @app.exception_handler(RdaError)
    async def rda_error(_: Request, exc: RdaError) -> JSONResponse:
        code = next((c for t, c in status_map.items() if isinstance(exc, t)), 400)
        return JSONResponse(
            status_code=code,
            content={
                "detail": exc.message,
                "stage": exc.stage,
                "cause": exc.cause,
                "next_action": exc.next_action,
            },
        )

    @app.get("/health", tags=["health"])
    def health() -> dict[str, str]:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"status": "ok", "version": __version__}

    return app


app = create_app()
