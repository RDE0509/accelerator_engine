"""Alembic environment: migrates the app database named by RDA_APP_DB_URL."""

from __future__ import annotations

from alembic import context
from sqlalchemy import engine_from_config, pool

import rda.models  # noqa: F401  (register every table)
from rda.core.config import get_settings
from rda.core.db import Base

config = context.config
config.set_main_option("sqlalchemy.url", get_settings().app_db_url.replace("%", "%%"))
target_metadata = Base.metadata


def run_offline() -> None:
    context.configure(url=config.get_main_option("sqlalchemy.url"), target_metadata=target_metadata,
                      literal_binds=True, compare_type=True)
    with context.begin_transaction():
        context.run_migrations()


def run_online() -> None:
    engine = engine_from_config(config.get_section(config.config_ini_section, {}), prefix="sqlalchemy.",
                                poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata, compare_type=True,
                          render_as_batch=connection.dialect.name == "sqlite")
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_offline()
else:
    run_online()
