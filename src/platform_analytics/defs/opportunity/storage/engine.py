"""Database engine for the opportunity (jobs) module.

Uses a dedicated connection string so the jobs table lives independently
of the keyword_analysis schema. Set JOBS_POSTGRES_URL in your environment.

The engine is created lazily on first use so missing env vars don't crash
Dagster's definition-loading phase.
"""

import os
from typing import Optional

from sqlalchemy import create_engine as _create_engine, MetaData
from sqlalchemy.engine import Engine

metadata = MetaData()

_engine: Optional[Engine] = None


def _get_engine() -> Engine:
    global _engine
    if _engine is None:
        url = os.environ.get("JOBS_POSTGRES_URL", "postgresql://manpreetsingh25:bedindustries25@postgresql-206383-0.cloudclusters.net:10051/opportunity")
        if not url:
            raise RuntimeError(
                "JOBS_POSTGRES_URL environment variable is not set. "
                "Example: postgresql://user:pass@host:port/dbname"
            )
        _engine = _create_engine(url, future=True)
    return _engine


# Expose a module-level proxy so callers can write `from .engine import engine`
class _LazyEngine:
    """Thin proxy that forwards attribute access to the real engine on demand."""

    def __getattr__(self, name: str):
        return getattr(_get_engine(), name)

    def begin(self):
        return _get_engine().begin()

    def connect(self):
        return _get_engine().connect()


engine = _LazyEngine()


def init_db() -> None:
    metadata.create_all(_get_engine())
