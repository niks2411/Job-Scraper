import uuid

from sqlalchemy import (Table, Column, String, DateTime, JSON)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from platform_analytics.defs.keyword_analysis.storage.engine import metadata

raw_signals = Table(
    "raw_signals", metadata,
    Column("id", PG_UUID(as_uuid=True), primary_key=True, default=lambda: uuid.uuid4()),
    Column("source_platform", String(128), nullable=False),
    Column("source_id", String(512), nullable=True),
    Column("payload", JSON, nullable=False),
    Column("collected_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
