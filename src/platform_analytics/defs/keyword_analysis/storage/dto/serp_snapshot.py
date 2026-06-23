import uuid

from sqlalchemy import (Table, Column, String, DateTime, JSON, Boolean, Date, UniqueConstraint, TIMESTAMP, text)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from platform_analytics.defs.keyword_analysis.storage.engine import metadata

serp_snapshot = Table(
    "serp_snapshot", metadata,
    Column("id", PG_UUID(as_uuid=True), primary_key=True, default=lambda: uuid.uuid4()),
    Column("canonical", String(1000), nullable=False),
    Column("keyword", String(1000), nullable=True),
    Column("top_url", JSON, nullable=False),
    Column("paa_question", JSON, nullable=False),
    Column("has_featured_snippet", Boolean, default=False),
    Column("week_start", Date, nullable=False),
    Column("collected_at", DateTime(timezone=True), nullable=False),
    Column(
        "created_at",
        TIMESTAMP,
        server_default=text("now()"),
        nullable=False,
    ),
    UniqueConstraint("keyword", "week_start", name="uq_serp_keyword_week"),
)
