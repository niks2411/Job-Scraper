import uuid
from sqlalchemy import ( Table, Column, String, Date, Float, JSON, Integer, Boolean, DateTime, UniqueConstraint)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from platform_analytics.defs.keyword_analysis.storage.engine import metadata

keyword_weekly_snapshot = Table(
    "keyword_weekly_snapshot",
    metadata,
    Column("id", PG_UUID(as_uuid=True), primary_key=True, default=lambda: uuid.uuid4()),
    Column("keyword", String(512), nullable=False),
    Column("canonical", String(512), nullable=False),
    Column("cluster", String(256), nullable=True),
    Column("week_start", Date, nullable=False),
    Column("search_demand_score", Float, default=0.0),
    Column("trend_score", Float, default=0.0),
    Column("intent_score", Float, default=0.0),
    Column("competition_score", Float, default=0.0),
    Column("conversion_score", Float, default=0.0),
    Column("gsc_impression", Integer, default=0),
    Column("gsc_click", Integer, default=0),
    Column("gsc_average_position", Float, nullable=True),
    Column("trend_velocity", Float, default=0.0),
    Column("autocomplete_variant", Integer, default=0),
    Column("paa_count", Integer, default=0),
    Column("ga4_conversion", Integer, default=0),
    Column("content_gap", Boolean, default=False),
    Column("has_featured_snippet", Boolean, default=False),
    Column("onpage_score", Float, default=0.0),
    Column("source_breakdown", JSON, nullable=True),
    Column("kos", Float, default=0.0),
    Column("raw_source", JSON, nullable=True),
    Column("priority_label", String(256), nullable=True),
    Column("scored_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("keyword", "week_start", name="uk_keyword_week_start_keyword_weekly_snapshot"),
)
