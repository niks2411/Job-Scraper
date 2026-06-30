"""SQLAlchemy table definition for the unified job store.

Mirrors the Java JobDAO exactly. DDL (including the search_vector generated
column, GIN indexes, and remote_type CHECK constraint) is owned by Liquibase
on the Java side — init_db() must NOT recreate this table in production.

Python writes rows; Java reads them.
"""

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Table,
    Text,
    TIMESTAMP,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from ..engine import metadata

job = Table(
    "job",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("track_id", Text, nullable=False),
    Column("created_at", TIMESTAMP(timezone=False), nullable=False,
           server_default=text("now()")),

    # Identity
    Column("source", String(255), nullable=False),
    Column("source_uid", String(255), nullable=False),

    # Core fields
    Column("url", String(255)),
    Column("dedup_hash", String(255)),
    Column("title", String(255), nullable=False),
    Column("company_id", Integer, ForeignKey("company.id"), nullable=False),
    Column("location_raw", String(255)),

    # Description — raw HTML, plain text (for tsvector), and structured blocks (for display)
    Column("description_html", Text),
    Column("description_text", Text),
    Column("description_doc", JSONB),

    # Classification
    Column("domain", String(100)),
    Column("employment_type", String(255)),
    Column("remote_type", String(50)),
    Column("seniority", String(255)),

    # Arrays — Postgres native; default to empty array
    Column("skills", ARRAY(Text), server_default=text("'{}'")),
    Column("place_ids", ARRAY(Integer), server_default=text("'{}'")),
    Column("country_codes", ARRAY(Text), server_default=text("'{}'")),
    Column("remote_scope_place_ids", ARRAY(Integer), server_default=text("'{}'")),

    # Salary
    Column("salary_min", Numeric(19, 2)),
    Column("salary_max", Numeric(19, 2)),
    Column("salary_currency", String(255)),
    Column("salary_period", String(255)),
    Column("salary_raw", String(255)),

    # Lifecycle
    Column("is_active", Boolean, nullable=False, server_default=text("true")),
    Column("first_seen_at", TIMESTAMP(timezone=False), nullable=False),
    Column("last_seen_at", TIMESTAMP(timezone=False), nullable=False),
    Column("scrape_run_id", BigInteger),

    UniqueConstraint("source", "source_uid", name="uq_job_source_uid"),
)

# Covering index for pagination + active-job feed (mirrors idx_job_feed)
Index("idx_job_feed", job.c.created_at.desc(), job.c.id.desc(),
      postgresql_where=job.c.is_active)
# Lifecycle staleness scan (mirrors idx_job_lifecycle)
Index("idx_job_lifecycle", job.c.source, job.c.last_seen_at,
      postgresql_where=job.c.is_active)
# Dedup lookup
Index("idx_job_dedup", job.c.dedup_hash)
