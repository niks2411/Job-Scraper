"""SQLAlchemy table definition for the raw_job landing table.

Matches the DDL in platform/opportunity/src/database/changelog-handwritten.xml
(changeset hand:0003). Python-only — Java has no JPA entity for this table.

Every scraper payload lands here before normalization runs, enabling
re-normalization without re-scraping.
"""

from sqlalchemy import (
    BigInteger,
    Column,
    Table,
    Text,
    TIMESTAMP,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from ..engine import metadata

raw_job = Table(
    "raw_job",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("created_at", TIMESTAMP(timezone=True), nullable=False,
           server_default=text("now()")),
    Column("scrape_run_id", BigInteger, nullable=False),
    Column("source", Text, nullable=False),
    Column("source_uid", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
)
