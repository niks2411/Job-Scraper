"""SQLAlchemy table definition for the company directory.

Mirrors CompanyDAO. DDL is Liquibase-managed; Python writes rows during ingest.
"""

from sqlalchemy import (
    Column,
    Index,
    Integer,
    String,
    Table,
    Text,
    TIMESTAMP,
    UniqueConstraint,
    text,
)

from ..engine import metadata

company = Table(
    "company",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("track_id", Text, nullable=False),
    Column("name", String(255), nullable=False),
    Column("name_norm", String(255), nullable=False),
    Column("logo_url", String(512)),
    Column("job_count", Integer, nullable=False, server_default=text("0")),
    Column("created_at", TIMESTAMP(timezone=False), nullable=False,
           server_default=text("now()")),
    Column("updated_at", TIMESTAMP(timezone=False), nullable=False,
           server_default=text("now()")),

    UniqueConstraint("name_norm", name="uq_company_name_norm"),
)

Index("idx_company_name_norm", company.c.name_norm)