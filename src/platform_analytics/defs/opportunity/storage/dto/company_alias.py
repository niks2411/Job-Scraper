"""SQLAlchemy table definition for the company_alias lookup table.

Mirrors CompanyAliasDAO. company_id is a FK to company.id with ON DELETE CASCADE.
Alias values are stored lowercase; manually seeded for brand variants (e.g. "facebook" → "meta").
"""

from sqlalchemy import (
    Column,
    ForeignKey,
    Index,
    Integer,
    String,
    Table,
    UniqueConstraint,
)

from ..engine import metadata

company_alias = Table(
    "company_alias",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("company_id", Integer, ForeignKey("company.id", ondelete="CASCADE"), nullable=False),
    Column("alias", String(255), nullable=False),
    Column("lang", String(255)),

    UniqueConstraint("company_id", "alias", name="uq_company_alias"),
)

Index("idx_company_alias_lookup", company_alias.c.alias)
Index("idx_company_alias_company_id", company_alias.c.company_id)