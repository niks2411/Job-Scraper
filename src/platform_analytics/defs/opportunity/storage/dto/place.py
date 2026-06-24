"""SQLAlchemy table definition for the place gazetteer table.

Mirrors PlaceDAO. DDL is Liquibase-managed; Python only writes during seeding.
parent_id is a self-referential FK (nullable — world root has no parent).
"""

from sqlalchemy import (
    BigInteger,
    Column,
    Float,
    ForeignKey,
    Integer,
    String,
    Table,
    Text,
    UniqueConstraint,
    Index,
)

from ..engine import metadata

place = Table(
    "place",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("track_id", Text, nullable=False),
    Column("geoname_id", BigInteger),
    Column("kind", String(255), nullable=False),
    Column("name", String(255), nullable=False),
    Column("country_code", String(255)),
    Column("admin1_code", String(255)),
    Column("parent_id", Integer, ForeignKey("place.id", ondelete="SET NULL")),
    Column("population", BigInteger),
    Column("lat", Float),
    Column("lng", Float),

    UniqueConstraint("geoname_id", name="uq_place_geoname_id"),
)

Index("idx_place_parent", place.c.parent_id)
