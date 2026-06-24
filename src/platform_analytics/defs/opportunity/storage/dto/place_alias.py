"""SQLAlchemy table definition for the place_alias lookup table.

Mirrors PlaceAliasDAO. place_id is a FK to place.id with ON DELETE CASCADE —
deleting a place automatically removes all its aliases.
"""

from sqlalchemy import (
    Column,
    ForeignKey,
    Integer,
    String,
    Table,
    UniqueConstraint,
    Index,
)

from ..engine import metadata

place_alias = Table(
    "place_alias",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("place_id", Integer, ForeignKey("place.id", ondelete="CASCADE"), nullable=False),
    Column("alias", String(255), nullable=False),
    Column("lang", String(255)),

    UniqueConstraint("place_id", "alias", name="uq_place_alias"),
)

Index("idx_place_alias_lookup", place_alias.c.alias)
Index("idx_place_alias_place_id", place_alias.c.place_id)
