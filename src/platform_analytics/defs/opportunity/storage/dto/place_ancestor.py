"""SQLAlchemy table definition for the place_ancestor closure table.

Mirrors PlaceAncestorDAO. Both place_id and ancestor_id are FKs to place.id
with ON DELETE CASCADE, forming a composite PK.

Each row (place_id, ancestor_id, depth=0) is a reflexive self-reference,
enabling simple containment queries via place_ids && descendants_of(x).
"""

from sqlalchemy import (
    Column,
    ForeignKey,
    Integer,
    Table,
    Index,
)

from ..engine import metadata

place_ancestor = Table(
    "place_ancestor",
    metadata,
    Column("place_id", Integer, ForeignKey("place.id", ondelete="CASCADE"),
           primary_key=True, nullable=False),
    Column("ancestor_id", Integer, ForeignKey("place.id", ondelete="CASCADE"),
           primary_key=True, nullable=False),
    Column("depth", Integer, nullable=False),
)

Index("idx_place_ancestor_ancestor", place_ancestor.c.ancestor_id)
