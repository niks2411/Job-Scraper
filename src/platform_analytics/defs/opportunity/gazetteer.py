"""In-memory gazetteer backed by the place / place_alias tables.

Loaded once per pipeline run. Provides greedy n-gram location resolution
against ~197k aliases covering 37k places (world, countries, admin1, cities).
"""

import re
from dataclasses import dataclass
from typing import Optional

import psycopg2


@dataclass(frozen=True)
class PlaceMatch:
    place_id: int
    kind: str           # 'world' | 'country' | 'admin1' | 'city'
    country_code: Optional[str]


class Gazetteer:
    """
    Loads all place aliases into memory and resolves free-text location strings
    via greedy longest-n-gram matching.

    Usage:
        gz = Gazetteer(db_url)
        matches, unresolved = gz.resolve("Bangalore, India")
    """

    def __init__(self, db_url: str) -> None:
        # alias → list of PlaceMatch (multiple places can share an alias)
        self._alias_map: dict[str, list[PlaceMatch]] = {}
        # country_code (ISO2) → place_id for the country row
        self._country_code_to_id: dict[str, int] = {}
        self._world_id: Optional[int] = None
        self._load(db_url)

    def _load(self, db_url: str) -> None:
        conn = psycopg2.connect(db_url)
        cur = conn.cursor()
        cur.execute("""
            SELECT pa.alias, pa.place_id, p.kind, p.country_code
            FROM   place_alias pa
            JOIN   place       p  ON p.id = pa.place_id
        """)
        for alias, place_id, kind, country_code in cur.fetchall():
            match = PlaceMatch(place_id=place_id, kind=kind, country_code=country_code)
            self._alias_map.setdefault(alias, []).append(match)
            if kind == "world":
                self._world_id = place_id
            if kind == "country" and country_code:
                self._country_code_to_id[country_code] = place_id
        cur.close()
        conn.close()

    # ── Public API ─────────────────────────────────────────────────────────────

    @property
    def world_id(self) -> Optional[int]:
        return self._world_id

    def country_place_id(self, iso2: str) -> Optional[int]:
        """Return the place_id for a country given its ISO2 code."""
        return self._country_code_to_id.get(iso2)

    def resolve(
        self, raw: str, max_ngram: int = 5
    ) -> tuple[list[PlaceMatch], list[str]]:
        """Greedy longest-n-gram match against the alias table.

        Returns:
            matches    — deduplicated PlaceMatch list in encounter order
            unresolved — tokens that matched nothing (for the review queue)
        """
        # Normalise: lowercase, strip punctuation/brackets, collapse spaces
        text = re.sub(r"[^a-z0-9\s]", " ", raw.lower())
        text = re.sub(r"\s+", " ", text).strip()
        tokens = text.split()

        seen_ids: set[int] = set()
        matches: list[PlaceMatch] = []
        unresolved: list[str] = []
        i = 0

        while i < len(tokens):
            matched = False
            # Try longest phrase first, shrink until we find a hit
            for n in range(min(max_ngram, len(tokens) - i), 0, -1):
                phrase = " ".join(tokens[i : i + n])
                places = self._alias_map.get(phrase)
                if places:
                    # When a phrase matches places at multiple hierarchy levels
                    # (e.g. "india" → India country AND Inđija city in Serbia),
                    # keep only the highest-hierarchy matches to avoid false positives.
                    _RANK = {"world": 0, "country": 1, "admin1": 2, "city": 3}
                    best_rank = min(_RANK[p.kind] for p in places)
                    for p in places:
                        if _RANK[p.kind] == best_rank and p.place_id not in seen_ids:
                            seen_ids.add(p.place_id)
                            matches.append(p)
                    i += n
                    matched = True
                    break
            if not matched:
                unresolved.append(tokens[i])
                i += 1

        return matches, unresolved
