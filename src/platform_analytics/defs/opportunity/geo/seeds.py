"""Dagster asset to seed GeoNames place data.

Populates place, place_alias, and place_ancestor from bundled GeoNames files.
Safe to materialise multiple times — every insert uses ON CONFLICT DO NOTHING.

Data files (bundled under data/):
    countryInfo.txt      — country list with ISO2, name, geoname_id
    admin1CodesASCII.txt — admin1 (state/province) codes
    cities15000.txt      — cities with population >= 15 000
"""

import os
import time
import uuid
from pathlib import Path
from typing import Optional

import dagster as dg
import psycopg2
import psycopg2.extras

_DB_URL = os.environ.get(
    "JOBS_POSTGRES_URL",
    "postgresql://manpreetsingh25:bedindustries25@postgresql-206383-0.cloudclusters.net:10051/opportunity",
)

_DATA_DIR = Path(__file__).parent / "data"

COUNTRY_EXTRA_ALIASES: dict[str, list[str]] = {
    "US": ["usa", "united states of america"],
    "GB": ["uk", "britain", "great britain", "england"],
    "AE": ["uae", "emirates"],
    "NL": ["netherlands", "holland"],
    "CZ": ["czechia", "czech republic"],
    "KR": ["south korea"],
    "KP": ["north korea"],
    "RU": ["russia"],
    "VN": ["vietnam"],
    "IR": ["iran"],
    "TW": ["taiwan"],
    "SY": ["syria"],
    "TZ": ["tanzania"],
    "BO": ["bolivia"],
    "MD": ["moldova"],
    "CD": ["dr congo", "democratic republic of congo"],
    "CI": ["ivory coast"],
}


# ── File loaders ───────────────────────────────────────────────────────────────

def _safe_int(s: str) -> Optional[int]:
    s = s.strip()
    return int(s) if s.lstrip("-").isdigit() else None


def _safe_float(s: str) -> Optional[float]:
    try:
        return float(s.strip()) if s.strip() else None
    except ValueError:
        return None


def _load_countries(path: Path) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.startswith("#") or not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")
            if len(cols) < 17:
                continue
            iso2 = cols[0].strip()
            name = cols[4].strip()
            if not iso2 or not name:
                continue
            rows.append(dict(
                iso2=iso2,
                name=name,
                population=_safe_int(cols[7]) or 0,
                geoname_id=_safe_int(cols[16]),
            ))
    return rows


def _load_admin1(path: Path) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")
            if len(cols) < 4 or "." not in cols[0]:
                continue
            code = cols[0].strip()
            country_code, admin1_code = code.split(".", 1)
            rows.append(dict(
                code=code,
                country_code=country_code,
                admin1_code=admin1_code,
                name=cols[1].strip(),
                geoname_id=_safe_int(cols[3]),
            ))
    return rows


def _load_cities(path: Path) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")
            if len(cols) < 15:
                continue
            geoname_id = _safe_int(cols[0])
            if geoname_id is None:
                continue
            rows.append(dict(
                geoname_id=geoname_id,
                name=cols[1].strip(),
                alternate_names=cols[3].strip(),
                lat=_safe_float(cols[4]),
                lng=_safe_float(cols[5]),
                country_code=cols[8].strip(),
                admin1_code=cols[10].strip(),
                population=_safe_int(cols[14]) or 0,
            ))
    return rows


# ── Alias builders ─────────────────────────────────────────────────────────────

def _is_ascii(s: str) -> bool:
    try:
        s.encode("ascii")
        return True
    except UnicodeEncodeError:
        return False


def _dedupe_aliases(candidates: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw in candidates:
        n = raw.strip().lower()
        if not n or n in seen or len(n) > 100 or not _is_ascii(n) or n.isdigit():
            continue
        seen.add(n)
        out.append(n)
    return out


def _country_aliases(place_id: int, iso2: str, name: str) -> list[tuple]:
    candidates = [iso2, name] + COUNTRY_EXTRA_ALIASES.get(iso2, [])
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


def _admin1_aliases(
    place_id: int, country_code: str, admin1_code: str, name: str, country_iso2s: set[str]
) -> list[tuple]:
    candidates = [name]
    code_lower = admin1_code.lower()
    if code_lower not in country_iso2s:
        candidates.append(admin1_code)
    candidates.append(f"{country_code.lower()}-{code_lower}")
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


def _city_aliases(place_id: int, name: str, alternate_names_raw: str) -> list[tuple]:
    alts = [n for n in alternate_names_raw.split(",") if _is_ascii(n.strip())][:25]
    candidates = [name] + alts
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


def _place_track_id(geoname_id: Optional[int] = None, seed: str = "") -> str:
    """Deterministic UUID5 for a place row — stable across re-seeds."""
    key = f"geoname:{geoname_id}" if geoname_id else f"place:{seed}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, key))


# ── Closure table ──────────────────────────────────────────────────────────────

def _build_closure(parent_map: dict[int, Optional[int]]) -> list[tuple]:
    rows: list[tuple] = []
    for place_id in parent_map:
        current: Optional[int] = place_id
        depth = 0
        while current is not None:
            rows.append((place_id, current, depth))
            current = parent_map.get(current)
            depth += 1
    return rows


def _fetch_by_geoname_ids(cur, geoname_ids: list[int]) -> dict[int, int]:
    result: dict[int, int] = {}
    for i in range(0, len(geoname_ids), 5_000):
        chunk = geoname_ids[i : i + 5_000]
        cur.execute(
            "SELECT geoname_id, id FROM place WHERE geoname_id = ANY(%s::bigint[])", (chunk,)
        )
        for gid, pid in cur.fetchall():
            result[gid] = pid
    return result


# ── Core seed logic ────────────────────────────────────────────────────────────

def _run_seed(context: dg.AssetExecutionContext) -> dict:
    t0 = time.time()

    country_path = _DATA_DIR / "countryInfo.txt"
    admin1_path  = _DATA_DIR / "admin1CodesASCII.txt"
    cities_path  = _DATA_DIR / "cities15000.txt"

    for p in (country_path, admin1_path, cities_path):
        if not p.exists():
            raise FileNotFoundError(f"GeoNames data file not found: {p}")

    context.log.info("Loading GeoNames files...")
    countries = _load_countries(country_path)
    admin1s   = _load_admin1(admin1_path)
    cities    = _load_cities(cities_path)
    context.log.info(f"{len(countries)} countries, {len(admin1s)} admin1, {len(cities)} cities")

    country_iso2s = {c["iso2"].lower() for c in countries}
    conn = psycopg2.connect(_DB_URL)
    cur  = conn.cursor()
    parent_map: dict[int, Optional[int]] = {}

    # 1. World root
    cur.execute("SELECT id FROM place WHERE kind = 'world' LIMIT 1")
    row = cur.fetchone()
    if row:
        world_id: int = row[0]
        context.log.info(f"World root already exists: id={world_id}")
    else:
        cur.execute(
            "INSERT INTO place (track_id, kind, name) VALUES (%s, 'world', 'World') RETURNING id",
            (_place_track_id(seed="world"),),
        )
        world_id = cur.fetchone()[0]
        context.log.info(f"Inserted world root: id={world_id}")
    conn.commit()
    parent_map[world_id] = None

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias) VALUES %s ON CONFLICT DO NOTHING",
        [(world_id, a) for a in ("world", "worldwide", "global", "anywhere")],
    )
    conn.commit()

    # 2. Countries
    context.log.info("Inserting countries...")
    country_place_rows = [
        (_place_track_id(c["geoname_id"]), c["geoname_id"], "country", c["name"], c["iso2"], world_id, c["population"])
        for c in countries if c["geoname_id"]
    ]
    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (track_id, geoname_id, kind, name, country_code, parent_id, population)
        VALUES %s
        ON CONFLICT (geoname_id) DO UPDATE SET
            name       = EXCLUDED.name,
            population = EXCLUDED.population
        """,
        country_place_rows,
        page_size=500,
    )
    conn.commit()

    geoname_to_place_id = _fetch_by_geoname_ids(cur, [r[1] for r in country_place_rows])
    iso2_to_place_id: dict[str, int] = {}
    for c in countries:
        if c["geoname_id"] and c["geoname_id"] in geoname_to_place_id:
            pid = geoname_to_place_id[c["geoname_id"]]
            iso2_to_place_id[c["iso2"]] = pid
            parent_map[pid] = world_id

    alias_rows: list[tuple] = []
    for c in countries:
        pid = iso2_to_place_id.get(c["iso2"])
        if pid:
            alias_rows += _country_aliases(pid, c["iso2"], c["name"])
    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        alias_rows,
        page_size=1000,
    )
    conn.commit()
    context.log.info(f"{len(iso2_to_place_id)} countries, {len(alias_rows)} aliases")

    # 3. Admin1
    context.log.info("Inserting admin1 regions...")
    admin1_place_rows = []
    admin1_meta: list[dict] = []
    for a in admin1s:
        country_pid = iso2_to_place_id.get(a["country_code"])
        if not country_pid or not a["geoname_id"]:
            continue
        admin1_place_rows.append((
            _place_track_id(a["geoname_id"]), a["geoname_id"], "admin1", a["name"],
            a["country_code"], a["admin1_code"], country_pid,
        ))
        admin1_meta.append(a)

    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (track_id, geoname_id, kind, name, country_code, admin1_code, parent_id)
        VALUES %s
        ON CONFLICT (geoname_id) DO UPDATE SET
            name = EXCLUDED.name
        """,
        admin1_place_rows,
        page_size=500,
    )
    conn.commit()

    a1_fetched = _fetch_by_geoname_ids(cur, [r[1] for r in admin1_place_rows])
    geoname_to_place_id.update(a1_fetched)
    admin1_key_to_place_id: dict[str, int] = {}
    for a in admin1_meta:
        pid = geoname_to_place_id.get(a["geoname_id"])
        if pid:
            admin1_key_to_place_id[a["code"]] = pid
            parent_map[pid] = iso2_to_place_id.get(a["country_code"])

    a1_alias_rows: list[tuple] = []
    for a in admin1_meta:
        pid = admin1_key_to_place_id.get(a["code"])
        if pid:
            a1_alias_rows += _admin1_aliases(
                pid, a["country_code"], a["admin1_code"], a["name"], country_iso2s
            )
    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        a1_alias_rows,
        page_size=1000,
    )
    conn.commit()
    context.log.info(f"{len(admin1_key_to_place_id)} admin1, {len(a1_alias_rows)} aliases")

    # 4. Cities
    context.log.info("Inserting cities...")
    city_place_rows = []
    city_geoname_to_parent: dict[int, Optional[int]] = {}
    for c in cities:
        a1_key = f"{c['country_code']}.{c['admin1_code']}"
        parent_pid = (
            admin1_key_to_place_id.get(a1_key)
            or iso2_to_place_id.get(c["country_code"])
        )
        city_place_rows.append((
            _place_track_id(c["geoname_id"]), c["geoname_id"], "city", c["name"],
            c["country_code"], c["admin1_code"],
            parent_pid, c["population"], c["lat"], c["lng"],
        ))
        city_geoname_to_parent[c["geoname_id"]] = parent_pid

    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (track_id, geoname_id, kind, name, country_code, admin1_code,
                           parent_id, population, lat, lng)
        VALUES %s
        ON CONFLICT (geoname_id) DO UPDATE SET
            name       = EXCLUDED.name,
            population = EXCLUDED.population,
            lat        = EXCLUDED.lat,
            lng        = EXCLUDED.lng
        """,
        city_place_rows,
        page_size=1000,
    )
    conn.commit()

    city_fetched = _fetch_by_geoname_ids(cur, [r[1] for r in city_place_rows])
    geoname_to_place_id.update(city_fetched)
    for gid, pid in city_fetched.items():
        parent_map[pid] = city_geoname_to_parent.get(gid)

    city_alias_rows: list[tuple] = []
    city_by_geoname = {c["geoname_id"]: c for c in cities}
    for gid, pid in city_fetched.items():
        c = city_by_geoname[gid]
        city_alias_rows += _city_aliases(pid, c["name"], c["alternate_names"])

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        city_alias_rows,
        page_size=2000,
    )
    conn.commit()
    context.log.info(f"{len(city_fetched)} cities, {len(city_alias_rows)} aliases")

    # 5. Closure table
    context.log.info("Building closure table (place_ancestor)...")
    closure_rows = _build_closure(parent_map)
    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place_ancestor (place_id, ancestor_id, depth)
        VALUES %s
        ON CONFLICT DO NOTHING
        """,
        closure_rows,
        page_size=2000,
    )
    conn.commit()

    cur.close()
    conn.close()

    total_aliases = 4 + len(alias_rows) + len(a1_alias_rows) + len(city_alias_rows)
    elapsed = time.time() - t0
    context.log.info(
        f"Done in {elapsed:.1f}s — "
        f"{len(parent_map)} places, {total_aliases} aliases, {len(closure_rows)} closure rows"
    )

    return {
        "places": len(parent_map),
        "aliases": total_aliases,
        "closure_rows": len(closure_rows),
        "elapsed_seconds": round(elapsed, 1),
    }


# ── Dagster asset ──────────────────────────────────────────────────────────────

@dg.asset(
    group_name="places",
    description=(
        "Seeds place, place_alias, and place_ancestor from bundled GeoNames files. "
        "Idempotent — uses ON CONFLICT DO NOTHING. Run once after DB migration."
    ),
)
def seed_geonames_places(context: dg.AssetExecutionContext) -> dg.Output[dict]:
    stats = _run_seed(context)
    return dg.Output(
        value=stats,
        metadata={
            "places": dg.MetadataValue.int(stats["places"]),
            "aliases": dg.MetadataValue.int(stats["aliases"]),
            "closure_rows": dg.MetadataValue.int(stats["closure_rows"]),
            "elapsed_seconds": dg.MetadataValue.float(stats["elapsed_seconds"]),
        },
    )
