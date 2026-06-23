#!/usr/bin/env python3
"""One-time GeoNames seed script.

Populates place, place_alias, and place_ancestor from three GeoNames files.
Safe to re-run — every insert uses ON CONFLICT DO NOTHING.

Usage:
    .venv/bin/python scripts/seed_places.py \
        ~/Downloads/countryInfo.txt \
        ~/Downloads/admin1CodesASCII.txt \
        ~/Downloads/cities15000.txt

Override the target DB:
    JOBS_POSTGRES_URL=postgresql://... .venv/bin/python scripts/seed_places.py ...
"""

import argparse
import os
import sys
import time
from typing import Optional

import psycopg2
import psycopg2.extras

DB_URL = os.environ.get(
    "JOBS_POSTGRES_URL",
    "postgresql://manpreetsingh25:bedindustries25@postgresql-206383-0.cloudclusters.net:10051/opportunity",
)

# Human-typed aliases for well-known countries, beyond ISO2 + full name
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


# ── Helpers ───────────────────────────────────────────────────────────────────

def _is_ascii(s: str) -> bool:
    try:
        s.encode("ascii")
        return True
    except UnicodeEncodeError:
        return False


def _safe_int(s: str) -> Optional[int]:
    s = s.strip()
    return int(s) if s.lstrip("-").isdigit() else None


def _safe_float(s: str) -> Optional[float]:
    try:
        return float(s.strip()) if s.strip() else None
    except ValueError:
        return None


def _timer(label: str, start: float) -> None:
    print(f"  [{label}] {time.time() - start:.1f}s")


# ── File loaders ──────────────────────────────────────────────────────────────

def load_countries(path: str) -> list[dict]:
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


def load_admin1(path: str) -> list[dict]:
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


def load_cities(path: str) -> list[dict]:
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


# ── Alias builders ────────────────────────────────────────────────────────────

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


def country_aliases(
    place_id: int, iso2: str, name: str
) -> list[tuple[int, str, None]]:
    candidates = [iso2, name] + COUNTRY_EXTRA_ALIASES.get(iso2, [])
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


def admin1_aliases(
    place_id: int,
    country_code: str,
    admin1_code: str,
    name: str,
    country_iso2s: set[str],       # used to detect CA/Canada collision
) -> list[tuple[int, str, None]]:
    candidates = [name]
    code_lower = admin1_code.lower()
    # Bare admin1 code only when it doesn't shadow a country ISO2 (e.g. 'ca' → Canada)
    if code_lower not in country_iso2s:
        candidates.append(admin1_code)
    # Always add country-scoped form: "us-ca", "in-mh"
    candidates.append(f"{country_code.lower()}-{code_lower}")
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


def city_aliases(
    place_id: int, name: str, alternate_names_raw: str
) -> list[tuple[int, str, None]]:
    # Keep only ASCII alternate names (filters out non-Latin script translations)
    alts = [n for n in alternate_names_raw.split(",") if _is_ascii(n.strip())][:25]
    candidates = [name] + alts
    return [(place_id, alias, None) for alias in _dedupe_aliases(candidates)]


# ── Closure table ─────────────────────────────────────────────────────────────

def build_closure(
    parent_map: dict[int, Optional[int]],
) -> list[tuple[int, int, int]]:
    """For each place walk up the parent chain: (place_id, ancestor_id, depth)."""
    rows: list[tuple[int, int, int]] = []
    for place_id in parent_map:
        current: Optional[int] = place_id
        depth = 0
        while current is not None:
            rows.append((place_id, current, depth))
            current = parent_map.get(current)
            depth += 1
    return rows


# ── Bulk fetch helper ─────────────────────────────────────────────────────────

def fetch_by_geoname_ids(
    cur, geoname_ids: list[int]
) -> dict[int, int]:
    result: dict[int, int] = {}
    chunk_size = 5_000
    for i in range(0, len(geoname_ids), chunk_size):
        chunk = geoname_ids[i : i + chunk_size]
        cur.execute(
            "SELECT geoname_id, id FROM place WHERE geoname_id = ANY(%s)",
            (chunk,),
        )
        for gid, pid in cur.fetchall():
            result[gid] = pid
    return result


# ── Main ──────────────────────────────────────────────────────────────────────

def seed(country_path: str, admin1_path: str, cities_path: str) -> None:
    t0 = time.time()

    print("Loading GeoNames files...")
    countries = load_countries(country_path)
    admin1s = load_admin1(admin1_path)
    cities = load_cities(cities_path)
    print(f"  {len(countries)} countries, {len(admin1s)} admin1, {len(cities)} cities")

    country_iso2s = {c["iso2"].lower() for c in countries}

    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()

    # Tracks parent_id for every place we insert; used to build closure table
    parent_map: dict[int, Optional[int]] = {}

    # ── 1. World root ─────────────────────────────────────────────────────────
    print("\n[1/6] World root")
    cur.execute("SELECT id FROM place WHERE kind = 'world' LIMIT 1")
    row = cur.fetchone()
    if row:
        world_id: int = row[0]
        print(f"  Already exists: id={world_id}")
    else:
        cur.execute(
            "INSERT INTO place (kind, name) VALUES ('world', 'World') RETURNING id"
        )
        world_id = cur.fetchone()[0]
        print(f"  Inserted world root: id={world_id}")
    conn.commit()
    parent_map[world_id] = None

    # World aliases
    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias) VALUES %s ON CONFLICT DO NOTHING",
        [(world_id, a) for a in ("world", "worldwide", "global", "anywhere")],
    )
    conn.commit()

    # ── 2. Countries ──────────────────────────────────────────────────────────
    print("\n[2/6] Countries")
    t = time.time()
    country_place_rows = [
        (c["geoname_id"], "country", c["name"], c["iso2"], world_id, c["population"])
        for c in countries if c["geoname_id"]
    ]
    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (geoname_id, kind, name, country_code, parent_id, population)
        VALUES %s
        ON CONFLICT (geoname_id) DO NOTHING
        """,
        country_place_rows,
        page_size=500,
    )
    conn.commit()

    geoname_to_place_id = fetch_by_geoname_ids(cur, [r[0] for r in country_place_rows])
    iso2_to_place_id: dict[str, int] = {}
    for c in countries:
        if c["geoname_id"] and c["geoname_id"] in geoname_to_place_id:
            pid = geoname_to_place_id[c["geoname_id"]]
            iso2_to_place_id[c["iso2"]] = pid
            parent_map[pid] = world_id
    print(f"  {len(iso2_to_place_id)} countries  ", end=""); _timer("insert+fetch", t)

    # Country aliases
    t = time.time()
    alias_rows: list[tuple] = []
    for c in countries:
        pid = iso2_to_place_id.get(c["iso2"])
        if pid:
            alias_rows += country_aliases(pid, c["iso2"], c["name"])
    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        alias_rows,
        page_size=1000,
    )
    conn.commit()
    print(f"  {len(alias_rows)} country aliases  ", end=""); _timer("aliases", t)

    # ── 3. Admin1 ─────────────────────────────────────────────────────────────
    print("\n[3/6] Admin1 regions")
    t = time.time()
    admin1_place_rows = []
    admin1_meta: list[dict] = []   # keep original dict alongside its row
    for a in admin1s:
        country_pid = iso2_to_place_id.get(a["country_code"])
        if not country_pid or not a["geoname_id"]:
            continue
        admin1_place_rows.append((
            a["geoname_id"], "admin1", a["name"],
            a["country_code"], a["admin1_code"], country_pid,
        ))
        admin1_meta.append(a)

    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (geoname_id, kind, name, country_code, admin1_code, parent_id)
        VALUES %s
        ON CONFLICT (geoname_id) DO NOTHING
        """,
        admin1_place_rows,
        page_size=500,
    )
    conn.commit()

    a1_fetched = fetch_by_geoname_ids(cur, [r[0] for r in admin1_place_rows])
    geoname_to_place_id.update(a1_fetched)

    admin1_key_to_place_id: dict[str, int] = {}
    for a in admin1_meta:
        pid = geoname_to_place_id.get(a["geoname_id"])
        if pid:
            admin1_key_to_place_id[a["code"]] = pid
            parent_map[pid] = iso2_to_place_id.get(a["country_code"])
    print(f"  {len(admin1_key_to_place_id)} admin1  ", end=""); _timer("insert+fetch", t)

    # Admin1 aliases
    t = time.time()
    a1_alias_rows: list[tuple] = []
    for a in admin1_meta:
        pid = admin1_key_to_place_id.get(a["code"])
        if pid:
            a1_alias_rows += admin1_aliases(
                pid, a["country_code"], a["admin1_code"], a["name"], country_iso2s
            )
    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        a1_alias_rows,
        page_size=1000,
    )
    conn.commit()
    print(f"  {len(a1_alias_rows)} admin1 aliases  ", end=""); _timer("aliases", t)

    # ── 4. Cities ─────────────────────────────────────────────────────────────
    print("\n[4/6] Cities")
    t = time.time()
    city_place_rows = []
    city_geoname_to_parent: dict[int, Optional[int]] = {}
    for c in cities:
        a1_key = f"{c['country_code']}.{c['admin1_code']}"
        parent_pid = (
            admin1_key_to_place_id.get(a1_key)
            or iso2_to_place_id.get(c["country_code"])
        )
        city_place_rows.append((
            c["geoname_id"], "city", c["name"],
            c["country_code"], c["admin1_code"],
            parent_pid, c["population"], c["lat"], c["lng"],
        ))
        city_geoname_to_parent[c["geoname_id"]] = parent_pid

    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO place (geoname_id, kind, name, country_code, admin1_code,
                           parent_id, population, lat, lng)
        VALUES %s
        ON CONFLICT (geoname_id) DO NOTHING
        """,
        city_place_rows,
        page_size=1000,
    )
    conn.commit()

    city_fetched = fetch_by_geoname_ids(cur, [r[0] for r in city_place_rows])
    geoname_to_place_id.update(city_fetched)
    for gid, pid in city_fetched.items():
        parent_map[pid] = city_geoname_to_parent.get(gid)
    print(f"  {len(city_fetched)} cities  ", end=""); _timer("insert+fetch", t)

    # City aliases
    t = time.time()
    city_alias_rows: list[tuple] = []
    city_by_geoname = {c["geoname_id"]: c for c in cities}
    for gid, pid in city_fetched.items():
        c = city_by_geoname[gid]
        city_alias_rows += city_aliases(pid, c["name"], c["alternate_names"])

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO place_alias (place_id, alias, lang) VALUES %s ON CONFLICT DO NOTHING",
        city_alias_rows,
        page_size=2000,
    )
    conn.commit()
    print(f"  {len(city_alias_rows)} city aliases  ", end=""); _timer("aliases", t)

    # ── 5. Summary of alias table ─────────────────────────────────────────────
    total_aliases = (
        4                         # world
        + len(alias_rows)         # countries
        + len(a1_alias_rows)      # admin1
        + len(city_alias_rows)    # cities
    )
    print(f"\n[5/6] Alias table total: {total_aliases} rows")

    # ── 6. Closure table ──────────────────────────────────────────────────────
    print("\n[6/6] Closure table (place_ancestor)")
    t = time.time()
    closure_rows = build_closure(parent_map)
    print(f"  {len(closure_rows)} closure rows built  ", end=""); _timer("build", t)

    t = time.time()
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
    print(f"  Inserted  ", end=""); _timer("insert", t)

    cur.close()
    conn.close()

    print(f"\n✓ Done in {time.time() - t0:.1f}s")
    print(f"  Places:        {len(parent_map)}")
    print(f"  Aliases:       {total_aliases}")
    print(f"  Closure rows:  {len(closure_rows)}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Seed GeoNames place data (countries, admin1, cities) into Postgres."
    )
    parser.add_argument("country", help="Path to countryInfo.txt")
    parser.add_argument("admin1",  help="Path to admin1CodesASCII.txt")
    parser.add_argument("cities",  help="Path to cities15000.txt")
    args = parser.parse_args()

    missing = [p for p in (args.country, args.admin1, args.cities) if not os.path.exists(p)]
    if missing:
        for p in missing:
            print(f"Error: file not found: {p}", file=sys.stderr)
        sys.exit(1)

    seed(args.country, args.admin1, args.cities)


if __name__ == "__main__":
    main()
