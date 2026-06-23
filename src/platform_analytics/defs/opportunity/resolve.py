"""Place resolution step: CleanedJob → CleanedJob with place arrays populated.

Pipeline position:
    clean → [resolve_*_places] → persist

Resolution rules
────────────────
Onsite / hybrid jobs
    All matched places → place_ids.
    country_codes derived from matched places.
    remote_scope_place_ids = [].

Remote jobs
    Country / admin1 matches → remote_scope_place_ids.
    City matches             → place_ids  (hub-city pattern).
    No country match but city matched → derive country from city's country_code
      and use as remote_scope (e.g. "Remote – Bangalore" → scope=India).
    No matches at all        → remote_scope = [world_id]  (worldwide remote).

Unresolved tokens are printed for visibility; the unresolved_locations DB table
is a future step and is not written here yet.
"""

import dataclasses
import os

import dagster as dg

from .gazetteer import Gazetteer, PlaceMatch
from .models import CleanedJob

_DB_URL = os.environ.get(
    "JOBS_POSTGRES_URL",
    "postgresql://manpreetsingh25:bedindustries25@postgresql-206383-0.cloudclusters.net:10051/opportunity",
)


def resolve_job(job: CleanedJob, gz: Gazetteer) -> tuple[CleanedJob, list[str]]:
    """Resolve one CleanedJob.

    Returns:
        resolved_job   — frozen copy with place arrays filled in
        unresolved     — tokens that matched nothing (empty list = 100% resolved)
    """
    location_raw = job.location_raw

    # ── No location at all ────────────────────────────────────────────────────
    if not location_raw or not location_raw.strip():
        scope = [gz.world_id] if job.remote_type == "remote" and gz.world_id else []
        return dataclasses.replace(job,
            place_ids=[],
            country_codes=[],
            remote_scope_place_ids=scope,
        ), []

    # ── Gazetteer lookup ──────────────────────────────────────────────────────
    matches, unresolved = gz.resolve(location_raw)

    if not matches:
        scope = [gz.world_id] if job.remote_type == "remote" and gz.world_id else []
        return dataclasses.replace(job,
            place_ids=[],
            country_codes=[],
            remote_scope_place_ids=scope,
        ), unresolved

    # Partition by kind
    world_matches   = [m for m in matches if m.kind == "world"]
    country_matches = [m for m in matches if m.kind == "country"]
    admin1_matches  = [m for m in matches if m.kind == "admin1"]
    city_matches    = [m for m in matches if m.kind == "city"]

    # Derive unique country codes across all matched places
    country_codes: list[str] = list({
        m.country_code
        for m in matches
        if m.country_code
    })

    # ── Remote job ────────────────────────────────────────────────────────────
    if job.remote_type == "remote":
        place_ids = [m.place_id for m in city_matches]  # hub cities only

        if world_matches:
            remote_scope: list[int] = [gz.world_id] if gz.world_id else []

        elif country_matches:
            remote_scope = [m.place_id for m in country_matches]

        elif admin1_matches:
            remote_scope = [m.place_id for m in admin1_matches]

        elif city_matches:
            # Derive scope from the cities' countries (e.g. "Remote – Bangalore" → India)
            derived = [
                gz.country_place_id(m.country_code)
                for m in city_matches
                if m.country_code
            ]
            remote_scope = list({p for p in derived if p})

        else:
            remote_scope = [gz.world_id] if gz.world_id else []

        return dataclasses.replace(job,
            place_ids=place_ids,
            country_codes=country_codes,
            remote_scope_place_ids=remote_scope,
        ), unresolved

    # ── Onsite / hybrid job ───────────────────────────────────────────────────
    place_ids = [m.place_id for m in matches if m.kind != "world"]
    return dataclasses.replace(job,
        place_ids=place_ids,
        country_codes=country_codes,
        remote_scope_place_ids=[],
    ), unresolved


def _resolve_batch(
    jobs: list[CleanedJob], group_name: str
) -> list[CleanedJob]:
    if not jobs:
        return []

    gz = Gazetteer(_DB_URL)
    resolved: list[CleanedJob] = []
    unresolved_log: list[tuple[str, list[str]]] = []

    for job in jobs:
        rjob, unresolved = resolve_job(job, gz)
        resolved.append(rjob)
        if unresolved:
            unresolved_log.append((job.source_uid, unresolved))

    total   = len(jobs)
    ok      = sum(1 for j in resolved if j.place_ids or j.remote_scope_place_ids)
    empty   = total - ok
    unresolv_count = len(unresolved_log)

    print(f"[resolve:{group_name}] {total} jobs  |  {ok} resolved  |  {empty} no-match  |  {unresolv_count} with unresolved tokens")
    if unresolved_log:
        for uid, tokens in unresolved_log[:10]:
            print(f"  source_uid={uid!r}  unresolved={tokens}")
        if len(unresolved_log) > 10:
            print(f"  … and {len(unresolved_log) - 10} more")

    return resolved


# ── Dagster assets ─────────────────────────────────────────────────────────────

@dg.asset(group_name="linkedin")
def linkedin_resolved_jobs(linkedin_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for LinkedIn cleaned jobs."""
    return _resolve_batch(linkedin_cleaned_jobs, "linkedin")


@dg.asset(group_name="surely_remote")
def surelyremote_resolved_jobs(surelyremote_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for SurelyRemote cleaned jobs."""
    return _resolve_batch(surelyremote_cleaned_jobs, "surelyremote")
