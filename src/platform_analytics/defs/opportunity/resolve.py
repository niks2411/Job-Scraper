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


@dg.asset(group_name="adzuna")
def adzuna_resolved_jobs(adzuna_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Adzuna cleaned jobs."""
    return _resolve_batch(adzuna_cleaned_jobs, "adzuna")


@dg.asset(group_name="amazon")
def amazon_resolved_jobs(amazon_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Amazon cleaned jobs."""
    return _resolve_batch(amazon_cleaned_jobs, "amazon")


@dg.asset(group_name="arbeitnow")
def arbeitnow_resolved_jobs(arbeitnow_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Arbeitnow cleaned jobs."""
    return _resolve_batch(arbeitnow_cleaned_jobs, "arbeitnow")


@dg.asset(group_name="ashby")
def ashby_resolved_jobs(ashby_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Ashby cleaned jobs."""
    return _resolve_batch(ashby_cleaned_jobs, "ashby")


@dg.asset(group_name="google")
def google_resolved_jobs(google_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Google cleaned jobs."""
    return _resolve_batch(google_cleaned_jobs, "google")


@dg.asset(group_name="greenhouse")
def greenhouse_resolved_jobs(greenhouse_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Greenhouse cleaned jobs."""
    return _resolve_batch(greenhouse_cleaned_jobs, "greenhouse")


@dg.asset(group_name="himalayas")
def himalayas_resolved_jobs(himalayas_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Himalayas cleaned jobs."""
    return _resolve_batch(himalayas_cleaned_jobs, "himalayas")


@dg.asset(group_name="html_json_ld")
def html_json_ld_resolved_jobs(html_json_ld_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Html json ld cleaned jobs."""
    return _resolve_batch(html_json_ld_cleaned_jobs, "html_json_ld")


@dg.asset(group_name="icims")
def icims_resolved_jobs(icims_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Icims cleaned jobs."""
    return _resolve_batch(icims_cleaned_jobs, "icims")


@dg.asset(group_name="jobicy")
def jobicy_resolved_jobs(jobicy_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Jobicy cleaned jobs."""
    return _resolve_batch(jobicy_cleaned_jobs, "jobicy")


@dg.asset(group_name="lever")
def lever_resolved_jobs(lever_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Lever cleaned jobs."""
    return _resolve_batch(lever_cleaned_jobs, "lever")


@dg.asset(group_name="meta")
def meta_resolved_jobs(meta_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Meta cleaned jobs."""
    return _resolve_batch(meta_cleaned_jobs, "meta")


@dg.asset(group_name="microsoft")
def microsoft_resolved_jobs(microsoft_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Microsoft cleaned jobs."""
    return _resolve_batch(microsoft_cleaned_jobs, "microsoft")


@dg.asset(group_name="nvidia")
def nvidia_resolved_jobs(nvidia_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Nvidia cleaned jobs."""
    return _resolve_batch(nvidia_cleaned_jobs, "nvidia")


@dg.asset(group_name="oracle")
def oracle_resolved_jobs(oracle_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Oracle cleaned jobs."""
    return _resolve_batch(oracle_cleaned_jobs, "oracle")


@dg.asset(group_name="remoteok")
def remoteok_resolved_jobs(remoteok_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Remoteok cleaned jobs."""
    return _resolve_batch(remoteok_cleaned_jobs, "remoteok")


@dg.asset(group_name="remotive")
def remotive_resolved_jobs(remotive_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Remotive cleaned jobs."""
    return _resolve_batch(remotive_cleaned_jobs, "remotive")


@dg.asset(group_name="salesforce")
def salesforce_resolved_jobs(salesforce_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Salesforce cleaned jobs."""
    return _resolve_batch(salesforce_cleaned_jobs, "salesforce")


@dg.asset(group_name="smartrecruiters")
def smartrecruiters_resolved_jobs(smartrecruiters_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Smartrecruiters cleaned jobs."""
    return _resolve_batch(smartrecruiters_cleaned_jobs, "smartrecruiters")


@dg.asset(group_name="teamtailor")
def teamtailor_resolved_jobs(teamtailor_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Teamtailor cleaned jobs."""
    return _resolve_batch(teamtailor_cleaned_jobs, "teamtailor")


@dg.asset(group_name="themuse")
def themuse_resolved_jobs(themuse_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Themuse cleaned jobs."""
    return _resolve_batch(themuse_cleaned_jobs, "themuse")


@dg.asset(group_name="workable")
def workable_resolved_jobs(workable_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Workable cleaned jobs."""
    return _resolve_batch(workable_cleaned_jobs, "workable")


@dg.asset(group_name="workday")
def workday_resolved_jobs(workday_cleaned_jobs: list[CleanedJob]) -> list[CleanedJob]:
    """Resolve location strings to place IDs for Workday cleaned jobs."""
    return _resolve_batch(workday_cleaned_jobs, "workday")
