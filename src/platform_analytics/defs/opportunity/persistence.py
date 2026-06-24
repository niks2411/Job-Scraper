"""Persistence utilities and Dagster assets for all job source pipelines.

Write flow per source:
  1. persist_raw_<source>  → raw_job table (raw payload, always first)
  2. persist_<source>_jobs → job table    (cleaned, upserted by source+source_uid)

Upsert semantics:
  - INSERT: sets first_seen_at = last_seen_at = scraped_at
  - CONFLICT (source, source_uid): updates last_seen_at + mutable fields only;
    first_seen_at is intentionally excluded to preserve the original timestamp.
"""

import json
from datetime import datetime, timezone

import dagster as dg
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .models import CleanedJob, UnifiedJob
from .storage.dto.jobs import job as job_table
from .storage.dto.raw_jobs import raw_job as raw_job_table
from .storage.engine import engine, init_db


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Raw payload persistence
# ---------------------------------------------------------------------------

def _persist_raw(jobs: list[UnifiedJob], scrape_run_id: int = 0) -> None:
    if not jobs:
        return

    rows = [
        {
            "scrape_run_id": scrape_run_id,
            "source": j.source,
            "source_uid": j.source_uid,
            "payload": json.dumps(
                {
                    "title": j.title,
                    "company": j.company,
                    "location_raw": j.location_raw,
                    "url": j.url,
                    "description_html": j.description_html,
                    "description_text": j.description_text,
                    "employment_type": j.employment_type,
                    "seniority": j.seniority,
                    "salary": j.salary,
                    "job_function": j.job_function,
                    "industries": j.industries,
                    "posted_at": j.posted_at,
                    "scraped_at": j.scraped_at.isoformat(),
                }
            ),
        }
        for j in jobs
    ]

    init_db()
    with engine.begin() as conn:
        conn.execute(raw_job_table.insert().values(rows))

    print(f"[persist_raw:{jobs[0].source}] Inserted {len(rows)} raw payload(s).")


# ---------------------------------------------------------------------------
# Cleaned job persistence
# ---------------------------------------------------------------------------

def _persist_jobs(cleaned_jobs: list[CleanedJob]) -> None:
    if not cleaned_jobs:
        print("[persist_jobs] No jobs to persist — skipping.")
        return

    source_name = cleaned_jobs[0].source

    rows = [
        {
            "source": j.source,
            "source_uid": j.source_uid,
            "track_id": j.track_id,
            "url": j.url,
            "dedup_hash": j.dedup_hash,
            "title": j.title,
            "company": j.company,
            "company_norm": j.company_norm,
            "location_raw": j.location_raw,
            "description_html": j.description_html,
            "description_text": j.description_text,
            "employment_type": j.employment_type,
            "remote_type": j.remote_type,
            "seniority": j.seniority,
            "skills": j.skills,
            "place_ids": j.place_ids,
            "country_codes": j.country_codes,
            "remote_scope_place_ids": j.remote_scope_place_ids,
            "salary_min": j.salary_min,
            "salary_max": j.salary_max,
            "salary_currency": j.salary_currency,
            "salary_period": j.salary_period,
            "salary_raw": j.salary_raw,
            "is_active": True,
            # created_at has no DB-level DEFAULT (Hibernate sets it on the Java side),
            # so Python must supply it. Excluded from on_conflict set_ to preserve
            # the original value on re-scrape (mirrors Java's updatable=false).
            "created_at": j.scraped_at,
            "first_seen_at": j.scraped_at,
            "last_seen_at": j.scraped_at,
        }
        for j in cleaned_jobs
    ]

    init_db()
    insert_stmt = pg_insert(job_table).values(rows)
    stmt = insert_stmt.on_conflict_do_update(
        constraint="uq_job_source_uid",
        set_={
            "url": insert_stmt.excluded.url,
            "title": insert_stmt.excluded.title,
            "company": insert_stmt.excluded.company,
            "company_norm": insert_stmt.excluded.company_norm,
            "location_raw": insert_stmt.excluded.location_raw,
            "description_html": insert_stmt.excluded.description_html,
            "description_text": insert_stmt.excluded.description_text,
            "employment_type": insert_stmt.excluded.employment_type,
            "remote_type": insert_stmt.excluded.remote_type,
            "seniority": insert_stmt.excluded.seniority,
            "place_ids": insert_stmt.excluded.place_ids,
            "country_codes": insert_stmt.excluded.country_codes,
            "remote_scope_place_ids": insert_stmt.excluded.remote_scope_place_ids,
            "dedup_hash": insert_stmt.excluded.dedup_hash,
            "salary_min": insert_stmt.excluded.salary_min,
            "salary_max": insert_stmt.excluded.salary_max,
            "salary_currency": insert_stmt.excluded.salary_currency,
            "salary_period": insert_stmt.excluded.salary_period,
            "salary_raw": insert_stmt.excluded.salary_raw,
            "is_active": True,
            "last_seen_at": insert_stmt.excluded.last_seen_at,
            # first_seen_at intentionally NOT updated — preserves original timestamp
        },
    )

    with engine.begin() as conn:
        conn.execute(stmt)

    print(f"[persist_jobs:{source_name}] Upserted {len(rows)} job(s).")


# ---------------------------------------------------------------------------
# Per-source Dagster assets
# ---------------------------------------------------------------------------

@dg.asset(group_name="linkedin")
def persist_linkedin_raw(linkedin_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw LinkedIn payloads to raw_job before normalization."""
    _persist_raw(linkedin_clean_jobs)


@dg.asset(group_name="linkedin")
def persist_linkedin_jobs(linkedin_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(linkedin_resolved_jobs)


@dg.asset(group_name="surely_remote")
def persist_surelyremote_raw(surelyremote_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw SurelyRemote payloads to raw_job before normalization."""
    _persist_raw(surelyremote_clean_jobs)


@dg.asset(group_name="surely_remote")
def persist_surelyremote_jobs(surelyremote_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(surelyremote_resolved_jobs)
