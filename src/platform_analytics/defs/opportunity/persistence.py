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
import uuid
from datetime import datetime, timezone

import dagster as dg
from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .models import CleanedJob, UnifiedJob
from .storage.dto.company import company as company_table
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
# Company upsert (called from _persist_jobs before job rows are written)
# ---------------------------------------------------------------------------

def _upsert_companies(conn, norm_to_raw: dict[str, str]) -> dict[str, int]:
    """Upsert companies and return {name_norm: company_id} mapping.

    On conflict (same name_norm), updated_at is touched so RETURNING fires.
    The canonical name is set on first insert and preserved on re-runs.
    """
    if not norm_to_raw:
        return {}

    now = _now_utc()
    rows = [
        {
            "track_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"company:{norm}")),
            "name": raw,
            "name_norm": norm,
            "job_count": 0,
            "created_at": now,
            "updated_at": now,
        }
        for norm, raw in norm_to_raw.items()
    ]

    stmt = pg_insert(company_table).values(rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=["name_norm"],
        # On conflict: only bump updated_at; preserve name and job_count.
        set_={"updated_at": func.now()},
    ).returning(company_table.c.name_norm, company_table.c.id)

    result = conn.execute(stmt)
    return {row.name_norm: row.id for row in result}


# ---------------------------------------------------------------------------
# Cleaned job persistence
# ---------------------------------------------------------------------------

def _persist_jobs(cleaned_jobs: list[CleanedJob]) -> None:
    if not cleaned_jobs:
        print("[persist_jobs] No jobs to persist — skipping.")
        return

    source_name = cleaned_jobs[0].source

    # Split into insertable jobs (have a company_norm) and any that can't be inserted.
    # company_norm is None only when the raw company string is blank or all-punctuation,
    # which clean_job() already filters out — so this guard is a safety net.
    insertable = [j for j in cleaned_jobs if j.company_norm]
    dropped = len(cleaned_jobs) - len(insertable)
    if dropped:
        print(
            f"[persist_jobs:{source_name}] WARNING: {dropped} job(s) dropped — "
            "company_norm is None (company string is blank or un-normalisable). "
            "These cannot satisfy the company_id NOT NULL FK."
        )

    if not insertable:
        print(f"[persist_jobs:{source_name}] No insertable jobs after company_norm filter — skipping.")
        return

    # Collect distinct company_norm → raw company name mapping (first occurrence wins)
    norm_to_raw: dict[str, str] = {}
    for j in insertable:
        if j.company_norm not in norm_to_raw:
            norm_to_raw[j.company_norm] = j.company or j.company_norm

    init_db()
    with engine.begin() as conn:
        norm_to_id = _upsert_companies(conn, norm_to_raw)

        # Guard: every norm we need must be present in the result.
        # _upsert_companies uses ON CONFLICT DO UPDATE so RETURNING always
        # includes both inserts and conflicts — this should never fire.
        missing = [j.source_uid for j in insertable if j.company_norm not in norm_to_id]
        if missing:
            raise RuntimeError(
                f"[persist_jobs:{source_name}] company upsert did not return IDs for "
                f"{len(missing)} norm(s). First affected source_uid: {missing[0]}"
            )

        rows = [
            {
                "source": j.source,
                "source_uid": j.source_uid,
                "track_id": j.track_id,
                "url": j.url,
                "dedup_hash": j.dedup_hash,
                "title": j.title,
                "company_id": norm_to_id[j.company_norm],
                "location_raw": j.location_raw,
                "description_html": j.description_html,
                "description_text": j.description_text,
                "description_doc": j.description_doc,
                "domain": j.domain,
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
            for j in insertable
        ]

        insert_stmt = pg_insert(job_table).values(rows)
        stmt = insert_stmt.on_conflict_do_update(
            constraint="uq_job_source_uid",
            set_={
                "url": insert_stmt.excluded.url,
                "title": insert_stmt.excluded.title,
                "company_id": insert_stmt.excluded.company_id,
                "location_raw": insert_stmt.excluded.location_raw,
                "description_html": insert_stmt.excluded.description_html,
                "description_text": insert_stmt.excluded.description_text,
                "description_doc": insert_stmt.excluded.description_doc,
                "domain": insert_stmt.excluded.domain,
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

        conn.execute(stmt)

    print(f"[persist_jobs:{source_name}] Upserted {len(rows)} job(s)"
          + (f" ({dropped} dropped — no company_norm)." if dropped else "."))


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


@dg.asset(group_name="adzuna")
def persist_adzuna_raw(adzuna_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Adzuna payloads to raw_job before normalization."""
    _persist_raw(adzuna_clean_jobs)


@dg.asset(group_name="adzuna")
def persist_adzuna_jobs(adzuna_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(adzuna_resolved_jobs)


@dg.asset(group_name="amazon")
def persist_amazon_raw(amazon_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Amazon payloads to raw_job before normalization."""
    _persist_raw(amazon_clean_jobs)


@dg.asset(group_name="amazon")
def persist_amazon_jobs(amazon_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(amazon_resolved_jobs)


@dg.asset(group_name="arbeitnow")
def persist_arbeitnow_raw(arbeitnow_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Arbeitnow payloads to raw_job before normalization."""
    _persist_raw(arbeitnow_clean_jobs)


@dg.asset(group_name="arbeitnow")
def persist_arbeitnow_jobs(arbeitnow_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(arbeitnow_resolved_jobs)


@dg.asset(group_name="ashby")
def persist_ashby_raw(ashby_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Ashby payloads to raw_job before normalization."""
    _persist_raw(ashby_clean_jobs)


@dg.asset(group_name="ashby")
def persist_ashby_jobs(ashby_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(ashby_resolved_jobs)


@dg.asset(group_name="google")
def persist_google_raw(google_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Google payloads to raw_job before normalization."""
    _persist_raw(google_clean_jobs)


@dg.asset(group_name="google")
def persist_google_jobs(google_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(google_resolved_jobs)


@dg.asset(group_name="greenhouse")
def persist_greenhouse_raw(greenhouse_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Greenhouse payloads to raw_job before normalization."""
    _persist_raw(greenhouse_clean_jobs)


@dg.asset(group_name="greenhouse")
def persist_greenhouse_jobs(greenhouse_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(greenhouse_resolved_jobs)


@dg.asset(group_name="himalayas")
def persist_himalayas_raw(himalayas_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Himalayas payloads to raw_job before normalization."""
    _persist_raw(himalayas_clean_jobs)


@dg.asset(group_name="himalayas")
def persist_himalayas_jobs(himalayas_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(himalayas_resolved_jobs)


@dg.asset(group_name="html_json_ld")
def persist_html_json_ld_raw(html_json_ld_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Html json ld payloads to raw_job before normalization."""
    _persist_raw(html_json_ld_clean_jobs)


@dg.asset(group_name="html_json_ld")
def persist_html_json_ld_jobs(html_json_ld_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(html_json_ld_resolved_jobs)


@dg.asset(group_name="icims")
def persist_icims_raw(icims_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Icims payloads to raw_job before normalization."""
    _persist_raw(icims_clean_jobs)


@dg.asset(group_name="icims")
def persist_icims_jobs(icims_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(icims_resolved_jobs)


@dg.asset(group_name="jobicy")
def persist_jobicy_raw(jobicy_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Jobicy payloads to raw_job before normalization."""
    _persist_raw(jobicy_clean_jobs)


@dg.asset(group_name="jobicy")
def persist_jobicy_jobs(jobicy_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(jobicy_resolved_jobs)


@dg.asset(group_name="lever")
def persist_lever_raw(lever_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Lever payloads to raw_job before normalization."""
    _persist_raw(lever_clean_jobs)


@dg.asset(group_name="lever")
def persist_lever_jobs(lever_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(lever_resolved_jobs)


@dg.asset(group_name="meta")
def persist_meta_raw(meta_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Meta payloads to raw_job before normalization."""
    _persist_raw(meta_clean_jobs)


@dg.asset(group_name="meta")
def persist_meta_jobs(meta_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(meta_resolved_jobs)


@dg.asset(group_name="microsoft")
def persist_microsoft_raw(microsoft_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Microsoft payloads to raw_job before normalization."""
    _persist_raw(microsoft_clean_jobs)


@dg.asset(group_name="microsoft")
def persist_microsoft_jobs(microsoft_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(microsoft_resolved_jobs)


@dg.asset(group_name="nvidia")
def persist_nvidia_raw(nvidia_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Nvidia payloads to raw_job before normalization."""
    _persist_raw(nvidia_clean_jobs)


@dg.asset(group_name="nvidia")
def persist_nvidia_jobs(nvidia_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(nvidia_resolved_jobs)


@dg.asset(group_name="oracle")
def persist_oracle_raw(oracle_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Oracle payloads to raw_job before normalization."""
    _persist_raw(oracle_clean_jobs)


@dg.asset(group_name="oracle")
def persist_oracle_jobs(oracle_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(oracle_resolved_jobs)


@dg.asset(group_name="remoteok")
def persist_remoteok_raw(remoteok_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Remoteok payloads to raw_job before normalization."""
    _persist_raw(remoteok_clean_jobs)


@dg.asset(group_name="remoteok")
def persist_remoteok_jobs(remoteok_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(remoteok_resolved_jobs)


@dg.asset(group_name="remotive")
def persist_remotive_raw(remotive_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Remotive payloads to raw_job before normalization."""
    _persist_raw(remotive_clean_jobs)


@dg.asset(group_name="remotive")
def persist_remotive_jobs(remotive_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(remotive_resolved_jobs)


@dg.asset(group_name="salesforce")
def persist_salesforce_raw(salesforce_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Salesforce payloads to raw_job before normalization."""
    _persist_raw(salesforce_clean_jobs)


@dg.asset(group_name="salesforce")
def persist_salesforce_jobs(salesforce_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(salesforce_resolved_jobs)


@dg.asset(group_name="smartrecruiters")
def persist_smartrecruiters_raw(smartrecruiters_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Smartrecruiters payloads to raw_job before normalization."""
    _persist_raw(smartrecruiters_clean_jobs)


@dg.asset(group_name="smartrecruiters")
def persist_smartrecruiters_jobs(smartrecruiters_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(smartrecruiters_resolved_jobs)


@dg.asset(group_name="teamtailor")
def persist_teamtailor_raw(teamtailor_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Teamtailor payloads to raw_job before normalization."""
    _persist_raw(teamtailor_clean_jobs)


@dg.asset(group_name="teamtailor")
def persist_teamtailor_jobs(teamtailor_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(teamtailor_resolved_jobs)


@dg.asset(group_name="themuse")
def persist_themuse_raw(themuse_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Themuse payloads to raw_job before normalization."""
    _persist_raw(themuse_clean_jobs)


@dg.asset(group_name="themuse")
def persist_themuse_jobs(themuse_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(themuse_resolved_jobs)


@dg.asset(group_name="workable")
def persist_workable_raw(workable_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Workable payloads to raw_job before normalization."""
    _persist_raw(workable_clean_jobs)


@dg.asset(group_name="workable")
def persist_workable_jobs(workable_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(workable_resolved_jobs)


@dg.asset(group_name="workday")
def persist_workday_raw(workday_clean_jobs: list[UnifiedJob]) -> None:
    """Write raw Workday payloads to raw_job before normalization."""
    _persist_raw(workday_clean_jobs)


@dg.asset(group_name="workday")
def persist_workday_jobs(workday_resolved_jobs: list[CleanedJob]) -> None:
    _persist_jobs(workday_resolved_jobs)
