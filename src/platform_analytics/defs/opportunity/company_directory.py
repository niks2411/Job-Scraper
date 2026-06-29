"""Dagster asset for idempotent company directory maintenance.

Run after all job pipelines to refresh canonical company names and job counts.
Safe to re-run any number of times.

Steps:
  1. For each company with at least one job, compute canonical name via
     mode() aggregate (most frequent raw company string) and active job count.
  2. UPDATE company with canonical name and job count.
  3. Zero out job_count for companies that no longer have any jobs.
"""

import dagster as dg
from sqlalchemy import text

from .storage.engine import engine, init_db

_SYNC_SQL = text("""
    WITH stats AS (
        SELECT
            c.id                                            AS company_id,
            mode() WITHIN GROUP (ORDER BY j.company)       AS canonical_name,
            COUNT(*) FILTER (WHERE j.is_active)            AS job_count
        FROM company c
        JOIN job j ON j.company_id = c.id
        GROUP BY c.id
    )
    UPDATE company c
    SET
        name       = stats.canonical_name,
        job_count  = stats.job_count,
        updated_at = now()
    FROM stats
    WHERE c.id = stats.company_id
""")

_ZERO_COUNTS_SQL = text("""
    UPDATE company
    SET job_count = 0, updated_at = now()
    WHERE id NOT IN (SELECT DISTINCT company_id FROM job)
      AND job_count <> 0
""")


@dg.asset(group_name="company")
def sync_company_directory() -> None:
    """Refresh canonical company names and job counts from the job table."""
    init_db()
    with engine.begin() as conn:
        result = conn.execute(_SYNC_SQL)
        updated = result.rowcount

        zero_result = conn.execute(_ZERO_COUNTS_SQL)
        zeroed = zero_result.rowcount

    print(f"[sync_company_directory] Updated {updated} companies with canonical names/counts.")
    print(f"[sync_company_directory] Zeroed job_count for {zeroed} companies with no active jobs.")
