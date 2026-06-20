"""Run the LinkedIn jobs pipeline and produce a CSV.

Usage:
    python run_linkedin_pipeline.py
"""

import os

# ── Configure before importing assets ─────────────────────────────
# You can override LINKEDIN_ROLES by setting it in the environment.
# If not set, it defaults to the 25 roles defined in raw_assets.py.
os.environ.setdefault("LINKEDIN_MAX_JOBS", "10")
os.environ.setdefault("LINKEDIN_LOCATION", "India")

from dagster import materialize

from platform_analytics.defs.data.linkedin_jobs.raw_assets import (
    linkedin_search_config,
    linkedin_search_batches,
    linkedin_search_pages,
    linkedin_job_cards,
    linkedin_job_pages,
)
from platform_analytics.defs.data.linkedin_jobs.normalize import (
    linkedin_job_details,
    linkedin_clean_jobs,
)
from platform_analytics.defs.data.linkedin_jobs.persistence import (
    persist_linkedin_csv,
)


if __name__ == "__main__":
    from platform_analytics.defs.data.linkedin_jobs.raw_assets import SEARCH_ROLES
    roles_env = os.environ.get("LINKEDIN_ROLES")
    roles = roles_env.split(",") if roles_env else SEARCH_ROLES
    max_jobs = os.environ["LINKEDIN_MAX_JOBS"]

    print("[START] Running LinkedIn pipeline")
    print(f"   Roles ({len(roles)}): {', '.join(roles)}")
    print(f"   Max jobs: {max_jobs} per role")
    print(f"   Location: {os.environ['LINKEDIN_LOCATION']}")
    print(f"   Delay:    1s between requests")
    print()

    result = materialize(
        assets=[
            linkedin_search_config,
            linkedin_search_batches,
            linkedin_search_pages,
            linkedin_job_cards,
            linkedin_job_pages,
            linkedin_job_details,
            linkedin_clean_jobs,
            persist_linkedin_csv,
        ],
    )

    if result.success:
        print("\n[SUCCESS] Pipeline completed successfully!")
        print("CSV file saved in:")
        print(
            "   src\\platform_analytics\\defs\\data\\linkedin_jobs\\output\\"
        )
    else:
        print("\n[FAILURE] Pipeline failed.")
        for event in result.all_events:
            if event.is_failure:
                print(f"   {event.message}")
