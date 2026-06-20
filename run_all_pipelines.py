"""Run all job scraping pipelines (LinkedIn and SurelyRemote) and produce CSVs.

Both pipelines use stateful cursors:
  - LinkedIn:      1 role per run  (cycles through SEARCH_ROLES via state.json)
  - SurelyRemote:  1 page per run  (cycles through pages 1→6 via state.json)

Usage:
    python run_all_pipelines.py
"""

import os
from dagster import materialize

# LinkedIn setup
os.environ.setdefault("LINKEDIN_MAX_JOBS", "10")
os.environ.setdefault("LINKEDIN_LOCATION", "India")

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

# SurelyRemote setup
from platform_analytics.defs.data.surelyremote_jobs.raw_assets import (
    surelyremote_pages,
    surelyremote_raw_jobs,
)
from platform_analytics.defs.data.surelyremote_jobs.normalize import (
    surelyremote_mapped_jobs,
    surelyremote_clean_jobs,
)
from platform_analytics.defs.data.surelyremote_jobs.persistence import (
    persist_surelyremote_csv,
)

if __name__ == "__main__":
    print("[START] Running All Pipelines (LinkedIn and SurelyRemote)")
    
    all_assets = [
        # LinkedIn
        linkedin_search_config,
        linkedin_search_batches,
        linkedin_search_pages,
        linkedin_job_cards,
        linkedin_job_pages,
        linkedin_job_details,
        linkedin_clean_jobs,
        persist_linkedin_csv,
        
        # SurelyRemote
        surelyremote_pages,
        surelyremote_raw_jobs,
        surelyremote_mapped_jobs,
        surelyremote_clean_jobs,
        persist_surelyremote_csv,
    ]
    
    result = materialize(assets=all_assets)

    if result.success:
        print("\n[SUCCESS] All pipelines completed successfully!")
    else:
        print("\n[FAILURE] One or more pipelines failed.")
        for event in result.all_events:
            if event.is_failure:
                print(f"   {event.message}")
