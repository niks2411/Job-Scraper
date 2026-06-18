"""Run the SurelyRemote jobs pipeline and produce a CSV.

Each run scrapes only ONE page (stateful cursor in state.json).
Pages cycle 1→2→3→4→5→6→1→...

Usage:
    python run_surelyremote_pipeline.py          # scrape next page from cursor
    SURELYREMOTE_PAGE=3 python run_surelyremote_pipeline.py  # force page 3
"""

from dagster import materialize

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
    print("[START] Running SurelyRemote pipeline (single page)")
    
    result = materialize(
        assets=[
            surelyremote_pages,
            surelyremote_raw_jobs,
            surelyremote_mapped_jobs,
            surelyremote_clean_jobs,
            persist_surelyremote_csv,
        ],
    )

    if result.success:
        print("\n[SUCCESS] SurelyRemote pipeline completed successfully!")
        print("Jobs appended to: output/master_jobs.csv")
    else:
        print("\n[FAILURE] SurelyRemote pipeline failed.")
        for event in result.all_events:
            if event.is_failure:
                print(f"   {event.message}")
