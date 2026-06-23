"""Job and schedule definitions for the SurelyRemote pipeline.

Schedule logic:
  - Runs every 4 hours → scrapes 1 page per run
  - 6 pages × 4 hours = full cycle in ~24 hours
  - After page 6, wraps back to page 1 automatically
"""

import dagster as dg

surely_remote_job = dg.define_asset_job(
    name="surely_remote_job",
    selection=dg.AssetSelection.groups("surely_remote"),
    description="Scrapes a single page from SurelyRemote and persists new listings.",
)

surely_remote_schedule = dg.ScheduleDefinition(
    name="surely_remote_schedule",
    job=surely_remote_job,
    cron_schedule="0 */4 * * *",
    description="Cycles through SurelyRemote pages (1→6) every 4 hours, completing a full cycle in ~24 hours.",
)
