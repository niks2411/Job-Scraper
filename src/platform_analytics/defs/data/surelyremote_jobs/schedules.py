"""Job and schedule definitions for the SurelyRemote jobs pipeline.

Exposes jobs and schedules for Dagster auto-discovery.

Schedule logic:
  - Runs every 4 hours → scrapes 1 page per run
  - 6 pages × 4 hours = full cycle in ~24 hours
  - After page 6, wraps back to page 1 automatically
"""

import dagster as dg

# Define the Job that targets the 'surelyremote_jobs' asset group
surelyremote_jobs_job = dg.define_asset_job(
    name="surelyremote_jobs_job",
    selection=dg.AssetSelection.groups("surelyremote_jobs"),
    description="Scrapes a single page from SurelyRemote and appends new listings to the master CSV.",
)

# Define the Schedule that triggers the job every 4 hours
surelyremote_jobs_schedule = dg.ScheduleDefinition(
    name="surelyremote_jobs_schedule",
    job=surelyremote_jobs_job,
    cron_schedule="0 */4 * * *",
    description="Cycles through SurelyRemote pages (1→6) every 4 hours, completing a full cycle in ~24 hours.",
)
