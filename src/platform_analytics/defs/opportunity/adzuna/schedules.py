"""Job and schedule definitions for the adzuna pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

adzuna_job = dg.define_asset_job(
    name="adzuna_job",
    selection=dg.AssetSelection.groups("adzuna"),
    description="Scrapes jobs from adzuna and persists them."
)

adzuna_schedule = dg.ScheduleDefinition(
    name="adzuna_schedule",
    job=adzuna_job,
    cron_schedule=get_daily_cron("adzuna"),
    description="Daily schedule for adzuna scraper."
)
