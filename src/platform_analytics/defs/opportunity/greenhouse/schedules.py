"""Job and schedule definitions for the greenhouse pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

greenhouse_job = dg.define_asset_job(
    name="greenhouse_job",
    selection=dg.AssetSelection.groups("greenhouse"),
    description="Scrapes jobs from greenhouse and persists them."
)

greenhouse_schedule = dg.ScheduleDefinition(
    name="greenhouse_schedule",
    job=greenhouse_job,
    cron_schedule=get_daily_cron("greenhouse"),
    description="Daily schedule for greenhouse scraper."
)
