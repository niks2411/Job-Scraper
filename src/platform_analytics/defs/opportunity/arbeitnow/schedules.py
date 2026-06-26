"""Job and schedule definitions for the arbeitnow pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

arbeitnow_job = dg.define_asset_job(
    name="arbeitnow_job",
    selection=dg.AssetSelection.groups("arbeitnow"),
    description="Scrapes jobs from arbeitnow and persists them."
)

arbeitnow_schedule = dg.ScheduleDefinition(
    name="arbeitnow_schedule",
    job=arbeitnow_job,
    cron_schedule=get_daily_cron("arbeitnow"),
    description="Daily schedule for arbeitnow scraper."
)
