"""Job and schedule definitions for the oracle pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

oracle_job = dg.define_asset_job(
    name="oracle_job",
    selection=dg.AssetSelection.groups("oracle"),
    description="Scrapes jobs from oracle and persists them."
)

oracle_schedule = dg.ScheduleDefinition(
    name="oracle_schedule",
    job=oracle_job,
    cron_schedule=get_daily_cron("oracle"),
    description="Daily schedule for oracle scraper."
)
