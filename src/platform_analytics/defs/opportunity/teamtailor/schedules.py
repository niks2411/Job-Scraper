"""Job and schedule definitions for the teamtailor pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

teamtailor_job = dg.define_asset_job(
    name="teamtailor_job",
    selection=dg.AssetSelection.groups("teamtailor"),
    description="Scrapes jobs from teamtailor and persists them."
)

teamtailor_schedule = dg.ScheduleDefinition(
    name="teamtailor_schedule",
    job=teamtailor_job,
    cron_schedule=get_daily_cron("teamtailor"),
    description="Daily schedule for teamtailor scraper."
)
