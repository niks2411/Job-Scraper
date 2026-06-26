"""Job and schedule definitions for the smartrecruiters pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

smartrecruiters_job = dg.define_asset_job(
    name="smartrecruiters_job",
    selection=dg.AssetSelection.groups("smartrecruiters"),
    description="Scrapes jobs from smartrecruiters and persists them."
)

smartrecruiters_schedule = dg.ScheduleDefinition(
    name="smartrecruiters_schedule",
    job=smartrecruiters_job,
    cron_schedule=get_daily_cron("smartrecruiters"),
    description="Daily schedule for smartrecruiters scraper."
)
