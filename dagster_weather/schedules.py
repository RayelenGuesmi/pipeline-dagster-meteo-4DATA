# schedules.py
from dagster import ScheduleDefinition
from .jobs import etl_job, elt_job

etl_daily_schedule = ScheduleDefinition(
    job=etl_job,
    cron_schedule="0 6 * * *",  # tous les jours à 6h (ETL)
)

elt_daily_schedule = ScheduleDefinition(
    job=elt_job,
    cron_schedule="0 7 * * *",  # tous les jours à 7h (ELT)
)