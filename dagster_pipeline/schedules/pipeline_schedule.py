from dagster import ScheduleDefinition
from dagster_pipeline.jobs.pipeline_job import etl_job

etl_schedule = ScheduleDefinition(
    job=etl_job,
    cron_schedule="*/5 * * * *"
)