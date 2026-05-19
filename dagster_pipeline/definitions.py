from dagster import Definitions

from dagster_pipeline.assets.bronze_asset import bronze_events
from dagster_pipeline.assets.silver_asset import silver_events
from dagster_pipeline.assets.gold_asset import gold_metrics

from dagster_pipeline.jobs.pipeline_job import etl_job
from dagster_pipeline.schedules.pipeline_schedule import etl_schedule

from dagster_pipeline.sensors.file_sensor import bronze_file_sensor


defs = Definitions(
    assets=[
        bronze_events,
        silver_events,
        gold_metrics
    ],

    jobs=[
        etl_job
    ],

    schedules=[
        etl_schedule
    ],

    sensors=[
        bronze_file_sensor
    ]
)