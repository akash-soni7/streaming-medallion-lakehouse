from dagster import define_asset_job

etl_job = define_asset_job(
    name="etl_pipeline_job"
)