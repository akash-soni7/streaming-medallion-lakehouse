import os
import subprocess

from dagster import (
    sensor,
    RunRequest,
    SkipReason
)

from dagster_pipeline.jobs.pipeline_job import etl_job


LAST_FILE = None


@sensor(job=etl_job)
def bronze_file_sensor():

    global LAST_FILE

    # Bronze Folder Path
    bronze_path = r"D:\real-time-etl-pipeline\data\lakehouse\bronze"

    # Check Folder Exists
    if not os.path.exists(bronze_path):
        yield SkipReason("Bronze folder not found")
        return

    # Get All Files
    files = os.listdir(bronze_path)

    print("Checking Bronze Folder...")
    print(files)

    # No Files Found
    if not files:
        yield SkipReason("No files found")
        return

    # Get Latest File
    latest_file = max(
        [os.path.join(bronze_path, f) for f in files],
        key=os.path.getmtime
    )

    # Detect New File
    if latest_file != LAST_FILE:

        LAST_FILE = latest_file

        print(f"New File Detected: {latest_file}")

        # Run Snowflake Loader Automatically
        subprocess.run([
            r"D:\real-time-etl-pipeline\venv\Scripts\python.exe",
            "snowflake_loader.py"
        ])

        # Trigger Dagster ETL Job
        yield RunRequest(
            run_key=latest_file,
            run_config={}
        )

    else:
        yield SkipReason("No new file detected")