from dagster import asset
import os

@asset
def bronze_events():

    bronze_path = "data/lakehouse/bronze"

    if not os.path.exists(bronze_path):
        return {
            "status": "bronze folder not found"
        }

    files = os.listdir(bronze_path)

    return {
        "bronze_files_count": len(files),
        "path": bronze_path
    }