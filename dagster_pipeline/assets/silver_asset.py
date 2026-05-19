from dagster import asset
import os

@asset(deps=["bronze_events"])
def silver_events():

    silver_path = "data/lakehouse/silver"

    if not os.path.exists(silver_path):
        return {
            "status": "silver folder not found"
        }

    files = os.listdir(silver_path)

    return {
        "silver_files_count": len(files),
        "path": silver_path
    }