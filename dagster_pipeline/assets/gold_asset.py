from dagster import asset
import os

@asset(deps=["silver_events"])
def gold_metrics():

    gold_path = "data/lakehouse/gold"

    if not os.path.exists(gold_path):
        return {
            "status": "gold folder not found"
        }

    files = os.listdir(gold_path)

    return {
        "gold_files_count": len(files),
        "path": gold_path
    }