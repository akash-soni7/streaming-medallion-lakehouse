from pathlib import Path
import sys

import findspark
findspark.init()

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from common.config import LAKE_CONFIG


def path_for_spark(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/")


def count_parquet_rows(spark: SparkSession, name: str, path: Path) -> None:
    if not path.exists():
        print(f"{name}: missing path {path}")
        return

    try:
        row_count = spark.read.parquet(path_for_spark(path)).count()
        print(f"{name}: {row_count} rows at {path}")
    except Exception as exc:
        print(f"{name}: could not read parquet files at {path}. Reason: {exc}")


def main() -> None:
    spark = (
        SparkSession.builder.appName("ValidateLocalLakehouse")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    count_parquet_rows(spark, "Bronze user events", LAKE_CONFIG.bronze_user_events)
    count_parquet_rows(spark, "Silver user events", LAKE_CONFIG.silver_user_events)
    count_parquet_rows(spark, "Quarantine user events", LAKE_CONFIG.quarantine_user_events)
    count_parquet_rows(spark, "Gold user event metrics", LAKE_CONFIG.gold_user_event_metrics)

    spark.stop()


if __name__ == "__main__":
    main()
