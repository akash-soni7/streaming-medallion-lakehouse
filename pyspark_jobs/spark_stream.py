import findspark
findspark.init()

from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    current_timestamp,
    expr,
    from_json,
    sum as spark_sum,
    to_timestamp,
    window,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from common.config import KAFKA_CONFIG, LAKE_CONFIG
from common.schemas import USER_EVENT_SCHEMA


def path_for_spark(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("RealTimeUserEventsETL")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.hadoop.io.native.lib.available", "false")
        .config("spark.hadoop.hadoop.native.lib", "false")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_CONFIG.bootstrap_servers)
        .option("subscribe", KAFKA_CONFIG.topic_user_events)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def build_bronze_stream(kafka_df):
    return kafka_df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_ts"),
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("raw_value"),
        current_timestamp().alias("ingestion_ts"),
    )


def build_silver_stream(bronze_df):
    parsed_df = bronze_df.withColumn(
        "event",
        from_json(col("raw_value"), USER_EVENT_SCHEMA),
    )

    return (
        parsed_df.select(
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_ts"),
            col("message_key"),
            col("raw_value"),
            col("ingestion_ts"),
            col("event.*"),
        )
        .withColumn("event_time", to_timestamp(col("event_ts")))
        .withColumn("amount", expr("coalesce(amount, 0.0)"))
        .withColumn(
            "validation_error",
            expr(
                """
                CASE
                    WHEN event_id IS NULL THEN 'missing_or_invalid_event_id'
                    WHEN user_id IS NULL THEN 'missing_or_invalid_user_id'
                    WHEN event_type IS NULL THEN 'missing_or_invalid_event_type'
                    WHEN event_time IS NULL THEN 'missing_or_invalid_event_ts'
                    ELSE NULL
                END
                """
            ),
        )
    )


def build_gold_metrics_stream(valid_silver_df):
    return (
        valid_silver_df.withWatermark("event_time", "10 minutes")
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("event_type"),
            col("device"),
        )
        .agg(
            count("*").alias("event_count"),
            spark_sum("amount").alias("total_amount"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_type"),
            col("device"),
            col("event_count"),
            col("total_amount"),
            current_timestamp().alias("updated_at"),
        )
    )


def write_stream(df, name: str, output_path: Path, checkpoint_path: Path, output_mode: str = "append"):
    return (
        df.writeStream.queryName(name)
        .format("parquet")
        .outputMode(output_mode)
        .option("path", path_for_spark(output_path))
        .option("checkpointLocation", path_for_spark(checkpoint_path))
        .trigger(processingTime="10 seconds")
        .start()
    )


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = read_kafka_stream(spark)
    bronze_df = build_bronze_stream(kafka_df)
    silver_with_errors_df = build_silver_stream(bronze_df)

    valid_silver_df = silver_with_errors_df.filter(col("validation_error").isNull()).drop(
        "validation_error",
        "raw_value",
    )
    quarantine_df = silver_with_errors_df.filter(col("validation_error").isNotNull())
    gold_metrics_df = build_gold_metrics_stream(valid_silver_df)

    queries = [
        write_stream(
            bronze_df,
            "bronze_user_events",
            LAKE_CONFIG.bronze_user_events,
            LAKE_CONFIG.checkpoint_path / "bronze_user_events",
        ),
        write_stream(
            valid_silver_df,
            "silver_user_events",
            LAKE_CONFIG.silver_user_events,
            LAKE_CONFIG.checkpoint_path / "silver_user_events",
        ),
        write_stream(
            quarantine_df,
            "quarantine_user_events",
            LAKE_CONFIG.quarantine_user_events,
            LAKE_CONFIG.checkpoint_path / "quarantine_user_events",
        ),
        write_stream(
            gold_metrics_df,
            "gold_user_event_metrics",
            LAKE_CONFIG.gold_user_event_metrics,
            LAKE_CONFIG.checkpoint_path / "gold_user_event_metrics",
            output_mode="append",
        ),
    ]

    console_query = (
        gold_metrics_df.writeStream.queryName("console_gold_user_event_metrics")
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )
    queries.append(console_query)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
