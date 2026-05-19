# Phase 2: Local Streaming ETL

This phase turns the working Kafka-to-Spark connection into a local medallion pipeline.

## Architecture

```text
Kafka user-events topic
        |
        v
PySpark Structured Streaming
        |
        +--> Bronze: raw Kafka messages and metadata
        |
        +--> Silver: parsed, typed, validated user events
        |
        +--> Quarantine: malformed or incomplete events
        |
        +--> Gold: 1-minute event metrics by event type and device
```

## Why These Layers Exist

Bronze keeps the original message exactly as it arrived from Kafka. In production, this is useful for replay, debugging, audits, and recovering from bad transformation logic.

Silver contains clean business-ready event records. This is where schema parsing, timestamp conversion, and validation happen.

Quarantine stores bad records instead of silently dropping them. Real pipelines need this because upstream systems often send incomplete, late, or malformed data.

Gold contains aggregated metrics that analytics tools, dashboards, DBT models, and Snowflake tables can consume later.

## Run Order on Windows

Run each command from the project root:

```powershell
cd D:\real-time-etl-pipeline
.\venv\Scripts\activate
```

Terminal 1: start Zookeeper/Kafka using your existing local Kafka commands.

Terminal 2: start the Spark streaming ETL:

```powershell
python pyspark_jobs\spark_stream.py
```

Terminal 3: send events:

```powershell
python -m producer.producer
```

Optional Terminal 4: inspect Kafka messages directly:

```powershell
python -m consumer.consumer
```

After one or two minutes, stop Spark with `Ctrl+C`, then validate local lake files:

```powershell
python -m scripts.validate_lake
```

## Expected Output

The producer should log one event every two seconds.

The Spark job should create these folders:

```text
data/lakehouse/bronze/user_events
data/lakehouse/silver/user_events
data/lakehouse/quarantine/user_events
data/lakehouse/gold/user_event_metrics
data/checkpoints
```

Bronze and Silver should show row counts when you run `python -m scripts.validate_lake`.

Gold uses event-time watermarking, so aggregated parquet rows may appear later than raw rows. This is normal streaming behavior: Spark waits before finalizing a time window so late events can still arrive.
