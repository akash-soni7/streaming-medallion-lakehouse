# 🚀 Real-Time ETL Pipeline Using Dagster, Databricks, dbt & Snowflake

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12-blue?style=for-the-badge&logo=python" />
  <img src="https://img.shields.io/badge/Dagster-Orchestration-purple?style=for-the-badge&logo=dagster" />
  <img src="https://img.shields.io/badge/Databricks-Lakehouse-red?style=for-the-badge&logo=databricks" />
  <img src="https://img.shields.io/badge/dbt-Transformations-orange?style=for-the-badge&logo=dbt" />
  <img src="https://img.shields.io/badge/Snowflake-Cloud%20Warehouse-blue?style=for-the-badge&logo=snowflake" />
  <img src="https://img.shields.io/badge/Streaming-ETL-success?style=for-the-badge" />
</p>

---

# 📌 Project Overview

This project is a **Real-Time Automated ETL Pipeline** built using:

* ✅ Dagster
* ✅ Databricks
* ✅ dbt
* ✅ Snowflake
* ✅ Python
* ✅ Pandas
* ✅ Medallion Architecture
* ✅ Automated File Detection
* ✅ Automated Data Loading

The pipeline automatically detects newly arrived CSV files, processes them through Bronze → Silver → Gold layers, and loads the final data into Snowflake.

This project demonstrates:

* Real-time ETL pipeline architecture
* Data engineering concepts
* Data orchestration
* Automated workflows
* Lakehouse architecture
* Cloud warehouse integration
* Data transformation pipelines

---

# 🧠 What is ETL?

ETL means:

| Step | Meaning        |
| ---- | -------------- |
| E    | Extract Data   |
| T    | Transform Data |
| L    | Load Data      |

Example:

```text
CSV File
   ↓
Clean Data
   ↓
Store in Warehouse
```

---

# 🏗️ Project Architecture

```text
                +----------------+
                |   CSV Files    |
                | Bronze Layer   |
                +--------+-------+
                         |
                         |
                Dagster Sensor
                         |
                         v
                +----------------+
                | Dagster ETL    |
                | Orchestration  |
                +--------+-------+
                         |
         +---------------+---------------+
         |                               |
         v                               v
+----------------+            +----------------+
| Databricks     |            | Snowflake      |
| Spark Process  |            | Cloud Warehouse|
+----------------+            +----------------+
         |
         v
+----------------+
| dbt Models     |
| Bronze/Silver/ |
| Gold Layers    |
+----------------+
```

---

# 🥉🥈🥇 Medallion Architecture

This project follows:

# 🥉 Bronze Layer

Stores:

* Raw CSV files
* Incoming event data
* Unprocessed records

Example:

```csv
101,login,5001
```

---

# 🥈 Silver Layer

Stores:

* Cleaned data
* Structured data
* Validated records

Example:

```text
Converted event types
Removed nulls
Standardized columns
```

---

# 🥇 Gold Layer

Stores:

* Business-ready analytics
* Final metrics
* Reporting data

Example:

```text
Total purchases
Total logins
Revenue metrics
```

---

# 🔥 Final Automated Flow

```text
CSV File Arrives
        ↓
Dagster Sensor Detects File
        ↓
Snowflake Loader Executes
        ↓
Data Loaded Into Snowflake
        ↓
Dagster ETL Job Starts
        ↓
Bronze Layer
        ↓
Silver Layer
        ↓
Gold Layer
        ↓
dbt Transformations
```

---

# 🧰 Technologies Used

| Technology | Purpose                     |
| ---------- | --------------------------- |
| Python     | Core programming            |
| Dagster    | Workflow orchestration      |
| Databricks | Spark processing engine     |
| dbt        | SQL transformations         |
| Snowflake  | Cloud data warehouse        |
| Pandas     | CSV processing              |
| Spark      | Distributed data processing |
| SQL        | Data transformations        |

---

# 📁 Project Structure

```text
real-time-etl-pipeline/
│
├── dagster_pipeline/
│   ├── assets/
│   ├── jobs/
│   ├── sensors.py
│   ├── definitions.py
│
├── data/
│   └── lakehouse/
│       └── bronze/
│           └── events_data.csv
│
├── my_dbt_project/
│   ├── models/
│   │   ├── bronze.sql
│   │   ├── silver.sql
│   │   └── gold.sql
│
├── snowflake_loader.py
│
├── requirements.txt
│
└── README.md
```

---

# ⚙️ Step-by-Step Installation Guide

# 1️⃣ Clone Repository

```bash
git clone https://github.com/yourusername/real-time-etl-pipeline.git
```

```bash
cd real-time-etl-pipeline
```

---

# 2️⃣ Create Virtual Environment

## Windows

```powershell
python -m venv venv
```

---

# 3️⃣ Activate Virtual Environment

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
```

```powershell
.\venv\Scripts\Activate.ps1
```

If successful:

```text
(venv)
```

---

# 4️⃣ Install Required Packages

```powershell
pip install dagster dagster-webserver pandas snowflake-connector-python dbt-core dbt-duckdb
```

---

# 🐳 Why We Used Virtual Environment?

Virtual environment helps:

* isolate packages
* avoid version conflicts
* keep project clean
* make deployment easier

---

# 🚀 Setting Up Dagster

# What is Dagster?

Dagster is a:

```text
Data Orchestration Tool
```

It helps:

* automate pipelines
* schedule workflows
* detect files
* monitor ETL jobs
* track runs

---

# 📌 Run Dagster

```powershell
python -m dagster dev -f dagster_pipeline\definitions.py
```

Dagster UI:

```text
http://127.0.0.1:3000
```

---

# 🧠 What Dagster Does in This Project?

Dagster:

✅ detects new CSV files
✅ triggers ETL pipeline
✅ manages workflow
✅ runs automation
✅ monitors pipeline runs

---

# 📂 Dagster Sensor Code

## sensors.py

```python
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
```

---

# 🧠 Understanding Sensor Logic

```text
Folder Monitoring
       ↓
New CSV Detection
       ↓
Run Snowflake Loader
       ↓
Trigger ETL Pipeline
```

---

# ☁️ Databricks Integration

# What is Databricks?

Databricks is:

```text
Cloud-Based Spark Platform
```

Used for:

* big data processing
* streaming pipelines
* lakehouse architecture
* distributed Spark jobs

---

# 🔥 Databricks Notebook Code

```python
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ============================================
# Create Simulated Streaming Data
# ============================================

stream_df = spark.readStream \
    .format("rate") \
    .option("rowsPerSecond", 5) \
    .load()

# ============================================
# Create Bronze Layer
# ============================================

bronze_df = stream_df.select(
    col("timestamp"),
    col("value").alias("event_id")
)
```

---

# 🥈 Silver Layer Example

```python
silver_df = spark.sql("""
SELECT
    event_id,
    timestamp,

    CASE
        WHEN event_id % 2 = 0 THEN 'login'
        ELSE 'purchase'
    END AS event_type

FROM bronze_table
""")

silver_df.show()
```

---

# 🥇 Gold Layer Example

```python
gold_df = spark.sql("""
SELECT
    event_type,
    COUNT(*) as total_events
FROM silver_table
GROUP BY event_type
""")
```

---

# 🧠 Why We Used Databricks?

Databricks helps:

✅ process streaming data
✅ handle large datasets
✅ use Spark easily
✅ implement Medallion Architecture
✅ scale ETL pipelines

---

# 🧠 What is dbt?

DBT means:

```text
Data Build Tool
```

It helps:

* transform data using SQL
* manage models
* build lineage graphs
* document pipelines

---

# ⚙️ Setup dbt

## Create dbt Project

```powershell
dbt init my_dbt_project
```

---

# 📌 Run dbt Models

```powershell
dbt run
```

---

# 📌 Open dbt Docs

```powershell
dbt docs generate
```

```powershell
dbt docs serve
```

DBT Docs URL:

```text
http://localhost:8080
```

---

# 🧠 Why We Used dbt?

DBT helps:

✅ SQL transformations
✅ lineage graphs
✅ model management
✅ documentation
✅ data versioning

---

# 📂 dbt Bronze Model

## bronze.sql

```sql
SELECT *
FROM raw_data
```

---

# 📂 dbt Silver Model

## silver.sql

```sql
SELECT
    event_id,
    event_type
FROM bronze
```

---

# 📂 dbt Gold Model

## gold.sql

```sql
SELECT
    event_type,
    COUNT(*) AS total_events
FROM silver
GROUP BY event_type
```

---

# ❄️ Snowflake Integration

# What is Snowflake?

Snowflake is:

```text
Cloud Data Warehouse
```

Used for:

* storing analytics data
* SQL queries
* reporting
* dashboards
* scalable warehousing

---

# 🔥 Snowflake Loader Code

## snowflake_loader.py

```python
import os
import pandas as pd
import snowflake.connector

# ============================================
# Get Latest CSV File From Bronze Layer
# ============================================

bronze_path = r"data/lakehouse/bronze"

latest_file = max(
    [os.path.join(bronze_path, f) for f in os.listdir(bronze_path)],
    key=os.path.getmtime
)

print(f"Loading File: {latest_file}")

# ============================================
# Read CSV File
# ============================================

df = pd.read_csv(latest_file)

print(df.head())

# ============================================
# Snowflake Connection
# ============================================

conn = snowflake.connector.connect(
    user="YOUR_USERNAME",
    password="YOUR_PASSWORD",
    account="YOUR_ACCOUNT",
    warehouse="COMPUTE_WH",
    database="DEMO_DB",
    schema="PUBLIC"
)

cursor = conn.cursor()

# ============================================
# Create Table If Not Exists
# ============================================

cursor.execute("""
CREATE TABLE IF NOT EXISTS user_events (
    event_id INT,
    event_type STRING,
    user_id INT,
    amount INT,
    device STRING,
    timestamp STRING
)
""")

# ============================================
# Clear Previous Data
# ============================================

cursor.execute("DELETE FROM user_events")

print("Old Data Deleted")

# ============================================
# Insert CSV Rows Into Snowflake
# ============================================

for _, row in df.iterrows():

    cursor.execute(f"""
        INSERT INTO user_events VALUES (
            {row['event_id']},
            '{row['event_type']}',
            {row['user_id']},
            {row['amount']},
            '{row['device']}',
            '{row['timestamp']}'
        )
    """)

# ============================================
# Commit Changes
# ============================================

conn.commit()

# ============================================
# Success Message
# ============================================

print("CSV Loaded Successfully Into Snowflake")

# ============================================
# Close Connection
# ============================================

cursor.close()
conn.close()
```

---

# 📥 Sample CSV File

## events_data.csv

```csv
event_id,event_type,user_id,amount,device,timestamp
101,login,5001,0,mobile,2026-05-19 11:30:00
102,purchase,5002,299,laptop,2026-05-19 11:31:00
103,logout,5003,0,tablet,2026-05-19 11:32:00
104,purchase,5004,499,mobile,2026-05-19 11:33:00
```

---

# 🧠 How Automation Works?

```text
CSV Arrives
      ↓
Dagster Sensor Detects File
      ↓
Snowflake Loader Runs Automatically
      ↓
Data Inserted Into Snowflake
      ↓
Dagster Pipeline Starts
      ↓
Bronze → Silver → Gold
```

---

# 🧪 How to Test Project?

# 1️⃣ Start Dagster

```powershell
python -m dagster dev -f dagster_pipeline\definitions.py
```

---

# 2️⃣ Create New CSV File

Inside:

```text
data/lakehouse/bronze
```

---

# 3️⃣ Paste Data

```csv
event_id,event_type,user_id,amount,device,timestamp
401,login,9001,0,mobile,2026-05-19 13:00:00
402,purchase,9002,799,laptop,2026-05-19 13:01:00
403,logout,9003,0,tablet,2026-05-19 13:02:00
```

---

# 4️⃣ Watch Terminal

Expected Output:

```text
Checking Bronze Folder...
New File Detected
Loading File: data/lakehouse/bronze/events_data.csv
Old Data Deleted
CSV Loaded Successfully Into Snowflake
RUN_SUCCESS
```

---

# 5️⃣ Verify Snowflake Data

Run:

```sql
USE DATABASE DEMO_DB;
USE SCHEMA PUBLIC;

SELECT * FROM USER_EVENTS;
```

---

# 📸 Screenshots To Add In GitHub

## ✅ Dagster UI

Show:

* sensor ON
* successful runs
* asset materialization

---

## ✅ Databricks Notebook

Show:

```python
silver_df.show()
```

with output.

---

## ✅ dbt Docs

Show:

* bronze
* silver
* gold
* lineage graph

---

## ✅ Snowflake Table

Show:

```sql
SELECT * FROM USER_EVENTS;
```

with inserted rows.

---

# 🚀 GitHub Push Commands

# Initialize Git

```bash
git init
```

---

# Add Files

```bash
git add .
```

---

# Commit Changes

```bash
git commit -m "Initial ETL Pipeline Project"
```

---

# Connect GitHub Repository

```bash
git remote add origin https://github.com/yourusername/real-time-etl-pipeline.git
```

---

# Push Repository

```bash
git push -u origin main
```

---

# 🌟 Features of This Project

✅ Automated File Detection

✅ Real-Time ETL Workflow

✅ Dagster Orchestration

✅ Databricks Spark Processing

✅ dbt Transformations

✅ Snowflake Integration

✅ Medallion Architecture

✅ Automated Snowflake Loading

✅ Beginner Friendly

✅ Cloud Data Engineering Concepts

---

# 📚 Concepts Learned

This project helps learn:

* ETL Pipelines
* Data Engineering
* Spark
* Databricks
* Orchestration
* Sensors
* Workflow Automation
* Snowflake
* dbt
* SQL Modeling
* Streaming Architecture
* Lakehouse Architecture
* Medallion Architecture

---

# 🧠 Future Improvements

Possible upgrades:

* Kafka integration
* Airflow support
* Docker deployment
* Kubernetes deployment
* CI/CD pipelines
* AWS S3 ingestion
* Real-time APIs
* Power BI dashboards
* Monitoring alerts

---

# 🙌 Final Conclusion

This project demonstrates a complete end-to-end real-time ETL pipeline using modern Data Engineering tools.

The system automatically:

✅ detects incoming files
✅ processes data
✅ orchestrates workflows
✅ transforms datasets
✅ stores analytics data
✅ follows Medallion Architecture

This project is beginner-friendly while also demonstrating real industry architecture.

---

# ⭐ If You Like This Project

Give this repository a ⭐ on GitHub.

---

# 👨‍💻 Author

Built with ❤️ using:

* Python
* Dagster
* Databricks
* dbt
* Snowflake

---

# 🧠 Detailed File-by-File Explanation

## Complete VS Code File Structure

```text
real-time-etl-pipeline/
│
├── dagster_pipeline/
│   ├── assets/
│   ├── jobs/
│   ├── sensors.py
│   ├── definitions.py
│
├── data/
│   └── lakehouse/
│       └── bronze/
│
├── my_dbt_project/
│   ├── models/
│   │   ├── bronze.sql
│   │   ├── silver.sql
│   │   └── gold.sql
│
├── snowflake_loader.py
├── requirements.txt
├── README.md
└── venv/
```

---

# 📂 dagster_pipeline/

This folder contains all Dagster workflow logic.

Dagster is responsible for:

* orchestration
* automation
* pipeline execution
* sensors
* ETL workflow

---

# 📄 sensors.py

Purpose:

* automatic CSV detection
* watches Bronze folder
* triggers pipeline automatically
* runs Snowflake loader automatically

Without this file:

* no automation
* no file monitoring
* no automatic ETL

---

# 📄 definitions.py

Purpose:

Registers:

* assets
* jobs
* sensors

This is the main Dagster registration file.

---

# 📂 data/lakehouse/bronze/

This folder acts as the Bronze Layer.

Purpose:

* stores incoming raw CSV files
* stores unprocessed data

Example:

```text
events_data.csv
sales.csv
users.csv
```

---

# 📂 my_dbt_project/

Contains all dbt models.

DBT handles:

* SQL transformations
* lineage graphs
* documentation
* SQL modeling

---

# 📄 bronze.sql

Purpose:

Stores raw source model.

Example:

```sql
SELECT *
FROM raw_data
```

---

# 📄 silver.sql

Purpose:

Transforms and cleans data.

Transformations:

* selecting columns
* renaming fields
* formatting
* cleaning data

Example:

```sql
SELECT
    event_id,
    event_type
FROM bronze
```

---

# 📄 gold.sql

Purpose:

Creates business metrics.

Transformations:

* aggregations
* KPIs
* counts
* reporting metrics

Example:

```sql
SELECT
    event_type,
    COUNT(*) AS total_events
FROM silver
GROUP BY event_type
```

---

# ☁️ Databricks Role In Project

Databricks is used for:

* Spark processing
* streaming simulation
* Medallion Architecture
* scalable ETL transformations

We used:

```python
stream_df
bronze_df
silver_df
gold_df
```

---

# 🥉 Bronze Transformation In Databricks

```python
bronze_df = stream_df.select(
    col("timestamp"),
    col("value").alias("event_id")
)
```

Purpose:

Stores raw streaming events.

---

# 🥈 Silver Transformation In Databricks

```python
silver_df = spark.sql("""
SELECT
    event_id,
    timestamp,

    CASE
        WHEN event_id % 2 = 0 THEN 'login'
        ELSE 'purchase'
    END AS event_type

FROM bronze_table
""")
```

Transformations happening:

* event classification
* business logic
* data formatting

---

# 🥇 Gold Transformation In Databricks

```python
gold_df = spark.sql("""
SELECT
    event_type,
    COUNT(*) as total_events
FROM silver_table
GROUP BY event_type
""")
```

Transformations happening:

* aggregations
* metrics generation
* analytics creation

---

# 📄 snowflake_loader.py

Purpose:

* reads latest CSV file
* connects Snowflake
* creates table
* deletes previous rows
* inserts latest rows

This file automates Snowflake loading.

---

# ❄️ Why We Used Snowflake?

Snowflake acts as:

* cloud warehouse
* analytics database
* reporting layer
* scalable storage

---

# 🧠 Kafka Setup & Integration

Kafka is used for:

* real-time streaming
* event pipelines
* message queues
* streaming architecture

---

# ⚙️ Kafka Commands

## Start Zookeeper

```powershell
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

## Start Kafka

```powershell
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

## Create Topic

```powershell
.\bin\windows\kafka-topics.bat --create --topic etl-events --bootstrap-server localhost:9092
```

## Produce Events

```powershell
.\bin\windows\kafka-console-producer.bat --topic etl-events --bootstrap-server localhost:9092
```

## Consume Events

```powershell
.\bin\windows\kafka-console-consumer.bat --topic etl-events --from-beginning --bootstrap-server localhost:9092
```

---

# 📌 Important Commands Used In Project

## Activate Virtual Environment

```powershell
.\venv\Scripts\Activate.ps1
```

## Start Dagster

```powershell
python -m dagster dev -f dagster_pipeline\definitions.py
```

## Run dbt Models

```powershell
dbt run
```

## Generate dbt Docs

```powershell
dbt docs generate
```

## Serve dbt Docs

```powershell
dbt docs serve
```

## Verify Snowflake Data

```sql
SELECT * FROM USER_EVENTS;
```

---

# 🧠 Why This Project Is Strong?

Because it demonstrates:

* Real-Time ETL
* Data Engineering
* Automation
* Medallion Architecture
* Spark Processing
* SQL Modeling
* File Detection Automation
* Cloud Warehouse Integration
* Streaming Concepts

---

# 🔥 COMPLETE FILE-BY-FILE PROJECT EXPLANATION

## FULL PROJECT STRUCTURE

```text
REAL-TIME-ETL-PIPELINE/
├── consumer/
├── dagster_home/
├── dagster_pipeline/
│   ├── assets/
│   ├── jobs/
│   ├── schedules/
│   ├── sensors/
│   │   └── file_sensor.py
│   └── definitions.py
├── data/
│   ├── checkpoints/
│   └── lakehouse/
│       ├── bronze/
│       ├── silver/
│       ├── gold/
│       └── quarantine/
├── docs/
├── logs/
├── my_dbt_project/
├── notebooks/
├── producer/
│   └── producer.py
├── snowflake_loader.py
├── requirements.txt
└── README.md
```

## dagster_pipeline/

This is the main orchestration folder.

It controls:

* automation
* ETL workflow
* sensors
* jobs
* schedules

Dagster manages the complete pipeline from here.

---

## sensors/file_sensor.py

This is the automation engine.

Responsibilities:

* watches bronze folder
* detects new CSV files
* triggers ETL pipeline
* automatically runs Snowflake loader

This is the core automation logic of the project.

---

## definitions.py

Registers:

* jobs
* assets
* schedules
* sensors

Without this file Dagster cannot display or execute the pipeline.

---

## data/lakehouse/

This implements Medallion Architecture.

### bronze/

Stores raw files.

### silver/

Stores cleaned transformed data.

### gold/

Stores analytics and KPIs.

### quarantine/

Stores invalid or corrupted data.

---

## my_dbt_project/

Contains dbt SQL models.

DBT is used for:

* SQL transformations
* lineage
* documentation
* analytics modeling

---

## Databricks Role

Databricks is used for:

* Spark processing
* streaming simulation
* Medallion Architecture
* scalable transformations

Transformations happen in:

* bronze_df
* silver_df
* gold_df

---

## Silver Transformations

We performed:

* event classification
* formatting
* cleaning
* business logic

Example:

```python
CASE
WHEN event_id % 2 = 0 THEN 'login'
ELSE 'purchase'
```

---

## Gold Transformations

We performed:

* grouping
* aggregations
* KPI generation

Example:

```sql
COUNT(*) AS total_events
```

---

## snowflake_loader.py

This file:

* reads latest CSV
* connects Snowflake
* creates table
* clears previous data
* inserts latest rows

This automates Snowflake ingestion.

---

## Kafka Setup

Kafka can be used for real-time streaming.

### Start Zookeeper

```powershell
zookeeper-server-start.bat config/zookeeper.properties
```

### Start Kafka

```powershell
kafka-server-start.bat config/server.properties
```

### Create Topic

```powershell
kafka-topics.bat --create --topic etl-events --bootstrap-server localhost:9092
```

### Produce Events

```powershell
kafka-console-producer.bat --topic etl-events --bootstrap-server localhost:9092
```

### Consume Events

```powershell
kafka-console-consumer.bat --topic etl-events --from-beginning --bootstrap-server localhost:9092
```

---

## COMPLETE PROJECT FLOW

```text
CSV File Arrives
        ↓
Dagster Sensor Detects File
        ↓
Snowflake Loader Executes
        ↓
Snowflake Receives Data
        ↓
Dagster ETL Job Starts
        ↓
Databricks Processes Data
        ↓
Bronze Layer
        ↓
Silver Transformations
        ↓
Gold Analytics Layer
        ↓
dbt SQL Modeling
        ↓
Final Analytics
```

# 🧠 KAFKA COMPLETE EXPLANATION

## What is Kafka?

Kafka is a distributed event streaming platform used for real-time pipelines.

Kafka helps in:

* real-time streaming
* event-driven architecture
* scalable pipelines
* high-speed data ingestion
* distributed messaging

---

## Why Kafka Was Added In This Project?

Kafka was added to simulate:

```text
Real-Time Event Streaming
```

Instead of manually sending data.

Kafka streams events continuously.

---

## Kafka Flow In Project

```text
Producer
   ↓
Kafka Topic
   ↓
Consumer
   ↓
Spark Streaming
   ↓
Bronze Layer
   ↓
Silver Layer
   ↓
Gold Layer
   ↓
Snowflake
```

---

## producer/ Folder

Purpose:

Produces Kafka events.

File:

```text
producer.py
```

This file sends streaming messages into Kafka topic.

Example:

```python
producer.send(
    'etl-events',
    value=data
)
```

---

## consumer/ Folder

Purpose:

Consumes Kafka messages.

Reads streaming events from Kafka topic.

---

## Kafka Setup Commands

### Start Zookeeper

```powershell
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

### Start Kafka Server

```powershell
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### Create Kafka Topic

```powershell
.\bin\windows\kafka-topics.bat --create --topic etl-events --bootstrap-server localhost:9092
```

### Produce Events

```powershell
.\bin\windows\kafka-console-producer.bat --topic etl-events --bootstrap-server localhost:9092
```

### Consume Events

```powershell
.\bin\windows\kafka-console-consumer.bat --topic etl-events --from-beginning --bootstrap-server localhost:9092
```

---

## How Kafka Connects To Databricks

Databricks reads Kafka stream using Spark Streaming.

Example:

```python
stream_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'localhost:9092') \
    .option('subscribe', 'etl-events') \
    .load()
```

---

## Where Transformations Happen?

### Bronze Layer

Stores raw streaming data.

### Silver Layer

Transformations happen here:

* cleaning
* formatting
* event classification
* validation

Example:

```python
CASE
WHEN event_id % 2 = 0 THEN 'login'
ELSE 'purchase'
```

### Gold Layer

Analytics transformations happen here:

* grouping
* aggregations
* KPI generation

Example:

```sql
COUNT(*) AS total_events
```

---

## Full Automation Flow

```text
CSV File Arrives
        ↓
Dagster Sensor Detects File
        ↓
Snowflake Loader Executes
        ↓
Snowflake Receives Data
        ↓
Dagster ETL Job Starts
        ↓
Databricks Processes Data
        ↓
Bronze Layer
        ↓
Silver Transformations
        ↓
Gold Analytics Layer
        ↓
dbt SQL Modeling
        ↓
Final Analytics
```

---

# 🚀 Thank You

Happy Learning & Happy Data Engineering 🚀
