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
    user="kushh11601",
    password="Akashsoni@1234567890",
    account="COB19479",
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