import os
import csv
import psycopg2
from psycopg2.extras import Json
from pathlib import Path

# 1. Locate the HDI dataset
file_path = (
    Path(__file__).resolve().parents[1]
    / "data/hdi/HDR26_Composite_indices_complete_time_series.csv"
)

# 2. Read the original dataset
with open(file_path, encoding="latin-1", newline="") as f:
    records = list(csv.DictReader(f))

print("Original HDI rows:", len(records))

# 3. Connect to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=5432,
    database="development",
    user="student",
    password="local_dev_password"
)

cur = conn.cursor()

# 4. Create the source table
cur.execute("DROP TABLE IF EXISTS hdi")

cur.execute("""
    CREATE TABLE hdi (
        id SERIAL PRIMARY KEY,
        data JSONB NOT NULL
    )
""")

# 5. Insert original records
cur.executemany(
    "INSERT INTO hdi (data) VALUES (%s)",
    [(Json(record),) for record in records]
)

# 6. Verify record count
cur.execute("SELECT COUNT(*) FROM hdi")
count = cur.fetchone()[0]

print("PostgreSQL HDI rows:", count)

conn.commit()
cur.close()
conn.close()

print("HDI loading complete!")