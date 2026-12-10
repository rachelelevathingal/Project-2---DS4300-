import os
import csv
import psycopg2
from psycopg2.extras import Json, execute_values
from pathlib import Path

# 1. Locate the WDI dataset
file_path = (
    Path(__file__).resolve().parents[1]
    / "data/wdi/WDI_CSV/WDICSV.csv"
)

# 2. Connect to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=5432,
    database="development",
    user="student",
    password="local_dev_password"
)

cur = conn.cursor()

# 3. Create the WDI table
cur.execute("DROP TABLE IF EXISTS wdi")

cur.execute("""
    CREATE TABLE wdi (
        id SERIAL PRIMARY KEY,
        data JSONB NOT NULL
    )
""")

# 4. Load records in batches
batch = []
total = 0

with open(file_path, encoding="utf-8-sig", newline="") as f:
    reader = csv.DictReader(f)

    for row in reader:
        batch.append((Json(row),))
        total += 1

        if len(batch) == 1000:
            execute_values(
                cur,
                "INSERT INTO wdi (data) VALUES %s",
                batch
            )
            batch.clear()

            if total % 10000 == 0:
                print("Loaded rows:", total)

    if batch:
        execute_values(
            cur,
            "INSERT INTO wdi (data) VALUES %s",
            batch
        )

# 5. Verify baseline count
cur.execute("SELECT COUNT(*) FROM wdi")
count = cur.fetchone()[0]

print("Original WDI rows:", total)
print("PostgreSQL WDI rows:", count)

conn.commit()
cur.close()
conn.close()

print("WDI loading complete!")