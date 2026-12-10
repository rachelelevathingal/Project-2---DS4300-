import os
import psycopg2
import boto3
import csv
import json
import tempfile
from datetime import datetime, timezone

# 1. Connect to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=5432,
    database="development",
    user="student",
    password="local_dev_password"
)

cur = conn.cursor(name="wdi_extract")

# 2. Extract raw WDI records
cur.execute("SELECT data FROM wdi ORDER BY id")

# 3. Connect to Floci S3
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

# 4. Define S3 location
bucket = "development-lakehouse"
now = datetime.now(timezone.utc)
date_loaded = now.strftime("%Y-%m-%d")
prefix = f"raw/wdi/{date_loaded}"

# 5. Write raw records to a temporary CSV
row_count = 0

with tempfile.TemporaryFile(
    mode="w+", encoding="utf-8", newline=""
) as file:

    writer = None

    while True:
        batch = cur.fetchmany(5000)

        if not batch:
            break

        for row in batch:
            data = row[0]

            if writer is None:
                writer = csv.DictWriter(
                    file,
                    fieldnames=list(data.keys())
                )
                writer.writeheader()

            writer.writerow(data)
            row_count += 1

        print("Extracted rows:", row_count)

    if row_count == 0:
        raise RuntimeError("WDI table is empty")

    file.flush()
    file.seek(0)

    # 6. Upload CSV to S3
    s3.upload_fileobj(
        file.buffer,
        bucket,
        f"{prefix}/wdi.csv"
    )

cur.close()
conn.close()

print("WDI uploaded successfully")

# 7. Create manifest
manifest = {
    "dataset": "wdi",
    "source_system": "PostgreSQL",
    "source_table": "development.wdi",
    "extract_time": now.isoformat(),
    "date_loaded": date_loaded,
    "files": ["wdi.csv"],
    "row_count": row_count
}

# 8. Upload manifest
s3.put_object(
    Bucket=bucket,
    Key=f"{prefix}/manifest.json",
    Body=json.dumps(manifest, indent=4),
    ContentType="application/json"
)

print("Manifest uploaded successfully")
print("Total extracted rows:", row_count)
print(f"S3 location: s3://{bucket}/{prefix}/")