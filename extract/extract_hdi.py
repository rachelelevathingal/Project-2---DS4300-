import os
import psycopg2
import boto3
import csv
import io
import json
from datetime import datetime, timezone

# 1. Connect to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=5432,
    database="development",
    user="student",
    password="local_dev_password"
)

cur = conn.cursor()

# 2. Extract raw HDI records
cur.execute("SELECT data FROM hdi ORDER BY id")
rows = [row[0] for row in cur.fetchall()]

cur.close()
conn.close()

print("Extracted HDI rows:", len(rows))

# 3. Convert records into CSV
buffer = io.StringIO()

writer = csv.DictWriter(
    buffer,
    fieldnames=list(rows[0].keys())
)

writer.writeheader()
writer.writerows(rows)

# 4. Connect to Floci S3
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

# 5. Define the S3 location
bucket = "development-lakehouse"
now = datetime.now(timezone.utc)
date_loaded = now.strftime("%Y-%m-%d")
prefix = f"raw/hdi/{date_loaded}"

# 6. Upload raw HDI data
s3.put_object(
    Bucket=bucket,
    Key=f"{prefix}/hdi.csv",
    Body=buffer.getvalue().encode("utf-8"),
    ContentType="text/csv"
)

print("HDI uploaded successfully")

# 7. Create manifest
manifest = {
    "dataset": "hdi",
    "source_system": "PostgreSQL",
    "source_table": "development.hdi",
    "extract_time": now.isoformat(),
    "date_loaded": date_loaded,
    "files": ["hdi.csv"],
    "row_count": len(rows)
}

# 8. Upload manifest
s3.put_object(
    Bucket=bucket,
    Key=f"{prefix}/manifest.json",
    Body=json.dumps(manifest, indent=4),
    ContentType="application/json"
)

print("Manifest uploaded successfully")
print(f"S3 location: s3://{bucket}/{prefix}/")