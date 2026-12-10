import os
import boto3
import psycopg2
from pymongo import MongoClient
import csv
import io
import json
from datetime import datetime, timezone

# Connect to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=5432,
    database="development",
    user="student",
    password="local_dev_password"
)

cur = conn.cursor()

cur.execute("SELECT COUNT(*) FROM hdi")
hdi_count = cur.fetchone()[0]

cur.execute("SELECT COUNT(*) FROM wdi")
wdi_count = cur.fetchone()[0]

cur.close()
conn.close()

# Connect to MongoDB
mongo = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))

countries_count = mongo["development"]["countries"].count_documents({})

mongo.close()

# Source database counts
source_counts = {
    "hdi": hdi_count,
    "wdi": wdi_count,
    "countries": countries_count
}

# Connect to Floci S3
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

bucket = "development-lakehouse"
date_loaded = datetime.now(timezone.utc).strftime("%Y-%m-%d")

files = {
    "hdi": "hdi.csv",
    "wdi": "wdi.csv",
    "countries": "countries.jsonl"
}

all_passed = True

# Validate each dataset
for dataset, filename in files.items():

    prefix = f"raw/{dataset}/{date_loaded}"

    # Read manifest
    response = s3.get_object(
        Bucket=bucket,
        Key=f"{prefix}/manifest.json"
    )

    manifest = json.loads(response["Body"].read())
    manifest_count = manifest["row_count"]
    response["Body"].close()

    # Read actual S3 data
    response = s3.get_object(
        Bucket=bucket,
        Key=f"{prefix}/{filename}"
    )

    body = response["Body"]

    if filename.endswith(".csv"):
        reader = csv.reader(
            io.TextIOWrapper(body, encoding="utf-8", newline="")
        )

        # Skip CSV header
        next(reader, None)

        actual_count = sum(1 for row in reader)

    else:
        actual_count = 0

        for line in body.iter_lines():
            if line.strip():
                json.loads(line)
                actual_count += 1

    body.close()

    source_count = source_counts[dataset]

    print(f"\nDataset: {dataset}")
    print("Source database count:", source_count)
    print("Manifest count:", manifest_count)
    print("Actual S3 count:", actual_count)

    if source_count == manifest_count == actual_count:
        print("Validation: PASSED")
    else:
        print("Validation: FAILED")
        all_passed = False

if not all_passed:
    raise SystemExit("Bronze validation failed")

print("\nAll Bronze datasets passed validation!")