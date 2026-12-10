import os
import boto3
from datetime import datetime, timezone

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

bucket = "development-lakehouse"
date_loaded = datetime.now(timezone.utc).strftime("%Y-%m-%d")

datasets = {
    "hdi": "hdi.csv",
    "wdi": "wdi.csv",
    "countries": "countries.jsonl"
}

all_passed = True

for dataset, filename in datasets.items():

    prefix = f"raw/{dataset}/{date_loaded}/"

    paginator = s3.get_paginator("list_objects_v2")

    keys = [
        obj["Key"]
        for page in paginator.paginate(
            Bucket=bucket, Prefix=prefix
        )
        for obj in page.get("Contents", [])
    ]

    expected = {
        f"{prefix}{filename}",
        f"{prefix}manifest.json"
    }

    print(f"\nDataset: {dataset}")
    print("Number of files:", len(keys))

    for key in keys:
        print(key)

    if set(keys) == expected:
        print("Duplicate prevention: PASSED")
    else:
        print("Duplicate prevention: FAILED")
        all_passed = False

if not all_passed:
    raise SystemExit("Duplicate prevention test failed")

print("\nAll duplicate prevention tests passed!")