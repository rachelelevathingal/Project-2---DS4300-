import os
from pymongo import MongoClient
from bson import json_util
import boto3
import json
from datetime import datetime, timezone

# 1. Connect to MongoDB
client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))

db = client["development"]
collection = db["countries"]

# 2. Extract raw documents
documents = list(collection.find({}))

print("Extracted country documents:", len(documents))

# 3. Convert to JSON Lines
jsonl = "\n".join(
    json_util.dumps(doc) for doc in documents
) + "\n"

client.close()

# 4. Connect to Floci S3
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

# 5. Define S3 location
bucket = "development-lakehouse"
now = datetime.now(timezone.utc)
date_loaded = now.strftime("%Y-%m-%d")
prefix = f"raw/countries/{date_loaded}"

# 6. Upload raw countries data
s3.put_object(
    Bucket=bucket,
    Key=f"{prefix}/countries.jsonl",
    Body=jsonl.encode("utf-8"),
    ContentType="application/x-ndjson"
)

print("Countries uploaded successfully")

# 7. Create manifest
manifest = {
    "dataset": "countries",
    "source_system": "MongoDB",
    "source_collection": "development.countries",
    "extract_time": now.isoformat(),
    "date_loaded": date_loaded,
    "files": ["countries.jsonl"],
    "row_count": len(documents)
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