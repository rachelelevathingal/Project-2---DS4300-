import os
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

bucket_name = "development-lakehouse"

existing = [
    b["Name"] for b in s3.list_buckets()["Buckets"]
]

if bucket_name not in existing:
    s3.create_bucket(Bucket=bucket_name)
    print("Bucket created:", bucket_name)
else:
    print("Bucket already exists:", bucket_name)

print("\nAvailable S3 buckets:")

for bucket in s3.list_buckets()["Buckets"]:
    print(bucket["Name"])