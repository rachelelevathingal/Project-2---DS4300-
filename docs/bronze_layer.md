
# Step 3: Extract and Load to Bronze

## Extraction Process

Python scripts extract records from PostgreSQL and MongoDB using psycopg2 and PyMongo. Boto3 uploads the extracted data to S3 through Floci.

## S3 Storage Layout

Bucket: `development-lakehouse`

- raw/wdi/<date>/wdi.csv
- raw/hdi/<date>/hdi.csv
- raw/countries/<date>/countries.jsonl

Each dataset includes a manifest containing the source system, extraction timestamp, filenames, and record counts.

CSV preserves tabular data, while JSONL preserves nested country documents.

## Validation

| Dataset | Source Count | Bronze Count |
|---|---:|---:|
| WDI | 398,468 | 398,468 |
| HDI | 206 | 206 |
| REST Countries | 254 | 254 |

All extracted counts matched the source system baseline.

## Safe Reruns

Date-based paths and consistent filenames allow same-day reruns to overwrite existing files rather than create duplicates.

Same-day rerun testing passed.

## Run Commands

    python extract/run_extraction.py
    python validation/validate_bronze.py
