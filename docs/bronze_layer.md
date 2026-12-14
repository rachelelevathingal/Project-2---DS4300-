
# Step 3: Extract and Load to Bronze

## Overview

The Bronze layer preserves the original data extracted
from PostgreSQL and MongoDB before cleaning or analytical
transformation.

The extracted files are stored in Amazon S3, emulated
locally through Floci.

## Extraction Process

Python extraction scripts retrieve records from the
source systems and upload them to S3.

The following libraries are used:

- psycopg2: PostgreSQL connectivity.
- PyMongo: MongoDB connectivity.
- boto3: S3 bucket and object operations.

## Extraction Scripts

- extract/setup_s3.py
- extract/extract_wdi.py
- extract/extract_hdi.py
- extract/extract_countries.py
- extract/run_extraction.py

The extraction pipeline can be rerun using:

```bash
python extract/run_extraction.py
```

## S3 Storage Layout

Bucket: development-lakehouse

Example extraction from December 10, 2026:

```text
development-lakehouse/
  raw/
    wdi/2026-12-10/
      wdi.csv
      manifest.json
    hdi/2026-12-10/
      hdi.csv
      manifest.json
    countries/2026-12-10/
      countries.jsonl
      manifest.json
```

## File Format Decisions

WDI and HDI are stored as CSV files because their source
data consists of tabular records.

REST Countries is stored as JSONL because it preserves
nested country documents and supports record-by-record
processing.

Both formats can be read by Apache Spark during the
Silver transformation stage.

## Manifests

Each dataset includes a manifest containing:

- Source system.
- Extraction timestamp.
- Extracted filenames.
- Record count.

The manifests support data lineage, auditing, and
validation.

## Record Count Validation

| Dataset | Source Count | Bronze Count | Difference |
|---|---:|---:|---:|
| WDI | 398,468 | 398,468 | 0 |
| HDI | 206 | 206 | 0 |
| REST Countries | 254 | 254 | 0 |
| Total | 398,928 | 398,928 | 0 |

All Bronze record counts matched their corresponding
source system counts.

Validation was performed using:

```bash
python validation/validate_bronze.py
```

## Safe Reruns and Idempotency

The extraction process uses date-based paths and
consistent filenames.

When the extraction runs multiple times on the same day,
existing objects are overwritten instead of creating
additional copies.

Same-day rerun testing confirmed that duplicate extraction
files were not created.

Extracting on a different date creates a separate
dated snapshot.

## Conclusion

All 398,928 source records were successfully extracted
into the Bronze layer. The extracted datasets are
available for subsequent Spark transformations.
