#!/bin/sh
# Full pipeline, run by the `pipeline` service on `docker compose up`.
# Every step is safe to re-run: sources are rebuilt, raw files overwritten, Iceberg tables replaced.
set -e
cd /home/iceberg/project

echo "===== Step 2: load source systems (Postgres + MongoDB) ====="
python3 source_setup/load_hdi.py
python3 source_setup/load_wdi.py
python3 source_setup/load_countries.py

echo "===== Step 3: extract to bronze (raw/ in S3) ====="
python3 extract/run_extraction.py
python3 validation/check_duplicates.py

echo "===== Step 4: clean bronze -> silver ====="
spark-submit --driver-memory 4g transform/run_transform.py

echo "===== Step 5: integrate silver -> gold ====="
spark-submit --driver-memory 4g integration/run_integration.py

echo "===== Step 6: validate gold ====="
spark-submit validation/validate_gold.py

echo "===== PIPELINE COMPLETE ====="