"""
Step 4 entry point: read the bronze files in S3 with Spark, clean them, write silver Iceberg tables.

    docker exec spark-iceberg spark-submit --driver-memory 4g /home/iceberg/transform/run_transform.py
    ... run_transform.py wdi countries   # just some datasets

Safe to re-run: the first run creates each table and later runs replace its rows, so a second run rebuilds the
tables instead of appending duplicates. Each run appends its counts to <namespace>.cleaning_log.
"""
import sys

from common import get_spark, CleaningLog, CATALOG, NAMESPACE
from clean_wdi import clean_wdi
from clean_hdi import clean_hdi
from clean_countries import clean_countries

JOBS = {"wdi": clean_wdi, "hdi": clean_hdi, "countries": clean_countries}


def main(selected):
    spark = get_spark()
    log = CleaningLog()
    try:
        for name in selected:
            JOBS[name](spark, log)
    finally:
        if log.rows:
            log.save(spark)
    print(f"\nTables in {CATALOG}.{NAMESPACE}:")
    spark.sql(f"SHOW TABLES IN {CATALOG}.{NAMESPACE}").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    args = sys.argv[1:] or list(JOBS)
    unknown = [a for a in args if a not in JOBS]
    if unknown:
        sys.exit(f"Unknown dataset(s) {unknown}; choose from {list(JOBS)}")
    main(args)