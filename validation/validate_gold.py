
import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "transform")
)

from common import get_spark


def validate_table(spark, table_name, keys):

    df = spark.table(table_name)

    total = df.count()

    unique = df.select(*keys).distinct().count()

    null_condition = F.lit(False)

    for key in keys:
        null_condition = (
            null_condition | F.col(key).isNull()
        )

    null_keys = df.filter(null_condition).count()

    duplicates = total - unique

    passed = duplicates == 0 and null_keys == 0

    print(f"\nTable: {table_name}")
    print("Total records:", total)
    print("Unique keys:", unique)
    print("Duplicate keys:", duplicates)
    print("Null keys:", null_keys)
    print("Validation:", "PASSED" if passed else "FAILED")

    return passed


def main():

    spark = get_spark("gold-validation")

    try:
        education_passed = validate_table(
            spark,
            "glue.gold.education_investment",
            ["country_code", "year"]
        )

        growth_passed = validate_table(
            spark,
            "glue.gold.economic_growth",
            ["country_code", "start_year", "end_year"]
        )

        if not (education_passed and growth_passed):
            raise SystemExit("Gold validation failed")

        print("\nAll Gold tables passed validation!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
