import sys
from pathlib import Path

# Reuse Step 4 Spark configuration
sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "transform")
)

from common import get_spark

from pyspark.sql import functions as F


def join_analysis(spark):

    # Read unique country codes from WDI
    wdi = (
        spark.table("glue.silver.wdi_indicators")
        .select(F.col("country_code"))
        .distinct()
    )

    # Read unique country codes from HDI
    hdi = (
        spark.table("glue.silver.hdi_indicators")
        .select(F.col("iso3").alias("country_code"))
        .distinct()
    )

    # Read unique country codes from REST Countries
    countries = (
        spark.table("glue.silver.countries")
        .select(F.col("alpha_3").alias("country_code"))
        .distinct()
    )

    # Find countries present in all three datasets
    matched = (
        wdi.join(hdi, "country_code", "inner")
        .join(countries, "country_code", "inner")
    )

    matched_count = matched.count()

    print("\n=== COUNTRY JOIN ANALYSIS ===")
    print("WDI unique codes:", wdi.count())
    print("HDI unique codes:", hdi.count())
    print("Countries unique codes:", countries.count())
    print("Matched across all three:", matched_count)

    # Identify unmatched country codes
    datasets = {
        "WDI": wdi,
        "HDI": hdi,
        "Countries": countries
    }

    for name, df in datasets.items():

        unmatched = df.join(
            matched,
            "country_code",
            "left_anti"
        )

        print(f"\n{name} unmatched: {unmatched.count()}")

        unmatched.orderBy("country_code").show(
            300, truncate=False
        )

    return matched


if __name__ == "__main__":

    spark = get_spark("step5-join-analysis")

    join_analysis(spark)

    spark.stop()