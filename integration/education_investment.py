
import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "transform")
)

from common import get_spark


def build_education(spark):

    # 1. Select WDI education and economic indicators
    wdi = (
        spark.table("glue.silver.wdi_indicators")
        .filter(F.col("year").between(2018, 2022))
        .filter(F.col("indicator_code").isin(
            "NY.GDP.PCAP.CD",
            "SE.XPD.TOTL.GD.ZS"
        ))
        .groupBy("country_code", "year")
        .pivot("indicator_code", [
            "NY.GDP.PCAP.CD",
            "SE.XPD.TOTL.GD.ZS"
        ])
        .agg(F.first("value"))
        .withColumnRenamed(
            "NY.GDP.PCAP.CD", "gdp_per_capita"
        )
        .withColumnRenamed(
            "SE.XPD.TOTL.GD.ZS",
            "education_expenditure_pct"
        )
    )

    # 2. Select HDI education indicators
    hdi = (
        spark.table("glue.silver.hdi_indicators")
        .filter(F.col("year").between(2018, 2022))
        .filter(F.col("metric").isin("mys", "eys"))
        .withColumnRenamed("iso3", "country_code")
        .groupBy("country_code", "year")
        .pivot("metric", ["mys", "eys"])
        .agg(F.first("value"))
        .withColumnRenamed("mys", "mean_years_schooling")
        .withColumnRenamed("eys", "expected_years_schooling")
    )

    # 3. Select geographic information
    countries = (
        spark.table("glue.silver.countries")
        .select(
            F.col("alpha_3").alias("country_code"),
            F.col("name_common").alias("country_name"),
            "region",
            "subregion",
            "population",
            "landlocked"
        )
    )

    # 4. Join all three datasets
    gold = (
        wdi.join(hdi, ["country_code", "year"], "inner")
        .join(countries, "country_code", "inner")
    )

    print("Rows before missing-value filtering:", gold.count())

    # 5. Require the essential education indicators
    gold = gold.dropna(subset=[
        "gdp_per_capita",
        "education_expenditure_pct",
        "mean_years_schooling",
        "expected_years_schooling"
    ])

    # 6. Calculate derived education metrics
    gold = gold.withColumn(
        "education_index",
        (
            F.col("mean_years_schooling") / 15
            + F.col("expected_years_schooling") / 18
        ) / 2
    )

    gold = gold.withColumn(
        "education_shortfall",
        1 - F.col("education_index")
    )

    gold = gold.withColumn(
        "education_spending_per_capita_est",
        F.col("gdp_per_capita")
        * F.col("education_expenditure_pct") / 100
    )

      # 7. Create Gold namespace
    spark.sql("CREATE NAMESPACE IF NOT EXISTS glue.gold")

    # 8. Write Gold Iceberg table
    gold.writeTo(
        "glue.gold.education_investment"
    ).using("iceberg").tableProperty(
        "location",
        "s3://development-lakehouse/gold/education_investment"
    ).createOrReplace()

    # 9. Display results
    print("\n=== EDUCATION INVESTMENT GOLD TABLE ===")
    print("Total rows:", gold.count())
    print(
        "Unique countries:",
        gold.select("country_code").distinct().count()
    )

    gold.show(10, truncate=False)


if __name__ == "__main__":
    spark = get_spark("step5-education-investment")
    build_education(spark)
    spark.stop()