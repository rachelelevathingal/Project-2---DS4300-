
import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "transform")
)

from common import get_spark


def build_economic_growth(spark):

    # 1. Read WDI economic indicators
    wdi = (
        spark.table("glue.silver.wdi_indicators")
        .filter(F.col("year").between(2015, 2024))
        .filter(F.col("indicator_code").isin(
            "NY.GDP.MKTP.KD.ZG",
            "BX.KLT.DINV.WD.GD.ZS",
            "SL.TLF.CACT.ZS"
        ))
    )

    # 2. Calculate average economic indicators
    economic = (
        wdi.groupBy("country_code")
        .pivot("indicator_code", [
            "NY.GDP.MKTP.KD.ZG",
            "BX.KLT.DINV.WD.GD.ZS",
            "SL.TLF.CACT.ZS"
        ])
        .agg(F.avg("value"))
        .withColumnRenamed(
            "NY.GDP.MKTP.KD.ZG", "avg_gdp_growth"
        )
        .withColumnRenamed(
            "BX.KLT.DINV.WD.GD.ZS", "avg_fdi"
        )
        .withColumnRenamed(
            "SL.TLF.CACT.ZS", "avg_labor_participation"
        )
    )

    # 3. Count years with GDP growth observations
    coverage = (
        wdi.filter(
            F.col("indicator_code") == "NY.GDP.MKTP.KD.ZG"
        )
        .groupBy("country_code")
        .agg(F.countDistinct("year").alias("growth_years"))
    )

    economic = economic.join(
        coverage, "country_code", "inner"
    )

    # 4. Read HDI and life expectancy
    hdi = (
        spark.table("glue.silver.hdi_indicators")
        .filter(F.col("year").isin(2014, 2024))
        .filter(F.col("metric").isin("hdi", "le"))
        .withColumnRenamed("iso3", "country_code")
        .withColumn(
            "metric_year",
            F.concat_ws("_", "metric", "year")
        )
        .groupBy("country_code")
        .pivot("metric_year", [
            "hdi_2014",
            "hdi_2024",
            "le_2014",
            "le_2024"
        ])
        .agg(F.first("value"))
    )

    # 5. Read country information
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

    # 6. Aggregate languages into one row per country
    languages = (
        spark.table("glue.silver.country_languages")
        .withColumnRenamed("alpha_3", "country_code")
        .groupBy("country_code")
        .agg(
            F.concat_ws(
                ", ",
                F.sort_array(F.collect_set("language_name"))
            ).alias("languages")
        )
    )

    # 7. Join all datasets
    gold = (
        economic.join(hdi, "country_code", "inner")
        .join(countries, "country_code", "inner")
        .join(languages, "country_code", "left")
    )

    print("Rows before filtering:", gold.count())

    # 8. Require complete GDP growth coverage
    gold = gold.filter(F.col("growth_years") == 10)

    gold = gold.dropna(subset=[
        "avg_gdp_growth",
        "hdi_2014",
        "hdi_2024",
        "subregion"
    ])

    # 9. Calculate changes over time
    gold = (
        gold.withColumn(
            "hdi_change",
            F.col("hdi_2024") - F.col("hdi_2014")
        )
        .withColumn(
            "life_expectancy_change",
            F.col("le_2024") - F.col("le_2014")
        )
        .withColumn("start_year", F.lit(2014))
        .withColumn("end_year", F.lit(2024))
        .withColumn(
            "hdi_improved",
            F.col("hdi_change") > 0
        )
    )

    # 10. Create Gold Iceberg table
    spark.sql("CREATE NAMESPACE IF NOT EXISTS glue.gold")

    gold.writeTo(
        "glue.gold.economic_growth"
    ).using("iceberg").tableProperty(
        "location",
        "s3://development-lakehouse/gold/economic_growth"
    ).createOrReplace()

    # 11. Display results
    print("\n=== ECONOMIC GROWTH GOLD TABLE ===")
    print("Total countries:", gold.count())
    print(
        "Countries with improved HDI:",
        gold.filter(F.col("hdi_improved")).count()
    )

    gold.orderBy(
        F.desc("avg_gdp_growth")
    ).show(10, truncate=False)


if __name__ == "__main__":
    spark = get_spark("step5-economic-growth")
    build_economic_growth(spark)
    spark.stop()
