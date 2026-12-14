"""
Step 6: by-hand trace of three records from the source systems to the curated (gold) tables.

Run (after the pipeline has finished):
    docker compose run --rm pipeline spark-submit /home/iceberg/project/validation/trace_records.py | tee docs/trace_output.txt

Change TRACE_CODES to trace different countries.
"""
import os
import sys
from pathlib import Path

import psycopg2
from pymongo import MongoClient
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "transform"))
from common import get_spark, raw_dir  # noqa: E402

TRACE_CODES = ["CIV", "ETH", "TWN"]
WDI_CODES = ["NY.GDP.PCAP.CD", "NY.GDP.MKTP.KD.ZG"]       # GDP per capita, GDP growth
WDI_YEARS = ["2018", "2022"]
HDI_COLS = ["iso3", "country", "hdi_2014", "hdi_2024", "mys_2022", "eys_2022"]


def header(code, layer):
    print(f"\n----- {code} | {layer} -----")


def show(df, n=10):
    if df.count() == 0:
        print("  (no rows -- record stops here)")
    else:
        df.show(n, truncate=False)


def source_layer(code):
    pg = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"), port=5432,
                          database="development", user="student", password="local_dev_password")
    cur = pg.cursor()

    header(code, "SOURCE  Postgres development.hdi")
    cur.execute("SELECT data FROM hdi WHERE data->>'iso3' = %s", (code,))
    rows = cur.fetchall()
    print("  (no rows)" if not rows else "\n".join(
        "  " + ", ".join(f"{k}={r[0].get(k)}" for k in HDI_COLS) for r in rows))

    header(code, "SOURCE  Postgres development.wdi")
    cur.execute("""SELECT data FROM wdi
                   WHERE data->>'Country Code' = %s AND data->>'Indicator Code' = ANY(%s)""",
                (code, WDI_CODES))
    rows = cur.fetchall()
    print("  (no rows)" if not rows else "\n".join(
        f"  {r[0]['Indicator Code']}: " + ", ".join(f"{y}={r[0].get(y) or 'empty'}" for y in WDI_YEARS)
        for r in rows))
    cur.close()
    pg.close()

    header(code, "SOURCE  MongoDB development.countries")
    mongo = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))
    doc = mongo["development"]["countries"].find_one({"codes.alpha_3": code})
    if doc:
        print(f"  name={doc['names']['common']}, region={doc.get('region')}, "
              f"subregion={doc.get('subregion')}, landlocked={doc.get('landlocked')}, "
              f"population={doc.get('population')}")
    else:
        print("  (no document)")
    mongo.close()


def bronze_layer(spark, code):
    header(code, "BRONZE  s3 raw/hdi/<date>/hdi.csv")
    hdi = spark.read.option("header", True).csv(f"{raw_dir(spark, 'hdi')}/hdi.csv")
    show(hdi.filter(F.col("iso3") == code).select(*[c for c in HDI_COLS if c in hdi.columns]))

    header(code, "BRONZE  s3 raw/wdi/<date>/wdi.csv")
    wdi = spark.read.option("header", True).option("multiLine", True).csv(f"{raw_dir(spark, 'wdi')}/wdi.csv")
    show(wdi.filter((F.col("`Country Code`") == code) & F.col("`Indicator Code`").isin(WDI_CODES))
            .select("`Country Code`", "`Indicator Code`", *[f"`{y}`" for y in WDI_YEARS if y in wdi.columns]))

    header(code, "BRONZE  s3 raw/countries/<date>/countries.jsonl")
    c = spark.read.json(f"{raw_dir(spark, 'countries')}/countries.jsonl")
    show(c.filter(F.col("codes.alpha_3") == code)
          .select("codes.alpha_3", "names.common", "region", "subregion", "landlocked", "population"))


def silver_layer(spark, code):
    header(code, "SILVER  glue.silver.hdi_indicators")
    show(spark.table("glue.silver.hdi_indicators")
         .filter((F.col("iso3") == code)
                 & (((F.col("metric") == "hdi") & F.col("year").isin(2014, 2024))
                    | (F.col("metric").isin("mys", "eys") & (F.col("year") == 2022))))
         .orderBy("metric", "year"))

    header(code, "SILVER  glue.silver.wdi_indicators")
    show(spark.table("glue.silver.wdi_indicators")
         .filter((F.col("country_code") == code) & F.col("indicator_code").isin(WDI_CODES)
                 & F.col("year").isin(*[int(y) for y in WDI_YEARS]))
         .orderBy("indicator_code", "year"))

    header(code, "SILVER  glue.silver.countries")
    show(spark.table("glue.silver.countries").filter(F.col("alpha_3") == code)
         .select("alpha_3", "name_common", "name_normalized", "region", "subregion",
                 "landlocked", "population", "is_sovereign"))


def gold_layer(spark, code):
    header(code, "GOLD  glue.gold.education_investment")
    show(spark.table("glue.gold.education_investment").filter(F.col("country_code") == code)
         .select("country_code", "year", "gdp_per_capita", "education_expenditure_pct",
                 "mean_years_schooling", "expected_years_schooling", "education_shortfall")
         .orderBy("year"))

    header(code, "GOLD  glue.gold.economic_growth")
    show(spark.table("glue.gold.economic_growth").filter(F.col("country_code") == code)
         .select("country_code", "country_name", "avg_gdp_growth", "hdi_2014", "hdi_2024",
                 "hdi_change", "subregion", "landlocked"))


def main():
    spark = get_spark("step6-record-trace")
    try:
        for code in TRACE_CODES:
            print("\n" + "=" * 70 + f"\nTRACE: {code}\n" + "=" * 70)
            source_layer(code)
            bronze_layer(spark, code)
            silver_layer(spark, code)
            gold_layer(spark, code)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()