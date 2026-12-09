"""
World Development Indicators: raw/wdi/<date>/ -> silver Iceberg tables

Step 3 may load only the main indicator file (wdi.csv / WDICSV.csv). wdi_country and wdi_series are
built only if WDICountry.csv / WDISeries.csv are also in the raw folder; otherwise they are skipped.

  wdi_country     one row per WDI code (countries AND aggregates such as WLD, SSF, HIC; is_aggregate flags them)
  wdi_series      one row per indicator code (name, topic, definition, unit)
  wdi_indicators  long fact table: country_code, indicator_code, year, value  (empty cells dropped)
"""
import re
from pyspark.sql import functions as F

from common import (read_raw_csv, raw_dir, list_files, first_match, tidy_columns, pick, norm_code, norm_name, clean_text,
                    dedupe, drop_null_keys, write_iceberg, ISO3)

DS = "wdi"


def clean_wdi(spark, log):
    folder = raw_dir(spark, DS)
    print(f"\n== WDI  ({folder})")

    files = list_files(spark, folder)
    main_file = first_match(files, [r"WDICSV\.csv", r"wdi\.csv", r"wdi.*\.csv"])
    country_file = first_match(files, [r"WDICountry\.csv"])
    series_file = first_match(files, [r"WDISeries\.csv"])
    if not main_file:
        raise FileNotFoundError(f"No WDI data csv in {folder}; found {files}")

    if country_file:
        clean_wdi_country(spark, log, folder, country_file)
    else:
        log.add(DS, "wdi_country", "skipped_file_not_in_bronze", 0, "WDICountry.csv")
    if series_file:
        clean_wdi_series(spark, log, folder, series_file)
    else:
        log.add(DS, "wdi_series", "skipped_file_not_in_bronze", 0, "WDISeries.csv")
    clean_wdi_indicators(spark, log, folder, main_file)


def clean_wdi_country(spark, log, folder, file_name):
    raw = tidy_columns(read_raw_csv(spark, folder, file_name))
    log.add(DS, "wdi_country", "raw_rows", raw.count())
    country = raw.select(*pick(raw, {
        "country_code": ("country_code", "string"),
        "short_name": ("short_name", "string"),
        "table_name": ("table_name", "string"),
        "long_name": ("long_name", "string"),
        "2_alpha_code": ("alpha_2", "string"),
        "currency_unit": ("currency_unit", "string"),
        "region": ("wb_region", "string"),
        "income_group": ("income_group", "string"),
        "lending_category": ("lending_category", "string"),
    }))
    country = (country
               .withColumn("country_code", norm_code(F.col("country_code")))
               .withColumn("alpha_2", norm_code(F.col("alpha_2")))
               .withColumn("short_name", clean_text(F.col("short_name")))
               .withColumn("table_name", clean_text(F.col("table_name")))
               .withColumn("long_name", clean_text(F.col("long_name")))
               .withColumn("currency_unit", clean_text(F.col("currency_unit")))
               .withColumn("wb_region", clean_text(F.col("wb_region")))
               .withColumn("income_group", clean_text(F.col("income_group")))
               .withColumn("lending_category", clean_text(F.col("lending_category")))
               .withColumn("name_normalized", norm_name(F.col("table_name")))
               # WDI leaves Region blank for aggregates (World, regions, income groups) -> flag, don't drop:
               # they're useful benchmarks, but every country-level query should filter is_aggregate = false
               .withColumn("is_aggregate", F.col("wb_region").isNull()))
    country = drop_null_keys(country, ["country_code"], log, DS, "wdi_country")
    country = dedupe(country, ["country_code"], log, DS, "wdi_country")
    log.add(DS, "wdi_country", "aggregates_flagged", country.filter("is_aggregate").count())
    log.add(DS, "wdi_country", "non_iso3_codes", country.filter(~F.col("country_code").rlike(ISO3)).count())
    write_iceberg(country, "wdi_country", log, DS)



def clean_wdi_series(spark, log, folder, file_name):
    raw = tidy_columns(read_raw_csv(spark, folder, file_name))
    log.add(DS, "wdi_series", "raw_rows", raw.count())
    series = raw.select(*pick(raw, {
        "series_code": ("indicator_code", "string"),
        "indicator_name": ("indicator_name", "string"),
        "topic": ("topic", "string"),
        "short_definition": ("short_definition", "string"),
        "long_definition": ("long_definition", "string"),
        "unit_of_measure": ("unit_of_measure", "string"),
        "periodicity": ("periodicity", "string"),
        "aggregation_method": ("aggregation_method", "string"),
        "source": ("source", "string"),
    }))
    for c in series.columns:
        series = series.withColumn(c, clean_text(F.col(c)))
    series = series.withColumn("indicator_code", F.upper(F.col("indicator_code")))
    series = drop_null_keys(series, ["indicator_code"], log, DS, "wdi_series")
    series = dedupe(series, ["indicator_code"], log, DS, "wdi_series")
    write_iceberg(series, "wdi_series", log, DS)



def clean_wdi_indicators(spark, log, folder, file_name):
    """Main WDI file, wide (one column per year) -> long (one row per country, indicator, year)."""
    raw = read_raw_csv(spark, folder, file_name)
    year_cols = [c for c in raw.columns if re.fullmatch(r"\d{4}", c.strip())]
    raw = raw.select(
        F.col("`Country Code`").alias("country_code"),
        F.col("`Indicator Code`").alias("indicator_code"),
        *[F.col(f"`{c}`").alias(c.strip()) for c in year_cols])
    n_raw = raw.count()
    log.add(DS, "wdi_indicators", "raw_rows_wide", n_raw,
            f"{len(year_cols)} year columns {year_cols[0]}-{year_cols[-1]}")

    long = (raw.unpivot(["country_code", "indicator_code"], [c.strip() for c in year_cols], "year", "value_raw")
               .withColumn("country_code", norm_code(F.col("country_code")))
               .withColumn("indicator_code", F.upper(F.trim(F.col("indicator_code"))))
               .withColumn("year", F.col("year").cast("int"))
               .withColumn("value_raw", clean_text(F.col("value_raw")))
               .withColumn("value", F.col("value_raw").cast("double")))
    long = long.cache()
    log.add(DS, "wdi_indicators", "cells_total", long.count())
    log.add(DS, "wdi_indicators", "empty_cells_dropped", long.filter("value_raw IS NULL").count())
    bad = long.filter("value_raw IS NOT NULL AND value IS NULL").count()
    log.add(DS, "wdi_indicators", "non_numeric_cells_dropped", bad)

    facts = (long.filter("value IS NOT NULL")
                 .select("country_code", "indicator_code", "year", "value"))
    facts = drop_null_keys(facts, ["country_code", "indicator_code", "year"], log, DS, "wdi_indicators")
    facts = dedupe(facts, ["country_code", "indicator_code", "year"], log, DS, "wdi_indicators")
    write_iceberg(facts.sortWithinPartitions("indicator_code", "country_code", "year"),
                  "wdi_indicators", log, DS)
    long.unpersist()