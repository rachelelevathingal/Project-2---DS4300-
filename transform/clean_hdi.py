"""
UNDP Human Development Report composite indices: raw/hdi/<date>/ -> silver Iceberg tables

  hdi_country     one row per iso3 (name, HDI group, UNDP region; is_aggregate flags ZZA.VHHD-style rows)
  hdi_indicators  long fact table: iso3, metric, year, value
                  (wide columns like hdi_2023, le_f_2023, hdi_rank_2023 become metric='hdi' / 'le_f' / 'hdi_rank')
"""
import re
from pyspark.sql import functions as F

from common import (read_raw_csv, raw_dir, list_files, first_match, tidy_columns, norm_code, norm_name, clean_text,
                    dedupe, drop_null_keys, write_iceberg, ISO3, HDI_ENCODING)

DS = "hdi"
METRIC_YEAR = re.compile(r"^(.+)_(\d{4})$")


def clean_hdi(spark, log):
    folder = raw_dir(spark, DS)
    print(f"\n== HDI  ({folder})")

    files = list_files(spark, folder)
    file_name = first_match(files, [r"hdi\.csv", r"HDR.*\.csv", r".*\.csv"])
    if not file_name:
        raise FileNotFoundError(f"No HDI csv in {folder}; found {files}")
    raw = tidy_columns(read_raw_csv(spark, folder, file_name, encoding=HDI_ENCODING))
    n_raw = raw.count()
    log.add(DS, "hdi_raw", "raw_rows", n_raw)

    value_cols = [c for c in raw.columns if METRIC_YEAR.match(c)]
    id_cols = [c for c in raw.columns if c not in value_cols]   # iso3, country, hdicode, region
    if "iso3" not in id_cols:
        raise ValueError(f"Expected an iso3 column in the HDR file, found: {id_cols}")

    # Encoding sanity check: mojibake (CÃ´te) or replacement chars mean HDI_ENCODING is wrong
    garbled = raw.filter(F.col("country").rlike("�|Ã.")).count() if "country" in id_cols else 0
    log.add(DS, "hdi_raw", "garbled_name_rows", garbled,
            "non-zero -> re-run with HDI_ENCODING=ISO-8859-1 (or UTF-8)" if garbled else "")

    # ------------------------------------------------------------- hdi_country
    country = raw.select(
        norm_code(F.col("iso3")).alias("iso3"),
        clean_text(F.col("country")).alias("country_name") if "country" in id_cols else F.lit(None).cast("string").alias("country_name"),
        clean_text(F.col("hdicode")).alias("hdi_group") if "hdicode" in id_cols else F.lit(None).cast("string").alias("hdi_group"),
        clean_text(F.col("region")).alias("undp_region") if "region" in id_cols else F.lit(None).cast("string").alias("undp_region"),
    )
    country = (country.withColumn("name_normalized", norm_name(F.col("country_name")))
                      # HDR appends aggregates (ZZK.WORLD, ZZA.VHHD ...) -> not valid ISO3; flag them
                      .withColumn("is_aggregate", ~F.col("iso3").rlike(ISO3)))
    country = drop_null_keys(country, ["iso3"], log, DS, "hdi_country")
    country = dedupe(country, ["iso3"], log, DS, "hdi_country")
    log.add(DS, "hdi_country", "aggregates_flagged", country.filter("is_aggregate").count())
    write_iceberg(country, "hdi_country", log, DS)

    # ------------------------------------------------------------- hdi_indicators (wide -> long)
    long = (raw.select(norm_code(F.col("iso3")).alias("iso3"), *value_cols)
               .unpivot(["iso3"], value_cols, "column_name", "value_raw")
               .withColumn("metric", F.regexp_extract("column_name", METRIC_YEAR.pattern, 1))
               .withColumn("year", F.regexp_extract("column_name", METRIC_YEAR.pattern, 2).cast("int"))
               .withColumn("value_raw", clean_text(F.col("value_raw")))
               .withColumn("value", F.col("value_raw").cast("double")))
    long = long.cache()
    log.add(DS, "hdi_indicators", "cells_total", long.count(),
            f"{len(value_cols)} metric_year columns")
    log.add(DS, "hdi_indicators", "empty_cells_dropped", long.filter("value_raw IS NULL").count())
    log.add(DS, "hdi_indicators", "non_numeric_cells_dropped",
            long.filter("value_raw IS NOT NULL AND value IS NULL").count())

    facts = long.filter("value IS NOT NULL").select("iso3", "metric", "year", "value")
    facts = drop_null_keys(facts, ["iso3", "metric", "year"], log, DS, "hdi_indicators")
    facts = dedupe(facts, ["iso3", "metric", "year"], log, DS, "hdi_indicators")
    write_iceberg(facts, "hdi_indicators", log, DS)
    long.unpersist()