"""
REST Countries v5: raw/countries/<date>/ -> silver Iceberg tables

Reads either countries.jsonl (one country per line, as exported from MongoDB in Step 3) or the
original API pages countries_page*.json ({"data": {"objects": [...]}}).

Parent (one row per country, nested objects flattened into columns):
  countries            alpha_3, names, region/subregion, landlocked, population, area, classification,
                       memberships (member_eu, member_oecd, ...) ...
Child tables (arrays / keyed objects exploded, each keyed by alpha_3):
  country_borders      alpha_3, border_alpha_3
  country_languages    alpha_3, one column per language attribute
  country_currencies   alpha_3, currency_code, currency_name, currency_symbol
  country_capitals     alpha_3, capital_name, lat, lng, attribute flags
  country_continents   alpha_3, continent
  country_timezones    alpha_3, utc_offset
  country_gini         alpha_3, year, gini
"""
from pyspark.sql import functions as F, types as T

from common import (read_raw_json, raw_dir, list_files, safe_col, has_path, get_type, flatten_struct, snake,
                    norm_code, norm_name, clean_text, dedupe, drop_null_keys, write_iceberg, ISO3)

DS = "countries"


def explode_array(df, path, alias):
    """alpha_3 + one row per array element (or an empty frame if the field doesn't exist)."""
    if not has_path(df.schema, path):
        return None
    return df.select("alpha_3", F.explode_outer(F.col(path)).alias(alias)).filter(F.col(alias).isNotNull())


def explode_keyed(df, path):
    """Objects keyed by a code ({"CAD": {...}}, {"2019": 33.3}) -> rows of (key, value_json).
    Works whether Spark inferred the object as a struct or a map, and also handles plain arrays."""
    if not has_path(df.schema, path):
        return None
    dt = get_type(df.schema, path)
    if isinstance(dt, T.ArrayType):
        return df.select("alpha_3", F.posexplode_outer(F.col(path)).alias("pos", "item"))
    as_map = F.from_json(F.to_json(F.col(path)), T.MapType(T.StringType(), T.StringType()))
    return (df.select("alpha_3", F.explode_outer(as_map).alias("key", "value_json"))
              .filter(F.col("key").isNotNull()))


def clean_countries(spark, log):
    folder = raw_dir(spark, DS)
    print(f"\n== REST Countries  ({folder})")

    files = list_files(spark, folder)
    if any(f.lower().endswith(".jsonl") for f in files):
        lines = read_raw_json(spark, folder, "*.jsonl", multi_line=False)
        # MongoDB adds an _id ({"$oid": ...}); it is a load artifact, not country data
        keep = [x for x in lines.columns if x not in ("_id", "_corrupt_record")]
        c = lines.select(F.struct(*[F.col(f"`{x}`") for x in keep]).alias("c"))
        log.add(DS, "countries_raw", "source_format", 0, "jsonl")
    else:
        pages = read_raw_json(spark, folder, "countries_page*.json")
        log.add(DS, "countries_raw", "page_files", pages.count())
        c = pages.select(F.explode("data.objects").alias("c"))
    n_raw = c.count()
    log.add(DS, "countries_raw", "raw_records", n_raw)

    # One record per alpha_3 before building parent + children, so child tables can't inherit
    # duplicates from overlapping pages. If two copies differ (population refreshed between page
    # pulls) keep the larger population value.
    c = c.withColumn("alpha_3", norm_code(F.col("c.codes.alpha_3")))
    c = drop_null_keys(c, ["alpha_3"], log, DS, "countries")
    c = dedupe(c, ["alpha_3"], log, DS, "countries",
               order_by=[safe_col(c, "c.population", "long").desc_nulls_last()])
    c = c.cache()

    # ------------------------------------------------------------- parent table
    member_cols = []
    if has_path(c.schema, "c.memberships"):
        for f in get_type(c.schema, "c.memberships").fields:
            member_cols.append(F.col(f"c.memberships.`{f.name}`").cast("boolean").alias(f"member_{snake(f.name)}"))

    countries = c.select(
        "alpha_3",
        norm_code(safe_col(c, "c.codes.alpha_2")).alias("alpha_2"),
        norm_code(safe_col(c, "c.codes.ccn3"), width=3).alias("ccn3"),          # restore leading zeros
        norm_code(safe_col(c, "c.codes.cioc")).alias("cioc"),
        clean_text(safe_col(c, "c.names.common")).alias("name_common"),
        clean_text(safe_col(c, "c.names.official")).alias("name_official"),
        norm_name(safe_col(c, "c.names.common")).alias("name_normalized"),
        clean_text(safe_col(c, "c.region")).alias("region"),
        clean_text(safe_col(c, "c.subregion")).alias("subregion"),
        safe_col(c, "c.landlocked", "boolean").alias("landlocked"),
        safe_col(c, "c.population", "long").alias("population"),
        safe_col(c, "c.area.kilometers", "double").alias("area_km2"),
        safe_col(c, "c.coordinates.lat", "double").alias("lat"),
        safe_col(c, "c.coordinates.lng", "double").alias("lng"),
        safe_col(c, "c.classification.sovereign", "boolean").alias("is_sovereign"),
        safe_col(c, "c.classification.un_member", "boolean").alias("is_un_member"),
        safe_col(c, "c.classification.un_observer", "boolean").alias("is_un_observer"),
        safe_col(c, "c.classification.disputed", "boolean").alias("is_disputed"),
        safe_col(c, "c.classification.dependency", "boolean").alias("is_dependency"),
        clean_text(safe_col(c, "c.classification.dependency_type")).alias("dependency_type"),
        clean_text(safe_col(c, "c.classification.iso_status")).alias("iso_status"),
        norm_code(safe_col(c, "c.parent.alpha_3")).alias("parent_alpha_3"),
        clean_text(safe_col(c, "c.government_type")).alias("government_type"),
        clean_text(safe_col(c, "c.cars.driving_side")).alias("driving_side"),
        clean_text(safe_col(c, "c.units.measurement_system")).alias("measurement_system"),
        *member_cols,
    )
    log.add(DS, "countries", "non_iso3_codes", countries.filter(~F.col("alpha_3").rlike(ISO3)).count())
    log.add(DS, "countries", "non_sovereign_flagged",
            countries.filter(~F.coalesce(F.col("is_sovereign"), F.lit(False))).count())
    write_iceberg(countries, "countries", log, DS)

    # ------------------------------------------------------------- child tables
    # simple string arrays
    for path, table, col, norm in [
        ("c.borders", "country_borders", "border_alpha_3", True),
        ("c.continents", "country_continents", "continent", False),
        ("c.timezones", "country_timezones", "utc_offset", False),
    ]:
        df = explode_array(c, path, "v")
        if df is None:
            log.add(DS, table, "skipped_field_missing", 0, path)
            continue
        df = df.select("alpha_3", (norm_code(F.col("v")) if norm else clean_text(F.col("v"))).alias(col))
        df = dedupe(df, ["alpha_3", col], log, DS, table)
        write_iceberg(df, table, log, DS)

    # languages: array of objects -> one column per attribute
    langs = explode_array(c, "c.languages", "lang")
    if langs is not None:
        if isinstance(get_type(c.schema, "c.languages").elementType, T.StructType):
            langs = langs.select("alpha_3", *flatten_struct(langs, "lang", "language"))
        else:
            langs = langs.select("alpha_3", clean_text(F.col("lang")).alias("language"))
        key = [x for x in langs.columns if x != "alpha_3"]
        langs = dedupe(langs, ["alpha_3"] + key[:1], log, DS, "country_languages")
        write_iceberg(langs, "country_languages", log, DS)

    # currencies: {"CAD": {"name": ..., "symbol": ...}} or an array of objects
    cur = explode_keyed(c, "c.currencies")
    if cur is not None:
        if "key" in cur.columns:
            cur = cur.select(
                "alpha_3",
                norm_code(F.col("key")).alias("currency_code"),
                clean_text(F.get_json_object("value_json", "$.name")).alias("currency_name"),
                clean_text(F.get_json_object("value_json", "$.symbol")).alias("currency_symbol"))
        else:
            item = F.to_json("item")
            cur = cur.select(
                "alpha_3",
                norm_code(F.coalesce(F.get_json_object(item, "$.code"), F.get_json_object(item, "$.iso_code"))).alias("currency_code"),
                clean_text(F.get_json_object(item, "$.name")).alias("currency_name"),
                clean_text(F.get_json_object(item, "$.symbol")).alias("currency_symbol"))
        cur = dedupe(cur, ["alpha_3", "currency_code"], log, DS, "country_currencies")
        write_iceberg(cur, "country_currencies", log, DS)

    # capitals: array of {name, coordinates{lat,lng}, attributes{primary, ...}}
    caps = explode_array(c, "c.capitals", "cap")
    if caps is not None:
        elem = get_type(c.schema, "c.capitals").elementType
        if isinstance(elem, T.StructType):
            attr_cols = []
            if has_path(caps.schema, "cap.attributes"):
                attr_cols = [F.col(f"cap.attributes.`{f.name}`").cast("boolean").alias(f"is_{snake(f.name)}")
                             for f in get_type(caps.schema, "cap.attributes").fields]
            caps = caps.select("alpha_3",
                               clean_text(safe_col(caps, "cap.name")).alias("capital_name"),
                               safe_col(caps, "cap.coordinates.lat", "double").alias("lat"),
                               safe_col(caps, "cap.coordinates.lng", "double").alias("lng"),
                               *attr_cols)
        else:
            caps = caps.select("alpha_3", clean_text(F.col("cap")).alias("capital_name"))
        caps = dedupe(caps, ["alpha_3", "capital_name"], log, DS, "country_capitals")
        write_iceberg(caps, "country_capitals", log, DS)

    # gini: {"2019": 33.3, ...} keyed by reporting year
    gini = explode_keyed(c, "c.economy.gini_coefficient")
    if gini is not None and "key" in gini.columns:
        gini = (gini.select("alpha_3",
                            F.col("key").cast("int").alias("year"),
                            F.col("value_json").cast("double").alias("gini"))
                    .filter("year IS NOT NULL AND gini IS NOT NULL"))
        gini = dedupe(gini, ["alpha_3", "year"], log, DS, "country_gini")
        write_iceberg(gini, "country_gini", log, DS)

    c.unpersist()