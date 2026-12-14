"""
Shared helpers for Step 4 (Bronze -> Silver cleaning).

Default mode is the DS 4300 Floci stack: run inside the `spark-iceberg` container, whose
spark-defaults.conf already wires Spark to Floci's S3 (s3a://) and Glue Iceberg catalog (`glue`).

  docker exec spark-iceberg spark-submit --driver-memory 4g /home/iceberg/transform/run_transform.py

Settings (environment variables, all optional except S3_BUCKET):

  S3_BUCKET       bucket your partner's Step 3 writes raw/ into         (required unless RAW_ROOT is set)
  RAW_ROOT        where the bronze layer lives       default: s3a://$S3_BUCKET/raw
  RAW_DATE        which raw/<dataset>/<date_loaded>/ folder to read      default: newest date folder per dataset
  NAMESPACE       Glue database for the cleaned tables                   default: silver
  NAMESPACE_LOCATION  S3 location for that database (Floci requires one) default: s3://$S3_BUCKET/$NAMESPACE
  WDI_DIR / HDI_DIR / COUNTRIES_DIR   dataset folder names under raw/   defaults: wdi / hdi / countries
  HDI_ENCODING    character set of the HDR csv        default: UTF-8
  CATALOG_TYPE    floci (default: use the container's preconfigured `glue` catalog)
                  hadoop | glue (configure Spark here, for running outside the class container)
  CATALOG         Spark catalog name                  default: glue (floci) / lake (others)
  WAREHOUSE       Iceberg warehouse, hadoop/glue modes only
"""
import os
import re
import unicodedata
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame, Window, functions as F, types as T

try:  # optional: load .env so settings stay out of the code
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


# --------------------------------------------------------------------------- config
def env(name, default=None):
    v = os.getenv(name)
    return v if v not in (None, "") else default


BUCKET = env("S3_BUCKET")
CATALOG_TYPE = env("CATALOG_TYPE", "floci").lower()
CATALOG = env("CATALOG", "glue" if CATALOG_TYPE == "floci" else "lake")
NAMESPACE = env("NAMESPACE", "silver")
NAMESPACE_LOCATION = env("NAMESPACE_LOCATION",
                         f"s3://{BUCKET}/{NAMESPACE}" if BUCKET else f"s3://warehouse/{NAMESPACE}")
RAW_ROOT = env("RAW_ROOT", f"s3a://{BUCKET}/raw" if BUCKET else None)
WAREHOUSE = env("WAREHOUSE", (f"s3://{BUCKET}/silver" if CATALOG_TYPE == "glue" else f"s3a://{BUCKET}/silver")
                if BUCKET else None)
RAW_DATE = env("RAW_DATE")
DATASET_DIRS = {
    "wdi": env("WDI_DIR", "wdi"),
    "hdi": env("HDI_DIR", "hdi"),
    "countries": env("COUNTRIES_DIR", "countries"),
}
HDI_ENCODING = env("HDI_ENCODING", "UTF-8")

ICEBERG_VERSION = "1.9.2"   # same as the class spark-iceberg image
SPARK_MINOR = "3.5"


def get_spark(app_name="step4-silver-cleaning") -> SparkSession:
    if not RAW_ROOT:
        raise SystemExit("Set S3_BUCKET (the bucket that holds raw/) or RAW_ROOT before running.")

    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", env("SHUFFLE_PARTITIONS", "16"))
         .config("spark.sql.adaptive.fetchShuffleBlocksInBatch", "false")          # avoids the batch-fetch path that crashed
         .config("spark.local.dir", "/tmp/spark"))  # 200 default is overkill locally

    if CATALOG_TYPE != "floci":
        # Outside the class container: configure Iceberg + S3 ourselves.
        if not WAREHOUSE:
            raise SystemExit("Set WAREHOUSE (or S3_BUCKET) for CATALOG_TYPE=hadoop/glue.")
        packages = [f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_MINOR}_2.12:{ICEBERG_VERSION}"]
        if "s3a://" in RAW_ROOT or "s3a://" in WAREHOUSE:
            packages.append("org.apache.hadoop:hadoop-aws:3.3.4")
        if CATALOG_TYPE == "glue":
            packages.append(f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}")
        cat = f"spark.sql.catalog.{CATALOG}"
        b = (b.config("spark.jars.packages", ",".join(packages))
              .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
              .config(cat, "org.apache.iceberg.spark.SparkCatalog")
              .config(f"{cat}.warehouse", WAREHOUSE)
              .config("spark.driver.memory", env("SPARK_DRIVER_MEMORY", "4g"))
              .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                      "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"))
        if env("AWS_ENDPOINT_URL"):
            b = (b.config("spark.hadoop.fs.s3a.endpoint", env("AWS_ENDPOINT_URL"))
                  .config("spark.hadoop.fs.s3a.path.style.access", "true"))
        if CATALOG_TYPE == "glue":
            b = (b.config(f"{cat}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
                  .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
        else:
            b = b.config(f"{cat}.type", "hadoop")

    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if CATALOG_TYPE == "floci":
        # Floci's Glue rejects CREATE TABLE in a database that has no LOCATION.
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE} LOCATION '{NAMESPACE_LOCATION}'")
    else:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    return spark


# --------------------------------------------------------------------------- bronze paths
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def raw_dir(spark: SparkSession, dataset: str) -> str:
    """Return raw/<dataset>/<date_loaded> -- RAW_DATE if set, otherwise the newest date folder."""
    base = f"{RAW_ROOT.rstrip('/')}/{DATASET_DIRS[dataset]}"
    if RAW_DATE:
        return f"{base}/{RAW_DATE}"
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(base)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        raise FileNotFoundError(f"No bronze folder at {base}")
    dates = sorted(s.getPath().getName() for s in fs.listStatus(path)
                   if s.isDirectory() and _DATE_RE.match(s.getPath().getName()))
    if not dates:
        raise FileNotFoundError(f"No YYYY-MM-DD folders under {base}")
    return f"{base}/{dates[-1]}"


def list_files(spark: SparkSession, folder: str) -> list:
    """Names of every file under folder (recursive), e.g. ['wdi.csv', 'manifest.json']."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(folder)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    it = fs.listFiles(path, True)
    names = []
    while it.hasNext():
        names.append(it.next().getPath().getName())
    return names


def first_match(names: list, patterns: list):
    """First file name matching any of the regex patterns (tried in order), or None."""
    for pat in patterns:
        for n in names:
            if re.fullmatch(pat, n, flags=re.IGNORECASE):
                return n
    return None


def read_raw_csv(spark, folder, file_glob, encoding="UTF-8") -> DataFrame:
    """Read every CSV matching file_glob anywhere under folder, all columns as strings.
    Types are set explicitly afterwards -- no inferSchema guessing."""
    return (spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)      # WDISeries definitions contain line breaks
            .option("escape", '"')
            .option("encoding", encoding)
            .option("recursiveFileLookup", True)
            .option("pathGlobFilter", file_glob)
            .csv(folder))


def read_raw_json(spark, folder, file_glob, multi_line=True) -> DataFrame:
    """multi_line=True for one JSON document per file (API pages); False for JSON Lines (.jsonl)."""
    return (spark.read
            .option("multiLine", multi_line)
            .option("recursiveFileLookup", True)
            .option("pathGlobFilter", file_glob)
            .json(folder))


# --------------------------------------------------------------------------- column helpers
def snake(name: str) -> str:
    name = name.replace("\ufeff", "").strip()
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
    return name


def tidy_columns(df: DataFrame) -> DataFrame:
    """snake_case headers, strip a UTF-8 BOM, drop the blank trailing column WDI files end with."""
    keep = [c for c in df.columns if not re.fullmatch(r"_c\d+", c) and c.strip()]
    return df.select([F.col(f"`{c}`").alias(snake(c)) for c in keep])


def pick(df: DataFrame, mapping: dict) -> list:
    """mapping = {source_col: (new_name, spark_type)}. Missing source columns become typed nulls,
    so a renamed/absent column in a future download doesn't crash the job."""
    out = []
    for src, (dst, typ) in mapping.items():
        c = F.col(f"`{src}`") if src in df.columns else F.lit(None)
        out.append(c.cast(typ).alias(dst))
    return out


def has_path(schema: T.StructType, path: str) -> bool:
    dt = schema
    for part in path.split("."):
        if not isinstance(dt, T.StructType) or part not in dt.fieldNames():
            return False
        dt = dt[part].dataType
    return True


def get_type(schema: T.StructType, path: str):
    dt = schema
    for part in path.split("."):
        dt = dt[part].dataType
    return dt


def safe_col(df: DataFrame, path: str, typ="string"):
    """Column at a dotted path (e.g. 'c.codes.alpha_3') cast to typ, or a typed null if absent."""
    return (F.col(path) if has_path(df.schema, path) else F.lit(None)).cast(typ)


def flatten_struct(df: DataFrame, col: str, prefix: str = "") -> list:
    """Every leaf of a struct column as its own column, named parent_child (arrays/maps -> JSON text)."""
    out = []

    def walk(dt, path, name):
        if isinstance(dt, T.StructType):
            for f in dt.fields:
                walk(f.dataType, f"{path}.`{f.name}`", f"{name}_{snake(f.name)}" if name else snake(f.name))
        elif isinstance(dt, (T.ArrayType, T.MapType)):
            out.append(F.to_json(F.expr(path)).alias(name))
        else:
            out.append(F.expr(path).alias(name))

    walk(get_type(df.schema, col), col, prefix)
    return out


# --------------------------------------------------------------------------- key / text normalisation
def _accent_table():
    """Build a one-to-one character map (é->e, ô->o, ç->c, ...) for Latin letters, using unicodedata.
    Native Spark translate() instead of a Python UDF: faster, and works on any cluster."""
    src, dst = [], []
    for code in range(0x00C0, 0x0250):
        ch = chr(code)
        base = "".join(b for b in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(b))
        if len(base) == 1 and base.isascii() and base != ch:
            src.append(ch)
            dst.append(base)
    return "".join(src), "".join(dst)


_ACCENT_SRC, _ACCENT_DST = _accent_table()
_MULTI = {"ß": "ss", "æ": "ae", "Æ": "AE", "œ": "oe", "Œ": "OE", "ø": "o", "Ø": "O", "đ": "d", "Đ": "D",
          "ł": "l", "Ł": "L", "ı": "i"}


def strip_accents(c):
    c = F.translate(c, _ACCENT_SRC, _ACCENT_DST)
    for k, v in _MULTI.items():
        c = F.regexp_replace(c, k, v)
    return c


def norm_code(c, width=None):
    """Join-key normalisation: trim, remove inner spaces, upper-case, optional zero-pad (ccn3 '4' -> '004')."""
    c = F.upper(F.regexp_replace(F.trim(c.cast("string")), r"\s+", ""))
    c = F.when(c == "", None).otherwise(c)
    if width:
        c = F.when(c.rlike(r"^\d+$"), F.lpad(c, width, "0")).otherwise(c)
    return c


def norm_name(c):
    """Accent-free, lower-case, single-spaced name ('Côte d’Ivoire' -> "cote d'ivoire") for name-based matching."""
    c = strip_accents(F.trim(c))
    c = F.regexp_replace(c, "[\u2018\u2019`]", "'")
    return F.lower(F.regexp_replace(c, r"\s+", " "))


def clean_text(c):
    c = F.trim(c.cast("string"))
    return F.when(c == "", None).otherwise(c)


ISO3 = r"^[A-Z]{3}$"


# --------------------------------------------------------------------------- dedup + run log
class CleaningLog:
    """Collects counts as the job runs; saved to the <namespace>.cleaning_log Iceberg table."""

    def __init__(self):
        self.run_ts = datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None)
        self.rows = []

    def add(self, dataset, table, check, count, note=""):
        self.rows.append((self.run_ts, dataset, table, check, int(count), note))
        print(f"  [{dataset}.{table}] {check}: {count:,} {('- ' + note) if note else ''}")

    def save(self, spark):
        schema = T.StructType([
            T.StructField("run_ts", T.TimestampType()), T.StructField("dataset", T.StringType()),
            T.StructField("table_name", T.StringType()), T.StructField("check_name", T.StringType()),
            T.StructField("row_count", T.LongType()), T.StructField("note", T.StringType())])
        name = f"{CATALOG}.{NAMESPACE}.cleaning_log"
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {name}
                      (run_ts timestamp, dataset string, table_name string, check_name string,
                       row_count bigint, note string) USING iceberg""")
        spark.createDataFrame(self.rows, schema).writeTo(name).append()


def dedupe(df: DataFrame, keys: list, log: CleaningLog, dataset: str, table: str, order_by=None) -> DataFrame:
    """Drop exact duplicate rows, then keep one row per key (order_by decides which), logging both counts."""
    before = df.count()
    exact = df.dropDuplicates()
    n_exact = exact.count()
    if order_by is None:
        order_by = [F.lit(1)]
    w = F.row_number().over(Window.partitionBy(*keys).orderBy(*order_by))
    out = exact.withColumn("_rn", w).filter("_rn = 1").drop("_rn")
    n_out = out.count()
    log.add(dataset, table, "rows_before_dedup", before)
    log.add(dataset, table, "exact_duplicates_removed", before - n_exact)
    log.add(dataset, table, "key_conflicts_removed", n_exact - n_out, f"key={','.join(keys)}")
    return out


def drop_null_keys(df, keys, log, dataset, table):
    cond = " OR ".join(f"{k} IS NULL" for k in keys)
    n_bad = df.filter(cond).count()
    log.add(dataset, table, "null_key_rows_removed", n_bad)
    return df.filter(f"NOT ({cond})")


def table_exists(spark, name):
    try:
        spark.table(name).limit(0).collect()
        return True
    except Exception:
        return False


def write_iceberg(df: DataFrame, table: str, log: CleaningLog, dataset: str):
    """Re-runnable write. First run creates the table; later runs replace its contents
    (overwritePartitions on an unpartitioned table swaps out every row, the same pattern as the
    class bronze_to_silver.py), so running the job twice never duplicates data."""
    name = f"{CATALOG}.{NAMESPACE}.{table}"
    if table_exists(df.sparkSession, name):
        df.writeTo(name).overwritePartitions()
    else:
        df.writeTo(name).using("iceberg").tableProperty("format-version", "2").create()
    log.add(dataset, table, "rows_written", df.sparkSession.table(name).count())