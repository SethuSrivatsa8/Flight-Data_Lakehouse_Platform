"""Build BI-ready Gold Delta marts from Silver tables.

Gold marts are full-overwrite because they are fully derivable from Silver and
small enough to refresh atomically for dashboard consumption.
"""

import os
import sys
import json
import time
import uuid
import logging
import traceback
import argparse
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from dotenv import load_dotenv

# Bootstrap: env + logging BEFORE any Spark import
load_dotenv()

logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger("opensky_gold")
if not any(isinstance(h, logging.StreamHandler) for h in logger.handlers):
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-7s | gold | %(message)s"
    ))
    logger.addHandler(_h)
logger.setLevel(logging.INFO)
logger.propagate = False

os.environ["JAVA_HOME"]             = os.getenv("JAVA_HOME", "")
os.environ["SPARK_HOME"]            = os.getenv("SPARK_HOME", "")
os.environ["PYSPARK_PYTHON"]        = os.getenv("PYSPARK_PYTHON", sys.executable)
os.environ["PYSPARK_DRIVER_PYTHON"] = os.getenv("PYSPARK_DRIVER_PYTHON", sys.executable)

_SPARK_HOME = os.getenv("SPARK_HOME", r"C:\Spark\spark-4.0.1-bin-hadoop3")
sys.path.insert(0, os.path.join(_SPARK_HOME, "python", "lib", "pyspark.zip"))
sys.path.insert(0, os.path.join(_SPARK_HOME, "python", "lib", "py4j-0.10.9.9-src.zip"))

# Spark / Delta imports  late, after env vars are set
try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType, LongType, DoubleType,
        BooleanType, TimestampType, DateType,
    )
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
except ImportError as exc:
    logger.error(
        "Cannot import PySpark or delta-spark: %s\n"
        "Fix: pip install delta-spark==4.0.0rc1\n"
        "     Ensure pyspark version matches your delta-spark.", exc
    )
    sys.exit(1)

try:
    import boto3
except ImportError:
    logger.error("boto3 is required.  Fix: pip install boto3")
    sys.exit(1)



# Runtime helpers

def _env_bool(name: str, default: bool = False) -> bool:
    """Read a boolean environment variable safely."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def _safe_num_partitions(df: DataFrame) -> str:
    """
    Best-effort partition count for diagnostics.

    Important: df.rdd.getNumPartitions() can be surprisingly expensive for Delta/S3A
    because it forces Spark to build the physical plan and enumerate files. For normal
    Gold runs we keep this OFF and log "not_logged". Enable only for one diagnostic run:

        set GOLD_LOG_PARTITIONS=true
    """
    if not _env_bool("GOLD_LOG_PARTITIONS", False):
        return "not_logged"
    try:
        return str(int(df.rdd.getNumPartitions()))
    except Exception:
        return "unknown"


def _date_filter_label(date_filter: Optional[Tuple[Optional[str], str]]) -> str:
    if not date_filter:
        return "ALL"
    start, end = date_filter
    return f"{start or 'ALL'}..{end}"


def _with_gold_timestamp(df: DataFrame, processed_at: datetime) -> DataFrame:
    """Use one UTC timestamp literal consistently across all Gold marts."""
    return df.withColumn(
        "gold_refreshed_at",
        F.lit(processed_at.isoformat()).cast(TimestampType()),
    )

# S3 bucket management

def _ensure_s3_bucket(s3_client, bucket_name: str) -> None:
    """Create `bucket_name` in MinIO if it does not already exist."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        logger.info("Bucket verified: %s", bucket_name)
    except Exception:
        try:
            s3_client.create_bucket(Bucket=bucket_name)
            logger.info("Bucket created: %s", bucket_name)
        except Exception as exc:
            logger.warning(
                "Could not verify/create bucket '%s': %s. "
                "Proceeding  MinIO will create it on first write.",
                bucket_name, exc,
            )


def _build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url          = os.getenv("MINIO_ENDPOINT",   "http://localhost:9001"),
        aws_access_key_id     = os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key = os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name           = "ap-south-1",
    )


def _parse_s3a_uri(uri: str) -> Tuple[str, str]:
    """Parse s3a://bucket/prefix into (bucket, prefix)."""
    if not uri.startswith("s3a://"):
        raise ValueError(f"Expected s3a:// URI, got: {uri}")
    rest = uri[len("s3a://"):]
    if "/" not in rest:
        return rest, ""
    bucket, prefix = rest.split("/", 1)
    return bucket, prefix.rstrip("/")


# SparkSession

def build_spark_session(cfg: dict) -> SparkSession:
    """
    Gold SparkSession  identical to Silver's but named 'opensky_gold_transform'.
    Local mode with Delta Lake + S3A (MinIO).
    Gold tables are small so shuffle.partitions=4 is correct.
    """
    pkgs     = cfg["spark_packages"]
    packages = ",".join([pkgs["delta"], pkgs["hadoop_aws"], pkgs["aws_sdk"]])

    minio_endpoint = os.getenv("MINIO_ENDPOINT",           "http://localhost:9001")
    minio_key      = os.getenv("MINIO_ACCESS_KEY",         "minioadmin")
    minio_secret   = os.getenv("MINIO_SECRET_KEY",         "minioadmin")
    driver_host    = os.getenv("SPARK_DRIVER_HOST",         "127.0.0.1")
    driver_bind    = os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1")
    os.environ.setdefault("HADOOP_USER_NAME", "hadoop")
    os.environ["HADOOP_TMP_DIR"] = "C:\\tmp"
    os.environ["TMP"] = "C:\\tmp"
    os.environ["TEMP"] = "C:\\tmp"

    os.environ.setdefault("HADOOP_USER_NAME", "hadoop")

    spark = (
        SparkSession.builder
        .appName("opensky_gold_transform")
        .master("local[*]")
        .config("spark.jars.packages", packages)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.shuffle.partitions",  os.getenv("GOLD_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.adaptive.enabled",    "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.hadoop.fs.s3a.endpoint",               minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key",             minio_key)
        .config("spark.hadoop.fs.s3a.secret.key",             minio_secret)
        .config("spark.hadoop.fs.s3a.path.style.access",      "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.driver.host",        driver_host)
        .config("spark.driver.bindAddress", driver_bind)
        .config("spark.local.ip",           driver_host)
        .config("spark.python.worker.faulthandler.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # Gold reads large Silver tables but writes tiny Gold marts.
        # Reduce log noise from Spark internals  Gold logs are all INFO level.
        .config("spark.local.dir", "C:\\tmp")
        .config("spark.hadoop.fs.s3a.buffer.dir", "C:\\tmp")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "array")
        .config("spark.hadoop.hadoop.tmp.dir", "C:\\tmp")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    logger.info("SparkSession ready | Spark %s", spark.version)
    return spark


# Shared write helper

def _write_gold_table(
        df:          DataFrame,
        path:        str,
        table_name:  str,
        partition_col: Optional[str] = None,
        target_partitions: Optional[int] = None,
) -> int:
    """
    Write a Gold mart table as Delta with full overwrite.

    Optimization note:
      The earlier version did df.count() and then df.write.save(path).
      In Spark that can recompute the full mart plan twice. This version
      persists the final Gold DataFrame, materializes it once for row-count
      logging, writes from the persisted result, and then unpersists it.

    WHY overwrite not MERGE for Gold:
      Gold tables are aggregations over Silver. Full overwrite is simpler,
      safer, idempotent, and avoids partial aggregate state bugs.
    """
    table_t0 = time.time()
    persist_level_name = os.getenv("GOLD_WRITE_PERSIST_LEVEL", "MEMORY_AND_DISK")
    persist_level = getattr(StorageLevel, persist_level_name, StorageLevel.MEMORY_AND_DISK)

    persisted: Optional[DataFrame] = None
    try:
        if target_partitions and target_partitions > 0:
            df = df.coalesce(int(target_partitions))

        input_partitions = _safe_num_partitions(df)
        logger.info(
            "Gold write prepare | table=%-30s | partitions=%s | target_partitions=%s | path=%s",
            table_name, input_partitions, target_partitions or "default", path,
                                          )

        persisted = df.persist(persist_level)

        materialize_t0 = time.time()
        n = persisted.count()
        materialize_dur = time.time() - materialize_t0
        logger.info(
            "Gold materialized | table=%-30s | rows=%-8d | partitions=%s | %.1fs",
            table_name, n, input_partitions, materialize_dur,
        )

        if n == 0:
            logger.info(
                "Gold write skipped | table=%-30s | 0 rows after transformation",
                table_name,
            )
            return 0

        writer = (
            persisted.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("mergeSchema",     "true")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact",   "true")
        )
        if partition_col and partition_col in persisted.columns:
            writer = writer.partitionBy(partition_col)

        write_t0 = time.time()
        writer.save(path)
        write_dur = time.time() - write_t0

        logger.info(
            "Gold written     | table=%-30s | rows=%-8d | partition_col=%s | write=%.1fs | total=%.1fs",
            table_name, n, partition_col or "NONE", write_dur, time.time() - table_t0,
                           )
        return n
    finally:
        if persisted is not None:
            try:
                persisted.unpersist(blocking=False)
                logger.info("Gold cache released | table=%s", table_name)
            except Exception as exc:
                logger.warning("Gold cache release failed | table=%s | %s", table_name, exc)

def _read_silver(
        spark:      SparkSession,
        path:       str,
        table_name: str,
        date_filter: Optional[Tuple[Optional[str], str]] = None,
        date_col:   str = "flight_date",
) -> Optional[DataFrame]:
    """
    Legacy direct Silver reader retained for compatibility.

    The optimized orchestrator uses GoldInputCache below so repeated Silver
    tables are loaded and materialized once per run.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        logger.info(
            "Silver table not ready: %s (%s) | skipping dependent Gold mart",
            table_name, path,
        )
        return None

    df = spark.read.format("delta").load(path)

    if date_filter and date_col in df.columns:
        start, end = date_filter
        if start:
            df = df.filter(F.col(date_col) >= F.lit(start).cast(DateType()))
        df = df.filter(F.col(date_col) <= F.lit(end).cast(DateType()))

    if df.limit(1).count() == 0:
        logger.info(
            "Silver table empty after date filter: %s | filter=%s | skipping dependent Gold mart",
            table_name, _date_filter_label(date_filter),
        )
        return None

    return df


class GoldInputCache:
    """
    Run-scoped Silver input cache.

    Important fix versus the previous corrected version:
      - Do NOT count every Silver input by default.
      - Do NOT run limit(1).count() by default.
      - Cache is lazy: Spark materializes the cached input only when a mart action
        actually needs it.

    Why this matters:
      In the previous optimized run, daily_airport_summary spent ~54s only in the
      "Silver ready" input count before the mart even started writing. That made
      the optimization look almost the same as the original run.

    Defaults are now performance-safe:
      GOLD_CACHE_INPUTS=true
      GOLD_INPUT_COUNTS=false
      GOLD_VALIDATE_NON_EMPTY_INPUTS=false

    For one diagnostic run, you can temporarily enable:
      GOLD_INPUT_COUNTS=true
    """

    def __init__(self, spark: SparkSession, cfg: Dict[str, Any], run_id: str):
        self.spark = spark
        self.cfg = cfg
        self.run_id = run_id

        # Lazy cache by default. This avoids repeated Silver scans but does not
        # trigger an extra action merely for logging.
        self.enabled = _env_bool("GOLD_CACHE_INPUTS", True)

        # Keep OFF by default. Input counts are useful for one diagnostic run,
        # but they are expensive because every count is a Spark action.
        self.count_inputs = _env_bool("GOLD_INPUT_COUNTS", False)

        # Keep OFF by default. Empty inputs are naturally handled when the final
        # Gold DataFrame is materialized. Enabling this adds extra Spark actions.
        self.validate_non_empty = _env_bool("GOLD_VALIDATE_NON_EMPTY_INPUTS", False)

        self.persist_level_name = os.getenv("GOLD_INPUT_PERSIST_LEVEL", "MEMORY_AND_DISK")
        self.persist_level = getattr(StorageLevel, self.persist_level_name, StorageLevel.MEMORY_AND_DISK)

        self._cache: Dict[Tuple[str, str, str], Optional[DataFrame]] = {}
        self._row_counts: Dict[Tuple[str, str, str], Optional[int]] = {}
        self._paths: Dict[Tuple[str, str, str], Optional[str]] = {}

    def read(
            self,
            table_key: str,
            table_name: Optional[str] = None,
            date_filter: Optional[Tuple[Optional[str], str]] = None,
            date_col: str = "flight_date",
    ) -> Optional[DataFrame]:
        table_name = table_name or table_key
        path = self.cfg["silver"].get(table_key)
        filter_label = _date_filter_label(date_filter)
        cache_key = (table_key, filter_label, date_col)

        if cache_key in self._cache:
            rows = self._row_counts.get(cache_key)
            logger.info(
                "Silver cache hit  | table=%-24s | filter=%-21s | rows=%s",
                table_name,
                filter_label,
                rows if rows is not None else "not_counted",
            )
            return self._cache[cache_key]

        if not path:
            logger.warning("Silver path missing in config | table=%s", table_name)
            self._cache[cache_key] = None
            self._row_counts[cache_key] = None
            self._paths[cache_key] = None
            return None

        t0 = time.time()

        # Avoid DeltaTable.isDeltaTable() by default. On local Spark + S3A/MinIO,
        # that metadata check can add avoidable listing overhead for every input.
        # In a stable pipeline the table should exist because Silver succeeded.
        # Enable this only for a diagnostic/safety run:
        #   set GOLD_VALIDATE_DELTA_INPUTS=true
        if _env_bool("GOLD_VALIDATE_DELTA_INPUTS", False):
            try:
                is_delta = DeltaTable.isDeltaTable(self.spark, path)
            except Exception as exc:
                logger.warning(
                    "Silver Delta validation failed | table=%s | path=%s | %s",
                    table_name, path, exc,
                )
                is_delta = False

            if not is_delta:
                logger.info(
                    "Silver table not ready | table=%-24s | path=%s | skipping dependent mart",
                    table_name, path,
                )
                self._cache[cache_key] = None
                self._row_counts[cache_key] = None
                self._paths[cache_key] = path
                return None

        try:
            df = self.spark.read.format("delta").load(path)
        except Exception as exc:
            logger.warning(
                "Silver read failed | table=%-24s | path=%s | filter=%s | %s",
                table_name, path, filter_label, exc,
            )
            self._cache[cache_key] = None
            self._row_counts[cache_key] = None
            self._paths[cache_key] = path
            return None

        source_partitions = _safe_num_partitions(df)

        if date_filter and date_col in df.columns:
            start, end = date_filter
            if start:
                df = df.filter(F.col(date_col) >= F.lit(start).cast(DateType()))
            df = df.filter(F.col(date_col) <= F.lit(end).cast(DateType()))
        elif date_filter and date_col not in df.columns:
            logger.warning(
                "Date filter ignored | table=%s | missing_col=%s | filter=%s",
                table_name, date_col, filter_label,
            )

        rows: Optional[int] = None
        action_label = "metadata_only"

        if self.enabled:
            df = df.persist(self.persist_level)
            action_label = "lazy_cache"

        if self.count_inputs:
            # Expensive. Use only for one diagnostic run.
            action_t0 = time.time()
            rows = df.count()
            action_label = f"counted:{time.time() - action_t0:.1f}s"
            if rows == 0:
                logger.info(
                    "Silver table empty | table=%-24s | filter=%-21s | action=%s | %.1fs",
                    table_name, filter_label, action_label, time.time() - t0,
                                                            )
                if self.enabled:
                    df.unpersist(blocking=False)
                self._cache[cache_key] = None
                self._row_counts[cache_key] = 0
                self._paths[cache_key] = path
                return None

        elif self.validate_non_empty:
            # Optional safety check. Disabled by default to avoid extra jobs.
            action_t0 = time.time()
            has_row = df.limit(1).count() > 0
            action_label = f"validated_non_empty:{time.time() - action_t0:.1f}s"
            if not has_row:
                logger.info(
                    "Silver table empty | table=%-24s | filter=%-21s | action=%s | %.1fs",
                    table_name, filter_label, action_label, time.time() - t0,
                                                            )
                if self.enabled:
                    df.unpersist(blocking=False)
                self._cache[cache_key] = None
                self._row_counts[cache_key] = 0
                self._paths[cache_key] = path
                return None

        self._cache[cache_key] = df
        self._row_counts[cache_key] = rows
        self._paths[cache_key] = path

        logger.info(
            "Silver ready      | table=%-24s | filter=%-21s | rows=%-11s | src_partitions=%s | cache=%s | action=%s | %.1fs",
            table_name,
            filter_label,
            rows if rows is not None else "not_counted",
            source_partitions,
            self.enabled,
            action_label,
            time.time() - t0,
            )
        return df

    def release_all(self) -> None:
        released = 0
        for key, df in list(self._cache.items()):
            if df is None:
                continue
            try:
                df.unpersist(blocking=False)
                released += 1
            except Exception as exc:
                logger.warning("Silver cache release failed | key=%s | %s", key, exc)
        logger.info("Silver cache released | datasets=%d", released)



# Gold Mart 1# Gold Mart 1  mart_airport_performance
# Source: silver.daily_airport_summary (already aggregated daily, very fast read)
#         silver.flight_routes (for unique_routes per airport)
# Grain:  one row per airport, ALL TIME
# Pattern: full overwrite  small table (~50 rows for 6 airports)

def build_mart_airport_performance(
        inputs:         GoldInputCache,
        cfg:            Dict[str, Any],
        date_filter:    Optional[Tuple[Optional[str], str]],
        processed_at:   datetime,
) -> int:
    """
    silver.daily_airport_summary + silver.flight_routes
     gold/mart_airport_performance

    Computes all-time performance KPIs per airport:
      - Volume: total movements, arrivals, departures
      - Uniqueness: distinct aircraft, distinct routes
      - Efficiency: avg_daily_movements, busiest single day
      - Patterns: most common hour, avg duration, % callsign known
      - Meta: first/last seen, active days, rank by total volume

    Rank uses DENSE_RANK so tied airports share the same rank.
    Interview point: "dense_rank vs rank: dense_rank has no gaps for ties.
    rank() skips numbers (1,1,3). dense_rank gives (1,1,2). For leaderboards,
    dense_rank is almost always the right choice."
    """
    logger.info(" mart_airport_performance ")
    t0 = time.time()

    das_df = inputs.read("daily_airport_summary", "daily_airport_summary", date_filter)
    if das_df is None:
        return 0

    routes_df = inputs.read("flight_routes", "flight_routes", date_filter=None)

    #  Core aggregation from daily_airport_summary
    agg = (
        das_df
        .groupBy("airport")
        .agg(
            F.sum("total_movements").alias("total_movements"),
            F.sum("total_arrivals").alias("total_arrivals"),
            F.sum("total_departures").alias("total_departures"),
            F.sum("unique_aircraft").alias("total_unique_aircraft_days"),  # sum of daily uniques
            F.countDistinct("flight_date").alias("active_days"),
            F.avg("total_movements").alias("avg_daily_movements_raw"),
            F.min("flight_date").alias("first_seen_date"),
            F.max("flight_date").alias("last_seen_date"),
            F.avg("avg_flight_duration_min").alias("avg_flight_duration_min_raw"),
            F.avg("pct_with_callsign").alias("pct_with_callsign"),
        )
        .withColumn("avg_daily_movements",
                    F.round(F.col("avg_daily_movements_raw"), 2))
        .withColumn("avg_flight_duration_min",
                    F.round(F.col("avg_flight_duration_min_raw"), 2))
        .drop("avg_daily_movements_raw", "avg_flight_duration_min_raw",
              "total_unique_aircraft_days")
    )

    #  Busiest single day per airport
    # Window: for each airport, find the date with max movements
    win_busiest = Window.partitionBy("airport").orderBy(
        F.col("total_movements").desc(),
        F.col("flight_date").asc(),
    )
    busiest_day = (
        das_df
        .withColumn("_rn", F.row_number().over(win_busiest))
        .filter(F.col("_rn") == 1)
        .select(
            "airport",
            F.col("flight_date").alias("busiest_single_day"),
            F.col("total_movements").alias("busiest_day_movements"),
        )
    )

    #  Most common hour per airport (historical mode of busiest_hour_utc)
    # daily_airport_summary has busiest_hour_utc per day. We find the hour
    # that appears most frequently across all days = the historically busiest hour.
    hourly_mode = (
        das_df
        .filter(F.col("busiest_hour_utc").isNotNull())
        .groupBy("airport", "busiest_hour_utc")
        .agg(F.count("*").alias("_freq"))
    )
    win_mode = Window.partitionBy("airport").orderBy(
        F.col("_freq").desc(),
        F.col("busiest_hour_utc").asc(),
    )
    most_common_hour = (
        hourly_mode
        .withColumn("_rn", F.row_number().over(win_mode))
        .filter(F.col("_rn") == 1)
        .select(
            "airport",
            F.col("busiest_hour_utc").alias("most_common_hour_utc"),
        )
    )

    #  Unique routes per airport from flight_routes
    # Count routes where this airport appears as departure OR arrival
    if routes_df is not None:
        dep_routes = (
            routes_df
            .groupBy(F.col("departure_airport").alias("airport"))
            .agg(F.count("*").alias("dep_routes"))
        )
        arr_routes = (
            routes_df
            .groupBy(F.col("arrival_airport").alias("airport"))
            .agg(F.count("*").alias("arr_routes"))
        )
        unique_routes = (
            dep_routes
            .join(arr_routes, on="airport", how="full")
            .select(
                "airport",
                (F.coalesce(F.col("dep_routes"), F.lit(0)) +
                 F.coalesce(F.col("arr_routes"), F.lit(0)))
                .alias("unique_routes"),
                )
        )
        agg = agg.join(unique_routes, on="airport", how="left")
    else:
        agg = agg.withColumn("unique_routes", F.lit(None).cast(LongType()))

    #  Join all enrichments
    result = (
        agg
        .join(busiest_day,      on="airport", how="left")
        .join(most_common_hour, on="airport", how="left")
    )

    #  Airport rank by total movements (dense_rank  no gaps for ties)
    # dense_rank: if two airports tie at rank 1, the next airport is rank 2.
    # rank():      if two airports tie at rank 1, the next airport is rank 3.
    # For a leaderboard, dense_rank is almost always what you want.
    win_rank = Window.partitionBy(F.lit(1)).orderBy(F.col("total_movements").desc())
    result = (
        result
        .withColumn("airport_rank", F.dense_rank().over(win_rank))
        .transform(lambda _df: _with_gold_timestamp(_df, processed_at))
        .withColumn("pct_with_callsign",
                    F.round(F.col("pct_with_callsign"), 2))
    )

    n = _write_gold_table(
        result,
        cfg["gold"]["mart_airport_performance"],
        "mart_airport_performance",
        target_partitions=1,
    )
    logger.info("mart_airport_performance | airports=%d | %.1fs", n, time.time() - t0)
    return n


# Gold Mart 2  mart_daily_operations
# Source: silver.daily_airport_summary (one row per airport per day  aggregate to network level)
#         silver.flight_routes (for daily unique routes)
# Grain:  one row per date, ALL AIRPORTS COMBINED
# Pattern: full overwrite, partitioned by flight_date for large date ranges

def build_mart_daily_operations(
        inputs:         GoldInputCache,
        cfg:            Dict[str, Any],
        date_filter:    Optional[Tuple[Optional[str], str]],
        processed_at:   datetime,
) -> int:
    """
    silver.daily_airport_summary  gold/mart_daily_operations

    Network-level daily view: for each date, aggregate across ALL airports.
    The "most active airport" uses the same window-rank-1 pattern as elsewhere.
    Day-over-day % change uses LAG() window function over flight_date.

    Key interval function used: LAG()

    LAG(value, 1) OVER (ORDER BY flight_date) looks back 1 row.
    This is how you compute period-over-period changes without self-joins:
      dod_pct = (today - yesterday) / yesterday * 100
    For the first date in the dataset, LAG returns NULL  dod_pct is NULL.
    """
    logger.info(" mart_daily_operations ")
    t0 = time.time()

    das_df = inputs.read("daily_airport_summary", "daily_airport_summary", date_filter)
    if das_df is None:
        return 0

    #  Network-wide daily aggregation
    daily = (
        das_df
        .groupBy("flight_date")
        .agg(
            F.sum("total_movements").alias("total_movements"),
            F.sum("total_arrivals").alias("total_arrivals"),
            F.sum("total_departures").alias("total_departures"),
            F.sum("unique_aircraft").alias("unique_aircraft"),
            F.countDistinct("airport").alias("unique_airports"),
            F.avg("avg_flight_duration_min").alias("avg_flight_duration_min_raw"),
            F.avg("pct_with_callsign").alias("pct_with_callsign"),
        )
        .withColumn("avg_flight_duration_min",
                    F.round(F.col("avg_flight_duration_min_raw"), 2))
        .withColumn("pct_with_callsign",
                    F.round(F.col("pct_with_callsign"), 2))
        .drop("avg_flight_duration_min_raw")
    )

    #  Most active airport per day
    win_most_active = Window.partitionBy("flight_date").orderBy(
        F.col("total_movements").desc(),
        F.col("airport").asc(),
    )
    most_active = (
        das_df
        .withColumn("_rn", F.row_number().over(win_most_active))
        .filter(F.col("_rn") == 1)
        .select(
            "flight_date",
            F.col("airport").alias("most_active_airport"),
            F.col("total_movements").alias("most_active_airport_movements"),
        )
    )

    #  Unique routes per day from silver.flights
    flights_df = inputs.read("flights", "flights", date_filter)
    if flights_df is not None:
        daily_routes = (
            flights_df
            .filter(F.col("estDepartureAirport").isNotNull())
            .filter(F.col("estArrivalAirport").isNotNull())
            .filter(F.col("estDepartureAirport") != F.col("estArrivalAirport"))
            .groupBy("flight_date")
            .agg(
                F.countDistinct("estDepartureAirport", "estArrivalAirport")
                .alias("unique_routes"),
                )
        )
        # Longest average route per day
        daily_longest_route = (
            flights_df
            .filter(F.col("estDepartureAirport").isNotNull())
            .filter(F.col("estArrivalAirport").isNotNull())
            .filter(F.col("flight_duration_min").isNotNull())
            .groupBy("flight_date", "estDepartureAirport", "estArrivalAirport")
            .agg(F.avg("flight_duration_min").alias("route_avg_dur"))
        )
        win_longest = Window.partitionBy("flight_date").orderBy(
            F.col("route_avg_dur").desc(),
            F.col("estDepartureAirport").asc(),
            F.col("estArrivalAirport").asc(),
        )
        longest = (
            daily_longest_route
            .withColumn("_rn", F.row_number().over(win_longest))
            .filter(F.col("_rn") == 1)
            .select(
                "flight_date",
                F.concat_ws(" → ",
                            F.col("estDepartureAirport"),
                            F.col("estArrivalAirport")
                            ).alias("longest_avg_route"),
            )
        )
        daily = (
            daily
            .join(daily_routes, on="flight_date", how="left")
            .join(longest,      on="flight_date", how="left")
        )
    else:
        daily = (
            daily
            .withColumn("unique_routes",    F.lit(None).cast(LongType()))
            .withColumn("longest_avg_route", F.lit(None).cast(StringType()))
        )

    #  Day-over-day % change in total_movements using LAG()
    # LAG(n, 1) looks back 1 row ordered by flight_date.
    # dod = (today - yesterday) / yesterday * 100
    # NULL for the first date (no prior row to compare against).
    win_lag = Window.partitionBy(F.lit(1)).orderBy("flight_date")
    daily = (
        daily
        .withColumn(
            "prev_day_movements",
            F.lag(F.col("total_movements"), 1).over(win_lag)
        )
        .withColumn(
            "dod_movements_change_pct",
            F.when(
                F.col("prev_day_movements").isNotNull() &
                (F.col("prev_day_movements") > 0),
                F.round(
                    (F.col("total_movements") - F.col("prev_day_movements"))
                    / F.col("prev_day_movements") * 100.0,
                    2
                )
            ).otherwise(F.lit(None).cast(DoubleType()))
        )
        .drop("prev_day_movements")
    )

    #  Join most active airport
    result = (
        daily
        .join(most_active, on="flight_date", how="left")
        .transform(lambda _df: _with_gold_timestamp(_df, processed_at))
    )

    n = _write_gold_table(
        result,
        cfg["gold"]["mart_daily_operations"],
        "mart_daily_operations",
        # Daily Gold has only tens/hundreds of rows in this project. Partitioning
        # by flight_date creates one tiny directory/file per day and slows MinIO
        # commits. Enable only if this mart grows large.
        partition_col="flight_date" if _env_bool("GOLD_PARTITION_DAILY", False) else None,
        target_partitions=1,
    )
    logger.info("mart_daily_operations | days=%d | %.1fs", n, time.time() - t0)
    return n


# Gold Mart 3  mart_route_ranking
# Source: silver.flight_routes (already cumulative all-time route stats)
# Grain:  one row per (departure_airport, arrival_airport)
# Pattern: full overwrite  routes table is already small
# Dashboard: "Top Routes"  ranked table, bar chart

def build_mart_route_ranking(
        inputs:         GoldInputCache,
        cfg:            Dict[str, Any],
        processed_at:   datetime,
        top_n:          int = 100,
        date_filter:    Optional[Tuple[Optional[str], str]] = None,
) -> int:
    """
    silver.flight_routes  gold/mart_route_ranking

    Enriches silver.flight_routes with:
      - route display string: "DEPARTUREARRIVAL"
      - route_rank by flight_count (dense_rank)
      - is_top_10 flag
      - min/max duration from silver.flights

    top_n: only keep the top N routes by flight_count in Gold.
    Default 100  enough for any dashboard while keeping Gold tiny.

    Note on min/max duration:

    silver.flight_routes only has avg_duration_min (running average).
    To get min/max, we join back to silver.flights and compute them.
    This is a slightly more expensive join but produces richer Gold data.
    """
    logger.info(" mart_route_ranking ")
    t0 = time.time()

    routes_df = inputs.read("flight_routes", "flight_routes", date_filter=None)
    if routes_df is None:
        return 0

    # Rank by flight_count and keep top N.
    #
    # Previous corrected version used dense_rank <= top_n. With many ties, that
    # can accidentally keep thousands of routes (your latest run wrote 3,373
    # rows even though top_n=100). Default is now strict top-N using row_number.
    #
    # If you intentionally want "top N ranks including ties", set:
    #   GOLD_ROUTE_STRICT_TOP_N=false
    strict_top_n = _env_bool("GOLD_ROUTE_STRICT_TOP_N", True)
    rank_order = [
        F.col("flight_count").desc(),
        F.col("departure_airport").asc(),
        F.col("arrival_airport").asc(),
    ]
    win_rank = Window.partitionBy(F.lit(1)).orderBy(*rank_order)

    if strict_top_n:
        ranked = routes_df.withColumn("route_rank", F.row_number().over(win_rank))
        rank_mode = "row_number_strict"
    else:
        ranked = routes_df.withColumn("route_rank", F.dense_rank().over(win_rank))
        rank_mode = "dense_rank_with_ties"

    ranked = (
        ranked
        .filter(F.col("route_rank") <= F.lit(top_n))
        .withColumn("route",
                    F.concat_ws(" → ",
                                F.col("departure_airport"),
                                F.col("arrival_airport")))
        .withColumn("is_top_10", F.col("route_rank") <= F.lit(10))
    )

    logger.info(
        "Route ranking mode | mode=%s | top_n=%d",
        rank_mode, top_n,
    )

    #  Join min/max duration from silver.flights
    # Reuse the same date-filtered flights cache used by daily/aircraft marts.
    # The previous v2 code read flights twice with two cache keys:
    #   flights | ALL..end_date
    #   flights | ALL
    # For this project Gold is date-bounded by cfg.end_date, so route min/max
    # should respect the same end_date and reuse the cached flights DataFrame.
    flights_df = inputs.read("flights", "flights", date_filter=date_filter)
    if flights_df is not None:
        # Compute min/max duration only for the final top-N routes.
        # v2 grouped the entire flights table by every route and only then joined
        # to top-N, which is wasted work when Gold keeps just 100 routes.
        top_route_keys = ranked.select("departure_airport", "arrival_airport").distinct()

        flights_for_top_routes = (
            flights_df
            .filter(F.col("estDepartureAirport").isNotNull())
            .filter(F.col("estArrivalAirport").isNotNull())
            .filter(F.col("flight_duration_min").isNotNull())
            # Exclude unrealistic durations (< 5 min = likely data error)
            .filter(F.col("flight_duration_min") >= 5.0)
            .select(
                F.col("estDepartureAirport").alias("departure_airport"),
                F.col("estArrivalAirport").alias("arrival_airport"),
                F.col("flight_duration_min"),
            )
            .join(
                F.broadcast(top_route_keys),
                on=["departure_airport", "arrival_airport"],
                how="inner",
            )
        )

        route_extremes = (
            flights_for_top_routes
            .groupBy("departure_airport", "arrival_airport")
            .agg(
                F.round(F.min("flight_duration_min"), 2).alias("min_duration_min"),
                F.round(F.max("flight_duration_min"), 2).alias("max_duration_min"),
            )
        )

        ranked = ranked.join(
            route_extremes,
            on=["departure_airport", "arrival_airport"],
            how="left",
        )
    else:
        ranked = (
            ranked
            .withColumn("min_duration_min", F.lit(None).cast(DoubleType()))
            .withColumn("max_duration_min", F.lit(None).cast(DoubleType()))
        )

    result = (
        ranked
        .transform(lambda _df: _with_gold_timestamp(_df, processed_at))
        # Drop Silver lineage columns not needed in Gold
        .drop("silver_processed_at")
    )

    n = _write_gold_table(
        result,
        cfg["gold"]["mart_route_ranking"],
        "mart_route_ranking",
        target_partitions=1,
    )
    logger.info("mart_route_ranking | routes=%d | top_n=%d | %.1fs", n, top_n, time.time() - t0)
    return n


# Gold Mart 4  mart_aircraft_activity
# Source: silver.flights (for flight stats)
#         silver.aircraft_scd2 (for current callsign/country + change count)
# Grain:  one row per icao24
# Pattern: full overwrite  one row per known aircraft

def build_mart_aircraft_activity(
        inputs:         GoldInputCache,
        cfg:            Dict[str, Any],
        date_filter:    Optional[Tuple[Optional[str], str]],
        processed_at:   datetime,
) -> int:
    """
    silver.flights + silver.aircraft_scd2  gold/mart_aircraft_activity

    Joins flight history with identity history to produce a per-aircraft
    lifetime profile: how much has it flown, where has it been, who operates it.

    Key concepts demonstrated:

     Reading from SCD2: filter is_current=True to get the current identity.
     Count of SCD2 versions = number of times callsign/country changed.
     most_common_departure/arrival: mode over all flights (window rank on count).
     total_flight_hours: sum(duration_min) / 60  simple unit conversion.
    """
    logger.info(" mart_aircraft_activity ")
    t0 = time.time()

    flights_df = inputs.read("flights", "flights", date_filter)
    if flights_df is None:
        return 0

    #  Per-aircraft flight statistics
    flight_stats = (
        flights_df
        .groupBy("icao24")
        .agg(
            F.count("*").alias("total_flights"),
            F.countDistinct("estDepartureAirport", "estArrivalAirport")
            .alias("unique_routes"),
            (F.countDistinct("estDepartureAirport") +
             F.countDistinct("estArrivalAirport"))
            .alias("unique_airports_raw"),
            F.round(F.sum("flight_duration_min") / 60.0, 2)
            .alias("total_flight_hours"),
            F.round(F.avg("flight_duration_min"), 2)
            .alias("avg_flight_duration_min"),
            F.min("flight_date").alias("first_seen_date"),
            F.max("flight_date").alias("last_seen_date"),
            F.countDistinct("flight_date").alias("active_days"),
            )
        # unique_airports is approximate (departure + arrival double-counts airports
        # that appear in both roles)  use countDistinct on a union for exactness
        .drop("unique_airports_raw")
    )

    # Exact unique airports: union of departure + arrival airports per aircraft
    dep_airports = (
        flights_df
        .filter(F.col("estDepartureAirport").isNotNull())
        .select("icao24", F.col("estDepartureAirport").alias("airport"))
    )
    arr_airports = (
        flights_df
        .filter(F.col("estArrivalAirport").isNotNull())
        .select("icao24", F.col("estArrivalAirport").alias("airport"))
    )
    unique_airports = (
        dep_airports.union(arr_airports)
        .groupBy("icao24")
        .agg(F.countDistinct("airport").alias("unique_airports"))
    )
    flight_stats = flight_stats.join(unique_airports, on="icao24", how="left")

    #  Most common departure airport per aircraft
    dep_counts = (
        flights_df
        .filter(F.col("estDepartureAirport").isNotNull())
        .groupBy("icao24", "estDepartureAirport")
        .agg(F.count("*").alias("_dep_count"))
    )
    win_dep = Window.partitionBy("icao24").orderBy(
        F.col("_dep_count").desc(),
        F.col("estDepartureAirport").asc(),
    )
    most_common_dep = (
        dep_counts
        .withColumn("_rn", F.row_number().over(win_dep))
        .filter(F.col("_rn") == 1)
        .select("icao24",
                F.col("estDepartureAirport").alias("most_common_departure"))
    )

    #  Most common arrival airport per aircraft
    arr_counts = (
        flights_df
        .filter(F.col("estArrivalAirport").isNotNull())
        .groupBy("icao24", "estArrivalAirport")
        .agg(F.count("*").alias("_arr_count"))
    )
    win_arr = Window.partitionBy("icao24").orderBy(
        F.col("_arr_count").desc(),
        F.col("estArrivalAirport").asc(),
    )
    most_common_arr = (
        arr_counts
        .withColumn("_rn", F.row_number().over(win_arr))
        .filter(F.col("_rn") == 1)
        .select("icao24",
                F.col("estArrivalAirport").alias("most_common_arrival"))
    )

    #  Current identity from SCD2
    scd2_df = inputs.read("aircraft_scd2", "aircraft_scd2", date_filter=None)
    if scd2_df is not None:
        current_identity = (
            scd2_df
            .filter(F.col("is_current") == True)        # noqa: E712
            .select(
                "icao24",
                F.col("callsign").alias("current_callsign"),
                F.col("origin_country").alias("current_country"),
            )
        )
        # Count of SCD2 versions = how many times identity changed
        version_counts = (
            scd2_df
            .groupBy("icao24")
            .agg(F.count("*").alias("callsign_changes"))
        )
    else:
        current_identity = None
        version_counts   = None

    #  Join everything together
    result = (
        flight_stats
        .join(most_common_dep, on="icao24", how="left")
        .join(most_common_arr, on="icao24", how="left")
    )
    if current_identity is not None:
        result = result.join(current_identity, on="icao24", how="left")
    else:
        result = (result
                  .withColumn("current_callsign", F.lit(None).cast(StringType()))
                  .withColumn("current_country",  F.lit(None).cast(StringType())))
    if version_counts is not None:
        result = result.join(version_counts, on="icao24", how="left")
    else:
        result = result.withColumn("callsign_changes", F.lit(0).cast(LongType()))

    result = result.transform(lambda _df: _with_gold_timestamp(_df, processed_at))

    n = _write_gold_table(
        result,
        cfg["gold"]["mart_aircraft_activity"],
        "mart_aircraft_activity",
        target_partitions=int(os.getenv("GOLD_AIRCRAFT_OUTPUT_PARTITIONS", "2")),
    )
    logger.info("mart_aircraft_activity | aircraft=%d | %.1fs", n, time.time() - t0)
    return n


# Gold Mart 5  mart_hourly_patterns
# Source: silver.airport_traffic (has first_seen_ts  hour extraction)
# Grain:  one row per (airport, hour_of_day 0-23)
# Pattern: full overwrite  50 airports - 24 hours = ~1,200 rows
# Dashboard: "When is the airport busiest?"  heatmap (airport - hour)

def build_mart_hourly_patterns(
        inputs:         GoldInputCache,
        cfg:            Dict[str, Any],
        date_filter:    Optional[Tuple[Optional[str], str]],
        processed_at:   datetime,
) -> int:
    """
    silver.airport_traffic  gold/mart_hourly_patterns

    For each (airport, hour_of_day), computes:
      avg_movements:     average movements per day at this hour
      avg_arrivals:      average arrivals
      avg_departures:    average departures
      peak_movements:    the highest single-day count at this hour ever
      sample_days:       how many days contributed to the averages
      pct_of_daily_total: this hour's share of the full day's movements

    The "% of daily total" column is computed as:
      hour_count / sum_over_all_hours_for_this_airport
    This uses a window SUM to avoid a separate aggregation join.

    Interview point: "Window aggregates can replace self-joins. Instead of:
      SELECT a.airport, a.hour, a.movements / b.total
      FROM hourly a JOIN daily_total b ON a.airport = b.airport
    You write:
      SUM(movements) OVER (PARTITION BY airport)
    One scan, no join."
    """
    logger.info(" mart_hourly_patterns ")
    t0 = time.time()

    at_df = inputs.read("airport_traffic", "airport_traffic", date_filter)
    if at_df is None:
        return 0

    #  Extract hour from first_seen_ts
    with_hour = (
        at_df
        .filter(F.col("first_seen_ts").isNotNull())
        .withColumn("hour_utc", F.hour(F.col("first_seen_ts")))
    )

    #  Daily counts per (airport, date, hour)
    # First aggregate to daily level so we can take averages across days
    daily_hourly = (
        with_hour
        .groupBy("airport", "flight_date", "hour_utc")
        .agg(
            F.count("*").alias("movements"),
            F.sum(F.when(F.col("direction") == "arrival",   1).otherwise(0))
            .alias("arrivals"),
            F.sum(F.when(F.col("direction") == "departure", 1).otherwise(0))
            .alias("departures"),
            )
    )

    #  Average across all days per (airport, hour)
    hourly_avg = (
        daily_hourly
        .groupBy("airport", "hour_utc")
        .agg(
            F.round(F.avg("movements"),   2).alias("avg_movements"),
            F.round(F.avg("arrivals"),    2).alias("avg_arrivals"),
            F.round(F.avg("departures"),  2).alias("avg_departures"),
            F.max("movements")             .alias("peak_movements"),
            F.countDistinct("flight_date") .alias("sample_days"),
        )
    )

    #  % of daily total using window SUM (no self-join needed)
    # This is the interview-worthy technique: window aggregate avoids a join.
    win_daily_total = Window.partitionBy("airport")
    result = (
        hourly_avg
        .withColumn(
            "total_avg_daily_movements",
            F.sum(F.col("avg_movements")).over(win_daily_total),
        )
        .withColumn(
            "pct_of_daily_total",
            F.when(
                F.col("total_avg_daily_movements") > 0,
                F.round(
                    F.col("avg_movements") / F.col("total_avg_daily_movements") * 100.0,
                    2
                )
            ).otherwise(F.lit(0.0))
        )
        .drop("total_avg_daily_movements")
        .transform(lambda _df: _with_gold_timestamp(_df, processed_at))
    )

    n = _write_gold_table(
        result,
        cfg["gold"]["mart_hourly_patterns"],
        "mart_hourly_patterns",
        target_partitions=1,
    )
    logger.info("mart_hourly_patterns | rows=%d | %.1fs", n, time.time() - t0)
    return n


# Gold Audit Writer

class GoldAuditWriter:
    """
    Records Gold transformation outcomes per mart.
    Flushes to: gold/_audit/dt=YYYY-MM-DD/run_id=UUID/events.ndjson

    Same NDJSON shape as Bronze + Silver audit  cross-layer DuckDB queries:
      SELECT * FROM 's3://gold/_audit/**/*.ndjson'
      UNION ALL SELECT * FROM 's3://silver/_audit/**/*.ndjson'
      UNION ALL SELECT * FROM 's3://bronze/_audit/**/*.ndjson'
    ORDER BY recorded_at
    """

    def __init__(self, run_id: str):
        self._run_id  = run_id
        self._events: List[Dict] = []

    def record(
            self,
            mart:         str,
            status:       str,
            rows_written: int   = 0,
            duration_sec: float = 0.0,
            error:        str   = "",
    ) -> None:
        self._events.append({
            "run_id":       self._run_id,
            "layer":        "gold",
            "mart":         mart,
            "status":       status,
            "rows_written": rows_written,
            "duration_sec": round(duration_sec, 3),
            "error":        error,
            "recorded_at":  datetime.now(timezone.utc).isoformat(),
        })

    def flush(self, spark: SparkSession, audit_base_path: str, s3_client=None) -> None:
        if not self._events:
            return
        # Use today's date for Gold audit  Gold is always run for "now"
        # (it's a full refresh from all Silver history, not partition-specific).
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        ndjson = "\n".join(json.dumps(e) for e in self._events) + "\n"

        # Spark writing one tiny audit file to S3A/MinIO was costing ~11s in v2
        # because it still starts a Spark write job and uses FileOutputCommitter.
        # For five small audit records, boto3 put_object is the right tool.
        if not _env_bool("GOLD_AUDIT_VIA_SPARK", False) and s3_client is not None:
            bucket, prefix = _parse_s3a_uri(audit_base_path)
            key = f"{prefix}/dt={dt_str}/run_id={self._run_id}/events.ndjson" if prefix else f"dt={dt_str}/run_id={self._run_id}/events.ndjson"
            s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=ndjson.encode("utf-8"),
                ContentType="application/x-ndjson",
            )
            logger.info(
                "Gold audit flushed | mode=boto3 | events=%d | path=s3a://%s/%s",
                len(self._events), bucket, key,
            )
            return

        (
            spark.createDataFrame([(ndjson,)], schema="value string")
            .coalesce(1)
            .write.mode("overwrite")
            .text(f"{audit_base_path}/dt={dt_str}/run_id={self._run_id}")
        )
        logger.info(
            "Gold audit flushed | mode=spark | events=%d | path=%s/dt=%s/run_id=%s",
            len(self._events), audit_base_path, dt_str, self._run_id,
        )

    def print_summary(self) -> None:
        if not self._events:
            return
        logger.info("")
        logger.info("  GOLD TRANSFORMATION SUMMARY")
        logger.info(
            "  %-30s  %-10s  %8s  %8s",
            "MART", "STATUS", "ROWS", "TIME",
        )
        logger.info("  " + "-" * 62)
        for e in self._events:
            logger.info(
                "  %-30s  %-10s  %8d  %7.1fs",
                e["mart"], e["status"],
                e["rows_written"], e["duration_sec"],
            )
        logger.info("")


# Orchestrator

def transform_gold(
        cfg:    Dict[str, Any],
        top_n_routes: int = 100,
) -> None:
    """
    Full Gold transformation entry point.

    Runs all 5 mart builds in dependency order.
    Errors in one mart do NOT stop the others (continue-on-error).
    Every mart is a full overwrite  idempotent by design.

    Backfill pattern:
      Gold is always a full refresh from all Silver history.
      There is no "backfill" concept for Gold  just re-run it.
      Pass `_existing_spark` in cfg to reuse a SparkSession.
    """
    run_id       = str(uuid.uuid4())
    run_start    = time.time()
    processed_at = datetime.now(timezone.utc)

    buckets       = cfg.get("buckets", {})
    silver_bucket = buckets.get("silver", os.getenv("MINIO_BUCKET_SILVER", "silver"))
    gold_bucket   = buckets.get("gold",   os.getenv("MINIO_BUCKET_GOLD",   "gold"))

    logger.info("=" * 65)
    logger.info("Gold Transform START | run_id=%s", run_id)
    logger.info("Date filter : start=%s  end=%s",
                cfg.get("start_date") or "ALL", cfg.get("end_date"))
    logger.info("Buckets     : silver=%s  gold=%s", silver_bucket, gold_bucket)
    logger.info("=" * 65)

    _own_spark = "_existing_spark" not in cfg
    spark      = cfg["_existing_spark"] if not _own_spark else build_spark_session(cfg)
    if not _own_spark:
        logger.info("Reusing SparkSession")

    s3_client = _build_s3_client()
    _ensure_s3_bucket(s3_client, gold_bucket)

    # Build date_filter tuple for _read_silver calls
    start = cfg.get("start_date")   # None = all history
    end   = cfg.get("end_date")
    date_filter: Optional[Tuple[Optional[str], str]] = (start, end) if end else None

    inputs = GoldInputCache(spark, cfg, run_id)
    logger.info(
        "Gold optimization flags | cache_inputs=%s | input_counts=%s | validate_inputs=%s | validate_delta=%s | log_partitions=%s | input_persist=%s | write_persist=%s | shuffle_partitions=%s | route_strict_top_n=%s | partition_daily=%s | audit_via_spark=%s",
        inputs.enabled,
        inputs.count_inputs,
        inputs.validate_non_empty,
        _env_bool("GOLD_VALIDATE_DELTA_INPUTS", False),
        _env_bool("GOLD_LOG_PARTITIONS", False),
        inputs.persist_level_name,
        os.getenv("GOLD_WRITE_PERSIST_LEVEL", "MEMORY_AND_DISK"),
        os.getenv("GOLD_SHUFFLE_PARTITIONS", "4"),
        _env_bool("GOLD_ROUTE_STRICT_TOP_N", True),
        _env_bool("GOLD_PARTITION_DAILY", False),
        _env_bool("GOLD_AUDIT_VIA_SPARK", False),
    )

    audit  = GoldAuditWriter(run_id)
    errors = 0

    # Mart build order: independent marts first, then any that depend on others.
    # All 5 are independent (each reads different Silver tables) so order is
    # by logical dependency of the dashboard narrative:
    #   1. Airport performance (fundamental KPIs)
    #   2. Daily operations    (trend over time)

    mart_specs = [
        ("mart_airport_performance",
         lambda: build_mart_airport_performance(inputs, cfg, date_filter, processed_at)),
        ("mart_daily_operations",
         lambda: build_mart_daily_operations(inputs, cfg, date_filter, processed_at)),
        ("mart_route_ranking",
         lambda: build_mart_route_ranking(
             inputs, cfg, processed_at, top_n=top_n_routes, date_filter=date_filter
         )),
        ("mart_aircraft_activity",
         lambda: build_mart_aircraft_activity(inputs, cfg, date_filter, processed_at)),
        ("mart_hourly_patterns",
         lambda: build_mart_hourly_patterns(inputs, cfg, date_filter, processed_at)),
    ]

    for mart_name, mart_fn in mart_specs:
        t0 = time.time()
        try:
            n      = mart_fn()
            dur    = time.time() - t0
            status = "success" if n > 0 else "skipped"
            icon   = "" if status == "success" else ""
            logger.info("%s %-30s | %s | rows=%-6d | %.1fs",
                        icon, mart_name, status, n, dur)
            audit.record(mart=mart_name, status=status,
                         rows_written=n, duration_sec=dur)
        except Exception as exc:
            dur     = time.time() - t0
            errors += 1
            logger.error("- %-30s | FAILED: %s", mart_name, exc, exc_info=True)
            audit.record(mart=mart_name, status="failed",
                         duration_sec=dur, error=str(exc)[:500])

    audit.print_summary()

    try:
        audit.flush(spark, cfg["gold"]["audit"], s3_client=s3_client)
    except Exception:
        logger.warning("Gold audit flush failed (non-fatal):\n%s", traceback.format_exc())

    try:
        inputs.release_all()
    except Exception as exc:
        logger.warning("Silver input cache release failed (non-fatal): %s", exc)

    run_dur = time.time() - run_start
    logger.info(
        "=== Gold Transform COMPLETE | errors=%d | run_id=%s | %.1fs ===",
        errors, run_id, run_dur,
    )

    if _own_spark:
        spark.stop()

    if errors > 0:
        logger.error("%d mart(s) failed. Check logs above.", errors)
        sys.exit(1)


# CLI

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OpenSky Gold Transformation (Silver  Delta Lake Marts)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
EXAMPLES
  # Full refresh from all Silver history (default):
  python gold_transform.py

  # Read only a specific Silver date range:
  python gold_transform.py --start-date 2026-02-01 --end-date 2026-02-28

  # Customise route ranking depth:
  python gold_transform.py --top-n-routes 50

GOLD MARTS PRODUCED
  gold/mart_airport_performance   all-time KPIs per airport (leaderboard)
  gold/mart_daily_operations      network-wide daily summary (trend chart)
  gold/mart_route_ranking         top routes with rank (route explorer)
  gold/mart_aircraft_activity     per-aircraft lifetime stats (fleet view)
  gold/mart_hourly_patterns       hourly movement patterns (heatmap)

IMPORTANT ORDER
  1. python ingest.py                  (or backfill.py for historical)
  2. python silver_transform.py        (or silver_backfill.py)
  3. python gold_transform.py          <- you are here

WHY re-run Gold after every Silver run?
  Gold is a full overwrite derived entirely from Silver.
  Every Silver run potentially adds or updates data across all dates.
  Gold must be refreshed to reflect the latest Silver state.
  Gold runs in minutes (it reads small Silver aggregation tables).

PREREQUISITES
  pip install delta-spark==4.0.0rc1 boto3 python-dotenv
  .env: JAVA_HOME, SPARK_HOME, PYSPARK_PYTHON, PYSPARK_DRIVER_PYTHON,
        MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
        MINIO_BUCKET_SILVER=silver, MINIO_BUCKET_GOLD=gold

  OPTIONAL GOLD OPTIMIZATION FLAGS
        GOLD_CACHE_INPUTS=true              lazily cache shared Silver inputs once per run
        GOLD_INPUT_COUNTS=false             keep false normally; true only for one diagnostic run
        GOLD_VALIDATE_NON_EMPTY_INPUTS=false keep false normally; true adds limit(1).count checks
        GOLD_INPUT_PERSIST_LEVEL=MEMORY_AND_DISK
        GOLD_WRITE_PERSIST_LEVEL=MEMORY_AND_DISK
        GOLD_SHUFFLE_PARTITIONS=4
        GOLD_ROUTE_STRICT_TOP_N=true        strict top-N routes instead of dense-rank ties
        """,
    )
    parser.add_argument("--start-date",   metavar="YYYY-MM-DD", default=None,
                        help="Earliest Silver date to include (default: all history)")
    parser.add_argument("--end-date",     metavar="YYYY-MM-DD", default=None,
                        help="Latest Silver date to include (default: yesterday)")
    parser.add_argument("--top-n-routes", type=int, default=100,
                        help="Number of top routes to include in mart_route_ranking (default: 100)")
    args = parser.parse_args()

    from gold_config import build_gold_config
    cfg = build_gold_config(
        start_date=args.start_date,
        end_date=args.end_date,
    )

    logger.info("Gold config loaded | date_filter: %s  %s",
                cfg["start_date"] or "ALL", cfg["end_date"])
    transform_gold(cfg, top_n_routes=args.top_n_routes)
