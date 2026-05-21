"""Transform Bronze data into Silver Delta tables.

Handles S3 path enumeration, sentinel validation, schema alignment, data-quality
rejects, deduplication, SCD tables, Delta MERGE upserts, optional maintenance,
and audit output.
"""

import os
import sys
import json
import time
import uuid
import logging
import statistics
import traceback
import argparse
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from dotenv import load_dotenv

# Bootstrap: env + logging BEFORE any Spark import
load_dotenv()

logging.basicConfig(level=logging.WARNING)

_CURRENT_RUN_ID = "-"


class _RunIdFilter(logging.Filter):
    """Inject the active Silver run_id into every log record."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.run_id = _CURRENT_RUN_ID
        return True


logger = logging.getLogger("opensky_silver")
_run_id_filter = _RunIdFilter()
if not any(isinstance(h, logging.StreamHandler) for h in logger.handlers):
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-7s | silver | run=%(run_id)s | %(message)s"
    ))
    _h.addFilter(_run_id_filter)
    logger.addHandler(_h)
else:
    for _h in logger.handlers:
        _h.addFilter(_run_id_filter)
logger.setLevel(logging.INFO)
logger.propagate = False

# Global profiling control (default = False for daily runs)
# Set SILVER_PROFILE_ENABLED=true in .env only when you explicitly want deep diagnostics.
# FIX: profiling-disabled mode is now truly lightweight  intermediate PROFILE calls
# no longer trigger a hidden df.count() unless the caller explicitly requests it.
PROFILE_ENABLED = os.getenv("SILVER_PROFILE_ENABLED", "false").lower() in ("true", "1", "yes")
logger.info("Profiling enabled: %s  (set SILVER_PROFILE_ENABLED=true in .env only for deep diagnostics)", PROFILE_ENABLED)

# Deep PROFILE rows are expensive because each one scans the DataFrame to compute
# per-partition skew. Keep the feature available, but sample it by default so a
# daily run still prints the metrics at least once without paying for every stage.
PROFILE_SAMPLE_LIMIT = int(os.getenv(
    "SILVER_PROFILE_SAMPLE_LIMIT",
    "100" if PROFILE_ENABLED else "0",
))
_PROFILE_FULL_EMITTED = 0
logger.info("Profile sample limit: %d full PROFILE row(s) per run", PROFILE_SAMPLE_LIMIT)

# Global Delta maintenance control (default = False for daily runs)
# FIX: OPTIMIZE / ZORDER / VACUUM are now disabled by default in the daily Silver
# pipeline. Run them in a separate maintenance job, or enable explicitly via .env.
MAINTENANCE_ENABLED = os.getenv("SILVER_MAINTENANCE_ENABLED", "false").lower() in ("true", "1", "yes")
logger.info("Delta maintenance enabled: %s  (set SILVER_MAINTENANCE_ENABLED=true only for maintenance runs)", MAINTENANCE_ENABLED)
os.environ["JAVA_HOME"]             = os.getenv("JAVA_HOME", "")
os.environ["SPARK_HOME"]            = os.getenv("SPARK_HOME", "")
os.environ["PYSPARK_PYTHON"]        = os.getenv("PYSPARK_PYTHON", sys.executable)
os.environ["PYSPARK_DRIVER_PYTHON"] = os.getenv("PYSPARK_DRIVER_PYTHON", sys.executable)

_SPARK_HOME = os.getenv("SPARK_HOME", r"C:\Spark\spark-4.0.1-bin-hadoop3")
sys.path.insert(0, os.path.join(_SPARK_HOME, "python", "lib", "pyspark.zip"))
sys.path.insert(0, os.path.join(_SPARK_HOME, "python", "lib", "py4j-0.10.9.9-src.zip"))

# Spark / Delta imports  late, after env vars are set
try:
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType, LongType, DoubleType,
        BooleanType, TimestampType, DateType,
    )
    from delta.tables import DeltaTable
except ImportError as exc:
    logger.error(
        "Cannot import PySpark or delta-spark: %s\n"
        "Fix: pip install delta-spark==4.0.0rc1\n"
        "     Ensure pyspark version matches your delta-spark.", exc
    )
    sys.exit(1)

try:
    import boto3
    from botocore.exceptions import ClientError as _BotoClientError
except ImportError:
    logger.error("boto3 is required.  Fix: pip install boto3")
    sys.exit(1)


# OPT-1  profile_stage()
# Combined profiling function merging both approaches:
#    Per-partition record distribution  (1 Spark job via mapPartitionsWithIndex)
#    Catalyst plan size estimate        (0 jobs  Java optimizer estimate)
#    Spark statusTracker UI metrics     (0 jobs  reads completed stage metadata)

def profile_stage(
        df:             DataFrame,
        stage_name:     str,
        partition_date: str,
        extra:          Optional[Dict[str, Any]] = None,
        compute_count_when_disabled: bool = False,
) -> Dict[str, Any]:
    """
    Emit a structured diagnostic log line for any DataFrame at any pipeline stage.

    Returns a metrics dict  callers can use total_records to avoid a second
    .count() call:
        metrics = profile_stage(silver_df, "state_vectors/before_merge", dt)
        clean_count = metrics["total_records"]   # free  already computed here

    Spark jobs fired: exactly 1 (mapPartitionsWithIndex).
    All other metrics (plan size, statusTracker) are free Java API calls.

    Logged fields

    rows           total record count
    parts          number of partitions
    max_part       records in the largest partition (skew detector)
    min_part       records in the smallest partition
    p25/p50/p75    partition size percentiles (distribution shape)
    skew           max_part / mean_part  (>3 = actionable skew)
    plan_mb        Catalyst optimizer size estimate in MB (logical, not physical)
    tasks          task count from most-recently-completed Spark stage
    gc_ms          total GC time from most-recently-completed stage
    shuf_read_kb   shuffle read bytes from most-recently-completed stage
    shuf_write_kb  shuffle write bytes from most-recently-completed stage
    elapsed_s      wall time spent inside profile_stage itself
    """
    global _PROFILE_FULL_EMITTED

    t0 = time.time()
    full_profile_allowed = (
            PROFILE_ENABLED and
            (PROFILE_SAMPLE_LIMIT <= 0 or _PROFILE_FULL_EMITTED < PROFILE_SAMPLE_LIMIT)
    )

    # NEW: PROFILE_ENABLED support (added as requested)
    # Fast-path when profiling is disabled globally via .env.
    # FIX: do NOT trigger a hidden full df.count() for intermediate stages.
    # Only count when the caller explicitly requests it for a business boundary
    # (for example: final clean_count before MERGE, or an emptiness check).
    if not full_profile_allowed:
        total = df.count() if compute_count_when_disabled else -1
        metrics = {
            "stage":          stage_name,
            "partition_date": partition_date,
            "total_records":  total,
            "profile_skipped": True,      # added as requested
        }
        if total >= 0:
            logger.info(
                "METRIC | %-38s | dt=%-10s | rows=%7d | profile=sampled_off",
                stage_name, partition_date, total
            )
        if extra:
            metrics.update(extra)
        return metrics

    _PROFILE_FULL_EMITTED += 1

    #  Partition count: free, no job
    num_partitions = df.rdd.getNumPartitions()

    #  Per-partition record count: 1 job
    # mapPartitionsWithIndex iterates each partition in one pass.
    # This gives us total AND the full distribution in a single scan.
    partition_counts: List[int] = [0] * num_partitions
    raw = df.rdd.mapPartitionsWithIndex(
        lambda idx, it: [(idx, sum(1 for _ in it))]
    ).collect()
    for idx, cnt in raw:
        partition_counts[idx] = cnt

    total     = sum(partition_counts)
    counts    = partition_counts if partition_counts else [0]
    max_p     = max(counts)
    min_p     = min(counts)
    mean_p    = total / num_partitions if num_partitions > 0 else 0
    skew      = round(max_p / mean_p, 2) if mean_p > 0 else 0.0

    # Percentiles  statistics.quantiles needs 2 values
    if len(counts) >= 2:
        p25 = int(statistics.quantiles(counts, n=4)[0])
        p50 = int(statistics.median(counts))
        p75 = int(statistics.quantiles(counts, n=4)[2])
    else:
        p25 = p50 = p75 = counts[0] if counts else 0

    #  Catalyst plan size estimate: 0 jobs
    # queryExecution().optimizedPlan().stats().sizeInBytes() is the optimizer's
    # logical estimate  it can be wildly off for complex plans but it's free
    # and gives a useful order-of-magnitude for "is this big or tiny?"
    plan_mb = 0.0
    try:
        size_bytes = df._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()
        plan_mb    = round(int(size_bytes) / (1024 * 1024), 3)
    except Exception:
        pass   # silently skip if Java bridge unavailable

    #  Spark statusTracker: 0 jobs  reads completed stage metadata
    # statusTracker gives us the metrics from the most recently completed stages.
    # These are the actual task-level numbers that appear in the Spark UI:
    # task count, GC time, shuffle read/write. Since we can't isolate which
    # stage belongs to which DataFrame (especially in local mode with 600+ jobs),
    tasks         = "N/A"
    gc_ms         = 0
    shuf_read_kb  = 0
    shuf_write_kb = 0
    try:
        sc         = df.sparkSession.sparkContext
        tracker    = sc.statusTracker()
        job_ids    = tracker.getJobIds()

        # FIX for tasks=N/A: prioritize the most recent job (the one we just triggered)
        # This makes the statusTracker correctly capture the mapPartitions job.
        recent_stage_ids: List[int] = []
        if job_ids:
            latest_job = job_ids[-1]                     # <-- FIX added here
            ji = tracker.getJobInfo(latest_job)
            if ji is not None:
                recent_stage_ids.extend(ji.stageIds())   # prioritize current job first

        for jid in reversed(job_ids[-5:]):
            ji = tracker.getJobInfo(jid)
            if ji is not None:
                recent_stage_ids.extend(ji.stageIds())

        total_tasks   = 0
        total_gc      = 0
        total_sr      = 0
        total_sw      = 0
        stages_found  = 0
        for sid in recent_stage_ids:
            si = tracker.getStageInfo(sid)
            if si is None:
                continue
            stages_found  += 1
            num_tasks_attr = getattr(si, "numTasks", 0)
            total_tasks += num_tasks_attr() if callable(num_tasks_attr) else (num_tasks_attr or 0)

            gc_attr = getattr(si, "totalGCTime", 0)
            total_gc += gc_attr() if callable(gc_attr) else (gc_attr or 0)

            sr_attr = getattr(si, "shuffleReadBytes", 0)
            total_sr += sr_attr() if callable(sr_attr) else (sr_attr or 0)

            sw_attr = getattr(si, "shuffleWriteBytes", 0)
            total_sw += sw_attr() if callable(sw_attr) else (sw_attr or 0)

        if stages_found > 0:
            tasks         = total_tasks
            gc_ms         = total_gc
            shuf_read_kb  = total_sr // 1024
            shuf_write_kb = total_sw // 1024
    except Exception:
        pass   # statusTracker is best-effort

    elapsed = round(time.time() - t0, 2)

    #  Build metrics dict
    metrics: Dict[str, Any] = {
        "stage":          stage_name,
        "partition_date": partition_date,
        "total_records":  total,
        "num_partitions": num_partitions,
        "max_partition":  max_p,
        "min_partition":  min_p,
        "p25_partition":  p25,
        "p50_partition":  p50,
        "p75_partition":  p75,
        "skew_ratio":     skew,
        "plan_size_mb":   plan_mb,
        "ui_tasks":       tasks,
        "ui_gc_ms":       gc_ms,
        "ui_shuffle_read_kb":  shuf_read_kb,
        "ui_shuffle_write_kb": shuf_write_kb,
        "profile_elapsed_s":   elapsed,
    }
    if extra:
        metrics.update(extra)

    #  Log: one dense structured line
    # Format mirrors Spark UI columns so you can cross-reference easily.
    skew_flag = "  SKEW" if skew >= 3.0 else ""
    empty_flag = "  EMPTY" if total == 0 else ""

    logger.info(
        "PROFILE | %-38s | dt=%-10s | "
        "rows=%7d | parts=%2d | "
        "max=%6d min=%5d p50=%6d | skew=%.1fx%s | "
        "plan%6.2fMB | tasks=%-5s | gc=%4dms | "
        "shuf_r=%5dKB shuf_w=%5dKB | profile=%.2fs%s",
        stage_name, partition_date,
        total, num_partitions,
        max_p, min_p, p50, skew, skew_flag,
        plan_mb, str(tasks), gc_ms,
        shuf_read_kb, shuf_write_kb,
        elapsed, empty_flag,
    )

    #  Extra annotations on separate lines
    if extra:
        for k, v in extra.items():
            logger.info("     %s: %s", k, v)

    return metrics

# OPT-4  Dynamic shuffle partition helper

# Thresholds and corresponding shuffle partition counts.
# Rule: target ~2 0005 000 rows per shuffle partition.
# local[*] mode: more partitions = more task overhead, not more parallelism.
_SHUFFLE_STEPS = [
    (5_000,   4),
    (50_000,  8),
    (500_000, 16),
]
_SHUFFLE_DEFAULT = 16
_SHUFFLE_BASELINE = 8   # restored after each table


def _set_shuffle_partitions(spark: SparkSession, row_count: int) -> int:
    """
    Set spark.sql.shuffle.partitions based on row_count.
    Returns the value that was set so callers can log it.

    Call AFTER input_count is known (from profile_stage).
    Call _restore_shuffle_partitions() after the table is done.
    """
    target = _SHUFFLE_DEFAULT
    for threshold, parts in _SHUFFLE_STEPS:
        if row_count < threshold:
            target = parts
            break
    spark.conf.set("spark.sql.shuffle.partitions", str(target))
    logger.info("shuffle.partitions  %d  (row_count=%d)", target, row_count)
    return target


def _restore_shuffle_partitions(spark: SparkSession) -> None:
    """Restore baseline after each table so global state is predictable."""
    spark.conf.set("spark.sql.shuffle.partitions", str(_SHUFFLE_BASELINE))


# OPT-7  Coalesce helper

def _coalesce_partitions(row_count: int) -> int:
    """
    Target partition count for coalesce() after Bronze read.
    Goal: ~2 000 rows per partition, minimum 2.

    coalesce() (not repartition())  avoids a full shuffle.
    It can only reduce partitions, never increase them.
    """
    if row_count <= 0:
        return 2
    target = max(2, row_count // 2_000)
    return min(target, 16)   # cap at 16 for local mode


# S3 bucket management

def _ensure_s3_bucket(s3_client, bucket_name: str) -> None:
    """
    Create `bucket_name` in MinIO if it does not already exist.
    Non-fatal: if creation fails, logs a warning and continues.
    """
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
                "Proceeding  MinIO will create it on first write if auto-create is enabled.",
                bucket_name, exc,
            )


# SparkSession

def build_spark_session(cfg: dict) -> SparkSession:
    """
    Local SparkSession with Delta Lake + S3A (MinIO).

    Notable configs:
      spark.sql.shuffle.partitions=8    overridden dynamically per table via
                                        _set_shuffle_partitions()  this is the baseline
      spark.sql.adaptive.enabled=true   AQE reduces skew / unnecessary shuffles
      spark.memory.offHeap.enabled      off-heap for large sort buffers
      spark.serializer=Kryo             faster task serialization (less deserialization lag)
    """
    pkgs     = cfg["spark_packages"]
    packages = ",".join([pkgs["delta"], pkgs["hadoop_aws"], pkgs["aws_sdk"]])

    minio_endpoint = os.getenv("MINIO_ENDPOINT",           "http://localhost:9001")
    minio_key      = os.getenv("MINIO_ACCESS_KEY",         "minioadmin")
    minio_secret   = os.getenv("MINIO_SECRET_KEY",         "minioadmin")
    driver_host    = os.getenv("SPARK_DRIVER_HOST",         "127.0.0.1")
    driver_bind    = os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1")

    # os.environ.setdefault("HADOOP_USER_NAME", "hadoop")
    # os.environ["HADOOP_TMP_DIR"] = "C:\\tmp"
    # os.environ["TMP"]  = "C:\\tmp"
    # os.environ["TEMP"] = "C:\\tmp"
    # spark = (


    os.environ.setdefault("HADOOP_USER_NAME", "hadoop")
    os.environ["HADOOP_TMP_DIR"] = "C:\\tmp"
    os.environ["TMP"]  = "C:\\tmp"
    os.environ["TEMP"] = "C:\\tmp"

    spark = (
        SparkSession.builder
        .appName("opensky_silver_transform")
        .master("local[*]")
        #  Delta Lake
        .config("spark.jars.packages", packages)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        #  Shuffle baseline (overridden per-table by _set_shuffle_partitions)
        .config("spark.sql.shuffle.partitions", str(_SHUFFLE_BASELINE))
        #  AQE
        .config("spark.sql.adaptive.enabled",                       "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled",    "true")
        .config("spark.sql.adaptive.skewJoin.enabled",              "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor","5")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes",  "64MB")
        #  Memory & execution
        .config("spark.driver.memory",          "6g")
        .config("spark.executor.memory",        "6g")
        .config("spark.memory.offHeap.enabled", "true")
        .config("spark.memory.offHeap.size",    "3g")
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer")
        #  S3A / MinIO
        .config("spark.hadoop.fs.s3a.endpoint",               minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key",             minio_key)
        .config("spark.hadoop.fs.s3a.secret.key",             minio_secret)
        .config("spark.hadoop.fs.s3a.path.style.access",      "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.fast.upload",            "true")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer",     "array")
        #  FIX: S3A committers for MinIO / object storage
        # The default FileOutputCommitter is slow on S3-compatible stores and
        # your logs explicitly showed that it was being used. These settings
        # push Spark toward the cloud-aware S3A commit protocol.
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.sql.files.maxPartitionBytes", "134217728")
        .config("spark.databricks.delta.merge.repartitionBeforeWrite", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.hadoop.fs.s3a.committer.name", "file")

        #  Windows / localhost
        .config("spark.driver.host",        driver_host)
        .config("spark.driver.bindAddress", driver_bind)
        .config("spark.local.ip",           driver_host)
        .config("spark.python.worker.faulthandler.enabled", "true")
        .config("spark.local.dir",                 "C:\\tmp")
        .config("spark.hadoop.fs.s3a.buffer.dir",  "C:\\tmp")
        .config("spark.hadoop.hadoop.tmp.dir",      "C:\\tmp")
        # Live Spark UI only. Do NOT enable event logs on Windows local mode.
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.ui.retainedJobs", "1000")
        .config("spark.ui.retainedStages", "1000")
        .config("spark.sql.ui.retainedExecutions", "1000")
        .config("spark.ui.showConsoleProgress", "true")
        .getOrCreate()
    )
    ui_url = spark.sparkContext.uiWebUrl
    logger.info("Spark UI URL: %s", ui_url)
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    logger.info("SparkSession ready | Spark %s", spark.version)
    logger.info("Spark local dir: %s", spark.conf.get("spark.local.dir"))
    logger.info("Hadoop tmp dir: %s", spark.sparkContext._jsc.hadoopConfiguration().get("hadoop.tmp.dir"))
    return spark
# Schema helper

_TYPE_MAP: Dict[str, Any] = {
    "string":    StringType(),
    "integer":   IntegerType(),
    "long":      LongType(),
    "double":    DoubleType(),
    "boolean":   BooleanType(),
    "timestamp": TimestampType(),
    "date":      DateType(),
}


def dict_to_struct(schema_dict: Dict[str, str]) -> StructType:
    """Convert {field: type_string}  PySpark StructType."""
    return StructType([
        StructField(name, _TYPE_MAP[t], nullable=True)
        for name, t in schema_dict.items()
        if t in _TYPE_MAP
    ])


# boto3  S3 path enumeration

def _build_s3_client():
    """
    boto3 S3 client pointing at MinIO.
    Used ONLY for ListObjectsV2 (path enumeration). Data reads go through S3A.
    """
    return boto3.client(
        "s3",
        endpoint_url          = os.getenv("MINIO_ENDPOINT",   "http://localhost:9001"),
        aws_access_key_id     = os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key = os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name           = "ap-south-1",
    )


def _parse_s3a(s3a_uri: str) -> Tuple[str, str]:
    """Split 's3a://bucket/some/prefix'  ('bucket', 'some/prefix')."""
    assert s3a_uri.startswith("s3a://"), f"Expected s3a:// URI, got: {s3a_uri}"
    without_scheme = s3a_uri[len("s3a://"):]
    bucket, _, prefix = without_scheme.partition("/")
    return bucket, prefix.rstrip("/")


def _enumerate_paths_for_date(
        s3_client,
        bucket:         str,
        source_prefix:  str,
        partition_date: str,
) -> List[str]:
    """
    Return a list of concrete s3a:// paths that contain Bronze data for
    a given partition_date, under sources with this hierarchy:

        <source_prefix>/<dim>=<value>/dt=<date>/ingestion_id=.../page=N.json.gz

    Examples returned:
        ['s3a://bronze/arrivals/airport=ebbr/dt=2026-03-07',
         's3a://bronze/arrivals/airport=egll/dt=2026-03-07', ...]

    Algorithm:
        1. ListObjectsV2(Prefix=source_prefix+'/', Delimiter='/')  CommonPrefixes
        2. For each prefix, probe for dt=DATE/ objects.
        3. Validate _COMPLETE sentinel per ingestion_id dir.
    """
    base      = source_prefix.rstrip("/") + "/"
    paginator = s3_client.get_paginator("list_objects_v2")
    found: List[str] = []

    first_level: List[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=base, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            first_level.append(cp["Prefix"])

    if not first_level:
        return []

    for fl_prefix in first_level:
        dt_prefix   = f"{fl_prefix}dt={partition_date}/"
        ingest_dirs: List[str] = []
        for pg in s3_client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=dt_prefix, Delimiter="/"
        ):
            for cp in pg.get("CommonPrefixes", []):
                ingest_dirs.append(cp["Prefix"])

        if not ingest_dirs:
            continue

        has_any_complete   = False
        has_any_incomplete = False
        complete_dirs:   List[str] = []
        incomplete_dirs: List[str] = []

        for ingest_dir in ingest_dirs:
            sentinel_key   = f"{ingest_dir}_COMPLETE"
            sentinel_probe = s3_client.list_objects_v2(
                Bucket=bucket, Prefix=sentinel_key, MaxKeys=1
            )
            if sentinel_probe.get("KeyCount", 0) > 0:
                has_any_complete = True
                complete_dirs.append(ingest_dir)
            else:
                any_probe = s3_client.list_objects_v2(
                    Bucket=bucket, Prefix=ingest_dir, MaxKeys=1
                )
                if any_probe.get("KeyCount", 0) > 0:
                    has_any_incomplete = True
                    incomplete_dirs.append(ingest_dir)

        if has_any_incomplete and not has_any_complete:
            logger.warning(
                "PARTIAL BRONZE DETECTED | source_prefix=%s | dt=%s | "
                "%d incomplete ingestion dir(s), no _COMPLETE sentinel found. "
                "Re-run ingest.py to complete it, then re-run Silver.",
                fl_prefix.rstrip("/"), partition_date, len(incomplete_dirs),
            )
            continue

        if has_any_incomplete and has_any_complete:
            logger.warning(
                "MIXED BRONZE STATE | source_prefix=%s | dt=%s | "
                "%d complete, %d incomplete ingestion dirs. "
                "Using only complete partitions.",
                fl_prefix.rstrip("/"), partition_date,
                len(complete_dirs), len(incomplete_dirs),
            )

        if has_any_complete:
            found.append(f"s3a://{bucket}/{fl_prefix}dt={partition_date}")

    return found


# Bronze reader

def read_bronze_partition(
        spark:          SparkSession,
        s3_client,
        base_path:      str,
        partition_date: str,
        source_label:   str,
        nested_dim:     Optional[str] = None,
) -> Optional[DataFrame]:
    """
    Read all Bronze .json.gz files for one endpoint + date partition.

    Returns an exploded DataFrame (one row per aviation record + lineage cols),
    or None if no data exists.

    OPT-2: Removed exploded.count() that was here previously.
           Callers use profile_stage() instead, which folds the count
           into the same mapPartitionsWithIndex scan as skew detection.
    """
    if nested_dim is None:
        read_paths = [f"{base_path}/dt={partition_date}"]
        logger.info(
            "Reading Bronze | source=%-20s | path=%s",
            source_label, read_paths[0],
        )
    else:
        bucket, source_prefix = _parse_s3a(base_path)
        read_paths = _enumerate_paths_for_date(
            s3_client, bucket, source_prefix, partition_date
        )
        if not read_paths:
            logger.info(
                "No Bronze data | source=%-20s | dt=%s | "
                "no %s=*/dt=%s dirs in %s",
                source_label, partition_date,
                nested_dim, partition_date, base_path,
            )
            return None
        logger.info(
            "Reading Bronze | source=%-20s | dt=%s | %d %s dirs  %s (first shown)",
            source_label, partition_date,
            len(read_paths), nested_dim, read_paths[0],
        )

    try:
        raw_df = (
            spark.read
            .option("multiLine",           "true")
            .option("recursiveFileLookup", "true")
            .json(read_paths)
        )
    except Exception as exc:
        err   = str(exc)
        _gone = ("Path does not exist", "Unable to infer schema",
                 "No such file or directory", "does not exist",
                 "No files found", "FileNotFoundException")
        if any(p in err for p in _gone):
            logger.info(
                "No Bronze data | source=%-20s | dt=%s | path not found (normal)",
                source_label, partition_date,
            )
            return None
        logger.error(
            "Bronze read failed | source=%s | dt=%s | %s",
            source_label, partition_date, exc,
        )
        raise

    # FIX: avoid a full count() just to test emptiness.
    if not raw_df.head(1):
        logger.info("Bronze empty | source=%s | dt=%s", source_label, partition_date)
        return None

    top_fields = {f.name for f in raw_df.schema}
    if "data" not in top_fields or "metadata" not in top_fields:
        logger.warning(
            "Bronze missing 'data'/'metadata' | source=%s | dt=%s | fields=%s",
            source_label, partition_date, sorted(top_fields),
        )
        return None

    raw_with_path = raw_df.withColumn("_file_path", F.input_file_name())

    meta_fields = {f.name for f in raw_df.select("metadata.*").schema}

    def _meta(field: str):
        return (
            F.col(f"metadata.{field}")
            if field in meta_fields
            else F.lit(None).cast("string")
        )

    exploded = (
        raw_with_path
        .withColumn("_record",            F.explode(F.col("data")))
        .withColumn("_ingestion_id",      _meta("ingestion_id"))
        .withColumn("_ingested_at",       _meta("ingested_at"))
        .withColumn("_endpoint",          _meta("endpoint"))
        .withColumn("_env_airport",       _meta("airport"))
        .withColumn("_env_snapshot_time", _meta("snapshot_time"))
        .withColumn("_bronze_source",     F.lit(source_label))
        .select(
            "_record",
            "_file_path",
            "_ingestion_id",
            "_ingested_at",
            "_endpoint",
            "_env_airport",
            "_env_snapshot_time",
            "_bronze_source",
        )
    )

    # OPT-2: No .count() here. Caller calls profile_stage() after flatten.
    logger.info(
        "Bronze read OK | source=%-20s | dt=%s | paths=%d",
        source_label, partition_date, len(read_paths),
    )
    return exploded


def flatten_record_fields(df: DataFrame, field_names: List[str]) -> DataFrame:
    """
    Promote _record.<field> to root-level columns.
    All lineage columns (_file_path, _ingestion_id, etc.) pass through unchanged.
    """
    record_cols = [F.col(f"_record.{f}").alias(f) for f in field_names]
    return df.select(
        *record_cols,
        "_ingestion_id",
        "_ingested_at",
        "_endpoint",
        "_env_airport",
        "_env_snapshot_time",
        "_bronze_source",
        "_file_path",
    )


# Dynamic schema alignment

def align_schema_to_target(
        df:            DataFrame,
        target_schema: Dict[str, str],
        table_name:    str,
) -> DataFrame:
    """
    Align `df` to `target_schema`  handles Bronze schema drift gracefully.

    (a) Extra columns Bronze added   DROP.  Silver schema stays stable.
    (b) Missing columns Bronze dropped  ADD as null.  Downstream never breaks.

    Called AFTER flatten_record_fields() and BEFORE casting/standardization.
    """
    _LINEAGE_COLS = {
        "_ingestion_id", "_ingested_at", "_endpoint",
        "_env_airport", "_env_snapshot_time", "_bronze_source", "_file_path",
    }

    incoming = set(df.columns)
    target   = set(target_schema.keys())

    extra = incoming - target - _LINEAGE_COLS
    if extra:
        logger.warning(
            "SCHEMA DRIFT | table=%-20s | NEW Bronze columns not in Silver schema: %s | "
            "Dropping. Update target_schema in silver_config.py to capture these.",
            table_name, sorted(extra),
        )
        df = df.drop(*extra)

    missing = target - incoming
    if missing:
        logger.warning(
            "SCHEMA DRIFT | table=%-20s | Bronze MISSING columns expected by Silver: %s | "
            "Adding as null. OpenSky may have deprecated these fields.",
            table_name, sorted(missing),
        )
        for col_name in missing:
            spark_type = _TYPE_MAP.get(target_schema[col_name], StringType())
            df = df.withColumn(col_name, F.lit(None).cast(spark_type))

    if not extra and not missing:
        logger.info(
            "Schema OK | table=%-20s | Bronze columns match Silver target schema exactly.",
            table_name,
        )

    return df


# OPT-8  Reject routing  (input cached before filter split)

def route_rejects(
        df:              DataFrame,
        required_fields: List[str],
        table_name:      str,
        rejects_path:    str,
        partition_date:  str,
        warn_fields:     Optional[List[str]] = None,
) -> Tuple[DataFrame, int]:
    """
    Separate records that violate required-field null rules.
    Logs DQ metrics for "warn"-level fields.

    Returns (clean_df, reject_count).
    Rejects  silver/_rejects/<table>/dt=<date>/ as plain Parquet.

    Production diagnostics added:
      - avoids double-caching when caller already cached the DataFrame
      - logs per-required-field reject reason counts
      - keeps clean_df cached for downstream dedup/merge work
    """
    existing = [f for f in required_fields if f in df.columns]
    if not existing:
        logger.info("No required fields to check for %s", table_name)
        return df, 0

    null_cond = F.lit(False)
    for field in existing:
        null_cond = null_cond | F.col(field).isNull()

    # Cache only if the caller has not already cached this DataFrame. This avoids
    # noisy Spark warnings like "Asked to cache already cached data" and avoids
    # accidentally unpersisting a cache owned by the caller.
    input_cache_owned_here = not getattr(df, "is_cached", False)
    if input_cache_owned_here:
        df.cache()

    rejects_df = df.filter(null_cond)
    clean_df   = df.filter(~null_cond).cache()

    n = rejects_df.count()   # 1 job; uses df cache when available

    if n > 0:
        reason_parts = [
            F.when(F.col(f).isNull(), F.lit(f"null:{f}")).otherwise(F.lit(""))
            for f in existing
        ]

        # One compact reject reason distribution. This is the line that tells you
        # what actually broke without opening the reject Parquet files.
        reason_row = rejects_df.select([
            F.sum(F.when(F.col(f).isNull(), 1).otherwise(0)).alias(f)
            for f in existing
        ]).collect()[0]
        reason_summary = " | ".join(
            f"null:{f}={reason_row[f] or 0}"
            for f in existing
            if (reason_row[f] or 0) > 0
        ) or "unknown"

        (
            rejects_df
            .withColumn("_reject_reason", F.concat_ws(", ", *reason_parts))
            .withColumn("_reject_table",  F.lit(table_name))
            .write.mode("append")
            .parquet(f"{rejects_path}/{table_name}/dt={partition_date}")
        )
        logger.warning(
            "REJECTS | table=%-20s | dt=%s | count=%d", table_name, partition_date, n
        )
        logger.warning(
            "REJECT_REASON_SUMMARY | table=%-20s | dt=%s | %s",
            table_name, partition_date, reason_summary,
        )
    else:
        logger.info("No rejects | table=%-20s | dt=%s", table_name, partition_date)

    if input_cache_owned_here:
        df.unpersist()   # free only the cache created here; clean_df remains cached

    # DQ warn-field null rates. Uses one aggregate job across all warn fields.
    if warn_fields:
        warn_existing = [f for f in warn_fields if f in clean_df.columns]
        if warn_existing:
            null_counts = clean_df.select([
                                              F.sum(F.when(F.col(f).isNull(), 1).otherwise(0)).alias(f)
                                              for f in warn_existing
                                          ] + [F.count("*").alias("__total__")]).collect()[0]
            total = null_counts["__total__"] or 1
            for field in warn_existing:
                null_n    = null_counts[field] or 0
                null_rate = round(null_n / total, 4)
                if null_rate > 0:
                    logger.warning(
                        "DQ WARN | table=%-20s | dt=%s | field=%-25s | "
                        "null_rate=%.2f%% (%d/%d)",
                        table_name, partition_date, field,
                        null_rate * 100, null_n, total,
                        )
                else:
                    logger.info(
                        "DQ OK   | table=%-20s | dt=%s | field=%-25s | null_rate=0%%",
                        table_name, partition_date, field,
                    )

    return clean_df, n


def log_dedup_summary(
        table_name: str,
        partition_date: str,
        input_count: int,
        reject_count: int,
        output_count: int,
) -> None:
    """Log how many records were removed by the dedup/business selection step."""
    pre_dedup = max(input_count - reject_count, 0)
    dedup_dropped = max(pre_dedup - output_count, 0)
    if dedup_dropped > 0:
        logger.warning(
            "DEDUP SUMMARY | table=%-20s | dt=%s | pre_dedup=%d | output=%d | dropped=%d",
            table_name, partition_date, pre_dedup, output_count, dedup_dropped,
        )
    else:
        logger.info(
            "DEDUP SUMMARY | table=%-20s | dt=%s | pre_dedup=%d | output=%d | dropped=0",
            table_name, partition_date, pre_dedup, output_count,
        )


def _sql_ident(col_name: str) -> str:
    """Return a safely quoted Spark SQL identifier."""
    return "`" + col_name.replace("`", "``") + "`"


def _get_delta_last_operation(
        spark: SparkSession,
        delta_path: str,
) -> Tuple[str, Dict[str, Any]]:
    """Return the latest Delta operation and metrics, best-effort."""
    hist = DeltaTable.forPath(spark, delta_path).history(1).collect()[0]
    op = hist["operation"]
    raw_metrics = hist["operationMetrics"] or {}
    if hasattr(raw_metrics, "items"):
        metrics = {str(k): v for k, v in raw_metrics.items()}
    else:
        metrics = {"raw": str(raw_metrics)}
    metrics["__operation"] = op
    return op, metrics


def _log_delta_last_operation(
        spark: SparkSession,
        delta_path: str,
        table_name: str,
) -> Dict[str, Any]:
    """Best-effort Delta history log after CREATE/MERGE/OVERWRITE operations."""
    try:
        op, metrics = _get_delta_last_operation(spark, delta_path)
        metric_text = ", ".join(
            f"{k}={v}" for k, v in sorted(metrics.items()) if k != "__operation"
        )
        logger.info(
            "DELTA OPERATION | table=%-20s | operation=%s | metrics={%s}",
            table_name, op, metric_text,
        )
        return metrics
    except Exception as exc:
        logger.debug(
            "Delta history metrics unavailable | table=%s | path=%s | %s",
            table_name, delta_path, exc,
        )
        return {}


def _to_int_metric(metrics: Dict[str, Any], key: str) -> int:
    """Parse Delta operation metric values safely."""
    try:
        return int(metrics.get(key, 0) or 0)
    except Exception:
        return 0


def _delta_operation_changed(metrics: Dict[str, Any]) -> bool:
    """
    Return True when the last Delta operation physically changed table contents.

    For MERGE, numSourceRows alone is not a change. We care about inserted,
    updated, deleted, copied, or rewritten target rows/files. For WRITE/CREATE,
    output rows/files indicate a change.
    """
    if not metrics:
        return True  # conservative: if metrics are unavailable, do not skip downstream work

    op = str(metrics.get("__operation", "")).upper()
    if op == "MERGE":
        merge_change_keys = [
            "numTargetRowsInserted",
            "numTargetRowsUpdated",
            "numTargetRowsDeleted",
            "numTargetRowsMatchedUpdated",
            "numTargetRowsMatchedDeleted",
            "numTargetRowsNotMatchedBySourceUpdated",
            "numTargetRowsNotMatchedBySourceDeleted",
            "numTargetFilesAdded",
            "numTargetFilesRemoved",
        ]
        return any(_to_int_metric(metrics, k) > 0 for k in merge_change_keys)

    write_change_keys = [
        "numOutputRows", "numFiles", "numAddedFiles", "numRemovedFiles",
        "numTargetFilesAdded", "numTargetFilesRemoved",
    ]
    return any(_to_int_metric(metrics, k) > 0 for k in write_change_keys)


def _spark_type_to_sql(data_type: Any) -> str:
    """Map a PySpark data type to a simple SQL type name. Kept for documentation/logging only."""
    simple = data_type.simpleString().lower()
    mapping = {
        "string": "STRING",
        "int": "INT",
        "integer": "INT",
        "bigint": "BIGINT",
        "long": "BIGINT",
        "double": "DOUBLE",
        "float": "FLOAT",
        "boolean": "BOOLEAN",
        "timestamp": "TIMESTAMP",
        "date": "DATE",
    }
    return mapping.get(simple, "STRING")


def _align_source_to_existing_delta_schema(
        new_df: DataFrame,
        existing_cols: List[str],
        table_name: str,
) -> DataFrame:
    """
    Align source DataFrame to an already-existing Delta table schema.

    Important Windows/local-mode fix:
      Do NOT run SQL ALTER TABLE delta.`path` ADD COLUMNS here. In local Windows
      Spark, that can trigger catalog/default spark-warehouse creation and produce
      long non-fatal stack traces. For existing tables, we keep the write safe by
      dropping source-only columns from the MERGE source.

    New columns such as source_partition_date will be present automatically for
    brand-new tables. For old already-created tables, recreate/backfill the table
    once if you want that physical column persisted. The pipeline itself remains
    safe and quiet either way.
    """
    existing_set = set(existing_cols)
    source_set = set(new_df.columns)
    source_only = [c for c in new_df.columns if c not in existing_set]
    missing_in_source = [c for c in existing_cols if c not in source_set]

    if source_only:
        logger.warning(
            "SCHEMA ALIGNMENT | table=%-20s | existing Delta table is missing source column(s) %s | "
            "dropping from MERGE source to avoid local ALTER TABLE/catalog errors",
            table_name, source_only,
        )

    aligned_cols = [c for c in new_df.columns if c in existing_set]
    aligned = new_df.select(*[F.col(c) for c in aligned_cols])
    for c in missing_in_source:
        aligned = aligned.withColumn(c, F.lit(None))

    final_cols = [c for c in existing_cols if c in aligned.columns]
    return aligned.select(*final_cols)

def _qualified_col(alias: str, col_name: str):
    """Return a quoted Column reference like alias.`column`."""
    return F.col(f"{alias}.{_sql_ident(col_name)}")


def _merge_join_columns(
        merge_keys: List[str],
        partition_col: Optional[str],
        source_cols: List[str],
        target_cols: List[str],
) -> List[str]:
    """Columns used to match source rows to target rows."""
    cols: List[str] = []
    if (
            partition_col
            and partition_col in source_cols
            and partition_col in target_cols
            and partition_col not in merge_keys
    ):
        cols.append(partition_col)
    cols.extend([k for k in merge_keys if k in source_cols and k in target_cols])
    return cols


def _build_change_detection_condition(
        source_cols: List[str],
        target_cols: List[str],
        merge_keys: List[str],
        partition_col: Optional[str],
        mutable_columns: Optional[List[str]] = None,
) -> Tuple[Optional[str], List[str], List[str]]:
    """
    Build a null-safe SQL condition that updates only if business payload changed.

    We intentionally exclude run/lineage-only columns such as silver_processed_at;
    otherwise every rerun would update all rows even when business values are
    identical. source_partition_date is lineage/processing metadata; it is
    intentionally excluded from change comparison so adding/backfilling it does
    not cause endless physical rewrites. SCD2 uses it when available, and falls
    back to Bronze-derived current-run data when old tables do not have it.
    """
    mutable = set(mutable_columns or []) | {
        "silver_processed_at",
        "ingestion_id",
        "bronze_source",
        "source_partition_date",
    }
    excluded = set(merge_keys) | mutable
    if partition_col:
        excluded.add(partition_col)

    target_set = set(target_cols)
    compare_cols = [
        c for c in source_cols
        if c in target_set and c not in excluded
    ]
    excluded_cols = [c for c in source_cols if c not in compare_cols]

    if not compare_cols:
        return None, compare_cols, excluded_cols

    comparisons = [
        f"(existing.{_sql_ident(c)} <=> new.{_sql_ident(c)})"
        for c in compare_cols
    ]
    return "NOT (" + " AND ".join(comparisons) + ")", compare_cols, excluded_cols


def _build_change_expr(compare_cols: List[str]):
    """Column expression: True when any comparable payload column changed."""
    changed = F.lit(False)
    for c in compare_cols:
        changed = changed | (~_qualified_col("existing", c).eqNullSafe(_qualified_col("new", c)))
    return changed


def _build_join_condition(join_cols: List[str]):
    """Column expression for source-target MERGE key matching."""
    cond = None
    for c in join_cols:
        part = _qualified_col("existing", c) == _qualified_col("new", c)
        cond = part if cond is None else (cond & part)
    return cond


def _prepare_merge_candidates(
        existing_df: DataFrame,
        new_df: DataFrame,
        merge_keys: List[str],
        partition_col: Optional[str],
        compare_cols: List[str],
        table_name: str,
) -> Tuple[Optional[DataFrame], Dict[str, int]]:
    """
    Pre-filter source rows into only INSERT or CHANGED candidates.

    This avoids running Delta MERGE at all when a rerun contains zero new/changed
    records. A conditional whenMatchedUpdateAll still asks Delta to touch matched
    target files; skipping MERGE entirely is the real rerun performance win.
    """
    source_cols = new_df.columns
    target_cols = existing_df.columns
    join_cols = _merge_join_columns(merge_keys, partition_col, source_cols, target_cols)
    if not join_cols:
        logger.warning(
            "MERGE CANDIDATE PREFILTER disabled | table=%s | reason=no common join columns",
            table_name,
        )
        return new_df, {"source": -1, "insert": -1, "update": -1, "unchanged": -1}

    needed_target_cols = list(dict.fromkeys(join_cols + compare_cols))
    target_small = existing_df.select(*[F.col(c) for c in needed_target_cols])

    joined = new_df.alias("new").join(
        target_small.alias("existing"),
        _build_join_condition(join_cols),
        "left",
    )

    marker_col = join_cols[-1]
    insert_cond = _qualified_col("existing", marker_col).isNull()
    update_cond = _build_change_expr(compare_cols) if compare_cols else F.lit(False)
    action_expr = (
        F.when(insert_cond, F.lit("insert"))
        .when(update_cond, F.lit("update"))
        .otherwise(F.lit("unchanged"))
    )

    action_counts = {"insert": 0, "update": 0, "unchanged": 0}
    for r in joined.select(action_expr.alias("_merge_action")).groupBy("_merge_action").count().collect():
        action_counts[str(r["_merge_action"])] = int(r["count"] or 0)

    source_count = sum(action_counts.values())
    candidate_count = action_counts["insert"] + action_counts["update"]
    logger.info(
        "MERGE CANDIDATES | table=%-20s | source=%d | insert=%d | update=%d | unchanged=%d | compare_cols=%d",
        table_name, source_count, action_counts["insert"], action_counts["update"],
        action_counts["unchanged"], len(compare_cols),
    )

    metrics = {
        "source": source_count,
        "insert": action_counts["insert"],
        "update": action_counts["update"],
        "unchanged": action_counts["unchanged"],
    }
    if candidate_count == 0:
        return None, metrics

    candidates = (
        joined
        .withColumn("_merge_action", action_expr)
        .filter(F.col("_merge_action").isin("insert", "update"))
        .select("new.*")
    )
    return candidates, metrics


# Delta MERGE

def merge_into_delta(
        spark:           SparkSession,
        new_df:          DataFrame,
        delta_path:      str,
        merge_keys:      List[str],
        table_name:      str,
        partition_col:   Optional[str] = "flight_date",
        force_reprocess: bool          = False,
        change_detection_enabled: bool = True,
        mutable_columns: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    MERGE (upsert) new_df into a Delta table.

    Production diagnostics:
      - one-pass null-key count across all merge keys
      - source rows are pre-filtered to only INSERT / CHANGED candidates
      - reruns with zero candidates skip Delta MERGE entirely
      - MERGE/CREATE wall-clock duration
      - best-effort Delta operation metrics from table history

    Why pre-filtering matters:
      A conditional whenMatchedUpdateAll prevents logical updates, but Delta can
      still scan and rewrite/copy matched files. When no source rows are new or
      changed, skipping MERGE is the only way to avoid physical rewrites.
    """
    keys_in_df = [k for k in merge_keys if k in new_df.columns]
    if keys_in_df:
        null_expr = [
            F.sum(F.when(F.col(k).isNull(), 1).otherwise(0)).alias(k)
            for k in keys_in_df
        ]
        null_row = new_df.select(*null_expr).collect()[0]
        for k in keys_in_df:
            n = null_row[k] or 0
            if n > 0:
                logger.warning(
                    "Merge key '%s' has %d nulls in new_df for table=%s. "
                    "Null keys will be inserted, not updated.",
                    k, n, table_name,
                )

    if DeltaTable.isDeltaTable(spark, delta_path):
        existing = DeltaTable.forPath(spark, delta_path)
        existing_df = existing.toDF()
        existing_cols = existing_df.columns
        new_df = _align_source_to_existing_delta_schema(
            new_df=new_df,
            existing_cols=existing_cols,
            table_name=table_name,
        )

        if force_reprocess and partition_col and partition_col in new_df.columns:
            distinct_dates = [
                r[0] for r in new_df.select(F.col(partition_col)).distinct().collect()
                if r[0] is not None
            ]
            if distinct_dates:
                dates_str = ", ".join(f"'{d}'" for d in distinct_dates)
                logger.info(
                    "FORCE REPROCESS: deleting %d partition(s) %s from table=%s",
                    len(distinct_dates), dates_str, table_name,
                )
                existing.delete(f"{_sql_ident(partition_col)} IN ({dates_str})")
                existing = DeltaTable.forPath(spark, delta_path)
                existing_df = existing.toDF()
                existing_cols = existing_df.columns

        logger.info("MERGE  Delta | table=%-20s | path=%s", table_name, delta_path)

        key_cond_parts = [
            f"existing.{_sql_ident(k)} = new.{_sql_ident(k)}" for k in merge_keys
        ]
        if partition_col and partition_col in new_df.columns and partition_col not in merge_keys:
            key_cond_parts.insert(
                0,
                f"existing.{_sql_ident(partition_col)} = new.{_sql_ident(partition_col)}",
            )
        key_cond = " AND ".join(key_cond_parts)

        change_cond = None
        compare_cols: List[str] = []
        excluded_cols: List[str] = []
        merge_source_df = new_df
        candidate_metrics: Dict[str, int] = {
            "source": -1, "insert": -1, "update": -1, "unchanged": -1,
        }

        if change_detection_enabled and not force_reprocess:
            change_cond, compare_cols, excluded_cols = _build_change_detection_condition(
                source_cols=new_df.columns,
                target_cols=existing_cols,
                merge_keys=merge_keys,
                partition_col=partition_col,
                mutable_columns=mutable_columns,
            )
            if change_cond:
                logger.info(
                    "CHANGE DETECTION | table=%-20s | compare_cols=%d | excluded_cols=%s",
                    table_name, len(compare_cols), excluded_cols,
                )
                merge_source_df, candidate_metrics = _prepare_merge_candidates(
                    existing_df=existing_df,
                    new_df=new_df,
                    merge_keys=merge_keys,
                    partition_col=partition_col,
                    compare_cols=compare_cols,
                    table_name=table_name,
                )
                if merge_source_df is None:
                    logger.info(
                        "MERGE skipped | table=%-20s | reason=no_new_or_changed_rows | source=%d | unchanged=%d",
                        table_name,
                        candidate_metrics.get("source", 0),
                        candidate_metrics.get("unchanged", 0),
                    )
                    return {
                        "__operation": "SKIP",
                        "numSourceRows": str(candidate_metrics.get("source", 0)),
                        "numCandidateRows": "0",
                        "numInsertCandidates": str(candidate_metrics.get("insert", 0)),
                        "numUpdateCandidates": str(candidate_metrics.get("update", 0)),
                        "numUnchangedRows": str(candidate_metrics.get("unchanged", 0)),
                    }
            else:
                logger.warning(
                    "CHANGE DETECTION DISABLED | table=%s | reason=no comparable payload columns",
                    table_name,
                )

        merge_t0 = time.time()
        merge_builder = existing.alias("existing").merge(merge_source_df.alias("new"), key_cond)
        if change_cond:
            merge_builder = merge_builder.whenMatchedUpdateAll(condition=change_cond)
        else:
            merge_builder = merge_builder.whenMatchedUpdateAll()
        (
            merge_builder
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(
            "MERGE complete | table=%s | duration=%.1fs",
            table_name, time.time() - merge_t0,
                        )
        metrics = _log_delta_last_operation(spark, delta_path, table_name)
        if change_cond:
            logger.info(
                "CHANGE-AWARE MERGE RESULT | table=%-20s | candidates_insert=%d | candidates_update=%d | unchanged=%d | inserted=%d | updated=%d | deleted=%d | files_added=%d | files_removed=%d",
                table_name,
                candidate_metrics.get("insert", -1),
                candidate_metrics.get("update", -1),
                candidate_metrics.get("unchanged", -1),
                _to_int_metric(metrics, "numTargetRowsInserted"),
                _to_int_metric(metrics, "numTargetRowsUpdated") or _to_int_metric(metrics, "numTargetRowsMatchedUpdated"),
                _to_int_metric(metrics, "numTargetRowsDeleted") or _to_int_metric(metrics, "numTargetRowsMatchedDeleted"),
                _to_int_metric(metrics, "numTargetFilesAdded"),
                _to_int_metric(metrics, "numTargetFilesRemoved"),
                )
        return metrics

    logger.info(
        "Delta table not found  creating | table=%-20s | path=%s",
        table_name, delta_path,
    )
    writer = (
        new_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("mergeSchema",     "true")
    )
    if partition_col and partition_col in new_df.columns:
        writer = writer.partitionBy(partition_col)
    create_t0 = time.time()
    writer.save(delta_path)
    logger.info(
        "Delta table created | table=%s | duration=%.1fs",
        table_name, time.time() - create_t0,
                    )
    return _log_delta_last_operation(spark, delta_path, table_name)


# SCD Type 1 helper

def apply_scd1(
        spark:           SparkSession,
        new_df:          DataFrame,
        delta_path:      str,
        natural_keys:    List[str],
        table_name:      str,
        partition_col:   Optional[str] = "flight_date",
        force_reprocess: bool          = False,
) -> None:
    """
    SCD Type 1  Overwrite current value in place.
    Thin named wrapper around merge_into_delta() so the SCD pattern is explicit.
    """
    logger.info(
        "SCD1 | table=%-20s | natural_keys=%s | partition=%s",
        table_name, natural_keys, partition_col,
    )
    merge_into_delta(
        spark=spark, new_df=new_df, delta_path=delta_path,
        merge_keys=natural_keys, table_name=table_name,
        partition_col=partition_col, force_reprocess=force_reprocess,
    )


# SCD Type 2  aircraft identity history

def apply_scd2(
        spark:          SparkSession,
        new_df:         DataFrame,
        delta_path:     str,
        natural_key:    str,
        tracked_cols:   List[str],
        partition_date: str,
        table_name:     str = "aircraft_scd2",
) -> Tuple[int, int]:
    """
    SCD Type 2  Maintain full history of tracked attribute changes.

    Natural key   : icao24
    Tracked cols  : callsign, origin_country

    How it works

    1. Compute md5(callsign || origin_country) hash for each incoming row.
    2. Compare against existing is_current=True rows in the Delta table.
    3. For rows where the hash CHANGED:
         a. Expire old row:  valid_to = partition_date, is_current = False
         b. Insert new row:  valid_from = partition_date, is_current = True
    4. Brand new aircraft (not in table yet): INSERT directly.
    5. Unchanged hash: no-op.

    OPT-2: replaced changed.limit(1).count() with a single .count() stored
    in a variable; reused for the conditional write.

    Returns (new_versions_inserted, rows_expired)
    """
    t0 = time.time()

    # FIX: avoid a full count() just to test emptiness.
    if not new_df.head(1):
        logger.info("SCD2 | no input data for dt=%s", partition_date)
        return 0, 0

    hash_expr = F.md5(
        F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in tracked_cols])
    )

    incoming = (
        new_df
        .select(natural_key, *tracked_cols)
        .withColumn("scd2_hash",  hash_expr)
        .withColumn("valid_from", F.lit(partition_date).cast(DateType()))
        .withColumn("valid_to",   F.lit(None).cast(DateType()))
        .withColumn("is_current", F.lit(True))
        .withColumn("silver_processed_at",
                    F.lit(datetime.now(timezone.utc).isoformat()).cast(TimestampType()))
        .dropDuplicates([natural_key])
    )

    new_versions_inserted = 0
    rows_expired          = 0

    if not DeltaTable.isDeltaTable(spark, delta_path):
        logger.info("SCD2 | creating table %s | path=%s", table_name, delta_path)
        (
            incoming.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("valid_from")
            .save(delta_path)
        )
        new_versions_inserted = incoming.count()
        logger.info(
            "SCD2 | table created | inserted=%d | dt=%s | %.1fs",
            new_versions_inserted, partition_date, time.time() - t0,
                                                   )
        return new_versions_inserted, 0

    existing    = DeltaTable.forPath(spark, delta_path)
    existing_df = existing.toDF()

    current_rows = (
        existing_df
        .filter(F.col("is_current") == True)   # noqa: E712
        .select(natural_key, "scd2_hash")
    )

    joined = (
        incoming.alias("new")
        .join(current_rows.alias("cur"), on=natural_key, how="left")
    )

    changed = joined.filter(
        F.col("cur.scd2_hash").isNotNull() &
        (F.col("new.scd2_hash") != F.col("cur.scd2_hash"))
    ).select("new.*")

    brand_new = joined.filter(
        F.col("cur.scd2_hash").isNull()
    ).select("new.*")

    # OPT-2: single .count() stored; avoids a second limit(1).count() probe
    changed_count = changed.count()
    if changed_count > 0:
        changed_keys = [r[natural_key] for r in changed.select(natural_key).collect()]
        keys_sql     = ", ".join(f"'{k}'" for k in changed_keys)
        existing.update(
            condition=f"`{natural_key}` IN ({keys_sql}) AND is_current = true",
            set={
                "valid_to":   F.lit(partition_date).cast(DateType()),
                "is_current": F.lit(False),
            },
        )
        rows_expired = len(changed_keys)
        logger.info(
            "SCD2 | expired %d rows for changed aircraft | dt=%s",
            rows_expired, partition_date,
        )

    to_insert    = changed.union(brand_new)
    insert_count = to_insert.count()

    if insert_count > 0:
        (
            to_insert.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(delta_path)
        )
        new_versions_inserted = insert_count
        logger.info(
            "SCD2 | inserted %d new versions (%d changed, %d new aircraft) | dt=%s",
            insert_count, rows_expired, insert_count - rows_expired, partition_date,
                                        )

    logger.info(
        "SCD2 complete | table=%s | new=%d expired=%d | dt=%s | %.1fs",
        table_name, new_versions_inserted, rows_expired, partition_date, time.time() - t0,
                                                                         )
    return new_versions_inserted, rows_expired


# OPT-6  optimize_delta_table  (gated behind file/row thresholds)

# Minimum number of files before OPTIMIZE is worth running.
# Below this, the overhead of reading + rewriting exceeds the benefit.
_MIN_FILES_FOR_OPTIMIZE = 50

# Minimum rows before ZORDER is meaningful.
# Z-ordering <10k rows produces no measurable benefit and wastes a shuffle.
_MIN_ROWS_FOR_ZORDER = 500_000

# Minimum file count before VACUUM is worth running.
_MIN_FILES_FOR_VACUUM = 100


def optimize_delta_table(
        spark:        SparkSession,
        delta_path:   str,
        table_name:   str,
        zorder_cols:  Optional[List[str]] = None,
        vacuum_hours: int                 = 168,
        run_optimize: bool                = True,
        run_vacuum:   bool                = True,
) -> None:
    """
    Post-MERGE Delta table maintenance: OPTIMIZE + ZORDER + VACUUM.

    OPT-6: All three operations are now gated behind thresholds read from
    DESCRIBE DETAIL. This eliminates the 10 000-task OPTIMIZE stage you saw
    in the Spark UI which was re-compacting near-empty tables every run.

    OPTIMIZE

    Compacts small Parquet files  larger ones (~1 GB each target).
    Combined with ZORDER BY, physically co-locates related data on disk.
    Skipped if numFiles < _MIN_FILES_FOR_OPTIMIZE (not worth the overhead).

    ZORDER

    Multi-dimensional space-filling curve  NOT sorting.
    Z-ordering on (icao24) within a flight_date-partitioned table means
    aircraft-filtered queries scan minimal files.
    Skipped if numRecords < _MIN_ROWS_FOR_ZORDER (no locality to exploit).
    Partition columns are auto-excluded (DELTA_ZORDERING_ON_PARTITION_COLUMN).

    VACUUM

    Deletes Parquet files older than vacuum_hours that no longer belong to
    any current table version. Skipped if numFiles is tiny (nothing to clean).

    autoOptimize / autoCompact:
    These are set as table properties on the existing table if thresholds are
    met  they let Delta auto-compact on each MERGE write without a separate
    OPTIMIZE job. If thresholds are not met (tiny table), they are left off.
    """
    # FIX: daily runs should not pay OPTIMIZE / ZORDER / VACUUM overhead.
    # Maintenance is now off by default and should run in a dedicated job.
    if not MAINTENANCE_ENABLED:
        logger.info(
            "Delta maintenance disabled | table=%s | skipping OPTIMIZE/ZORDER/VACUUM in daily run",
            table_name,
        )
        return

    if not DeltaTable.isDeltaTable(spark, delta_path):
        logger.info("optimize_delta: table %s doesn't exist yet  skipping", table_name)
        return

    #  Read table detail: one fast Spark job (metadata scan, not data scan)
    try:
        detail_row  = spark.sql(f"DESCRIBE DETAIL delta.`{delta_path}`").collect()[0]
        num_files   = int(detail_row["numFiles"]   or 0)
        num_records = int(detail_row["numRecords"] or 0)   # may be 0 if not set
        part_cols   = set(detail_row["partitionColumns"] or [])

    except Exception as e:
        logger.debug(
            "DESCRIBE DETAIL failed for table=%s (non-fatal, small table Delta bug): %s",
            table_name, e
        )
        num_files   = _MIN_FILES_FOR_OPTIMIZE + 1
        num_records = _MIN_ROWS_FOR_ZORDER + 1
        part_cols   = set()

    logger.info(
        "optimize_delta_table | table=%-22s | numFiles=%d | numRecords=%d | partCols=%s",
        table_name, num_files, num_records, sorted(part_cols),
    )

    dt = DeltaTable.forPath(spark, delta_path)

    #  OPTIMIZE + ZORDER
    if run_optimize:
        if num_files < _MIN_FILES_FOR_OPTIMIZE:
            logger.info(
                "OPTIMIZE skipped | table=%-22s | numFiles=%d < threshold=%d "
                "(not worth compacting yet)",
                table_name, num_files, _MIN_FILES_FOR_OPTIMIZE,
            )
        else:
            try:
                if zorder_cols:
                    safe_zorder = [c for c in zorder_cols if c not in part_cols]
                    skipped_zorder = [c for c in zorder_cols if c in part_cols]
                    if skipped_zorder:
                        logger.info(
                            "ZORDER: skipping partition column(s) %s for table=%s "
                            "(partition columns already provide perfect locality)",
                            skipped_zorder, table_name,
                        )

                    if safe_zorder and num_records >= _MIN_ROWS_FOR_ZORDER:
                        logger.info(
                            "OPTIMIZE + ZORDER BY %s | table=%s | numRecords=%d",
                            safe_zorder, table_name, num_records,
                        )
                        dt.optimize().executeZOrderBy(*safe_zorder)
                    elif safe_zorder and num_records < _MIN_ROWS_FOR_ZORDER:
                        logger.info(
                            "ZORDER skipped | table=%-22s | numRecords=%d < threshold=%d "
                            " running compaction only",
                            table_name, num_records, _MIN_ROWS_FOR_ZORDER,
                        )
                        dt.optimize().executeCompaction()
                    else:
                        logger.info(
                            "OPTIMIZE (compaction only, no ZORDER cols remain) | table=%s",
                            table_name,
                        )
                        dt.optimize().executeCompaction()
                else:
                    logger.info("OPTIMIZE (no ZORDER requested) | table=%s", table_name)
                    dt.optimize().executeCompaction()

                #  Enable autoOptimize table properties once threshold is met
                # This lets Delta auto-compact future MERGE writes without a
                # separate OPTIMIZE job. Only enabled when table is large enough
                # to benefit  avoids overhead on tiny bootstrap tables.
                if num_files >= _MIN_FILES_FOR_OPTIMIZE:
                    try:
                        spark.sql(f"""
                            ALTER TABLE delta.`{delta_path}`
                            SET TBLPROPERTIES (
                                'delta.autoOptimize.optimizeWrite' = 'true',
                                'delta.autoOptimize.autoCompact'   = 'true'
                            )
                        """)
                        logger.info(
                            "autoOptimize properties enabled | table=%s", table_name
                        )
                    except Exception as ae:
                        logger.debug(
                            "autoOptimize ALTER TABLE skipped for %s: %s", table_name, ae
                        )

            except Exception as exc:
                logger.warning(
                    "OPTIMIZE failed for table=%s (non-fatal): %s", table_name, exc
                )

    #  VACUUM
    if run_vacuum:
        if num_files < _MIN_FILES_FOR_VACUUM:
            logger.info(
                "VACUUM skipped | table=%-22s | numFiles=%d < threshold=%d",
                table_name, num_files, _MIN_FILES_FOR_VACUUM,
            )
        else:
            try:
                logger.info(
                    "VACUUM | table=%s | retentionHours=%d", table_name, vacuum_hours
                )
                dt.vacuum(retentionHours=vacuum_hours)
            except Exception as exc:
                logger.warning(
                    "VACUUM failed for table=%s (non-fatal): %s", table_name, exc
                )


# Transformation 1  silver.state_vectors

_STATE_VECTOR_FIELDS = [
    "icao24", "callsign", "origin_country", "time_position", "last_contact",
    "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
    "true_track", "vertical_rate", "sensors", "geo_altitude", "squawk",
    "spi", "position_source", "category",
]


def transform_state_vectors(
        spark:          SparkSession,
        s3_client,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> Tuple[int, int, int]:
    """
    Bronze /states/all  silver.state_vectors

    1. Read     dt= at top level, recursiveFileLookup descends hh= / ingestion_id=
    2. Flatten  promote _record.* to root
    3. Profile  profile_stage() gives count + skew + plan size in 1 job
    4. Coalesce  reduce partition count to match data volume (OPT-7)
    5. Cast     epoch Long, numerics Double, booleans Boolean
    6. Std      icao24 UPPER, callsign/squawk trim
    7. Reject   null icao24 OR null on_ground  _rejects/  (OPT-8: cached split)
    8. Dedup    dropDuplicates(icao24, time_position)  (OPT-5: hash-based, no sort)
    9. Profile  after dedup
    10. Derive   snapshot_ts, flight_date
    11. Profile  before MERGE
    12. MERGE    Delta SCD1, partitioned by flight_date

    Returns (input_count, clean_count, reject_count)
    """
    logger.info(" state_vectors | dt=%s ", partition_date)
    t0 = time.time()

    raw = read_bronze_partition(
        spark, s3_client,
        cfg["bronze"]["states"], partition_date, "states",
        nested_dim=None,
    )
    if raw is None:
        return 0, 0, 0

    flat = flatten_record_fields(raw, _STATE_VECTOR_FIELDS)

    #  Profile after flatten
    # m_flat = profile_stage(flat, "state_vectors/after_flatten", partition_date)
    # input_count = m_flat["total_records"]
    # input_count is now computed directly (we removed the early profile_stage after flatten)
    # input_count = flat.count()
    input_count = flat.count()
    if input_count == 0:
        logger.info("state_vectors | no records after flatten | dt=%s", partition_date)
        return 0, 0, 0

    # OPT-4: tune shuffle partitions based on actual row count
    _set_shuffle_partitions(spark, input_count)

    #  Dynamic schema alignment
    _sv_raw_schema = {k: v for k, v in cfg["schemas"]["state_vectors"].items()
                      if k not in {"snapshot_ts", "flight_date", "silver_processed_at",
                                   "ingestion_id", "bronze_source"}}
    flat = align_schema_to_target(flat, _sv_raw_schema, "state_vectors")

    # OPT-7: coalesce to match data volume  avoids hundreds of near-empty tasks
    target_parts = _coalesce_partitions(input_count)
    flat = flat.coalesce(target_parts)
    logger.info(
        "state_vectors | coalesced to %d partitions | input_count=%d",
        target_parts, input_count,
    )

    #  Type casting
    typed = (
        flat
        .withColumn("time_position",   F.col("time_position").cast(LongType()))
        .withColumn("last_contact",    F.col("last_contact").cast(LongType()))
        .withColumn("latitude",        F.col("latitude").cast(DoubleType()))
        .withColumn("longitude",       F.col("longitude").cast(DoubleType()))
        .withColumn("baro_altitude",   F.col("baro_altitude").cast(DoubleType()))
        .withColumn("geo_altitude",    F.col("geo_altitude").cast(DoubleType()))
        .withColumn("velocity",        F.col("velocity").cast(DoubleType()))
        .withColumn("true_track",      F.col("true_track").cast(DoubleType()))
        .withColumn("vertical_rate",   F.col("vertical_rate").cast(DoubleType()))
        .withColumn("on_ground",       F.col("on_ground").cast(BooleanType()))
        .withColumn("spi",             F.col("spi").cast(BooleanType()))
        .withColumn("position_source", F.col("position_source").cast(IntegerType()))
        .withColumn("category",        F.col("category").cast(IntegerType()))
    )

    #  Standardization
    std = (
        typed
        .withColumn("icao24",   F.upper(F.trim(F.col("icao24"))))
        .withColumn("callsign", F.trim(F.col("callsign")))
        .withColumn("squawk",   F.trim(F.col("squawk")))
    )

    #  Reject routing (OPT-8: input cached inside route_rejects)
    null_rules_sv = cfg["null_rules"]["state_vectors"]
    required  = [k for k, v in null_rules_sv.items() if v == "required"]
    warn_flds = [k for k, v in null_rules_sv.items() if v == "warn"]
    clean, reject_count = route_rejects(
        std, required, "state_vectors", cfg["silver"]["rejects"], partition_date,
        warn_fields=warn_flds,
    )

    #  Deduplication: OPT-5  dropDuplicates (hash-based, no shuffle-then-sort)
    # state_vectors natural key: (icao24, time_position)
    # These are effectively unique per Bronze run (transponder epoch per aircraft).
    # dropDuplicates is correct here  any row for the same key is the same snapshot.
    # We keep window dedup only for flights where richness scoring is needed.
    dedup_keys = cfg["dedup_keys"]["state_vectors"]
    deduped    = clean.dropDuplicates(dedup_keys)

    # Profile after dedup  confirm partition distribution
    profile_stage(deduped, "state_vectors/after_dedup", partition_date,
                  extra={"reject_count": reject_count})

    #  Derived columns + lineage
    processed_ts = F.lit(processed_at.isoformat()).cast(TimestampType())
    silver_df = (
        deduped
        .withColumn("snapshot_ts",
                    F.when(F.col("time_position").isNotNull(),
                           F.to_timestamp(F.from_unixtime(F.col("time_position")))
                           ).otherwise(F.lit(None).cast(TimestampType()))
                    )
        .withColumn("flight_date",
                    F.when(F.col("time_position").isNotNull(),
                           F.to_date(F.from_unixtime(F.col("time_position")))
                           ).otherwise(F.lit(partition_date).cast(DateType()))
                    )
        .withColumnRenamed("_ingestion_id",  "ingestion_id")
        .withColumnRenamed("_bronze_source", "bronze_source")
        .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
        .withColumn("silver_processed_at", processed_ts)
        .drop("sensors", "_ingested_at", "_endpoint",
              "_env_airport", "_env_snapshot_time", "_file_path")
    )

    silver_df = silver_df.persist(StorageLevel.MEMORY_AND_DISK)

    # Profile before MERGE  this becomes clean_count and materializes final output
    m_silver = profile_stage(silver_df, "state_vectors/before_merge", partition_date,
                             compute_count_when_disabled=True)
    clean_count = m_silver["total_records"]
    log_dedup_summary("state_vectors", partition_date, input_count, reject_count, clean_count)

    logger.info(
        "state_vectors | input=%d reject=%d clean=%d | dt=%s | %.1fs",
        input_count, reject_count, clean_count, partition_date, time.time() - t0,
                                                                )

    apply_scd1(
        spark, silver_df,
        cfg["silver"]["state_vectors"],
        dedup_keys, "state_vectors",
        force_reprocess=cfg.get("force_reprocess", False),
    )

    # FIX: maintenance stays routed through optimize_delta_table(), but that
    # function now exits immediately unless SILVER_MAINTENANCE_ENABLED=true.
    optimize_delta_table(
        spark, cfg["silver"]["state_vectors"], "state_vectors",
        zorder_cols=["icao24"],
    )

    silver_df.unpersist()
    clean.unpersist()
    _restore_shuffle_partitions(spark)
    return input_count, clean_count, reject_count

# Transformation 2  silver.flights

_FLIGHT_FIELDS = [
    "icao24", "firstSeen", "lastSeen",
    "estDepartureAirport", "estArrivalAirport", "callsign",
]


def transform_flights(
        spark:          SparkSession,
        s3_client,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> Tuple[int, int, int]:
    """
    Bronze (arrivals + departures + flights_interval + flights_aircraft)
     silver.flights

    Stable version:
      1. Read and align all 4 Bronze sources
      2. Union them
      3. Cast + standardize
      4. Count once, repartition once, then cache
      5. Reject split on cached processed DataFrame
      6. Window dedup + source aggregation
      7. Derived columns
      8. Profile before MERGE
      9. MERGE to Delta

    Returns (input_count, clean_count, reject_count)
    """
    logger.info(" flights | dt=%s ", partition_date)
    t0 = time.time()

    sources = [
        ("arrivals",         "arrivals",         "airport"),
        ("departures",       "departures",       "airport"),
        ("flights_interval", "flights_interval", None),
        ("flights_aircraft", "flights_aircraft", "icao24"),
    ]

    _fl_raw_schema = {k: v for k, v in cfg["schemas"]["flights"].items()
                      if k not in {"first_seen_ts", "last_seen_ts", "flight_date",
                                   "flight_duration_min", "data_sources",
                                   "silver_processed_at", "ingestion_id"}}

    frames: List[DataFrame] = []
    for label, cfg_key, dim in sources:
        raw = read_bronze_partition(
            spark, s3_client,
            cfg["bronze"][cfg_key], partition_date, label, nested_dim=dim,
        )
        if raw is not None:
            flat = flatten_record_fields(raw, _FLIGHT_FIELDS)
            flat = align_schema_to_target(flat, _fl_raw_schema, f"flights/{label}")
            frames.append(flat)

    if not frames:
        logger.info("flights | no Bronze data for dt=%s  skipping", partition_date)
        return 0, 0, 0

    combined = frames[0]
    for f in frames[1:]:
        combined = combined.union(f)

    profile_stage(
        combined,
        "flights/after_union",
        partition_date,
        extra={"sources_read": len(frames)}
    )

    processed = (
        combined
        .withColumn("firstSeen", F.col("firstSeen").cast(LongType()))
        .withColumn("lastSeen",  F.col("lastSeen").cast(LongType()))
        .withColumn("icao24",    F.upper(F.trim(F.col("icao24"))))
        .withColumn("callsign",  F.trim(F.col("callsign")))
        .withColumn("estDepartureAirport", F.upper(F.trim(F.col("estDepartureAirport"))))
        .withColumn("estArrivalAirport",   F.upper(F.trim(F.col("estArrivalAirport"))))
    )

    input_count = processed.count()
    if input_count == 0:
        return 0, 0, 0

    _set_shuffle_partitions(spark, input_count)

    target_parts = max(4, min(16, input_count // 2000))
    processed = processed.repartition(target_parts).cache()
    logger.info("FORCED repartition  %d", target_parts)

    profile_stage(
        processed,
        "flights/after_repartition",
        partition_date,
        extra={"target_partitions": target_parts}
    )

    null_rules_fl = cfg["null_rules"]["flights"]
    required  = [k for k, v in null_rules_fl.items() if v == "required"]
    warn_flds = [k for k, v in null_rules_fl.items() if v == "warn"]

    clean, reject_count = route_rejects(
        processed, required, "flights", cfg["silver"]["rejects"], partition_date,
        warn_fields=warn_flds,
    )
    processed.unpersist()

    profile_stage(
        clean,
        "flights/after_rejects",
        partition_date,
        extra={"reject_count": reject_count}
    )

    clean = clean.cache()

    dedup_keys = cfg["dedup_keys"]["flights"]
    win = Window.partitionBy(*dedup_keys).orderBy(
        F.desc(F.coalesce(F.col("callsign"),            F.lit(""))),
        F.desc(F.coalesce(F.col("estDepartureAirport"), F.lit(""))),
        F.desc(F.coalesce(F.col("estArrivalAirport"),   F.lit(""))),
        F.to_timestamp(F.col("_ingested_at")).desc(),
    )
    best = (
        clean
        .withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    sources_agg = (
        clean
        .groupBy(*dedup_keys)
        .agg(
            F.concat_ws(",", F.sort_array(F.collect_set("_bronze_source")))
            .alias("data_sources")
        )
    )

    deduped = best.join(F.broadcast(sources_agg), on=dedup_keys, how="left")
    clean.unpersist()

    profile_stage(
        deduped,
        "flights/after_dedup",
        partition_date,
        extra={"reject_count": reject_count, "sources_read": len(frames)}
    )

    processed_ts = F.lit(processed_at.isoformat()).cast(TimestampType())
    silver_df = (
        deduped
        .withColumn("first_seen_ts",
                    F.when(F.col("firstSeen").isNotNull(),
                           F.to_timestamp(F.from_unixtime(F.col("firstSeen")))
                           ).otherwise(F.lit(None).cast(TimestampType()))
                    )
        .withColumn("last_seen_ts",
                    F.when(F.col("lastSeen").isNotNull(),
                           F.to_timestamp(F.from_unixtime(F.col("lastSeen")))
                           ).otherwise(F.lit(None).cast(TimestampType()))
                    )
        .withColumn("flight_date",
                    F.when(F.col("firstSeen").isNotNull(),
                           F.to_date(F.from_unixtime(F.col("firstSeen")))
                           ).otherwise(F.lit(partition_date).cast(DateType()))
                    )
        .withColumn("flight_duration_min",
                    F.when(
                        F.col("firstSeen").isNotNull() & F.col("lastSeen").isNotNull(),
                        (F.col("lastSeen") - F.col("firstSeen")) / 60.0
                    ).otherwise(F.lit(None).cast(DoubleType()))
                    )
        .withColumnRenamed("_ingestion_id", "ingestion_id")
        .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
        .withColumn("silver_processed_at", processed_ts)
        .drop("_ingested_at", "_endpoint", "_bronze_source",
              "_env_airport", "_env_snapshot_time", "_file_path")
    )

    silver_df = silver_df.persist(StorageLevel.MEMORY_AND_DISK)

    m_silver = profile_stage(
        silver_df,
        "flights/before_merge",
        partition_date,
        compute_count_when_disabled=True
    )
    clean_count = m_silver["total_records"]
    log_dedup_summary("flights", partition_date, input_count, reject_count, clean_count)

    logger.info(
        "flights | input=%d reject=%d clean=%d | dt=%s | %.1fs",
        input_count, reject_count, clean_count, partition_date, time.time() - t0,
                                                                )

    apply_scd1(
        spark, silver_df,
        cfg["silver"]["flights"],
        dedup_keys, "flights",
        force_reprocess=cfg.get("force_reprocess", False),
    )

    optimize_delta_table(
        spark, cfg["silver"]["flights"], "flights",
        zorder_cols=["icao24"],
    )

    silver_df.unpersist()
    _restore_shuffle_partitions(spark)
    return input_count, clean_count, reject_count


# Transformation 3  silver.airport_traffic

def transform_airport_traffic(
        spark:          SparkSession,
        s3_client,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> Tuple[int, int, int]:
    """
    Bronze (arrivals + departures)  silver.airport_traffic

    OPT-5: dropDuplicates for dedup (key is 4-column, effectively unique per run).
    OPT-7: coalesce after union.
    OPT-8: route_rejects caches input.
    profile_stage called after flatten, after dedup, before MERGE.

    Returns (input_count, clean_count, reject_count)
    """
    logger.info(" airport_traffic | dt=%s ", partition_date)
    t0 = time.time()

    _at_raw_schema = {k: v for k, v in cfg["schemas"]["airport_traffic"].items()
                      if k not in {"first_seen_ts", "last_seen_ts", "flight_date",
                                   "silver_processed_at", "ingestion_id",
                                   "airport", "direction"}}

    frames: List[DataFrame] = []
    for direction, cfg_key in [
        ("arrival",   "arrivals"),
        ("departure", "departures"),
    ]:
        raw = read_bronze_partition(
            spark, s3_client,
            cfg["bronze"][cfg_key], partition_date, direction,
            nested_dim="airport",
        )
        if raw is None:
            continue

        flat = flatten_record_fields(raw, _FLIGHT_FIELDS)
        flat = align_schema_to_target(flat, _at_raw_schema, f"airport_traffic/{direction}")

        flat_with_dir = (
            flat
            .withColumn("direction", F.lit(direction))
            .withColumn("_path_airport",
                        F.upper(
                            F.regexp_extract(
                                F.col("_file_path"),
                                r"/airport=([A-Za-z0-9]{3,4})/",
                                1,
                            )
                        ))
            .withColumn("airport",
                        F.when(
                            F.col("_path_airport").isNotNull() &
                            (F.col("_path_airport") != ""),
                            F.col("_path_airport")
                        ).otherwise(F.upper(F.trim(F.col("_env_airport"))))
                        )
            .drop("_path_airport", "_file_path")
        )
        frames.append(flat_with_dir)

    if not frames:
        logger.info("airport_traffic | no arrivals/departures Bronze data for dt=%s",
                    partition_date)
        return 0, 0, 0

    combined = frames[0]
    for f in frames[1:]:
        combined = combined.union(f)

    # Profile after union
    m_union = profile_stage(combined, "airport_traffic/after_union", partition_date,
                            compute_count_when_disabled=True)
    input_count = m_union["total_records"]
    if input_count == 0:
        return 0, 0, 0

    # OPT-4
    _set_shuffle_partitions(spark, input_count)

    # OPT-7
    target_parts = _coalesce_partitions(input_count)
    combined     = combined.coalesce(target_parts)

    #  Type casting + standardization
    processed_ts = F.lit(processed_at.isoformat()).cast(TimestampType())
    std = (
        combined
        .filter(F.col("airport").isNotNull() & (F.col("airport") != ""))
        .withColumn("firstSeen",           F.col("firstSeen").cast(LongType()))
        .withColumn("lastSeen",            F.col("lastSeen").cast(LongType()))
        .withColumn("icao24",              F.upper(F.trim(F.col("icao24"))))
        .withColumn("callsign",            F.trim(F.col("callsign")))
        .withColumn("estDepartureAirport", F.upper(F.trim(F.col("estDepartureAirport"))))
        .withColumn("estArrivalAirport",   F.upper(F.trim(F.col("estArrivalAirport"))))
    )

    # OPT-8: route_rejects caches std before filter split
    clean, reject_count = route_rejects(
        std, ["icao24", "firstSeen", "airport"],
        "airport_traffic", cfg["silver"]["rejects"], partition_date,
        warn_fields=["callsign", "estDepartureAirport", "estArrivalAirport"],
    )

    #  OPT-5: dropDuplicates
    # airport_traffic key: (airport, direction, icao24, firstSeen)  4 columns,
    # highly specific. Any row for the same key represents the same event.
    dedup_keys = cfg["dedup_keys"]["airport_traffic"]
    deduped    = clean.dropDuplicates(dedup_keys)

    profile_stage(deduped, "airport_traffic/after_dedup", partition_date,
                  extra={"reject_count": reject_count})

    #  Derived columns + lineage
    silver_df = (
        deduped
        .withColumn("first_seen_ts",
                    F.when(F.col("firstSeen").isNotNull(),
                           F.to_timestamp(F.from_unixtime(F.col("firstSeen")))
                           ).otherwise(F.lit(None).cast(TimestampType()))
                    )
        .withColumn("last_seen_ts",
                    F.when(F.col("lastSeen").isNotNull(),
                           F.to_timestamp(F.from_unixtime(F.col("lastSeen")))
                           ).otherwise(F.lit(None).cast(TimestampType()))
                    )
        .withColumn("flight_date",
                    F.when(F.col("firstSeen").isNotNull(),
                           F.to_date(F.from_unixtime(F.col("firstSeen")))
                           ).otherwise(F.lit(partition_date).cast(DateType()))
                    )
        .withColumnRenamed("_ingestion_id", "ingestion_id")
        .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
        .withColumn("silver_processed_at", processed_ts)
        .drop("_ingested_at", "_endpoint", "_bronze_source",
              "_env_airport", "_env_snapshot_time")
    )

    silver_df = silver_df.persist(StorageLevel.MEMORY_AND_DISK)

    m_silver = profile_stage(silver_df, "airport_traffic/before_merge", partition_date,
                             compute_count_when_disabled=True)
    clean_count = m_silver["total_records"]
    log_dedup_summary("airport_traffic", partition_date, input_count, reject_count, clean_count)

    logger.info(
        "airport_traffic | input=%d reject=%d clean=%d | dt=%s | %.1fs",
        input_count, reject_count, clean_count, partition_date, time.time() - t0,
                                                                )

    apply_scd1(
        spark, silver_df,
        cfg["silver"]["airport_traffic"],
        dedup_keys, "airport_traffic",
        force_reprocess=cfg.get("force_reprocess", False),
    )

    optimize_delta_table(
        spark, cfg["silver"]["airport_traffic"], "airport_traffic",
        zorder_cols=["airport"],
    )

    silver_df.unpersist()
    clean.unpersist()
    _restore_shuffle_partitions(spark)
    return input_count, clean_count, reject_count


# Transformation 4  silver.aircraft_scd2  (SCD Type 2)

def transform_aircraft_scd2(
        spark:          SparkSession,
        s3_client,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> Tuple[int, int]:
    """
    silver.state_vectors  silver.aircraft_scd2

    Important fix:
      state_vectors.flight_date is event date derived from OpenSky time_position.
      Bronze dt is ingestion/processing partition date. These can differ by one
      day. Therefore SCD2 now reads source_partition_date=partition_date, not
      flight_date=partition_date and not silver_processed_at=current_run.

    Why not silver_processed_at?
      Change-aware MERGE skips unchanged rows, so unchanged reruns do not refresh
      silver_processed_at. source_partition_date is the stable input marker.

    Returns (new_versions_inserted, rows_expired)
    """
    logger.info(" aircraft_scd2 | dt=%s ", partition_date)
    t0 = time.time()

    sv_path = cfg["silver"]["state_vectors"]

    if not DeltaTable.isDeltaTable(spark, sv_path):
        logger.info("SCD2 | state_vectors table doesn't exist yet  skipping SCD2")
        return 0, 0

    base_sv = (
        spark.read.format("delta").load(sv_path)
        .filter(F.col("icao24").isNotNull())
        .filter(F.col("callsign").isNotNull() | F.col("origin_country").isNotNull())
    )

    if "source_partition_date" in base_sv.columns:
        sv_df = base_sv.filter(
            F.col("source_partition_date") == F.lit(partition_date).cast(DateType())
        )
        m_sv = profile_stage(
            sv_df,
            "aircraft_scd2/state_vectors_source_partition",
            partition_date,
            compute_count_when_disabled=True,
        )
    else:
        logger.warning(
            "SCD2 | source_partition_date missing from existing state_vectors Delta table; "
            "using Bronze states for this partition as the current-run SCD2 source instead of running SQL ALTER TABLE."
        )
        raw = read_bronze_partition(
            spark, s3_client,
            cfg["bronze"]["states"], partition_date, "states_scd2",
            nested_dim=None,
        )
        if raw is None:
            logger.info("SCD2 | no Bronze states data for dt=%s", partition_date)
            return 0, 0
        sv_df = (
            flatten_record_fields(raw, _STATE_VECTOR_FIELDS)
            .withColumn("time_position", F.col("time_position").cast(LongType()))
            .withColumn("icao24", F.upper(F.trim(F.col("icao24"))))
            .withColumn("callsign", F.trim(F.col("callsign")))
            .filter(F.col("icao24").isNotNull())
            .filter(F.col("callsign").isNotNull() | F.col("origin_country").isNotNull())
            .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
            .withColumn(
                "flight_date",
                F.when(
                    F.col("time_position").isNotNull(),
                    F.to_date(F.from_unixtime(F.col("time_position"))),
                ).otherwise(F.lit(partition_date).cast(DateType())),
            )
        )
        m_sv = profile_stage(
            sv_df,
            "aircraft_scd2/bronze_states_current_partition",
            partition_date,
            compute_count_when_disabled=True,
        )

    if m_sv["total_records"] == 0:
        logger.info("SCD2 | no state_vectors data for dt=%s", partition_date)
        return 0, 0

    try:
        group_cols = ["flight_date"]
        if "source_partition_date" in sv_df.columns:
            group_cols.insert(0, "source_partition_date")
        date_dist = (
            sv_df.groupBy(*group_cols)
            .agg(F.count("*").alias("rows"))
            .orderBy(*group_cols)
            .collect()
        )
        logger.info(
            "SCD2 SOURCE DATE DISTRIBUTION | requested_dt=%s | %s",
            partition_date,
            ", ".join(
                " ".join(f"{c}={r[c]}" for c in group_cols) + f" rows={r['rows']}"
                for r in date_dist
            ),
        )
    except Exception as exc:
        logger.debug("SCD2 date distribution log skipped: %s", exc)

    # One row per icao24  latest callsign/country among rows from this source partition.
    win    = Window.partitionBy("icao24").orderBy(F.col("time_position").desc())
    latest = (
        sv_df
        .withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("icao24", "callsign", "origin_country")
    )

    profile_stage(latest, "aircraft_scd2/latest_per_icao24", partition_date)

    new_v, expired = apply_scd2(
        spark=spark,
        new_df=latest,
        delta_path=cfg["silver"]["aircraft_scd2"],
        natural_key="icao24",
        tracked_cols=["callsign", "origin_country"],
        partition_date=partition_date,
        table_name="aircraft_scd2",
    )

    optimize_delta_table(
        spark, cfg["silver"]["aircraft_scd2"], "aircraft_scd2",
        zorder_cols=["icao24"],
    )

    logger.info(
        "aircraft_scd2 | new_versions=%d expired=%d | dt=%s | %.1fs",
        new_v, expired, partition_date, time.time() - t0,
                                        )
    return new_v, expired


# Transformation 5  silver.daily_airport_summary

def transform_daily_airport_summary(
        spark:          SparkSession,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> int:
    """
    silver.airport_traffic + silver.flights  silver.daily_airport_summary

    Aggregates per-airport daily statistics:
      total_arrivals           flights arriving at this airport this day
      total_departures         flights departing this airport this day
      total_movements          arrivals + departures
      unique_aircraft          distinct icao24 codes seen at airport
      avg_flight_duration_min  average duration of completed flights via this airport
      pct_with_callsign        % of movements where callsign was known
      busiest_hour_utc         UTC hour (0-23) with most movements

    OPT-2: replaced at_df.limit(1).count() with profile_stage.
    profile_stage called after groupBy, after join, before MERGE.

    Returns clean_count (airport rows written)
    """
    logger.info(" daily_airport_summary | dt=%s ", partition_date)
    t0 = time.time()

    at_path = cfg["silver"]["airport_traffic"]
    fl_path = cfg["silver"]["flights"]

    if not DeltaTable.isDeltaTable(spark, at_path):
        logger.info("daily_airport_summary | airport_traffic table not ready  skipping")
        return 0

    at_df = (
        spark.read.format("delta").load(at_path)
        .filter(F.col("flight_date") == F.lit(partition_date).cast(DateType()))
    )

    # OPT-2: profile_stage replaces limit(1).count()
    m_at = profile_stage(at_df, "daily_airport_summary/airport_traffic_read", partition_date,
                         compute_count_when_disabled=True)
    if m_at["total_records"] == 0:
        logger.info("daily_airport_summary | no airport_traffic data for dt=%s", partition_date)
        return 0

    #  Core aggregation
    summary = (
        at_df
        .groupBy("airport", "flight_date")
        .agg(
            F.sum(F.when(F.col("direction") == "arrival",   1).otherwise(0))
            .alias("total_arrivals"),
            F.sum(F.when(F.col("direction") == "departure", 1).otherwise(0))
            .alias("total_departures"),
            F.count("*").alias("total_movements"),
            F.countDistinct("icao24").alias("unique_aircraft"),
            F.round(
                F.sum(F.when(F.col("callsign").isNotNull(), 1).otherwise(0))
                / F.count("*") * 100.0,
                2
            ).alias("pct_with_callsign"),
            )
    )

    profile_stage(summary, "daily_airport_summary/after_groupby", partition_date)

    #  Average flight duration  join from silver.flights
    if DeltaTable.isDeltaTable(spark, fl_path):
        fl_df = (
            spark.read.format("delta").load(fl_path)
            .filter(F.col("flight_date") == F.lit(partition_date).cast(DateType()))
            .filter(F.col("flight_duration_min").isNotNull())
        )
        dep_duration = (
            fl_df
            .filter(F.col("estDepartureAirport").isNotNull())
            .groupBy(F.col("estDepartureAirport").alias("airport"))
            .agg(F.round(F.avg("flight_duration_min"), 2).alias("avg_flight_duration_min"))
        )
        # dep_duration is tiny (one row per airport)  broadcast it
        summary = summary.join(F.broadcast(dep_duration), on="airport", how="left")
    else:
        summary = summary.withColumn("avg_flight_duration_min", F.lit(None).cast(DoubleType()))

    #  Busiest hour
    hourly = (
        at_df
        .filter(F.col("first_seen_ts").isNotNull())
        .withColumn("hour_utc", F.hour(F.col("first_seen_ts")))
        .groupBy("airport", "flight_date", "hour_utc")
        .agg(F.count("*").alias("_hour_count"))
    )
    win_hour = Window.partitionBy("airport", "flight_date").orderBy(
        F.col("_hour_count").desc()
    )
    busiest = (
        hourly
        .withColumn("_rn", F.row_number().over(win_hour))
        .filter(F.col("_rn") == 1)
        .select("airport", "flight_date", F.col("hour_utc").alias("busiest_hour_utc"))
    )

    result = (
        summary
        .join(busiest, on=["airport", "flight_date"], how="left")
        .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
        .withColumn("silver_processed_at",
                    F.lit(processed_at.isoformat()).cast(TimestampType()))
    )

    m_result = profile_stage(result, "daily_airport_summary/before_merge", partition_date,
                             compute_count_when_disabled=True)
    clean_count = m_result["total_records"]

    merge_into_delta(
        spark, result,
        cfg["silver"]["daily_airport_summary"],
        merge_keys=["airport", "flight_date"],
        table_name="daily_airport_summary",
        partition_col="flight_date",
        force_reprocess=cfg.get("force_reprocess", False),
    )

    optimize_delta_table(
        spark, cfg["silver"]["daily_airport_summary"], "daily_airport_summary",
        zorder_cols=["airport"],
    )

    logger.info(
        "daily_airport_summary | airports=%d | dt=%s | %.1fs",
        clean_count, partition_date, time.time() - t0,
                                     )
    return clean_count


# Transformation 6  silver.flight_routes

def transform_flight_routes(
        spark:          SparkSession,
        cfg:            Dict[str, Any],
        partition_date: str,
        processed_at:   datetime,
) -> int:
    """
    silver.flights  silver.flight_routes

    Idempotency fix:
      The previous version added today's counts directly to the cumulative route
      table, so rerunning the same dt double-counted. This version first upserts
      one deterministic daily contribution table, then rebuilds the cumulative
      route table from that daily table. Rerunning the same dt replaces the same
      daily keys and does not add the day twice.

    Optional config:
      cfg["silver"]["flight_routes_daily"] can override the daily Delta path.
      Default: <flight_routes_path>_daily

    Returns clean_count (routes processed today)
    """
    logger.info(" flight_routes | dt=%s ", partition_date)
    t0 = time.time()

    fl_path    = cfg["silver"]["flights"]
    route_path = cfg["silver"]["flight_routes"]
    route_daily_path = cfg["silver"].get(
        "flight_routes_daily",
        route_path.rstrip("/") + "_daily",
        )

    if not DeltaTable.isDeltaTable(spark, fl_path):
        logger.info("flight_routes | flights table not ready  skipping")
        return 0

    today_flights = (
        spark.read.format("delta").load(fl_path)
        .filter(F.col("flight_date") == F.lit(partition_date).cast(DateType()))
        .filter(F.col("estDepartureAirport").isNotNull())
        .filter(F.col("estArrivalAirport").isNotNull())
        .filter(F.col("estDepartureAirport") != F.col("estArrivalAirport"))
    )

    m_flights = profile_stage(
        today_flights,
        "flight_routes/today_flights_read",
        partition_date,
        compute_count_when_disabled=True,
    )
    if m_flights["total_records"] == 0:
        logger.info("flight_routes | no flights with both airports for dt=%s", partition_date)
        return 0

    today_routes_daily = (
        today_flights
        .groupBy("estDepartureAirport", "estArrivalAirport", "flight_date")
        .agg(
            F.count("*").alias("flight_count"),
            F.sum(F.coalesce(F.col("flight_duration_min"), F.lit(0.0))).alias("duration_sum"),
            F.count("flight_duration_min").alias("duration_record_count"),
            F.countDistinct("icao24").alias("unique_aircraft_count"),
            F.min("flight_date").alias("first_seen_date"),
            F.max("flight_date").alias("last_seen_date"),
        )
        .withColumnRenamed("estDepartureAirport", "departure_airport")
        .withColumnRenamed("estArrivalAirport",   "arrival_airport")
        .withColumn(
            "avg_duration_min",
            F.when(F.col("duration_record_count") > 0,
                   F.round(F.col("duration_sum") / F.col("duration_record_count"), 2))
            .otherwise(F.lit(None).cast(DoubleType())),
            )
        .withColumn("source_partition_date", F.lit(partition_date).cast(DateType()))
        .withColumn("silver_processed_at",
                    F.lit(processed_at.isoformat()).cast(TimestampType()))
    )

    today_routes_daily = today_routes_daily.persist(StorageLevel.MEMORY_AND_DISK)

    m_routes = profile_stage(
        today_routes_daily,
        "flight_routes/today_routes_daily",
        partition_date,
        compute_count_when_disabled=True,
    )
    clean_count = m_routes["total_records"]

    if DeltaTable.isDeltaTable(spark, route_path) and not DeltaTable.isDeltaTable(spark, route_daily_path):
        logger.warning(
            "flight_routes idempotency migration | cumulative table exists but daily "
            "contribution table is missing at %s. Cumulative routes will now be rebuilt "
            "from daily contributions available from this run onward. Backfill older dates "
            "to reconstruct full history.",
            route_daily_path,
        )

    # Upsert/replace today's deterministic contribution. This is the idempotency key.
    daily_merge_metrics = merge_into_delta(
        spark=spark,
        new_df=today_routes_daily,
        delta_path=route_daily_path,
        merge_keys=["departure_airport", "arrival_airport", "flight_date"],
        table_name="flight_routes_daily",
        partition_col="flight_date",
        force_reprocess=cfg.get("force_reprocess", False),
    )

    daily_changed = _delta_operation_changed(daily_merge_metrics)
    route_exists = DeltaTable.isDeltaTable(spark, route_path)
    if route_exists and not daily_changed and not cfg.get("force_reprocess", False):
        logger.info(
            "flight_routes cumulative rebuild skipped | reason=no daily contribution changes | dt=%s | routes_today=%d",
            partition_date, clean_count,
        )
        today_routes_daily.unpersist()
        logger.info(
            "flight_routes | routes_today=%d | dt=%s | %.1fs",
            clean_count, partition_date, time.time() - t0,
                                         )
        return clean_count

    daily_all = spark.read.format("delta").load(route_daily_path)

    cumulative = (
        daily_all
        .groupBy("departure_airport", "arrival_airport")
        .agg(
            F.sum("flight_count").alias("flight_count"),
            F.sum("duration_sum").alias("duration_sum"),
            F.sum("duration_record_count").alias("duration_record_count"),
            F.sum("unique_aircraft_count").alias("unique_aircraft_count"),
            F.min("first_seen_date").alias("first_seen_date"),
            F.max("last_seen_date").alias("last_seen_date"),
        )
        .withColumn(
            "avg_duration_min",
            F.when(F.col("duration_record_count") > 0,
                   F.round(F.col("duration_sum") / F.col("duration_record_count"), 2))
            .otherwise(F.lit(None).cast(DoubleType())),
            )
        .drop("duration_sum", "duration_record_count")
        .withColumn("silver_processed_at",
                    F.lit(processed_at.isoformat()).cast(TimestampType()))
    )

    cumulative = cumulative.persist(StorageLevel.MEMORY_AND_DISK)
    profile_stage(cumulative, "flight_routes/cumulative_rebuild", partition_date,
                  compute_count_when_disabled=True)

    overwrite_t0 = time.time()
    (
        cumulative.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("mergeSchema",     "true")
        .save(route_path)
    )
    logger.info(
        "flight_routes cumulative overwrite complete | path=%s | duration=%.1fs",
        route_path, time.time() - overwrite_t0,
                    )
    _log_delta_last_operation(spark, route_path, "flight_routes")

    optimize_delta_table(
        spark, route_path, "flight_routes",
        zorder_cols=["departure_airport", "arrival_airport"],
    )

    today_routes_daily.unpersist()
    cumulative.unpersist()

    logger.info(
        "flight_routes | routes_today=%d | dt=%s | %.1fs",
        clean_count, partition_date, time.time() - t0,
                                     )
    return clean_count


# Silver Audit Writer

class SilverAuditWriter:
    """
    Records Silver transformation outcomes.
    Flushes to: s3a://silver/_audit/dt=YYYY-MM-DD/run_id=UUID/events.ndjson

    The dt= folder uses the EARLIEST partition_date from this run's events,
    not today's date, so backfill audit records land in the correct partition.

    Query both layers together in DuckDB:
      SELECT * FROM 's3://silver/_audit/**/*.ndjson'
      UNION ALL
      SELECT * FROM 's3://bronze/_audit/**/*.ndjson'
    """

    def __init__(self, run_id: str):
        self._run_id  = run_id
        self._events: List[Dict] = []

    def record(
            self,
            table:          str,
            partition_date: str,
            status:         str,
            input_records:  int   = 0,
            clean_records:  int   = 0,
            reject_count:   int   = 0,
            duration_sec:   float = 0.0,
            error:          str   = "",
    ) -> None:
        self._events.append({
            "run_id":         self._run_id,
            "layer":          "silver",
            "table":          table,
            "partition_date": partition_date,
            "status":         status,
            "input_records":  input_records,
            "clean_records":  clean_records,
            "reject_count":   reject_count,
            "duration_sec":   round(duration_sec, 3),
            "error":          error,
            "recorded_at":    datetime.now(timezone.utc).isoformat(),
        })

    def flush(self, spark: SparkSession, audit_base_path: str) -> None:
        if not self._events:
            return
        earliest_dt = min(e["partition_date"] for e in self._events)
        ndjson      = "\n".join(json.dumps(e) for e in self._events)
        (
            spark.createDataFrame([(ndjson,)], schema="value string")
            .coalesce(1)
            .write.mode("overwrite")
            .text(f"{audit_base_path}/dt={earliest_dt}/run_id={self._run_id}")
        )
        logger.info(
            "Silver audit flushed | events=%d | path=%s/dt=%s/run_id=%s",
            len(self._events), audit_base_path, earliest_dt, self._run_id,
        )

    def print_summary(self) -> None:
        if not self._events:
            return
        w = 22
        total_input = sum(e["input_records"] for e in self._events)
        total_clean = sum(e["clean_records"] for e in self._events)
        total_rejects = sum(e["reject_count"] for e in self._events)
        total_duration = sum(e["duration_sec"] for e in self._events)
        successful = sum(1 for e in self._events if e["status"] == "success")
        failed = sum(1 for e in self._events if e["status"] == "failed")
        throughput = (total_input / total_duration) if total_duration > 0 else 0.0
        logger.info("")
        logger.info("  SILVER TRANSFORMATION SUMMARY")
        logger.info(
            "  %-*s  %-12s  %-10s  %8s  %8s  %8s  %8s",
            w, "TABLE", "DATE", "STATUS", "INPUT", "CLEAN", "REJECTS", "TIME",
        )
        logger.info("  " + "-" * (w + 66))
        for e in self._events:
            logger.info(
                "  %-*s  %-12s  %-10s  %8d  %8d  %8d  %7.1fs",
                w, e["table"], e["partition_date"], e["status"],
                e["input_records"], e["clean_records"],
                e["reject_count"], e["duration_sec"],
            )
        logger.info("  " + "-" * (w + 66))
        logger.info(
            "  RUN METRICS | tables=%d success=%d failed=%d | input=%d clean=%d rejects=%d | table_time=%.1fs | throughput=%.1f rows/s",
            len(self._events), successful, failed,
            total_input, total_clean, total_rejects,
            total_duration, throughput,
        )
        logger.info(
            "  PROFILE METRICS | full_profile_rows_emitted=%d | sample_limit=%d",
            _PROFILE_FULL_EMITTED, PROFILE_SAMPLE_LIMIT,
        )
        logger.info("")


# Orchestrator

def transform_silver(cfg: Dict[str, Any]) -> None:
    """
    Full Silver transformation entry point.

    Iterates all partition_dates in cfg.
    Runs all six table transformations per date.
    Errors in one table do NOT stop other tables/dates (continue-on-error).
    Idempotent: safe to re-run with the same cfg.

    Backfill pattern:
      Pass `_existing_spark` in cfg to reuse a JVM across multiple days.
      Avoids 3060s SparkSession startup cost per date when backfilling.
    """
    global _CURRENT_RUN_ID
    run_id       = str(uuid.uuid4())
    _CURRENT_RUN_ID = run_id
    run_start    = time.time()
    processed_at = datetime.now(timezone.utc)

    buckets       = cfg.get("buckets", {})
    bronze_bucket = buckets.get("bronze", os.getenv("MINIO_BUCKET_BRONZE", "bronze"))
    silver_bucket = buckets.get("silver", os.getenv("MINIO_BUCKET_SILVER", "silver"))

    logger.info("=" * 65)
    logger.info("Silver Transform START | run_id=%s", run_id)
    logger.info("Dates     : %s", cfg["partition_dates"])
    logger.info("Reprocess : %s", cfg["force_reprocess"])
    logger.info("Buckets   : bronze=%s  silver=%s", bronze_bucket, silver_bucket)
    logger.info("=" * 65)

    _own_spark = "_existing_spark" not in cfg
    spark      = cfg["_existing_spark"] if not _own_spark else build_spark_session(cfg)
    if not _own_spark:
        logger.info("Reusing SparkSession (backfill mode)")

    s3_client = _build_s3_client()
    _ensure_s3_bucket(s3_client, silver_bucket)

    audit  = SilverAuditWriter(run_id)
    errors = 0

    for partition_date in cfg["partition_dates"]:
        logger.info("")
        logger.info(" dt=%s ", partition_date)

        #  Phase 1: Core tables (Bronze  Silver)
        for table_name, transform_fn in [
            ("state_vectors",   transform_state_vectors),
            ("flights",         transform_flights),
            ("airport_traffic", transform_airport_traffic),
        ]:
            t0 = time.time()
            try:
                inp, cln, rej = transform_fn(
                    spark, s3_client, cfg, partition_date, processed_at
                )
                dur    = time.time() - t0
                status = "success" if inp > 0 else "skipped"
                icon   = "" if inp > 0 else ""
                logger.info("%s %-22s | %s | %.1fs", icon, table_name, status, dur)
                audit.record(
                    table=table_name, partition_date=partition_date,
                    status=status, input_records=inp, clean_records=cln,
                    reject_count=rej, duration_sec=dur,
                )
            except Exception as exc:
                dur     = time.time() - t0
                errors += 1
                logger.exception("- %-22s | FAILED: %s", table_name, exc)
                audit.record(
                    table=table_name, partition_date=partition_date,
                    status="failed", duration_sec=dur,
                    error=str(exc)[:500],
                )

        #  Phase 2: SCD2 + derived/aggregate tables (Silver  Silver)

        # Transform 4: aircraft_scd2
        t0 = time.time()
        try:
            new_v, expired = transform_aircraft_scd2(
                spark, s3_client, cfg, partition_date, processed_at
            )
            dur    = time.time() - t0
            status = "success" if (new_v + expired) > 0 else "skipped"
            icon   = "" if status == "success" else ""
            logger.info("%s %-22s | %s | new=%d expired=%d | %.1fs",
                        icon, "aircraft_scd2", status, new_v, expired, dur)
            audit.record(
                table="aircraft_scd2", partition_date=partition_date,
                status=status, input_records=new_v + expired,
                clean_records=new_v, reject_count=0, duration_sec=dur,
            )
        except Exception as exc:
            dur     = time.time() - t0
            errors += 1
            logger.exception("- %-22s | FAILED: %s", "aircraft_scd2", exc)
            audit.record(
                table="aircraft_scd2", partition_date=partition_date,
                status="failed", duration_sec=dur, error=str(exc)[:500],
            )

        # Transform 5: daily_airport_summary
        t0 = time.time()
        try:
            n = transform_daily_airport_summary(
                spark, cfg, partition_date, processed_at
            )
            dur    = time.time() - t0
            status = "success" if n > 0 else "skipped"
            icon   = "" if status == "success" else ""
            logger.info("%s %-22s | %s | airports=%d | %.1fs",
                        icon, "daily_airport_summary", status, n, dur)
            audit.record(
                table="daily_airport_summary", partition_date=partition_date,
                status=status, input_records=n, clean_records=n,
                reject_count=0, duration_sec=dur,
            )
        except Exception as exc:
            dur     = time.time() - t0
            errors += 1
            logger.exception("- %-22s | FAILED: %s", "daily_airport_summary", exc)
            audit.record(
                table="daily_airport_summary", partition_date=partition_date,
                status="failed", duration_sec=dur, error=str(exc)[:500],
            )

        # Transform 6: flight_routes
        t0 = time.time()
        try:
            n = transform_flight_routes(
                spark, cfg, partition_date, processed_at
            )
            dur    = time.time() - t0
            status = "success" if n > 0 else "skipped"
            icon   = "" if status == "success" else ""
            logger.info("%s %-22s | %s | routes=%d | %.1fs",
                        icon, "flight_routes", status, n, dur)
            audit.record(
                table="flight_routes", partition_date=partition_date,
                status=status, input_records=n, clean_records=n,
                reject_count=0, duration_sec=dur,
            )
        except Exception as exc:
            dur     = time.time() - t0
            errors += 1
            logger.exception("- %-22s | FAILED: %s", "flight_routes", exc)
            audit.record(
                table="flight_routes", partition_date=partition_date,
                status="failed", duration_sec=dur, error=str(exc)[:500],
            )

    audit.print_summary()

    try:
        audit.flush(spark, cfg["silver"]["audit"])
    except Exception:
        logger.warning(
            "Silver audit flush failed (non-fatal):\n%s", traceback.format_exc()
        )

    run_dur = time.time() - run_start
    logger.info(
        "=== Silver Transform COMPLETE | errors=%d | run_id=%s | %.1fs ===",
        errors, run_id, run_dur,
    )
    if os.getenv("PAUSE_SPARK_UI", "false").lower() in ("true", "1", "yes"):
        logger.info("PAUSE_SPARK_UI=true  Spark UI is still available. Press Enter to stop Spark.")
        input("Open Spark UI at http://localhost:4040, inspect metrics, then press Enter to exit...")

    if _own_spark:
        spark.stop()

    if errors > 0:
        logger.error("%d transformation(s) failed. Check logs above.", errors)
        sys.exit(1)


# CLI

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OpenSky Silver Transformation (Bronze  Delta Lake)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
EXAMPLES
  # Process yesterday (default):
  python silver_transform.py

  # Process a specific date:
  python silver_transform.py --start-date 2026-03-07 --end-date 2026-03-07

  # Process a date range:
  python silver_transform.py --start-date 2026-02-01 --end-date 2026-02-28

  # Force re-process (overwrites existing Silver Delta records):
  python silver_transform.py --force-reprocess

BRONZE PATH STRUCTURES (from ingest.py _bkey()  DO NOT change these):
  bucket=bronze, keys start directly with source folder (no sub-prefix):
  states:           states/dt=DATE/hh=HH/ingestion_id=UUID/page=N.json.gz
  arrivals:         arrivals/airport=EGLL/dt=DATE/ingestion_id=UUID/page=N.json.gz
  departures:       departures/airport=EGLL/dt=DATE/ingestion_id=UUID/page=N.json.gz
  flights_interval: flights_interval/dt=DATE/begin=X_end=Y/ingestion_id=UUID/page=N.json.gz
  flights_aircraft: flights_aircraft/icao24=398562/dt=DATE/ingestion_id=UUID/page=N.json.gz

PREREQUISITES
  pip install delta-spark==4.0.0rc1 pandas grpcio grpcio-status boto3 python-dotenv
  .env: JAVA_HOME, SPARK_HOME, PYSPARK_PYTHON, PYSPARK_DRIVER_PYTHON,
        MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
        MINIO_BUCKET_BRONZE=bronze, MINIO_BUCKET_SILVER=silver
        """,
    )
    parser.add_argument("--start-date",      metavar="YYYY-MM-DD", default=None)
    parser.add_argument("--end-date",        metavar="YYYY-MM-DD", default=None)
    parser.add_argument("--force-reprocess", action="store_true")
    args = parser.parse_args()

    from silver_config import build_silver_config
    cfg = build_silver_config(
        start_date      = args.start_date,
        end_date        = args.end_date,
        force_reprocess = args.force_reprocess,
    )

    logger.info("Silver config: %d date(s) to process", len(cfg["partition_dates"]))
    transform_silver(cfg)
