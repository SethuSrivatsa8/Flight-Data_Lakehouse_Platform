"""Build Silver layer configuration.

Defines Bronze read paths, Silver Delta targets, schemas, deduplication keys,
null-handling rules, and Spark package coordinates without importing PySpark.
"""

import os
import json
from datetime import datetime, timezone, timedelta
from typing import Optional
from dotenv import load_dotenv

load_dotenv()

# Per-layer dedicated MinIO buckets
# Each Medallion layer gets its own bucket  clean separation, independent
# retention policies, independent access control.
# Add to your .env:
#   MINIO_BUCKET_BRONZE=bronze
MINIO_BUCKET_BRONZE = os.getenv("MINIO_BUCKET_BRONZE", os.getenv("MINIO_BUCKET", "bronze"))
MINIO_BUCKET_SILVER = os.getenv("MINIO_BUCKET_SILVER", "silver")
MINIO_BUCKET_GOLD   = os.getenv("MINIO_BUCKET_GOLD",   "gold")


def _s3a_bronze(path: str) -> str:
    """Build an s3a:// URI pointing at the Bronze bucket."""
    # Keys in the Bronze bucket start directly with the source folder name.
    # bucket=bronze, key=states/dt=...   No sub-prefix  bucket IS the layer.
    # Strip leading slashes so _s3a_bronze("states")  "s3a://bronze/states"
    return f"s3a://{MINIO_BUCKET_BRONZE}/{path.lstrip('/')}"


def _s3a_silver(path: str) -> str:
    """Build an s3a:// URI pointing at the Silver bucket."""
    return f"s3a://{MINIO_BUCKET_SILVER}/{path.lstrip('/')}"


# Bronze READ paths
# Exact folder layout written by ingest.py _bkey() helper.
# DO NOT change these unless ingest.py changes.
# With bucket=bronze and no sub-prefix, keys start directly with the
# source folder:
BRONZE_STATES_PATH      = _s3a_bronze("states")
BRONZE_ARRIVALS_PATH    = _s3a_bronze("arrivals")
BRONZE_DEPARTURES_PATH  = _s3a_bronze("departures")
BRONZE_FLIGHTS_INT_PATH = _s3a_bronze("flights_interval")
BRONZE_FLIGHTS_AC_PATH  = _s3a_bronze("flights_aircraft")

# Silver WRITE paths  (Delta tables, rejects, audit  all in Silver bucket)
SILVER_STATE_VECTORS_PATH       = _s3a_silver("state_vectors")
SILVER_FLIGHTS_PATH             = _s3a_silver("flights")
SILVER_AIRPORT_TRAFFIC_PATH     = _s3a_silver("airport_traffic")
SILVER_AIRCRAFT_SCD2_PATH       = _s3a_silver("aircraft_scd2")
SILVER_DAILY_AIRPORT_SUMM_PATH  = _s3a_silver("daily_airport_summary")
SILVER_FLIGHT_ROUTES_PATH       = _s3a_silver("flight_routes")
SILVER_REJECTS_PATH             = _s3a_silver("_rejects")
SILVER_AUDIT_PATH               = _s3a_silver("_audit")

# Spark / Delta package versions
# delta-spark 4.0.0rc1 -> requires pyspark 4.0.x (Scala 2.13)
# delta-spark 3.0.0    -> requires pyspark 3.5.x (Scala 2.12)
# Check your installed pyspark version: python -c "import pyspark; print(pyspark.__version__)"
DELTA_PACKAGE  = os.getenv("DELTA_PACKAGE",  "io.delta:delta-spark_2.13:4.0.0")
HADOOP_AWS_VER = os.getenv("HADOOP_AWS_VER", "3.4.1")
AWS_SDK_VER    = os.getenv("AWS_SDK_VER",    "1.12.262")

# Natural deduplication keys
# These define what makes a record unique. MERGE uses them as join conditions.
# Choosing them correctly is the most important design decision in Silver:
#   state_vectors:  (icao24, time_position)
#     -- One ADS-B position record per aircraft per epoch second.
DEDUP_KEYS = {
    "state_vectors":         ["icao24", "time_position"],
    "flights":               ["icao24", "firstSeen"],
    "airport_traffic":       ["airport", "direction", "icao24", "firstSeen"],
    # aircraft_scd2 natural key  used for apply_scd2 change detection
    "aircraft_scd2":         ["icao24"],
    # daily_airport_summary natural key  one row per airport per day
    "daily_airport_summary": ["airport", "flight_date"],
    # flight_routes natural key  one row per route pair (all-time cumulative)
    "flight_routes":         ["departure_airport", "arrival_airport"],
}

# Null handling business rules
#   "required" -> record rejected to silver/_rejects/ if null
#   "warn"     -> keep record, log null rate as data quality metric
#   "ok"       -> null is expected and normal
# Rationale:
STATE_VECTOR_NULL_RULES = {
    "icao24":         "required",
    "on_ground":      "required",
    "origin_country": "warn",
    "time_position":  "warn",     # null = position fix not yet acquired
    "latitude":       "ok",
    "longitude":      "ok",
    "baro_altitude":  "ok",
    "velocity":       "ok",
    "vertical_rate":  "ok",
    "callsign":       "ok",
}

FLIGHT_NULL_RULES = {
    "icao24":               "required",
    "firstSeen":            "required",
    "lastSeen":             "warn",
    "estDepartureAirport":  "ok",
    "estArrivalAirport":    "ok",
    "callsign":             "ok",
}

# Silver table schemas (plain dicts -- no pyspark import here)
# silver_transform.py converts these to StructType with dict_to_struct().
# TYPE DESIGN DECISION -- why firstSeen/lastSeen/time_position are "long":
#   We keep epoch seconds as Long in the Delta table, not TimestampType.
#   Why: Delta MERGE compares columns. TimestampType has sub-second precision
SILVER_STATE_VECTORS_SCHEMA = {
    # Core identity
    "icao24":              "string",
    "callsign":            "string",
    "origin_country":      "string",
    # Position
    "latitude":            "double",
    "longitude":           "double",
    "baro_altitude":       "double",
    "geo_altitude":        "double",
    "on_ground":           "boolean",
    # Motion
    "velocity":            "double",
    "true_track":          "double",
    "vertical_rate":       "double",
    # Raw epoch longs (for exact MERGE matching)
    "time_position":       "long",
    "last_contact":        "long",
    # Derived timestamps (added by Silver for analyst convenience)
    "snapshot_ts":         "timestamp",
    "flight_date":         "date",
    # Transponder metadata
    "squawk":              "string",
    "spi":                 "boolean",
    "position_source":     "integer",
    "category":            "integer",
    # Lineage
    "ingestion_id":        "string",
    "bronze_source":       "string",
    "silver_processed_at": "timestamp",
}

SILVER_FLIGHTS_SCHEMA = {
    # Core identity
    "icao24":               "string",
    "callsign":             "string",
    # Airports
    "estDepartureAirport":  "string",
    "estArrivalAirport":    "string",
    # Raw epoch longs
    "firstSeen":            "long",
    "lastSeen":             "long",
    # Derived timestamps
    "first_seen_ts":        "timestamp",
    "last_seen_ts":         "timestamp",
    "flight_date":          "date",
    "flight_duration_min":  "double",
    # Which Bronze sources contributed this record
    # e.g. "arrivals,flights_interval" -- useful for data quality tracking
    "data_sources":         "string",
    # Lineage
    "ingestion_id":         "string",
    "silver_processed_at":  "timestamp",
}

SILVER_AIRPORT_TRAFFIC_SCHEMA = {
    "airport":              "string",
    "direction":            "string",
    "icao24":               "string",
    "callsign":             "string",
    "estDepartureAirport":  "string",
    "estArrivalAirport":    "string",
    "firstSeen":            "long",
    "lastSeen":             "long",
    "first_seen_ts":        "timestamp",
    "last_seen_ts":         "timestamp",
    "flight_date":          "date",
    "ingestion_id":         "string",
    "silver_processed_at":  "timestamp",
}

# build_silver_config() -- the single function all Silver files call

def build_silver_config(
        start_date:      Optional[str] = None,
        end_date:        Optional[str] = None,
        force_reprocess: bool          = False,
) -> dict:
    """
    Returns a complete config dict driving all Silver transformations.

    Args:
        start_date:      "YYYY-MM-DD" first Bronze partition to process.
                         Defaults to yesterday.
        end_date:        "YYYY-MM-DD" last Bronze partition to process.
                         Defaults to yesterday.
        force_reprocess: If True, re-process even if Silver data already exists
                         for these dates. Default False = idempotent safe re-runs.

    Returns:
        dict with all paths, schemas, dedup keys, dates, and business rules.

    Raises:
        ValueError -- if end_date is today or future (Bronze must exist first),
                      or if start_date > end_date.
    """
    today     = datetime.now(timezone.utc).date()
    yesterday = today - timedelta(days=1)

    dt_start = datetime.strptime(start_date, "%Y-%m-%d").date() if start_date else yesterday
    dt_end   = datetime.strptime(end_date,   "%Y-%m-%d").date() if end_date   else yesterday

    if dt_start > dt_end:
        raise ValueError(
            f"start_date {dt_start} is after end_date {dt_end}. "
            "start_date must be <= end_date."
        )
    if dt_end >= today:
        raise ValueError(
            f"end_date {dt_end} is today or future. "
            "Silver processes completed Bronze partitions (yesterday or earlier)."
        )

    # Build date list oldest-first (same ordering as backfill.py)
    partition_dates = []
    cur = dt_start
    while cur <= dt_end:
        partition_dates.append(str(cur))
        cur += timedelta(days=1)

    return {
        "_generated_at":   datetime.now(timezone.utc).isoformat(),
        "_silver_version": "2.0",
        "_note": (
            "Auto-generated by silver_config.py. "
            "Do not edit manually  re-run build_silver_config()."
        ),

        # Date window being processed
        "start_date":       str(dt_start),
        "end_date":         str(dt_end),
        "partition_dates":  partition_dates,
        "force_reprocess":  force_reprocess,

        # Bucket names  passed to transform_silver for bucket creation + logging
        "buckets": {
            "bronze": MINIO_BUCKET_BRONZE,
            "silver": MINIO_BUCKET_SILVER,
            "gold":   MINIO_BUCKET_GOLD,
        },

        # Bronze source base paths (Silver reads from bronze bucket)
        "bronze": {
            "states":           BRONZE_STATES_PATH,
            "arrivals":         BRONZE_ARRIVALS_PATH,
            "departures":       BRONZE_DEPARTURES_PATH,
            "flights_interval": BRONZE_FLIGHTS_INT_PATH,
            "flights_aircraft": BRONZE_FLIGHTS_AC_PATH,
        },

        # Silver Delta table output paths (written to silver bucket)
        "silver": {
            "state_vectors":          SILVER_STATE_VECTORS_PATH,
            "flights":                SILVER_FLIGHTS_PATH,
            "airport_traffic":        SILVER_AIRPORT_TRAFFIC_PATH,
            "aircraft_scd2":          SILVER_AIRCRAFT_SCD2_PATH,
            "daily_airport_summary":  SILVER_DAILY_AIRPORT_SUMM_PATH,
            "flight_routes":          SILVER_FLIGHT_ROUTES_PATH,
            "rejects":                SILVER_REJECTS_PATH,
            "audit":                  SILVER_AUDIT_PATH,
        },

        # Business rules
        "dedup_keys": DEDUP_KEYS,
        "null_rules": {
            "state_vectors": STATE_VECTOR_NULL_RULES,
            "flights":       FLIGHT_NULL_RULES,
        },

        # Schemas (plain dicts, converted to StructType in silver_transform.py)
        "schemas": {
            "state_vectors":   SILVER_STATE_VECTORS_SCHEMA,
            "flights":         SILVER_FLIGHTS_SCHEMA,
            "airport_traffic": SILVER_AIRPORT_TRAFFIC_SCHEMA,
        },

        # Spark package coordinates (used by build_spark_session)
        "spark_packages": {
            "delta":      DELTA_PACKAGE,
            "hadoop_aws": f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VER}",
            "aws_sdk":    f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VER}",
        },
    }


# CLI: inspect config without running the transform
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(
        description="Print Silver config as JSON for inspection",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
EXAMPLES
  python silver_config.py
  python silver_config.py --start-date 2026-02-01 --end-date 2026-02-28
        """,
    )
    parser.add_argument("--start-date", metavar="YYYY-MM-DD", default=None)
    parser.add_argument("--end-date",   metavar="YYYY-MM-DD", default=None)
    args = parser.parse_args()

    cfg = build_silver_config(start_date=args.start_date, end_date=args.end_date)
    print(json.dumps(cfg, indent=2, default=str))
    print()
    print(f"  Dates to process ({len(cfg['partition_dates'])}): {cfg['partition_dates']}")
    print()
    print("  Buckets:")
    for k, v in cfg["buckets"].items():
        print(f"    {k:<10} -> {v}")
    print()
    print("  Bronze READ paths (from bronze bucket):")
    for k, v in cfg["bronze"].items():
        print(f"    {k:<22} -> {v}")
    print()
    print("  Silver WRITE paths (to silver bucket):")
    for k, v in cfg["silver"].items():
        tag = ""
        if k in ("state_vectors","flights","airport_traffic"): tag = " [SCD1]"
        if k == "aircraft_scd2": tag = " [SCD2]"
        if k in ("daily_airport_summary","flight_routes"):    tag = " [AGG]"
        print(f"    {k:<28} -> {v}{tag}")
