"""Run day-by-day Silver transformations for historical Bronze partitions.

Reuses one Spark session across dates where possible and calls the same Silver
transform entry point used by daily runs.
"""

import sys
import os
import time
import logging
from datetime import datetime, timezone, timedelta, date
from typing import List, Optional

try:
    from silver_config import build_silver_config
    from silver_transform import transform_silver, build_spark_session
except ImportError as exc:
    print(f"ERROR: Cannot import siblings: {exc}")
    print("Ensure silver_backfill.py, silver_config.py, and silver_transform.py "
          "are in the same directory.")
    sys.exit(1)

# Backfill logger
_log = logging.getLogger("opensky_silver_backfill")
if not _log.handlers:
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-7s | silver_backfill | %(message)s"
    ))
    _log.addHandler(_h)
    _log.setLevel(logging.INFO)
    _log.propagate = False

# Silver processes Bronze -- Bronze has a 30-day lookback limit.
# There is no hard limit for Silver's lookback (it reads from Bronze,
# not directly from OpenSky), BUT if you haven't run Bronze backfill
# for older dates, Silver will find no data and skip gracefully.
RECOMMENDED_MAX_LOOKBACK_DAYS = 7


# Date helpers  (mirrors backfill.py's helpers)

def _parse_date(s: str) -> date:
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid date '{s}' -- expected YYYY-MM-DD")


def _date_range_oldest_first(start: date, end: date) -> List[date]:
    """Returns [start, start+1, ..., end] inclusive."""
    out, cur = [], start
    while cur <= end:
        out.append(cur)
        cur += timedelta(days=1)
    return out


def _validate_date_range(start: date, end: date) -> tuple:
    """
    Validates and clamps the date range.
    Silver cannot process today or future (Bronze must exist first).
    """
    today     = datetime.now(timezone.utc).date()
    yesterday = today - timedelta(days=1)

    if end >= today:
        _log.warning(
            "end=%s includes today or future. Capping to yesterday=%s.", end, yesterday
        )
        end = yesterday

    if start > end:
        _log.error(
            "start=%s > end=%s after clamping. Nothing to process.", start, end
        )
        sys.exit(1)

    return start, end


# Main backfill runner

def run_silver_backfill(
        start: date,
        end: date,
        force_reprocess: bool = False,
        dry_run: bool         = False,
        delay_sec: float      = 2.0,
) -> None:
    """
    Iterates day-by-day over [start, end] calling transform_silver() each time.

    Each day:
      - Builds its own silver config (one partition_date)
      - Runs all 3 Silver transformations (state_vectors, flights, airport_traffic)
      - Writes audit record to silver/_audit/
      - Failure on day N does NOT stop day N+1

    The Spark session is created ONCE before the loop and reused across all days.
    Creating a new SparkSession per day would add 30-60s JVM startup overhead
    per day -- unacceptable for a 30-day backfill.

    Args:
        start:           First date to process (inclusive)
        end:             Last date to process (inclusive)
        force_reprocess: If True, overwrites existing Silver data.
        dry_run:         If True, prints plan with zero Spark jobs.
        delay_sec:       Seconds between days (courtesy throttle).
    """
    start, end = _validate_date_range(start, end)
    days       = _date_range_oldest_first(start, end)

    _log.info("=" * 65)
    _log.info("SILVER BACKFILL PLAN")
    _log.info("=" * 65)
    _log.info("Date range      : %s -> %s  (%d days)", start, end, len(days))
    _log.info("force_reprocess : %s", force_reprocess)
    _log.info("Dry run         : %s", dry_run)
    _log.info("Days            : %s", [str(d) for d in days])
    _log.info("=" * 65)
    _log.info("")
    _log.info("NOTE: Run bronze backfill first if you haven't already:")
    _log.info("  python backfill.py --from %s --to %s", start, end)
    _log.info("")

    if dry_run:
        _log.info("DRY RUN -- no Spark jobs will run. Remove --dry-run to execute.")
        for i, d in enumerate(days, 1):
            _log.info("  [%2d/%2d] WOULD PROCESS: %s", i, len(days), d)
        return

    #  Build a single-day config to get spark_packages for session setup
    # We need to initialise Spark once before the loop.
    sample_cfg = build_silver_config(
        start_date=str(start),
        end_date=str(start),
        force_reprocess=force_reprocess,
    )

    _log.info("Initialising SparkSession (once for all %d days)...", len(days))
    spark = build_spark_session(sample_cfg)
    _log.info("SparkSession ready.")

    success_days: List[date]  = []
    failed_days:  List[tuple] = []

    for i, day in enumerate(days, start=1):
        _log.info("")
        _log.info("-" * 55)
        _log.info("SILVER DAY %d / %d  :  %s", i, len(days), day)
        _log.info("-" * 55)

        day_cfg = build_silver_config(
            start_date=str(day),
            end_date=str(day),
            force_reprocess=force_reprocess,
        )

        # Inject the shared Spark session into the config so transform_silver
        # does not create a new one. We pass spark via a private key.
        # transform_silver checks for "_existing_spark" before calling build_spark_session.
        day_cfg["_existing_spark"] = spark

        try:
            transform_silver(day_cfg)
            success_days.append(day)
            _log.info("SILVER DAY %s  COMPLETE", day)
        except SystemExit:
            # transform_silver calls sys.exit(1) on errors.
            # We catch it here to continue to next day.
            _log.error("SILVER DAY %s  FAILED (see logs above)", day)
            failed_days.append((day, "transform_silver reported errors"))
        except Exception as exc:
            _log.error("SILVER DAY %s  FAILED: %s", day, exc)
            failed_days.append((day, str(exc)))

        if i < len(days):
            _log.info("Sleeping %.1fs before next day...", delay_sec)
            time.sleep(delay_sec)

    #  Final summary
    _log.info("")
    _log.info("=" * 65)
    _log.info("SILVER BACKFILL COMPLETE")
    _log.info("=" * 65)
    _log.info("Total days  : %d", len(days))
    _log.info("Succeeded   : %d  %s", len(success_days), [str(d) for d in success_days])
    _log.info("Failed      : %d  %s", len(failed_days), [(str(d), e) for d, e in failed_days])
    _log.info("=" * 65)

    try:
        spark.stop()
    except Exception:
        pass

    if failed_days:
        failed_strs = [str(d) for d, _ in failed_days]
        _log.error(
            "%d day(s) failed. Re-run: python silver_backfill.py --from %s --to %s",
            len(failed_days), min(failed_strs), max(failed_strs),
        )
        sys.exit(1)


# CLI

if __name__ == "__main__":
    import argparse
    from dotenv import load_dotenv
    load_dotenv()

    parser = argparse.ArgumentParser(
        description="Backfill OpenSky Silver data day-by-day from Bronze.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
EXAMPLES
  # Transform last 7 days of Bronze data to Silver:
  python silver_backfill.py --days 7

  # Transform a specific date range:
  python silver_backfill.py --from 2026-02-01 --to 2026-02-28

  # See what would run without executing:
  python silver_backfill.py --days 30 --dry-run

  # Force re-process dates that already have Silver data:
  python silver_backfill.py --days 7 --force-reprocess

IMPORTANT ORDER:
  1. python backfill.py --days 30        (populate Bronze first)
  2. python silver_backfill.py --days 30 (transform Bronze -> Silver)
        """,
    )
    grp = parser.add_mutually_exclusive_group()
    grp.add_argument("--days",  type=int, default=7,
                     help="Days back from yesterday to process (default: 7)")
    grp.add_argument("--from",  dest="date_from", metavar="YYYY-MM-DD",
                     help="Start date (inclusive). Pair with --to.")
    parser.add_argument("--to", dest="date_to", metavar="YYYY-MM-DD", default=None,
                        help="End date (inclusive). Defaults to yesterday.")
    parser.add_argument("--force-reprocess", action="store_true",
                        help="Re-process even if Silver data already exists.")
    parser.add_argument("--dry-run",  action="store_true",
                        help="Print plan without running any Spark jobs.")
    parser.add_argument("--delay",    type=float, default=2.0,
                        help="Seconds between days (default: 2.0).")

    args  = parser.parse_args()
    today = datetime.now(timezone.utc).date()
    yest  = today - timedelta(days=1)

    if args.date_from:
        start = _parse_date(args.date_from)
        end   = _parse_date(args.date_to) if args.date_to else yest
    else:
        end   = yest
        start = end - timedelta(days=max(args.days - 1, 0))

    run_silver_backfill(
        start=start,
        end=end,
        force_reprocess=args.force_reprocess,
        dry_run=args.dry_run,
        delay_sec=args.delay,
    )
