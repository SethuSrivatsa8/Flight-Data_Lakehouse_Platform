"""Run day-by-day Bronze backfills for OpenSky data.

Calls the existing Bronze config builder and ingestion runner for each date,
with dry-run support and OpenSky lookback safeguards.
"""

import sys
import time
import logging
from datetime import datetime, timezone, timedelta, date
from typing import List, Optional

# ---- Import from sibling files (must be in same directory) ------------------
# These are flat imports -- backfill.py, ingest.py, and generate_config.py
# must all sit in the same folder.  There is no bronze/ package; the three
# files are peers.  If you reorganise into a package later, add an __init__.py
# and update these imports accordingly.
try:
    from generate_config import build_config, DEFAULT_AIRPORTS, DEFAULT_ICAO24
    from ingest import run_ingestion
except ImportError as exc:
    print(f"ERROR: Cannot import siblings: {exc}")
    print("Ensure backfill.py, ingest.py, and generate_config.py are in the same directory.")
    print(f"Detail: {exc}")
    sys.exit(1)

# ---- Backfill logger --------------------------------------------------------
_bf_log = logging.getLogger("opensky_backfill")
if not _bf_log.handlers:
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-7s | backfill | %(message)s"
    ))
    _bf_log.addHandler(_h)
    _bf_log.setLevel(logging.INFO)
    _bf_log.propagate = False

OPENSKY_MAX_LOOKBACK_DAYS = 7

# Date helpers

def _parse_date(s: str) -> date:
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid date '{s}' -- expected YYYY-MM-DD")


def _date_range_oldest_first(start: date, end: date) -> List[date]:
    out, cur = [], start
    while cur <= end:
        out.append(cur)
        cur += timedelta(days=1)
    return out


def _enforce_opensky_window(start: date, end: date):
    today     = datetime.now(timezone.utc).date()
    yesterday = today - timedelta(days=1)
    earliest  = today - timedelta(days=OPENSKY_MAX_LOOKBACK_DAYS - 1)

    if end >= today:
        _bf_log.warning(
            "end=%s includes today or future. Capping to yesterday=%s.",
            end, yesterday,
        )
        end = yesterday

    if start < earliest:
        _bf_log.warning(
            "start=%s older than %d-day lookback. Capping to %s.",
            start, OPENSKY_MAX_LOOKBACK_DAYS, earliest,
        )
        start = earliest

    if start > end:
        _bf_log.error("After clamping start=%s > end=%s. Nothing to backfill.", start, end)
        sys.exit(1)

    return start, end


# Config builder for a single target day

def _build_day_config(
        target_day: date,
        airports: Optional[List[str]],
        icao24_list: Optional[List[str]],
        enable_flights_interval: bool,
        enable_states: bool,
) -> dict:
    """
    Build a config dict for exactly one calendar day.

    Calls build_config() from generate_config.py to get the correct structure,
    then patches every timestamp to point at target_day:
      [target_day 00:00:00 UTC  ->  target_day+1 00:00:00 UTC]

    flights_interval: last 2h of the day   (within 2h API max)
    arrivals/departures/aircraft: full 24h  (within 2d API max)
    tracks: left empty (experimental, live-only endpoint)
    """
    target_start_ts = int(
        datetime(target_day.year, target_day.month, target_day.day,
                 0, 0, 0, tzinfo=timezone.utc).timestamp()
    )
    target_end_ts = target_start_ts + 86400  # 24 hours exactly

    cfg = build_config(
        lookback_days=1,
        airports=airports,
        icao24_list=icao24_list,
        enable_flights_interval=enable_flights_interval,
    )

    # -- Patch metadata -------------------------------------------------------
    cfg["_generated_at"]          = datetime.now(timezone.utc).isoformat()
    cfg["_backfill_target_date"]  = str(target_day)
    cfg["_window"]["begin_unix"]  = target_start_ts
    cfg["_window"]["end_unix"]    = target_end_ts
    cfg["_window"]["begin_human"] = f"{target_day}T00:00:00+00:00"
    cfg["_window"]["end_human"]   = f"{target_day + timedelta(days=1)}T00:00:00+00:00"

    # -- States: live snapshot only, user can disable for pure backfill -------
    # NOTE: build_config() above sets cfg["states"]["enabled"] = True by default.
    # We explicitly overwrite it here.  When enable_states=False (the default),
    # states is disabled for backfill because /states/all is live-only  there
    # is no way to retrieve historical position snapshots from OpenSky.
    cfg["states"]["enabled"] = enable_states

    # -- flights/all: last 2h of target day -----------------------------------
    cfg["flights_interval"]["begin"] = target_end_ts - 7200
    cfg["flights_interval"]["end"]   = target_end_ts

    # -- arrivals / departures: full day --------------------------------------
    for entry in cfg["airport_arrivals"] + cfg["airport_departures"]:
        entry["begin"] = target_start_ts
        entry["end"]   = target_end_ts

    # -- flights by aircraft: full day ----------------------------------------
    for entry in cfg["flights_by_aircraft"]:
        entry["begin"] = target_start_ts
        entry["end"]   = target_end_ts

    # -- tracks: not backfilled (experimental, live-only) ---------------------
    cfg["tracks"] = []

    return cfg


# Main backfill runner

def run_backfill(
        start: date,
        end: date,
        airports: Optional[List[str]] = None,
        icao24_list: Optional[List[str]] = None,
        enable_flights_interval: bool = True,
        enable_states: bool = False,   # DEFAULT FALSE: /states/all is live-only.
        # Writing today's live positions into dt=2026-02-15
        # is factually wrong data in a historical partition.
        # Pass --states flag explicitly to opt in.
        dry_run: bool = False,
        delay_between_days_sec: float = 3.0,
) -> None:
    """
    Iterates day-by-day over [start, end] calling run_ingestion() each time.

    Each day is independent:
      - Its own run_id and ingestion_id stamped in MinIO paths
      - Its own audit entry  (_audit/dt=.../run_id=.../events.ndjson)
      - Failure on day N does NOT stop day N+1

    Bronze objects land in the correct dt= partition automatically because
    the window timestamps we pass are for the target day.
    """
    start, end = _enforce_opensky_window(start, end)
    days        = _date_range_oldest_first(start, end)
    aps         = airports    or DEFAULT_AIRPORTS
    ics         = icao24_list or DEFAULT_ICAO24

    _bf_log.info("=" * 65)
    _bf_log.info("BACKFILL PLAN")
    _bf_log.info("=" * 65)
    _bf_log.info("Date range     : %s  ->  %s  (%d days)", start, end, len(days))
    _bf_log.info("Airports       : %s", aps)
    _bf_log.info("Aircraft ICAO24: %s", ics)
    _bf_log.info("flights/all    : %s", "enabled" if enable_flights_interval else "disabled")
    _bf_log.info("states/all     : %s (live-only -- DISABLED by default to prevent wrong data in historical partitions)", "ENABLED (--states passed)" if enable_states else "disabled")
    _bf_log.info("Dry run        : %s", dry_run)
    _bf_log.info("Days           : %s", [str(d) for d in days])
    _bf_log.info("=" * 65)

    if dry_run:
        _bf_log.info("DRY RUN MODE -- zero API calls. Remove --dry-run to execute.")
        for i, d in enumerate(days, 1):
            _bf_log.info("  [%2d/%2d] WOULD RUN: %s", i, len(days), d)
        return

    success_days : List[date]  = []
    failed_days  : List[tuple] = []

    for i, day in enumerate(days, start=1):
        _bf_log.info("")
        _bf_log.info("-%s-", "-" * 53)
        _bf_log.info("DAY %d / %d  :  %s", i, len(days), day)
        _bf_log.info("-%s-", "-" * 53)

        try:
            cfg = _build_day_config(
                target_day=day,
                airports=airports,
                icao24_list=icao24_list,
                enable_flights_interval=enable_flights_interval,
                enable_states=enable_states,
            )
        except Exception as exc:
            _bf_log.error("Config build FAILED for %s: %s", day, exc)
            failed_days.append((day, f"config: {exc}"))
            continue

        try:
            run_ingestion(cfg)
            success_days.append(day)
            _bf_log.info("DAY %s  COMPLETE", day)
        except Exception as exc:
            _bf_log.error("Ingestion FAILED for %s: %s", day, exc)
            failed_days.append((day, str(exc)))
            # Do NOT re-raise -- continue to next day

        if i < len(days):
            _bf_log.info("Sleeping %.1fs before next day...", delay_between_days_sec)
            time.sleep(delay_between_days_sec)

    # -- Final summary --------------------------------------------------------
    _bf_log.info("")
    _bf_log.info("=" * 65)
    _bf_log.info("BACKFILL COMPLETE")
    _bf_log.info("=" * 65)
    _bf_log.info("Total days : %d", len(days))
    _bf_log.info("Succeeded  : %d  %s", len(success_days), [str(d) for d in success_days])
    _bf_log.info("Failed     : %d  %s", len(failed_days),  [(str(d), e) for d, e in failed_days])
    _bf_log.info("=" * 65)

    if failed_days:
        failed_strs = [str(d) for d, _ in failed_days]
        _bf_log.error(
            "%d day(s) failed. Re-run: python backfill.py --from %s --to %s",
            len(failed_days), min(failed_strs), max(failed_strs),
        )
        sys.exit(1)


# CLI

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Backfill OpenSky Bronze data day-by-day over a date range.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
EXAMPLES
  python backfill.py --days 7
  python backfill.py --from 2026-02-01 --to 2026-02-28
  python backfill.py --days 7 --dry-run
  python backfill.py --days 7 --airports EDDF EGLL LFPG EHAM
  python backfill.py --days 7 --no-states
        """,
    )

    grp = parser.add_mutually_exclusive_group()
    grp.add_argument("--days",      type=int, default=7,
                     help="Days back from yesterday (default: 7, max: 30)")
    grp.add_argument("--from",      dest="date_from", metavar="YYYY-MM-DD",
                     help="Start date (inclusive). Pair with --to.")
    parser.add_argument("--to",     dest="date_to", metavar="YYYY-MM-DD", default=None,
                        help="End date (inclusive). Defaults to yesterday.")
    parser.add_argument("--airports",  nargs="*", default=None,
                        help="ICAO airport codes.")
    parser.add_argument("--icao24",    nargs="*", default=None,
                        help="Aircraft ICAO24 hex codes.")
    parser.add_argument("--no-flights-interval", action="store_true",
                        help="Disable /flights/all per day.")
    parser.add_argument("--states", action="store_true",
                        help="Enable /states/all (NOT recommended: it is live-only and will write "
                             "today's live aircraft positions into historical dt= partitions, "
                             "producing factually wrong data. Only use if you explicitly want "
                             "a live snapshot stamped against each backfill day).")
    parser.add_argument("--dry-run",   action="store_true",
                        help="Print plan without any API calls.")
    parser.add_argument("--delay",     type=float, default=3.0,
                        help="Seconds between days (default: 3.0).")

    args   = parser.parse_args()
    today  = datetime.now(timezone.utc).date()
    yest   = today - timedelta(days=1)

    if args.date_from:
        start = _parse_date(args.date_from)
        end   = _parse_date(args.date_to) if args.date_to else yest
    else:
        end   = yest
        start = end - timedelta(days=max(args.days - 1, 0))

    run_backfill(
        start=start,
        end=end,
        airports=args.airports,
        icao24_list=args.icao24,
        enable_flights_interval=not args.no_flights_interval,
        enable_states=args.states,   # opt-in: default False
        dry_run=args.dry_run,
        delay_between_days_sec=args.delay,
    )
