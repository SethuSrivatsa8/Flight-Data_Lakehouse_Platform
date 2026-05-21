"""Generate a fresh OpenSky ingestion_config.json.

The config uses valid rolling windows for OpenSky endpoint limits and defaults
to high-coverage European airports while still supporting India/global options.
"""

import argparse
import json
from datetime import datetime, timezone, timedelta

INDIA_BBOX   = {"lamin":  8.0, "lomin":  68.0, "lamax":  37.0, "lomax":  97.5}

# Europe bbox -- dramatically better OpenSky coverage than India.
# OpenSky was built by European researchers; receiver density is 10-20x higher.
# Use this bbox for /states/all to get thousands of aircraft per snapshot
# instead of ~200 from the India bbox.
EUROPE_BBOX  = {"lamin": 36.0, "lomin": -10.0, "lamax":  60.0, "lomax":  30.0}

# Default active bbox -- change to EUROPE_BBOX for much richer data
DEFAULT_BBOX = EUROPE_BBOX

# TOP 25 HIGH-VOLUME European airports (excellent OpenSky coverage)
# Throughput: EGLL ~1300 flights/day, EDDF ~1100, LFPG ~1000, etc.
# 25 airports - arrivals + 25 - departures = 50 API calls per run
# Each call returns 200-1300 records --> ~30,000-50,000 records per day
# 30-day backfill = ~900,000 - 1,500,000 records = well over 1 lakh
DEFAULT_AIRPORTS = [
    # UK
    "EGLL",   # London Heathrow      ~1300 flights/day
    "EGKK",   # London Gatwick       ~900 flights/day
    "EGCC",   # Manchester           ~500 flights/day
    # Germany
    "EDDF",   # Frankfurt            ~1100 flights/day
    "EDDM",   # Munich               ~900 flights/day
    "EDDB",   # Berlin Brandenburg   ~400 flights/day
    # France
    "LFPG",   # Paris CDG            ~1000 flights/day
    "LFPO",   # Paris Orly           ~600 flights/day
    # Netherlands
    "EHAM",   # Amsterdam Schiphol   ~1100 flights/day
    # Spain
    "LEMD",   # Madrid Barajas       ~800 flights/day
    "LEBL",   # Barcelona            ~700 flights/day
    # Italy
    "LIRF",   # Rome Fiumicino       ~600 flights/day
    "LIMC",   # Milan Malpensa       ~500 flights/day
    # Switzerland
    "LSZH",   # Zurich               ~700 flights/day
    # Austria
    "LOWW",   # Vienna               ~600 flights/day
    # Belgium
    "EBBR",   # Brussels             ~500 flights/day
    # # Denmark
    # "EKCH",   # Copenhagen           ~500 flights/day
    # # Sweden
    # "ESSA",   # Stockholm Arlanda    ~400 flights/day
    # # Norway
]

# Well-known active European aircraft ICAO24 codes
# Mix of airlines: Lufthansa, BA, Ryanair, easyJet, Air France, KLM, etc.
# NOTE (April 2026): Some easyJet (400*) and older Lufthansa (3c*) frequently
# cause 500 Server Errors on /flights/aircraft. We keep a safer subset.
# If still 500s come, reduce further or use --icao24 on command line.


DEFAULT_ICAO24 = [
    # Lufthansa (Germany) - 3c prefix
    "3c4b26", "3c6675", "3c4aa6",
    "3c5ee5", "3c6592",
    #  British Airways (UK) - 4ca prefix
    #  "4ca6b7", "4ca7c2", "4ca82a", "4ca886",
    # #  Ryanair (Ireland) - 4ca prefix
    #  "4ca2bf", "4ca31e", "4ca36a",
    #  Air France (France) - 39 prefix
     "39856a", "3986cf", "398562",
    #  KLM (Netherlands) - 484 prefix
     "484180", "484236", "484258",
    # # easyJet (UK) - 400 prefix
    #  "400f6e", "40074f", "4007e4",
]

# DEFAULT_ICAO24 = ["398562","39856a","4ca2bf"]


def ts(dt: datetime) -> int:
    return int(dt.timestamp())


def build_config(
        lookback_days: int = 1,
        airports: list = None,
        icao24_list: list = None,
        enable_flights_interval: bool = True,
        bbox: dict = None,
) -> dict:
    now = datetime.now(timezone.utc)

    # Safe window: yesterday midnight -> today midnight
    # OpenSky flight data is batch-processed nightly, so yesterday is always safe.
    day_end   = now.replace(hour=0, minute=0, second=0, microsecond=0)
    day_start = day_end - timedelta(days=lookback_days)

    airports    = airports    or DEFAULT_AIRPORTS
    # KEY FIX: Always provide default icao24 list so flights_by_aircraft
    # never gets begin=0/end=0 from an empty list. User can override with --icao24.
    icao24_list = icao24_list or DEFAULT_ICAO24
    active_bbox = bbox        or DEFAULT_BBOX

    config = {
        "_generated_at":   now.isoformat(),
        "_lookback_days":  lookback_days,
        "_window": {
            "begin_human": day_start.isoformat(),
            "end_human":   day_end.isoformat(),
            "begin_unix":  ts(day_start),
            "end_unix":    ts(day_end),
        },
        "_note": (
            "This file is auto-generated. Re-run generate_config.py before "
            "each ingestion run. Timestamps are relative to generation time."
        ),

        "states": {
            "enabled": True,
            "bounding_box": active_bbox,
            "extended": True,
            "icao24_filter": [],
        },

        "flights_interval": {
            "enabled": enable_flights_interval,
            # 2-hour window ending at day_end -- stays within the 2h max constraint
            "begin": ts(day_end - timedelta(hours=2)),
            "end":   ts(day_end),
        },

        "airport_arrivals": [
            {
                "airport": ap,
                "begin":   ts(day_start),
                "end":     ts(day_end),
            }
            for ap in airports
        ],

        "airport_departures": [
            {
                "airport": ap,
                "begin":   ts(day_start),
                "end":     ts(day_end),
            }
            for ap in airports
        ],

        # Always has valid timestamps now -- uses DEFAULT_ICAO24 if none passed
        "flights_by_aircraft": [
            {
                "icao24": ic,
                "begin":  ts(day_start),
                "end":    ts(day_end),
            }
            for ic in icao24_list
        ],

        "tracks": [],
    }

    return config


def main():
    parser = argparse.ArgumentParser(
        description="Generate ingestion_config.json with valid OpenSky timestamps",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python generate_config.py
  python generate_config.py --lookback-days 3
  python generate_config.py --airports VIDP VABB --icao24 800a28 800d7e
  python generate_config.py --no-flights-interval
        """,
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=1,
        help="How many days back to fetch (default: 1 = yesterday). Max: 30.",
    )
    parser.add_argument(
        "--airports",
        nargs="*",
        default=None,
        help="ICAO airport codes. Default: built-in Europe airport list unless --india-airports is used.",
    )
    parser.add_argument(
        "--icao24",
        nargs="*",
        default=None,
        help="Aircraft ICAO24 hex addresses for flights_by_aircraft. Default: built-in active Europe aircraft list.",
    )
    parser.add_argument(
        "--no-flights-interval",
        action="store_true",
        help="Disable /flights/all endpoint (saves API credits).",
    )
    parser.add_argument(
        "--bbox",
        choices=["europe", "india", "global"],
        default="europe",
        help=(
            "Bounding box for /states/all. "
            "'europe' (default) = best coverage, thousands of aircraft. "
            "'india' = sparse coverage, ~200 aircraft. "
            "'global' = no bbox filter, highest credit cost."
        ),
    )
    parser.add_argument(
        "--india-airports",
        action="store_true",
        help="Use default Indian airports (VIDP VABB VOBL VOMM VECC) instead of European.",
    )
    parser.add_argument(
        "--output",
        default="ingestion_config.json",
        help="Output file path (default: ingestion_config.json)",
    )
    args = parser.parse_args()

    if args.lookback_days > 30:
        print("WARNING: OpenSky only serves data within 30 days. Capping at 30.")
        args.lookback_days = 30

    if args.lookback_days < 1:
        print("WARNING: lookback_days must be at least 1. Setting to 1.")
        args.lookback_days = 1

    _bbox_map = {
        "europe": EUROPE_BBOX,
        "india":  INDIA_BBOX,
        "global": None,          # no bounding box = entire world
    }
    chosen_bbox     = _bbox_map[args.bbox]
    chosen_airports = (
        ["VIDP", "VABB", "VOBL", "VOMM", "VECC"]
        if args.india_airports else args.airports
    )

    cfg = build_config(
        lookback_days=args.lookback_days,
        airports=chosen_airports,
        icao24_list=args.icao24,
        enable_flights_interval=not args.no_flights_interval,
        bbox=chosen_bbox,
    )

    with open(args.output, "w") as fh:
        json.dump(cfg, fh, indent=2)

    print()
    print("=" * 68)
    print("  ingestion_config.json generated successfully")
    print("=" * 68)
    print(f"  Output file  : {args.output}")
    print(f"  Generated at : {cfg['_generated_at']}")
    print()
    print(f"  Window       : {cfg['_window']['begin_human']}")
    print(f"               ->  {cfg['_window']['end_human']}")
    print(f"  Unix range   : {cfg['_window']['begin_unix']} -> {cfg['_window']['end_unix']}")
    print()
    _bbox_name = args.bbox.upper()
    print(f"  Bounding box : {_bbox_name} {cfg['states']['bounding_box']}")
    print()
    n_airports = len(cfg['airport_arrivals'])
    n_aircraft = len(cfg['flights_by_aircraft'])
    print(f"  Endpoints configured:")
    print(f"    [{'ON ' if cfg['states']['enabled'] else 'OFF'}] /states/all         ({_bbox_name} bounding box)")
    print(f"    [{'ON ' if cfg['flights_interval']['enabled'] else 'OFF'}] /flights/all        "
          f"(2h window: {cfg['flights_interval']['begin']} -> {cfg['flights_interval']['end']})")
    print(f"    [ON ] /flights/arrival   x{n_airports} airports: "
          f"{[a['airport'] for a in cfg['airport_arrivals']]}")
    print(f"    [ON ] /flights/departure x{n_airports} airports: "
          f"{[a['airport'] for a in cfg['airport_departures']]}")
    print(f"    [ON ] /flights/aircraft  x{n_aircraft} aircraft: "
          f"{[a['icao24'] for a in cfg['flights_by_aircraft']]}")
    print(f"    [{'ON ' if cfg['tracks'] else 'OFF'}] /tracks/all         "
          f"({'configured' if cfg['tracks'] else 'empty -- add icao24 to tracks[] to enable'})")
    print()
    if args.bbox == "europe":
        est_per_day = n_airports * 600 + 3448  # rough avg 600/airport/day + flights/all
        print(f"  Estimated records/day : ~{est_per_day:,}  (Europe coverage is excellent)")
        print(f"  30-day backfill est.  : ~{est_per_day * 30:,} records  (well over 1 lakh)")
    elif args.bbox == "india":
        print(f"  NOTE: India coverage is sparse. Expect 200-500 states records,")
        print(f"  many 404s for flight endpoints. Use --bbox europe for rich data.")
    print()
    print("  Next step:")
    print("    python ingest.py --config ingestion_config.json")
    print()
    print("  For big historical data (30 days, Europe airports):")
    print("    python backfill.py --days 30")
    print("=" * 68)
    print()


if __name__ == "__main__":
    main()
