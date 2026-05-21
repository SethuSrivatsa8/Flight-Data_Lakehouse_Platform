"""Ingest OpenSky API data into the Bronze MinIO/S3 layer.

Features kept here: OAuth token refresh, retries/backoff, rate-limit awareness,
concurrent endpoint calls, chunked gzip uploads, idempotent partition keys,
completion sentinels, structured logs, and audit events.
"""

import os
import io
import sys
import json
import gzip
import time
import uuid
import logging
import logging.handlers
import traceback
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass, field, asdict
from typing import Optional, Dict, Any, List, Generator, Tuple

import requests
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

import concurrent.futures
from concurrent.futures import ThreadPoolExecutor, as_completed
# Prometheus metrics (optional)
try:
    from prometheus_client import start_http_server, Counter, Gauge
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False

# Configurable concurrency
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "8"))
METRICS_PORT    = int(os.getenv("METRICS_PORT", "8000"))


# Optional: jsonschema for light schema validation
try:
    import jsonschema
    _JSONSCHEMA_AVAILABLE = True
except ImportError:
    _JSONSCHEMA_AVAILABLE = False

# Bootstrap
load_dotenv()

APP_NAME  = os.getenv("APP_NAME", "opensky_bronze_ingestion")
ENV       = os.getenv("ENV", "local")

OPENSKY_BASE_URL    = "https://opensky-network.org/api"
OPENSKY_TOKEN_URL   = (
    "https://auth.opensky-network.org/auth/realms/opensky-network"
    "/protocol/openid-connect/token"
)
OPENSKY_CLIENT_ID     = os.environ["OPENSKY_CLIENT_ID"]
OPENSKY_CLIENT_SECRET = os.environ["OPENSKY_CLIENT_SECRET"]

MINIO_ENDPOINT   = os.environ["MINIO_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

#  Per-layer dedicated buckets
# Each Medallion layer gets its own MinIO bucket  clean separation, independent
# retention policies, independent access control.
# Add to your .env:
#   MINIO_BUCKET_BRONZE=bronze
MINIO_BUCKET_BRONZE = os.getenv("MINIO_BUCKET_BRONZE", os.getenv("MINIO_BUCKET", "bronze"))
MINIO_BUCKET_SILVER = os.getenv("MINIO_BUCKET_SILVER", "silver")
MINIO_BUCKET_GOLD   = os.getenv("MINIO_BUCKET_GOLD",   "gold")

# Keys in the bronze bucket start directly with the source folder name.
# bucket=bronze, key=states/dt=.../hh=.../ingestion_id=.../page=N.json.gz
# There is NO sub-prefix  the bucket IS the layer. Do not add BRONZE_PREFIX
# to your .env; it is intentionally removed to prevent the bronze/bronze/ bug.
# Concurrency & Metrics
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "6"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8080"))

# Prometheus counters (if available)
if PROMETHEUS_AVAILABLE:
    api_calls_total = Counter('opensky_api_calls_total', 'Total API calls', ['endpoint', 'status'])
    records_ingested = Counter('opensky_records_ingested_total', 'Records ingested', ['endpoint'])


def _bkey(*parts: str) -> str:
    """
    Join path parts into a clean S3 key  no bucket name, no leading slash.

    Examples:
      _bkey("states", "dt=2026-03-13", "hh=12", "ingestion_id=UUID")
       "states/dt=2026-03-13/hh=12/ingestion_id=UUID"

      _bkey("arrivals", "airport=EGLL", "dt=2026-03-13", "ingestion_id=UUID")
       "arrivals/airport=EGLL/dt=2026-03-13/ingestion_id=UUID"

    The key goes into bucket=MINIO_BUCKET_BRONZE directly.
    Never prepend the bucket name or any "bronze/" prefix here
    that is what caused the bronze/bronze/ double-folder.
    """
    return "/".join(p.strip("/") for p in parts if p)

MAX_RETRIES     = 5
BACKOFF_BASE    = 2      # seconds; exponential: 2, 4, 8, 16, 32

# Split timeouts: (connect_timeout, read_timeout)
# connect = how long to wait for the TCP handshake to complete
# read    = how long to wait for data bytes after connection is established
# A slow server that connects quickly but streams data slowly needs a
# large read timeout but a tight connect timeout. Using a single value
CONNECT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT", "10"))   # seconds
READ_TIMEOUT    = int(os.getenv("READ_TIMEOUT",    "60"))   # seconds
REQUEST_TIMEOUT = (CONNECT_TIMEOUT, READ_TIMEOUT)           # tuple passed to requests

# Chunked upload: flush to MinIO every N records (avoids large in-memory payloads)
UPLOAD_CHUNK_SIZE = int(os.getenv("UPLOAD_CHUNK_SIZE", "500"))

# Audit log prefix inside the same bucket
AUDIT_PREFIX = os.getenv("AUDIT_PREFIX", "_audit")

# JSON log file path (ELK-friendly)
JSON_LOG_PATH = os.getenv("JSON_LOG_PATH", "../ingestion.jsonl")

# Maximum age of ingestion_config.json before a stale-config warning is emitted (seconds)
CONFIG_MAX_AGE_SEC = int(os.getenv("CONFIG_MAX_AGE_SEC", str(4 * 3600)))  # default 4 hours

# Set to "true" to bypass idempotency check and re-upload already-present partitions
FORCE_REINGEST = os.getenv("FORCE_REINGEST", "false").lower() == "true"

#  Deterministic ingestion_id
# Fixed UUID5 namespace for this project. All ingestion_ids are derived from
# this namespace + a deterministic string encoding the logical partition.
# Same inputs  same UUID  same S3 prefix  idempotency check fires.
# Change INGEST_NAMESPACE to invalidate all historical IDs (full re-ingest).
_INGEST_NAMESPACE = uuid.UUID("12345678-1234-5678-1234-567812345678")


def _make_ingestion_id(*parts: str) -> str:
    """
    Deterministic ingestion_id: uuid5(_INGEST_NAMESPACE, '|'.join(parts)).

    WHY deterministic?

    The old code called uuid4() at the start of every ingest function.
    Two separate runs of ingest.py with the same config would produce two
    different ingestion_ids  two different S3 prefixes  the idempotency
    check (does this prefix exist?) could never fire  duplicate data.

    With uuid5, the ingestion_id is derived from the LOGICAL PARTITION KEY
     the real-world identity of the data:
       States snapshot:          ("states", "2026-03-07", "09")       date + hour
       Airport arrival window:   ("arrival", "EGLL", "2026-03-07",
                                   "1772870400", "1773043200")          direction+airport+window
       Flights interval window:  ("interval", "2026-03-07",
                                   "1772870400", "1772877600")          date+window
       Flights by aircraft:      ("aircraft", "3c4b26", "2026-03-07",
                                   "1772870400", "1773043200")          icao24+window

    Run 1 (morning): ingestion_id = X  writes  states/dt=DATE/hh=09/ingestion_id=X/
    Run 2 (morning): ingestion_id = X  prefix exists  SKIP (true idempotency)
    Run 2 (evening): ingestion_id = Y (different hour)  new prefix  WRITES new snapshot

    For flight endpoints:
    Run 1 (same window begin/end): ingestion_id = X  writes
    Run 2 (same window):           ingestion_id = X  SKIP (idempotent)
    Run 2 (extended window):       ingestion_id = Y  new window  WRITES new data
    """
    key = "|".join(str(p).strip().lower() for p in parts)
    return str(uuid.uuid5(_INGEST_NAMESPACE, key))


# Structured / Dual Logging (human console + JSON file for ELK/Loki)

class _JsonFormatter(logging.Formatter):
    """Emit one JSON object per log line -- ELK / Loki / Datadog compatible."""

    def format(self, record: logging.LogRecord) -> str:
        doc: Dict[str, Any] = {
            "timestamp":  datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level":      record.levelname,
            "logger":     record.name,
            "message":    record.getMessage(),
            "module":     record.module,
            "func":       record.funcName,
            "line":       record.lineno,
            "env":        ENV,
            "app":        APP_NAME,
        }
        # Attach any extra fields pushed via logger.info(..., extra={...})
        for key, val in record.__dict__.items():
            if key.startswith("x_") or key.startswith("ctx_"):
                doc[key] = val
        if record.exc_info:
            doc["exception"] = self.formatException(record.exc_info)
        return json.dumps(doc, default=str)


def _build_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    log.setLevel(logging.DEBUG)
    log.propagate = False

    # Console handler -- human-readable
    console_h = logging.StreamHandler(sys.stdout)
    console_h.setLevel(logging.INFO)
    console_h.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    )
    log.addHandler(console_h)

    # Rotating JSON file handler -- ELK / Loki ingest.
    # Wrapped in try/except so that importing this module from a different
    # working directory (e.g. backfill.py calling from a parent folder) never
    # crashes because of a missing or unwritable log file path.
    # If the file handler cannot be created we fall back silently -- console
    try:
        json_h = logging.handlers.RotatingFileHandler(
            JSON_LOG_PATH,
            maxBytes=50 * 1024 * 1024,   # 50 MB
            backupCount=5,
            encoding="utf-8",
        )
        json_h.setLevel(logging.DEBUG)
        json_h.setFormatter(_JsonFormatter())
        log.addHandler(json_h)
    except (OSError, PermissionError) as _log_exc:
        # Console-only fallback -- never crash on import
        log.warning(
            "JSON log file '%s' could not be opened (%s). "
            "Structured file logging disabled; console logging active.",
            JSON_LOG_PATH, _log_exc,
        )

    return log


logger = _build_logger(APP_NAME)


# Ingestion Audit / Control Table
# Written as NDJSON to MinIO: _audit/dt=YYYY-MM-DD/run_id=.../events.ndjson
# Each event = one JSON line. Consumers (dbt / DuckDB) can query this directly.

@dataclass
class AuditEvent:
    run_id:          str
    ingestion_id:    str
    endpoint:        str
    status:          str          # "started" | "success" | "skipped" | "failed"
    environment:     str
    dt:              str          # partition date YYYY-MM-DD
    params:          Dict[str, Any]
    started_at:      str
    finished_at:     str  = ""
    duration_sec:    float = 0.0
    pages_uploaded:  int  = 0
    records_total:   int  = 0
    error_message:   str  = ""


class AuditWriter:
    """Accumulates audit events in memory; flushes to MinIO at run end."""

    def __init__(self):
        self._events: List[AuditEvent] = []

    def record(self, event: AuditEvent) -> None:
        self._events.append(event)

    def flush(self, s3, run_id: str) -> None:
        if not self._events:
            return
        # Use the earliest partition date covered by this run's events, not
        # today's date.  This matters for backfill: a backfill of 2026-02-15
        # run today (2026-03-14) must land in _audit/dt=2026-02-15/... so that
        # anyone querying the audit table by partition date finds it correctly.
        # For normal daily runs the partition date equals today, so there is no
        earliest_dt = min(e.dt for e in self._events)
        key = f"{AUDIT_PREFIX}/dt={earliest_dt}/run_id={run_id}/events.ndjson"
        ndjson = "\n".join(json.dumps(asdict(e), default=str) for e in self._events)
        s3.put_object(
            Bucket=MINIO_BUCKET_BRONZE,
            Key=key,
            Body=ndjson.encode("utf-8"),
            ContentType="application/x-ndjson",
        )
        logger.info(
            "Audit flushed: %d events -> s3://%s/%s",
            len(self._events), MINIO_BUCKET_BRONZE, key,
            extra={"x_run_id": run_id, "x_event_count": len(self._events)},
        )

    def run_summary_table(self) -> str:
        """
        Returns a formatted summary table of all endpoint outcomes for this run.
        Printed at run-end so the operator sees a single at-a-glance view of
        what produced data and what returned 404/skipped.

        Example output:
          ENDPOINT OUTCOME SUMMARY

           endpoint                         status   pages  records  duration

           /states/all                      success      1      239     3.05s
           /flights/departure (VIDP)        success      1        4     1.57s
           /flights/arrival (VIDP)          skipped      -        -     0.28s

        """
        if not self._events:
            return "  (no audit events recorded)"

        col_ep  = max(len(e.endpoint) + max(len(str(e.params.get("airport", e.params.get("icao24", "")))), 0) + 3 for e in self._events)
        col_ep  = max(col_ep, 32)

        rows = []
        for e in self._events:
            # Build a readable endpoint label including airport/icao24 if present
            label = e.endpoint
            extra = e.params.get("airport") or e.params.get("icao24", "")
            if extra:
                label = f"{e.endpoint} ({extra})"

            status_icon = {
                "success": "SUCCESS",
                "skipped": "skipped",
                "failed":  "FAILED ",
            }.get(e.status, e.status)

            pages   = str(e.pages_uploaded)  if e.status == "success" else "-"
            records = str(e.records_total)   if e.status == "success" else "-"
            dur     = f"{e.duration_sec:.2f}s"

            rows.append((label, status_icon, pages, records, dur))

        lines = ["", "  ENDPOINT OUTCOME SUMMARY"]
        lines.append(f"  {'ENDPOINT':<{col_ep}}  {'STATUS':<8}  {'PAGES':>5}  {'RECORDS':>8}  {'DURATION':>9}")
        lines.append(f"  {'-'*col_ep}  {'-'*8}  {'-'*5}  {'-'*8}  {'-'*9}")
        for label, status, pages, records, dur in rows:
            lines.append(f"  {label:<{col_ep}}  {status:<8}  {pages:>5}  {records:>8}  {dur:>9}")
        lines.append("")
        return "\n".join(lines)


# Light Schema Validation

# Minimal JSON Schema for a state vector record
_STATE_VECTOR_SCHEMA = {
    "type": "object",
    "required": ["icao24", "origin_country"],
    "properties": {
        "icao24":          {"type": "string"},
        "callsign":        {"type": ["string", "null"]},
        "origin_country":  {"type": "string"},
        "longitude":       {"type": ["number", "null"]},
        "latitude":        {"type": ["number", "null"]},
        "baro_altitude":   {"type": ["number", "null"]},
        "on_ground":       {"type": "boolean"},
        "velocity":        {"type": ["number", "null"]},
        "vertical_rate":   {"type": ["number", "null"]},
        "geo_altitude":    {"type": ["number", "null"]},
    },
}

_FLIGHT_SCHEMA = {
    "type": "object",
    "required": ["icao24"],
    "properties": {
        "icao24":             {"type": "string"},
        "firstSeen":          {"type": ["integer", "null"]},
        "lastSeen":           {"type": ["integer", "null"]},
        "estDepartureAirport": {"type": ["string", "null"]},
        "estArrivalAirport":   {"type": ["string", "null"]},
        "callsign":            {"type": ["string", "null"]},
    },
}

_SCHEMA_MAP: Dict[str, Any] = {
    "state_vector": _STATE_VECTOR_SCHEMA,
    "flight":       _FLIGHT_SCHEMA,
}


@dataclass
class ValidationReport:
    schema_name:  str
    total:        int
    valid:        int
    invalid:      int
    null_rates:   Dict[str, float] = field(default_factory=dict)  # field -> % null
    invalid_records: List[Dict] = field(default_factory=list)     # the actual bad records


def validate_records(
        records: List[Dict],
        schema_name: str,
        null_rate_sample_size: int = 200,
) -> ValidationReport:
    """
    Validates ALL records against the schema. Returns ValidationReport with:
      - valid/invalid counts across the full record set
      - null_rates per field (computed over first null_rate_sample_size records
        for performance -- null rates are statistical, full count is not needed)
      - invalid_records list (the actual bad records, for quarantine routing)

    Non-blocking -- callers decide what to do with invalid_records.
    If jsonschema not available, all records are treated as valid.

    WHY validate all records (not just a sample)?

    The old code validated only the first 200 records.  A bad record at
    position 201 went straight through to Bronze with no quarantine.  For a
    3,000-record EGLL arrivals response that means 2,800 records were never
    checked.  We validate ALL records for correctness; we only sample for the
    null_rate statistics (which are inherently approximate anyway).
    """
    if not _JSONSCHEMA_AVAILABLE or schema_name not in _SCHEMA_MAP:
        return ValidationReport(schema_name=schema_name, total=len(records), valid=len(records), invalid=0)

    schema       = _SCHEMA_MAP[schema_name]
    invalid_recs : List[Dict] = []
    null_counts  : Dict[str, int] = {}

    for idx, rec in enumerate(records):
        # Schema validation -- applied to EVERY record
        try:
            jsonschema.validate(instance=rec, schema=schema)
        except jsonschema.ValidationError as ve:
            invalid_recs.append({
                "_original":         rec,
                "_validation_error": ve.message,
                "_validation_path":  str(list(ve.absolute_path)),
                "_record_index":     idx,
            })
            logger.warning(
                "Schema validation failed | schema=%s | record_index=%d | path=%s | msg=%s",
                schema_name, idx, list(ve.absolute_path), ve.message,
                extra={"x_schema": schema_name, "x_record_index": idx,
                       "x_validation_path": str(ve.absolute_path)},
            )

        # Null-rate stats -- sampled for performance (statistical approximation)
        if idx < null_rate_sample_size:
            for prop in schema.get("properties", {}):
                if rec.get(prop) is None:
                    null_counts[prop] = null_counts.get(prop, 0) + 1

    n_sample   = min(len(records), null_rate_sample_size)
    null_rates = {k: round(v / n_sample, 3) for k, v in null_counts.items()} if n_sample else {}

    report = ValidationReport(
        schema_name=schema_name,
        total=len(records),
        valid=len(records) - len(invalid_recs),
        invalid=len(invalid_recs),
        null_rates=null_rates,
        invalid_records=invalid_recs,
    )
    logger.info(
        "Validation | schema=%s | total=%d | valid=%d | invalid=%d | null_rates=%s",
        report.schema_name, report.total, report.valid, report.invalid, report.null_rates,
        extra={
            "x_schema":     report.schema_name,
            "x_total":      report.total,
            "x_invalid":    report.invalid,
            "x_null_rates": report.null_rates,
        },
    )
    return report


def upload_quarantine(s3, invalid_records: List[Dict], base_key_prefix: str, endpoint: str) -> None:
    """
    Writes unparseable / schema-invalid records to a quarantine path in MinIO.

    Path pattern:
      bronze/_quarantine/<endpoint_slug>/dt=YYYY-MM-DD/<ingestion_id>/bad_records.json.gz

    Why keep bad records at Bronze?

    Bronze is the raw layer -- we never silently discard data.
    Quarantine records are stored separately so:
      1. The valid data path stays clean for Silver to read
      2. Bad records are preserved for forensic analysis / schema debugging
      3. Operators can monitor _quarantine/ prefix growth as a data quality signal

    If no bad records, this is a no-op.
    """
    if not invalid_records:
        return

    # dt_str and the ingestion_id segment from the prefix are both included in
    # the quarantine path so that:
    #   1. Multiple runs on the same day do NOT overwrite each other's bad records
    #      (put_object has last-write-wins semantics, not append).
    #   2. Bad records can be traced back to the exact ingestion that produced them.
    dt_str      = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    slug        = base_key_prefix.lstrip("/").split("/")[0]  # e.g. "arrivals", "states"
    # Extract the ingestion_id segment from the prefix for a unique quarantine path
    id_segment  = next(
        (p for p in base_key_prefix.split("/") if p.startswith("ingestion_id=")),
        f"ingestion_id=unknown",
    )
    key         = _bkey("_quarantine", slug, f"dt={dt_str}", id_segment, "bad_records.json.gz")

    payload  = {
        "metadata": {
            "quarantine_reason": "schema_validation_failed",
            "endpoint":          endpoint,
            "source_prefix":     base_key_prefix,
            "record_count":      len(invalid_records),
            "quarantined_at":    datetime.now(timezone.utc).isoformat(),
        },
        "data": invalid_records,
    }
    upload_json_gz(s3, payload, key)
    logger.warning(
        "QUARANTINE: %d bad records written -> s3://%s/%s",
        len(invalid_records), MINIO_BUCKET_BRONZE, key,
        extra={"x_quarantine_key": key, "x_bad_record_count": len(invalid_records)},
    )


# OAuth2 Token Manager  (UNCHANGED -- existing logic preserved)
@dataclass
class TokenState:
    access_token: str  = ""
    expires_at:   float = 0.0   # epoch seconds


class OAuth2ClientCredentials:
    """Manages client-credentials token lifecycle (fetch + auto-refresh)."""

    def __init__(self, token_url: str, client_id: str, client_secret: str):
        self._token_url     = token_url
        self._client_id     = client_id
        self._client_secret = client_secret
        self._state         = TokenState()

    def _is_expired(self) -> bool:
        return time.time() >= (self._state.expires_at - 60)

    def fetch_token(self) -> None:
        logger.info("Fetching new OAuth2 token")
        resp = requests.post(
            self._token_url,
            data={
                "grant_type":    "client_credentials",
                "client_id":     self._client_id,
                "client_secret": self._client_secret,
            },
            timeout=REQUEST_TIMEOUT,   # (connect_timeout, read_timeout) tuple
        )
        resp.raise_for_status()
        payload = resp.json()
        self._state.access_token = payload["access_token"]
        self._state.expires_at   = time.time() + payload.get("expires_in", 1800)
        logger.info(
            "Token acquired, expires in %s s", payload.get("expires_in", 1800),
            extra={"x_token_expires_in": payload.get("expires_in", 1800)},
        )

    def get_token(self) -> str:
        if self._is_expired():
            self.fetch_token()
        return self._state.access_token


# HTTP Session  (UNCHANGED base logic + new: credit tracking, duration on every call)

class OpenSkySession:
    """
    requests.Session wrapper with:
      - Exponential backoff retry
      - 429 rate-limit handling (reads X-Rate-Limit-Retry-After-Seconds)
      - Automatic 401 token refresh
      - 400/404 non-retryable handling
      - Per-request duration tracking
      - X-Rate-Limit-Remaining logged after every successful call
    """

    def __init__(self, token_manager: OAuth2ClientCredentials):
        self._session       = requests.Session()
        self._token_manager = token_manager

    def _set_auth_header(self) -> None:
        self._session.headers.update(
            {"Authorization": f"Bearer {self._token_manager.get_token()}"}
        )

    def get(self, url: str, params: Optional[Dict] = None) -> Dict[str, Any]:
        for attempt in range(1, MAX_RETRIES + 1):
            self._set_auth_header()
            try:
                t0   = time.time()
                resp = self._session.get(url, params=params, timeout=REQUEST_TIMEOUT)
                duration = round(time.time() - t0, 3)

                # -- Rate limit credit tracking (INFO so it appears in console) --
                credits_left = resp.headers.get("X-Rate-Limit-Remaining")
                if credits_left is not None:
                    token_ttl = round(self._token_manager._state.expires_at - time.time())
                    logger.info(
                        "API credits remaining: %s | token_ttl=%ds (%.1f min)",
                        credits_left, token_ttl, token_ttl / 60,
                        extra={
                            "x_credits_remaining": credits_left,
                            "x_token_ttl_sec":     token_ttl,
                        },
                                                 )

                if resp.status_code == 429:
                    retry_after = int(
                        resp.headers.get("X-Rate-Limit-Retry-After-Seconds", BACKOFF_BASE ** attempt)
                    )
                    logger.warning(
                        "Rate-limited (429). Sleeping %s s", retry_after,
                        extra={"x_retry_after": retry_after, "x_url": url},
                    )
                    time.sleep(retry_after)
                    continue

                if resp.status_code == 401:
                    logger.warning(
                        "401 Unauthorized -- forcing token refresh",
                        extra={"x_url": url, "x_attempt": attempt},
                    )
                    self._token_manager.fetch_token()
                    continue

                if resp.status_code == 404:
                    logger.info(
                        "404 -- no data (normal: OpenSky has no records for this window/airport/aircraft) "
                        "| url=%s params=%s | duration=%.3fs",
                        url, params, duration,
                        extra={
                            "x_url":          url,
                            "x_params":       str(params),
                            "x_duration_sec": duration,
                            "x_404_reason":   "No OpenSky coverage or no flights in this window",
                        },
                    )
                    return {}

                if resp.status_code == 500:
                    logger.warning(
                        "%d -- server error (treated as no data) | url=%s params=%s | duration=%.3fs",
                        resp.status_code, url, params, duration,
                        extra={
                            "x_url": url,
                            "x_params": str(params),
                            "x_duration_sec": duration
                        }
                    )
                    if PROMETHEUS_AVAILABLE:
                        api_calls_total.labels(endpoint=url.split('/')[-1], status=resp.status_code).inc()

                    return {}


                if resp.status_code == 400:
                    logger.error(
                        "400 Bad Request for %s params=%s | body=%s | duration=%.3fs -- "
                        "likely stale timestamps (OpenSky max lookback = 30 days)",
                        url, params, resp.text[:300], duration,
                        extra={"x_url": url, "x_params": str(params), "x_duration_sec": duration},
                    )
                    return {}

                resp.raise_for_status()

                logger.info(
                    "GET %s | status=%s | duration=%.3fs",
                    url, resp.status_code, duration,
                    extra={
                        "x_url":          url,
                        "x_status":       resp.status_code,
                        "x_duration_sec": duration,
                        "x_attempt":      attempt,
                    },
                )
                if PROMETHEUS_AVAILABLE:
                    api_calls_total.labels(endpoint=url.split('/')[-1], status=200).inc()
                return resp.json() if resp.text.strip() else {}

            except requests.RequestException as exc:
                if attempt == MAX_RETRIES:
                    logger.error(
                        "All %s retries exhausted for %s",
                        MAX_RETRIES, url,
                        extra={"x_url": url, "x_error": str(exc)},
                    )
                    raise
                wait = BACKOFF_BASE ** attempt
                logger.warning(
                    "Attempt %s/%s failed (%s). Retrying in %s s",
                    attempt, MAX_RETRIES, exc, wait,
                    extra={"x_url": url, "x_attempt": attempt, "x_wait_sec": wait},
                )
                time.sleep(wait)

        return {}


# S3 / MinIO Client  (UNCHANGED base + new: chunked gzip upload)

def build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="ap-south-1",
    )


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            logger.info("Creating bucket %s", bucket)
            s3.create_bucket(Bucket=bucket)
        else:
            raise


# upload_json (plain JSON, no gzip) intentionally removed.
# Every Bronze upload uses upload_json_gz for ~65% storage savings.
# If you need an uncompressed upload for a specific use-case, use
# s3.put_object() directly with Body=json.dumps(data).encode("utf-8").


def upload_json_gz(s3, data: dict, key: str) -> None:
    """
    Gzip-compressed upload.
    Key should end with .json.gz -- caller's responsibility.
    Reduces storage cost ~60-75% for JSON payloads.
    """
    raw_bytes = json.dumps(data, default=str).encode("utf-8")
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(raw_bytes)
    compressed = buf.getvalue()
    s3.put_object(
        Bucket=MINIO_BUCKET_BRONZE,
        Key=key,
        Body=compressed,
        ContentType="application/json",
        ContentEncoding="gzip",
    )
    ratio = round(len(compressed) / len(raw_bytes) * 100, 1)
    logger.info(
        "Uploaded (gzip) -> s3://%s/%s | raw=%d bytes | compressed=%d bytes | ratio=%s%%",
        MINIO_BUCKET_BRONZE, key, len(raw_bytes), len(compressed), ratio,
        extra={
            "x_s3_key":      key,
            "x_raw_bytes":   len(raw_bytes),
            "x_gz_bytes":    len(compressed),
            "x_gz_ratio_pct": ratio,
        },
    )


def upload_records_chunked(
        s3,
        records: List[Dict],
        base_key_prefix: str,
        envelope_meta: Dict,
        chunk_size: int = UPLOAD_CHUNK_SIZE,
        force_reingest: bool = False,
) -> Tuple[int, int]:
    """
    Split records into pages and upload each as a separate gzip object.
    Returns (pages_uploaded, total_records).

    IDEMPOTENCY via _COMPLETE sentinel:

    A partition is only considered complete if a _COMPLETE sentinel object
    exists under base_key_prefix.  The sentinel is written AFTER the last
    page succeeds.

    Scenario 1 -- Normal re-run (same ingestion_id, same prefix):
      _COMPLETE exists  SKIP.  Zero API waste, zero duplicate data.

    Scenario 2 -- Crash between page N and page N+1 (partial upload):
      _COMPLETE does NOT exist  partial pages detected  deleted  full
      upload retried from scratch.  No silent data loss.

    Scenario 3 -- force_reingest=True:
      Sentinel deleted first  full re-upload regardless of state.

    Memory: streaming pattern.  Only one chunk of `chunk_size` records is
    in memory at a time regardless of total payload size.
    """
    if not records:
        return 0, 0

    #  Idempotency check (sentinel-based)
    if not force_reingest and _partition_already_ingested(s3, base_key_prefix):
        logger.info(
            "IDEMPOTENCY: _COMPLETE sentinel found, skipping upload | prefix=%s",
            base_key_prefix,
            extra={"x_s3_prefix": base_key_prefix, "x_idempotency_skip": True},
        )
        return 0, 0

    #  Detect and clean up partial uploads from a previous crashed run
    # If there are page files but no sentinel, the last run crashed mid-upload.
    # Delete the partial pages so this run starts clean.
    if not force_reingest:
        partial_resp = s3.list_objects_v2(
            Bucket=MINIO_BUCKET_BRONZE, Prefix=base_key_prefix, MaxKeys=1
        )
        if partial_resp.get("KeyCount", 0) > 0:
            logger.warning(
                "PARTIAL UPLOAD DETECTED: found objects under prefix=%s but no _COMPLETE sentinel. "
                "Previous run likely crashed mid-upload. Cleaning up and retrying.",
                base_key_prefix,
                extra={"x_s3_prefix": base_key_prefix, "x_partial_cleanup": True},
            )
            _delete_partial_partition(s3, base_key_prefix)

    #  For force_reingest: delete sentinel + all pages before rewriting
    if force_reingest:
        logger.warning(
            "FORCE REINGEST: deleting existing partition before rewrite | prefix=%s",
            base_key_prefix,
            extra={"x_s3_prefix": base_key_prefix, "x_force_reingest": True},
        )
        _delete_partial_partition(s3, base_key_prefix)

    #  Upload pages
    pages_uploaded = 0
    total_records  = 0

    for page_num, offset in enumerate(range(0, len(records), chunk_size), start=1):
        page_records = records[offset : offset + chunk_size]
        page_key     = f"{base_key_prefix}/page={page_num:04d}.json.gz"

        page_payload = {
            "metadata": {
                **envelope_meta,
                "page_number":    page_num,
                "page_size":      len(page_records),
                "chunk_offset":   offset,
                "total_records":  len(records),
            },
            "data": page_records,
        }
        upload_json_gz(s3, page_payload, page_key)

        pages_uploaded += 1
        total_records  += len(page_records)

        logger.info(
            "Uploaded page %d/%d with %d records -> %s",
            page_num,
            -(-len(records) // chunk_size),   # ceiling division = total pages
            len(page_records),
            page_key,
            extra={
                "x_page":         page_num,
                "x_page_records": len(page_records),
                "x_s3_key":       page_key,
            },
        )

    #  Write _COMPLETE sentinel AFTER all pages succeed
    # This is the commit point.  Only if we reach here has the full partition
    # been written successfully.  A crash anywhere above leaves no sentinel
    # and the next run will detect and retry the partition automatically.
    sentinel_key = f"{base_key_prefix}/{_COMPLETE_SENTINEL}"
    s3.put_object(
        Bucket=MINIO_BUCKET_BRONZE,
        Key=sentinel_key,
        Body=json.dumps({
            "completed_at":  datetime.now(timezone.utc).isoformat(),
            "pages":         pages_uploaded,
            "total_records": total_records,
            "ingestion_id":  envelope_meta.get("ingestion_id", ""),
        }).encode("utf-8"),
        ContentType="application/json",
    )
    logger.info(
        "Partition complete | prefix=%s | pages=%d | records=%d | sentinel written",
        base_key_prefix, pages_uploaded, total_records,
        extra={
            "x_s3_prefix":    base_key_prefix,
            "x_pages":        pages_uploaded,
            "x_total_records": total_records,
        },
    )

    return pages_uploaded, total_records


# Idempotency Guard

# Sentinel key written ONLY after all pages of a partition have been
# successfully uploaded.  The idempotency check looks for this specific key,
# not just any object under the prefix.
# WHY a sentinel instead of checking for any object?
_COMPLETE_SENTINEL = "_COMPLETE"


def _partition_already_ingested(s3, prefix: str) -> bool:
    """
    Returns True ONLY if the _COMPLETE sentinel exists under `prefix`.

    A partition is considered complete (and safe to skip) only when the
    sentinel written by upload_records_chunked after ALL pages succeed is
    present.  Partial uploads (crash mid-upload) have no sentinel and are
    automatically retried on the next run.
    """
    sentinel_key = f"{prefix}/{_COMPLETE_SENTINEL}"
    try:
        s3.head_object(Bucket=MINIO_BUCKET_BRONZE, Key=sentinel_key)
        return True
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def _delete_partial_partition(s3, prefix: str) -> None:
    """
    Delete ALL objects under `prefix` so a partial upload can be retried
    cleanly.  Called by upload_records_chunked when it detects that a prefix
    has page files but no _COMPLETE sentinel (i.e. a previous run crashed
    mid-upload).

    This is the ONLY place we delete Bronze objects.  We never delete a
    complete partition (one with a _COMPLETE sentinel) except when the caller
    explicitly sets force_reingest=True.
    """
    paginator = s3.get_paginator("list_objects_v2")
    keys_to_delete = []
    for page in paginator.paginate(Bucket=MINIO_BUCKET_BRONZE, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys_to_delete.append({"Key": obj["Key"]})

    if not keys_to_delete:
        return

    # S3 DeleteObjects accepts up to 1000 keys per call
    for i in range(0, len(keys_to_delete), 1000):
        batch = keys_to_delete[i:i + 1000]
        s3.delete_objects(
            Bucket=MINIO_BUCKET_BRONZE,
            Delete={"Objects": batch, "Quiet": True},
        )
    logger.warning(
        "Deleted %d partial objects under prefix=%s (incomplete previous upload). "
        "Partition will be rewritten from scratch.",
        len(keys_to_delete), prefix,
        extra={"x_s3_prefix": prefix, "x_deleted_count": len(keys_to_delete)},
    )


# Time Window Generator  (lazy, no list accumulation)

def window_generator(begin: int, end: int, max_window_sec: int) -> Generator[Tuple[int, int], None, None]:
    """
    Yields (win_begin, win_end) tuples lazily.
    No pre-allocation of all windows -- safe for very wide date ranges.
    """
    cursor = begin
    while cursor < end:
        win_end = min(cursor + max_window_sec, end)
        yield cursor, win_end
        cursor = win_end


# Envelope  (UNCHANGED)

def wrap(payload: Any, endpoint: str, ingestion_id: str, extra_meta: Optional[Dict] = None) -> dict:
    meta: Dict[str, Any] = {
        "ingestion_id": ingestion_id,
        "ingested_at":  datetime.now(timezone.utc).isoformat(),
        "endpoint":     endpoint,
        "environment":  ENV,
    }
    if extra_meta:
        meta.update(extra_meta)
    return {"metadata": meta, "data": payload}


# State vectors field names  (UNCHANGED)

STATE_VECTOR_FIELDS = [
    "icao24", "callsign", "origin_country", "time_position", "last_contact",
    "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
    "true_track", "vertical_rate", "sensors", "geo_altitude", "squawk",
    "spi", "position_source", "category",
]


def parse_state_vectors(raw: Dict) -> List[Dict]:
    """Convert the raw states 2-D array into a list of named dicts."""
    if not raw or not raw.get("states"):
        return []
    return [dict(zip(STATE_VECTOR_FIELDS, sv)) for sv in raw["states"]]


# Ingestion functions per endpoint

def ingest_states(
        session: OpenSkySession,
        s3,
        *,
        run_id: str,
        audit: "AuditWriter",
        bounding_box: Optional[Dict[str, float]] = None,
        icao24_filter: Optional[List[str]] = None,
        extended: bool = True,
) -> Tuple[int, int]:
    """
    /states/all
    Returns (pages_uploaded, total_records).

    DATE LABELLING

    States is a live snapshot API  it returns positions of aircraft in the
    air RIGHT NOW, not historical data.  The partition_date is set to
    yesterday (matching all flight endpoints) purely for storage consistency:
    all five Bronze sources written during the same daily ingestion cycle land
    in the same dt= folder.

    Important note: states and flights will NOT join meaningfully on dt=
    because they cover different time domains (live snapshot vs. historical
    window).  Silver correctly treats silver.state_vectors as an independent
    time-series table and never joins it to silver.flights on dt=.  The
    uniform dt= label is for operational convenience (same folder = same run)
    not for analytical joins.

    MULTIPLE-RUNS-PER-DAY DESIGN

    States is a snapshot API  each call returns the current live picture.
    Running at 09:00 and again at 18:00 legitimately produces two different
    snapshots of aircraft positions (different planes airborne at each time).
    Both are valuable and should be kept.

    Strategy: ingestion_id = uuid5(date + hour)
       Same date + same hour  same ID  same prefix  IDEMPOTENT SKIP
        (protects against accidental double-runs or retries within the hour)
       Same date + different hour  different ID  different hh= folder  WRITES NEW SNAPSHOT
        (morning run at hh=09 and evening run at hh=18 both land, no data lost)

    Path: states/dt=YYYY-MM-DD/hh=HH/ingestion_id=UUID/page=N.json.gz
    """
    now            = datetime.now(timezone.utc)
    # yesterday: same date label used by all flight endpoints (win_begin is yesterday midnight)
    yesterday      = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    partition_date = yesterday
    partition_hour = now.strftime("%H")
    started_at     = now.isoformat()

    # Deterministic: same date + same hour = same ID = same S3 prefix = idempotent skip.
    # Different hour = different ID = new prefix = new snapshot written (intentional).
    ingestion_id = _make_ingestion_id("states", partition_date, partition_hour)

    params: Dict[str, Any] = {"extended": 1 if extended else 0}
    if bounding_box:
        params.update(bounding_box)
    if icao24_filter:
        params["icao24"] = icao24_filter

    t0  = time.time()
    raw = session.get(f"{OPENSKY_BASE_URL}/states/all", params=params)

    if not raw:
        logger.warning("No state vector data returned")
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id=ingestion_id, endpoint="/states/all",
            status="skipped", environment=ENV, dt=partition_date,
            params=params, started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=round(time.time() - t0, 3),
        ))
        return 0, 0

    states = parse_state_vectors(raw)

    # Schema validation + quarantine routing
    vr = validate_records(states, "state_vector")

    base_key = _bkey(
        "states",
        f"dt={partition_date}",
        f"hh={partition_hour}",
        f"ingestion_id={ingestion_id}",
    )
    if vr.invalid_records:
        upload_quarantine(s3, vr.invalid_records, base_key, "/states/all")

    envelope_meta = {
        "ingestion_id":   ingestion_id,
        "ingested_at":    started_at,
        "endpoint":       "/states/all",
        "environment":    ENV,
        "snapshot_time":  raw.get("time"),
    }

    pages, records = upload_records_chunked(
        s3, states, base_key, envelope_meta, force_reingest=FORCE_REINGEST
    )

    duration = round(time.time() - t0, 3)

    logger.info(
        "Ingestion complete | endpoint=/states/all | Pages: %d | Records: %d | Ingestion ID: %s | duration=%.3fs",
        pages, records, ingestion_id, duration,
        extra={
            "x_ingestion_id": ingestion_id,
            "x_pages":        pages,
            "x_records":      records,
            "x_duration_sec": duration,
            "x_endpoint":     "/states/all",
        },
    )

    audit.record(AuditEvent(
        run_id=run_id, ingestion_id=ingestion_id, endpoint="/states/all",
        status="success", environment=ENV, dt=partition_date,
        params=params, started_at=started_at,
        finished_at=datetime.now(timezone.utc).isoformat(),
        duration_sec=duration, pages_uploaded=pages, records_total=records,
    ))
    return pages, records


def ingest_flights_interval(
        session: OpenSkySession,
        s3,
        *,
        run_id: str,
        audit: "AuditWriter",
        begin: int,
        end: int,
) -> Tuple[int, int]:
    """
    /flights/all  (max 2h window, auto-chunked via window_generator)
    Returns (total_pages, total_records) across all windows.
    """
    TWO_HOURS  = 7200
    run_pages  = 0
    run_recs   = 0

    windows = list(window_generator(begin, end, TWO_HOURS))
    logger.info(
        "flights/all: %d window(s) to fetch",
        len(windows),
        extra={"x_windows": len(windows), "x_endpoint": "/flights/all"},
    )

    for win_begin, win_end in windows:
        # Deterministic: same window begin+end  same ingestion_id  idempotent skip.
        # Evening re-run with extended end timestamp  different ID  writes new data.
        ingestion_id   = _make_ingestion_id("interval", str(win_begin), str(win_end))
        partition_date = datetime.fromtimestamp(win_begin, tz=timezone.utc).strftime("%Y-%m-%d")
        started_at     = datetime.now(timezone.utc).isoformat()
        t0             = time.time()

        raw = session.get(
            f"{OPENSKY_BASE_URL}/flights/all",
            params={"begin": win_begin, "end": win_end},
        )
        if not raw:
            audit.record(AuditEvent(
                run_id=run_id, ingestion_id=ingestion_id, endpoint="/flights/all",
                status="skipped", environment=ENV, dt=partition_date,
                params={"begin": win_begin, "end": win_end}, started_at=started_at,
                finished_at=datetime.now(timezone.utc).isoformat(),
                duration_sec=round(time.time() - t0, 3),
            ))
            continue

        records = raw if isinstance(raw, list) else []
        vr_fi = validate_records(records, "flight")

        base_key = _bkey(
            "flights_interval",
            f"dt={partition_date}",
            f"begin={win_begin}_end={win_end}",
            f"ingestion_id={ingestion_id}",
        )
        if vr_fi.invalid_records:
            upload_quarantine(s3, vr_fi.invalid_records, base_key, "/flights/all")

        envelope_meta = {
            "ingestion_id": ingestion_id,
            "ingested_at":  started_at,
            "endpoint":     "/flights/all",
            "environment":  ENV,
            "begin":        win_begin,
            "end":          win_end,
        }
        # base_key already defined above

        pages, recs = upload_records_chunked(
            s3, records, base_key, envelope_meta, force_reingest=FORCE_REINGEST
        )
        duration    = round(time.time() - t0, 3)
        run_pages  += pages
        run_recs   += recs

        logger.info(
            "Ingestion complete | endpoint=/flights/all | window=[%d,%d] | Pages: %d | Records: %d | Ingestion ID: %s | duration=%.3fs",
            win_begin, win_end, pages, recs, ingestion_id, duration,
            extra={
                "x_ingestion_id": ingestion_id, "x_pages": pages,
                "x_records": recs, "x_duration_sec": duration,
            },
        )
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id=ingestion_id, endpoint="/flights/all",
            status="success", environment=ENV, dt=partition_date,
            params={"begin": win_begin, "end": win_end}, started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=duration, pages_uploaded=pages, records_total=recs,
        ))

    return run_pages, run_recs


def ingest_flights_by_aircraft(
        session: OpenSkySession,
        s3,
        *,
        run_id: str,
        audit: "AuditWriter",
        icao24: str,
        begin: int,
        end: int,
) -> Tuple[int, int]:
    """
    /flights/aircraft  (max 2d window, auto-chunked via window_generator)
    Only previous day or older (batch-processed nightly by OpenSky).
    Returns (total_pages, total_records).
    """
    TWO_DAYS  = 172800
    run_pages = 0
    run_recs  = 0

    windows = list(window_generator(begin, end, TWO_DAYS))
    logger.info(
        "flights/aircraft icao24=%s: %d window(s)",
        icao24, len(windows),
        extra={"x_icao24": icao24, "x_windows": len(windows)},
    )

    for win_begin, win_end in windows:
        # Deterministic on icao24 + window: same aircraft + same window  idempotent.
        ingestion_id   = _make_ingestion_id("aircraft", icao24.lower(), str(win_begin), str(win_end))
        partition_date = datetime.fromtimestamp(win_begin, tz=timezone.utc).strftime("%Y-%m-%d")
        started_at     = datetime.now(timezone.utc).isoformat()
        t0             = time.time()

        raw = session.get(
            f"{OPENSKY_BASE_URL}/flights/aircraft",
            params={"icao24": icao24.lower(), "begin": win_begin, "end": win_end},
        )
        if not raw:
            audit.record(AuditEvent(
                run_id=run_id, ingestion_id=ingestion_id, endpoint="/flights/aircraft",
                status="skipped", environment=ENV, dt=partition_date,
                params={"icao24": icao24, "begin": win_begin, "end": win_end},
                started_at=started_at,
                finished_at=datetime.now(timezone.utc).isoformat(),
                duration_sec=round(time.time() - t0, 3),
            ))
            continue

        records = raw if isinstance(raw, list) else []
        vr_ac = validate_records(records, "flight")

        base_key = _bkey(
            "flights_aircraft",
            f"icao24={icao24.lower()}",
            f"dt={partition_date}",
            f"ingestion_id={ingestion_id}",
        )
        if vr_ac.invalid_records:
            upload_quarantine(s3, vr_ac.invalid_records, base_key, "/flights/aircraft")

        envelope_meta = {
            "ingestion_id": ingestion_id,
            "ingested_at":  started_at,
            "endpoint":     "/flights/aircraft",
            "environment":  ENV,
            "icao24":       icao24,
            "begin":        win_begin,
            "end":          win_end,
        }
        # base_key already defined above

        pages, recs = upload_records_chunked(
            s3, records, base_key, envelope_meta, force_reingest=FORCE_REINGEST
        )
        duration    = round(time.time() - t0, 3)
        run_pages  += pages
        run_recs   += recs

        logger.info(
            "Ingestion complete | endpoint=/flights/aircraft | icao24=%s | window=[%d,%d] | Pages: %d | Records: %d | Ingestion ID: %s | duration=%.3fs",
            icao24, win_begin, win_end, pages, recs, ingestion_id, duration,
            extra={
                "x_ingestion_id": ingestion_id, "x_icao24": icao24,
                "x_pages": pages, "x_records": recs, "x_duration_sec": duration,
            },
        )
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id=ingestion_id, endpoint="/flights/aircraft",
            status="success", environment=ENV, dt=partition_date,
            params={"icao24": icao24, "begin": win_begin, "end": win_end},
            started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=duration, pages_uploaded=pages, records_total=recs,
        ))

    return run_pages, run_recs


def ingest_airport_flights(
        session: OpenSkySession,
        s3,
        *,
        run_id: str,
        audit: "AuditWriter",
        airport: str,
        begin: int,
        end: int,
        direction: str = "arrival",
) -> Tuple[int, int]:
    """
    /flights/arrival or /flights/departure  (max 2d window, auto-chunked)
    Returns (total_pages, total_records).
    """
    assert direction in ("arrival", "departure")
    TWO_DAYS  = 172800
    run_pages = 0
    run_recs  = 0
    folder    = "arrivals" if direction == "arrival" else "departures"

    windows = list(window_generator(begin, end, TWO_DAYS))
    logger.info(
        "%s/%s: %d window(s)",
        direction, airport, len(windows),
        extra={"x_airport": airport, "x_direction": direction, "x_windows": len(windows)},
    )

    for win_begin, win_end in windows:
        # Deterministic on direction + airport + window: morning and evening runs
        # with the SAME config window are idempotent. Running with a new/extended
        # window (different begin or end) produces a different ID  new data written.
        ingestion_id   = _make_ingestion_id(direction, airport.lower(), str(win_begin), str(win_end))
        partition_date = datetime.fromtimestamp(win_begin, tz=timezone.utc).strftime("%Y-%m-%d")
        started_at     = datetime.now(timezone.utc).isoformat()
        t0             = time.time()

        raw = session.get(
            f"{OPENSKY_BASE_URL}/flights/{direction}",
            params={"airport": airport, "begin": win_begin, "end": win_end},
        )
        if not raw:
            audit.record(AuditEvent(
                run_id=run_id, ingestion_id=ingestion_id,
                endpoint=f"/flights/{direction}",
                status="skipped", environment=ENV, dt=partition_date,
                params={"airport": airport, "begin": win_begin, "end": win_end},
                started_at=started_at,
                finished_at=datetime.now(timezone.utc).isoformat(),
                duration_sec=round(time.time() - t0, 3),
            ))
            continue

        records = raw if isinstance(raw, list) else []
        vr_ap = validate_records(records, "flight")

        base_key = _bkey(
            folder,
            f"airport={airport.upper()}",
            f"dt={partition_date}",
            f"ingestion_id={ingestion_id}",
        )
        if vr_ap.invalid_records:
            upload_quarantine(s3, vr_ap.invalid_records, base_key, f"/flights/{direction}")

        envelope_meta = {
            "ingestion_id": ingestion_id,
            "ingested_at":  started_at,
            "endpoint":     f"/flights/{direction}",
            "environment":  ENV,
            "airport":      airport,
            "begin":        win_begin,
            "end":          win_end,
        }
        # base_key already defined above

        pages, recs = upload_records_chunked(
            s3, records, base_key, envelope_meta, force_reingest=FORCE_REINGEST
        )
        duration    = round(time.time() - t0, 3)
        run_pages  += pages
        run_recs   += recs

        logger.info(
            "Ingestion complete | endpoint=/flights/%s | airport=%s | window=[%d,%d] | Pages: %d | Records: %d | Ingestion ID: %s | duration=%.3fs",
            direction, airport, win_begin, win_end, pages, recs, ingestion_id, duration,
            extra={
                "x_ingestion_id": ingestion_id, "x_airport": airport,
                "x_pages": pages, "x_records": recs, "x_duration_sec": duration,
            },
        )
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id=ingestion_id,
            endpoint=f"/flights/{direction}",
            status="success", environment=ENV, dt=partition_date,
            params={"airport": airport, "begin": win_begin, "end": win_end},
            started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=duration, pages_uploaded=pages, records_total=recs,
        ))

    return run_pages, run_recs


def ingest_track(
        session: OpenSkySession,
        s3,
        *,
        run_id: str,
        audit: "AuditWriter",
        icao24: str,
        time_point: int = 0,
) -> Tuple[int, int]:
    """
    /tracks/all  (experimental endpoint, single object per call)
    Returns (pages_uploaded, waypoints).
    """
    now_utc        = datetime.now(timezone.utc)
    # Tracks use yesterday as the partition date for consistency with all other endpoints.
    partition_date = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d")
    # Deterministic on icao24 + date: re-running for the same aircraft same day is idempotent.
    ingestion_id   = _make_ingestion_id("track", icao24.lower(), partition_date)
    started_at     = now_utc.isoformat()
    t0             = time.time()

    raw = session.get(
        f"{OPENSKY_BASE_URL}/tracks/all",
        params={"icao24": icao24.lower(), "time": time_point},
    )
    duration = round(time.time() - t0, 3)

    if not raw:
        logger.warning(
            "No track data for icao24=%s", icao24,
            extra={"x_icao24": icao24},
        )
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id=ingestion_id, endpoint="/tracks/all",
            status="skipped", environment=ENV, dt=partition_date,
            params={"icao24": icao24, "time_point": time_point},
            started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=duration,
        ))
        return 0, 0

    key = _bkey(
        "tracks",
        f"icao24={icao24.lower()}",
        f"dt={partition_date}",
        f"ingestion_id={ingestion_id}",
        "track.json.gz",
    )
    upload_json_gz(
        s3,
        wrap(raw, "/tracks/all", ingestion_id, {"icao24": icao24, "time_point": time_point}),
        key,
    )

    waypoints = len(raw.get("path", []))
    logger.info(
        "Ingestion complete | endpoint=/tracks/all | icao24=%s | Pages: 1 | Records: %d | Ingestion ID: %s | duration=%.3fs",
        icao24, waypoints, ingestion_id, duration,
        extra={
            "x_ingestion_id": ingestion_id, "x_icao24": icao24,
            "x_waypoints": waypoints, "x_duration_sec": duration,
        },
    )
    audit.record(AuditEvent(
        run_id=run_id, ingestion_id=ingestion_id, endpoint="/tracks/all",
        status="success", environment=ENV, dt=partition_date,
        params={"icao24": icao24, "time_point": time_point},
        started_at=started_at,
        finished_at=datetime.now(timezone.utc).isoformat(),
        duration_sec=duration, pages_uploaded=1, records_total=waypoints,
    ))
    return 1, waypoints


# Config Validation Helpers  (NEW -- additive)

# Data Freshness SLA Check

def _check_data_freshness_sla(audit: "AuditWriter", run_id: str) -> None:
    """
    After all endpoints complete, check whether any endpoint that SHOULD have
    data returned zero records.

    What counts as a silent failure:
      - An endpoint returned 'success' status but 0 records
      - This is different from 'skipped' (404, no data) -- success with 0 records
        means the API responded 200 OK but the payload was empty, which is
        unexpected and usually signals a config or coverage issue.

    Airports with historically no OpenSky coverage will consistently return
    404 (skipped). The SLA check only fires on success+0 -- the unusual case
    where we got a 200 response with an empty body.

    Logged as WARNING. Does not fail the run.
    """
    zero_record_successes = [
        e for e in audit._events
        if e.status == "success" and e.records_total == 0
    ]
    if zero_record_successes:
        for e in zero_record_successes:
            label = e.endpoint
            extra = e.params.get("airport") or e.params.get("icao24", "")
            if extra:
                label = f"{e.endpoint} ({extra})"
            logger.warning(
                "DATA FRESHNESS SLA: %s returned SUCCESS with 0 records. "
                "API returned 200 OK but empty payload -- check config timestamps "
                "and OpenSky coverage.",
                label,
                extra={
                    "x_run_id":           run_id,
                    "x_sla_endpoint":     label,
                    "x_sla_zero_records": True,
                },
            )
    else:
        logger.info(
            "DATA FRESHNESS SLA: all successful endpoints returned > 0 records. OK.",
            extra={"x_run_id": run_id, "x_sla_ok": True},
        )


def _warn_if_stale_config(config: Dict[str, Any]) -> None:
    """
    Checks the _generated_at field in config and warns if it is older than
    CONFIG_MAX_AGE_SEC. This catches the most common mistake: running ingest.py
    against a config generated hours or days ago whose timestamps are now stale.
    Non-blocking -- only logs a warning, never stops execution.
    """
    generated_at_str = config.get("_generated_at", "")
    if not generated_at_str:
        logger.warning(
            "CONFIG WARNING: _generated_at field missing from config. "
            "Run generate_config.py to ensure timestamps are fresh.",
        )
        return
    try:
        generated_at = datetime.fromisoformat(generated_at_str)
        # fromisoformat() on Python < 3.11 may return a naive datetime if the
        # string has no UTC offset.  Ensure it is always timezone-aware so the
        # subtraction with datetime.now(timezone.utc) never raises TypeError.
        if generated_at.tzinfo is None:
            generated_at = generated_at.replace(tzinfo=timezone.utc)
        age_sec = (datetime.now(timezone.utc) - generated_at).total_seconds()
        if age_sec > CONFIG_MAX_AGE_SEC:
            logger.warning(
                "CONFIG WARNING: ingestion_config.json was generated %.1f hours ago "
                "(threshold: %d hours). Timestamps may be stale. "
                "Re-run generate_config.py before ingesting.",
                age_sec / 3600,
                CONFIG_MAX_AGE_SEC // 3600,
                extra={"x_config_age_sec": age_sec, "x_config_generated_at": generated_at_str},
                )
        else:
            logger.info(
                "Config age check OK: generated %.1f minutes ago",
                age_sec / 60,
                extra={"x_config_age_sec": age_sec},
                )
    except (ValueError, TypeError) as e:
        logger.warning("Could not parse _generated_at from config: %s", e)


def _log_preflight_summary(config: Dict[str, Any], run_id: str) -> None:
    """
    Logs a human-readable pre-flight summary of exactly which endpoints will
    run and which will be skipped (begin=0 guard). Printed once at run start
    so the operator can verify before any API calls are made.
    """
    lines = [f"Pre-flight summary | run_id={run_id}"]

    # States
    s = config.get("states", {})
    lines.append(f"  /states/all        : {'WILL RUN' if s.get('enabled') else 'DISABLED'}")

    # Flights interval
    fi = config.get("flights_interval", {})
    b, e = fi.get("begin", 0), fi.get("end", 0)
    if not fi.get("enabled"):
        lines.append(f"  /flights/all       : DISABLED in config")
    elif b == 0 or e == 0 or b >= e:
        lines.append(f"  /flights/all       : WILL SKIP (begin={b} end={e} invalid -- run generate_config.py)")
    else:
        from datetime import datetime, timezone
        b_h = datetime.fromtimestamp(b, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        e_h = datetime.fromtimestamp(e, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        lines.append(f"  /flights/all       : WILL RUN  window=[{b_h} -> {e_h}]")

    # Arrivals
    for arr in config.get("airport_arrivals", []):
        b, e = arr.get("begin", 0), arr.get("end", 0)
        if b == 0 or e == 0 or b >= e:
            lines.append(f"  /flights/arrival   : WILL SKIP airport={arr.get('airport')} (begin/end invalid)")
        else:
            lines.append(f"  /flights/arrival   : WILL RUN  airport={arr.get('airport')}")

    # Departures
    for dep in config.get("airport_departures", []):
        b, e = dep.get("begin", 0), dep.get("end", 0)
        if b == 0 or e == 0 or b >= e:
            lines.append(f"  /flights/departure : WILL SKIP airport={dep.get('airport')} (begin/end invalid)")
        else:
            lines.append(f"  /flights/departure : WILL RUN  airport={dep.get('airport')}")

    # By aircraft
    for ac in config.get("flights_by_aircraft", []):
        b, e = ac.get("begin", 0), ac.get("end", 0)
        if b == 0 or e == 0 or b >= e:
            lines.append(f"  /flights/aircraft  : WILL SKIP icao24={ac.get('icao24')} (begin/end invalid)")
        else:
            lines.append(f"  /flights/aircraft  : WILL RUN  icao24={ac.get('icao24')}")

    # Tracks
    for trk in config.get("tracks", []):
        lines.append(f"  /tracks/all        : WILL RUN  icao24={trk.get('icao24')}")

    if not config.get("tracks"):
        lines.append(f"  /tracks/all        : NO ENTRIES in config (add to tracks[] to enable)")

    lines.append("")
    lines.append("  NOTE: If flight endpoints return 404, the airport/aircraft may have no")
    lines.append("  OpenSky coverage for that date. Try: python generate_config.py --lookback-days 7")
    lines.append("  to search a wider window. 404 is NOT a code error -- it means no data exists.")

    summary = "\n".join(lines)
    logger.info(summary)


# Orchestrator

def safe_ingest_airport_flights(session, s3, run_id, audit, airport, begin, end, direction):
    try:
        return ingest_airport_flights(session, s3, run_id=run_id, audit=audit,
                                      airport=airport, begin=begin, end=end, direction=direction)
    except Exception as e:
        logger.error("Failed %s for airport %s: %s", direction, airport, e)
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id="failed", endpoint=f"/flights/{direction}",
            status="failed", environment=ENV, dt="unknown",
            params={"airport": airport}, started_at=datetime.now(timezone.utc).isoformat(),
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=0.0, error_message=str(e)
        ))
        return 0, 0


def safe_ingest_flights_by_aircraft(session, s3, run_id, audit, icao24, begin, end):
    try:
        return ingest_flights_by_aircraft(session, s3, run_id=run_id, audit=audit,
                                          icao24=icao24, begin=begin, end=end)
    except Exception as e:
        logger.error("Failed flights_by_aircraft for %s: %s", icao24, e)
        audit.record(AuditEvent(
            run_id=run_id, ingestion_id="failed", endpoint="/flights/aircraft",
            status="failed", environment=ENV, dt="unknown",
            params={"icao24": icao24}, started_at=datetime.now(timezone.utc).isoformat(),
            finished_at=datetime.now(timezone.utc).isoformat(),
            duration_sec=0.0, error_message=str(e)
        ))
        return 0, 0


def run_ingestion(config: Dict[str, Any]) -> None:
    """
    Entry point. config drives which endpoints are called.
    Generates a run_id shared across all endpoints in this execution.
    Prints final run-level summary and flushes audit table to MinIO.
    """
    run_id     = str(uuid.uuid4())
    run_start  = time.time()
    audit      = AuditWriter()
    run_pages  = 0
    run_recs   = 0

    logger.info(
        "=== OpenSky Bronze Ingestion START | env=%s | run_id=%s ===",
        ENV, run_id,
        extra={"x_run_id": run_id, "x_env": ENV},
    )
    logger.info(
        "Buckets: bronze=%s | silver=%s | gold=%s | force_reingest=%s",
        MINIO_BUCKET_BRONZE, MINIO_BUCKET_SILVER, MINIO_BUCKET_GOLD, FORCE_REINGEST,
    )
    if PROMETHEUS_AVAILABLE:
        try:
            start_http_server(METRICS_PORT)
            logger.info("Prometheus metrics available on http://localhost:%d", METRICS_PORT)
        except Exception as e:
            logger.warning("Could not start Prometheus server: %s", e)

    # -- Stale config check: warn if config timestamps are old ----------------
    _warn_if_stale_config(config)

    # -- Pre-flight summary: show exactly what will run before any API call ---
    _log_preflight_summary(config, run_id)

    token_mgr = OAuth2ClientCredentials(
        OPENSKY_TOKEN_URL, OPENSKY_CLIENT_ID, OPENSKY_CLIENT_SECRET
    )
    session = OpenSkySession(token_mgr)
    s3      = build_s3_client()
    ensure_bucket(s3, MINIO_BUCKET_BRONZE)

    # 1. State vectors
    states_cfg = config.get("states", {})
    if states_cfg.get("enabled", False):
        p, r = ingest_states(
            session, s3,
            run_id=run_id, audit=audit,
            bounding_box=states_cfg.get("bounding_box"),
            icao24_filter=states_cfg.get("icao24_filter"),
            extended=states_cfg.get("extended", True),
        )
        run_pages += p; run_recs += r

    # 2. Flights in time interval
    fi_cfg = config.get("flights_interval", {})
    if fi_cfg.get("enabled", False):
        _begin = fi_cfg.get("begin", 0)
        _end   = fi_cfg.get("end", 0)
        if _begin == 0 or _end == 0 or _begin >= _end:
            logger.warning(
                "flights_interval skipped: begin=%s end=%s are zero or invalid. "
                "Run generate_config.py to set valid timestamps.",
                _begin, _end,
            )
        else:
            p, r = ingest_flights_interval(
                session, s3,
                run_id=run_id, audit=audit,
                begin=_begin, end=_end,
            )
            run_pages += p; run_recs += r

    #     # 3. Airport arrivals
    # for arr in config.get("airport_arrivals", []):
    #     _b, _e = arr.get("begin", 0), arr.get("end", 0)
    #     if _b == 0 or _e == 0 or _b >= _e:
    #         logger.warning(


    airport_tasks = []
    seen_airport_tasks = set()
    for arr in config.get("airport_arrivals", []):
        _b, _e = arr.get("begin", 0), arr.get("end", 0)
        if _b == 0 or _e == 0 or _b >= _e:
            logger.warning(
                "airport_arrivals[%s] skipped: begin/end are zero or invalid. "
                "Run generate_config.py.",
                arr.get("airport"),
            )
            continue
        task = ("arrival", arr["airport"], _b, _e)
        if task in seen_airport_tasks:
            logger.warning("Duplicate airport arrival task ignored: %s", task)
            continue
        seen_airport_tasks.add(task)
        airport_tasks.append(task)

    for dep in config.get("airport_departures", []):
        _b, _e = dep.get("begin", 0), dep.get("end", 0)
        if _b == 0 or _e == 0 or _b >= _e:
            logger.warning(
                "airport_departures[%s] skipped: begin/end are zero or invalid. "
                "Run generate_config.py.",
                dep.get("airport"),
            )
            continue
        task = ("departure", dep["airport"], _b, _e)
        if task in seen_airport_tasks:
            logger.warning("Duplicate airport departure task ignored: %s", task)
            continue
        seen_airport_tasks.add(task)
        airport_tasks.append(task)

    logger.info("Running %d airport calls with max concurrency %d", len(airport_tasks), MAX_CONCURRENCY)

    with ThreadPoolExecutor(max_workers=MAX_CONCURRENCY) as executor:
        future_to_task = {
            executor.submit(
                safe_ingest_airport_flights, session, s3, run_id, audit,
                task[1], task[2], task[3], task[0]
            ): task for task in airport_tasks
        }
        for future in as_completed(future_to_task):
            p, r = future.result()
            run_pages += p
            run_recs += r

    # 5. Flights by aircraft
    # for ac in config.get("flights_by_aircraft", []):
    #     _b, _e = ac.get("begin", 0), ac.get("end", 0)
    #     if _b == 0 or _e == 0 or _b >= _e:
    #         logger.warning(

    aircraft_list = config.get("flights_by_aircraft", [])
    unique_aircraft_calls = []
    seen_aircraft_calls = set()
    for ac in aircraft_list:
        task = (ac.get("icao24"), ac.get("begin", 0), ac.get("end", 0))
        if not (task[0] and task[1] and task[2] and task[1] < task[2]):
            continue
        if task in seen_aircraft_calls:
            logger.warning("Duplicate aircraft task ignored: %s", task)
            continue
        seen_aircraft_calls.add(task)
        unique_aircraft_calls.append(ac)

    logger.info(
        "Running %d aircraft calls with max concurrency %d",
        len(unique_aircraft_calls), MAX_CONCURRENCY
    )

    with ThreadPoolExecutor(max_workers=MAX_CONCURRENCY) as executor:
        future_to_ac = {
            executor.submit(
                safe_ingest_flights_by_aircraft, session, s3, run_id, audit,
                ac["icao24"], ac.get("begin", 0), ac.get("end", 0)
            ): ac["icao24"] for ac in unique_aircraft_calls
        }
        for future in as_completed(future_to_ac):
            p, r = future.result()
            run_pages += p
            run_recs += r

    # 6. Tracks
    for trk in config.get("tracks", []):
        p, r = ingest_track(
            session, s3,
            run_id=run_id, audit=audit,
            icao24=trk["icao24"],
            time_point=trk.get("time_point", 0),
        )
        run_pages += p; run_recs += r

    # Flush audit control table
    try:
        _check_data_freshness_sla(audit, run_id)
        audit.flush(s3, run_id)
    except Exception:
        logger.warning("Audit flush failed (non-fatal): %s", traceback.format_exc())

    run_duration = round(time.time() - run_start, 3)

    # -- Per-endpoint outcome summary table -----------------------------------
    # Shows SUCCESS / skipped / FAILED for every endpoint call in this run.
    # "skipped" means the API returned 404 (no data for that window) -- NOT a bug.
    # Check OpenSky coverage for the airport/aircraft if you expect data there.
    summary_table = audit.run_summary_table()
    logger.info(summary_table)

    logger.info(
        "=== Ingestion complete | Pages: %d | Records: %d | Ingestion ID: %s | duration=%.3fs | env=%s ===",
        run_pages, run_recs, run_id, run_duration, ENV,
        extra={
            "x_run_id":       run_id,
            "x_total_pages":  run_pages,
            "x_total_records": run_recs,
            "x_duration_sec": run_duration,
            "x_env":          ENV,
        },
    )


# CLI entry point

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="OpenSky Bronze Ingestion")
    parser.add_argument(
        "--config",
        type=str,
        default="ingestion_config.json",
        help="Path to JSON config file. Generate with: python generate_config.py",
    )
    args = parser.parse_args()

    with open(args.config) as fh:
        cfg = json.load(fh)

    try:
        run_ingestion(cfg)
    except ClientError:
        logger.exception("S3/MinIO error")
        raise
    except Exception:
        logger.exception("Unhandled error during ingestion")
        raise
