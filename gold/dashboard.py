"""
dashboard.py
────────────
OpenSky Network Lakehouse — Gold Layer Dashboard
Streamlit + DuckDB  |  reads Delta tables directly from MinIO

Run:
    streamlit run dashboard.py

Column reference (verified by inspect_gold.py 2026-03-15):
  mart_airport_performance (16):
    airport, total_movements, total_arrivals, total_departures,
    active_days, airport_rank, avg_daily_movements, avg_flight_duration_min,
    busiest_day_movements, busiest_single_day, first_seen_date, gold_refreshed_at,
    last_seen_date, most_common_hour_utc, pct_with_callsign, unique_routes
    NOTE: NO unique_aircraft_ever column — it does not exist in this mart.

  mart_daily_operations (14):
    flight_date, total_movements, total_arrivals, total_departures,
    avg_flight_duration_min, dod_movements_change_pct, gold_refreshed_at,
    longest_avg_route, most_active_airport, most_active_airport_movements,
    pct_with_callsign, unique_aircraft, unique_airports, unique_routes
    NOTE: flight_date is a Hive partition col — use read_parquet fallback.

  mart_route_ranking (13):
    departure_airport, arrival_airport, route, flight_count,
    avg_duration_min, min_duration_min, max_duration_min,
    unique_aircraft_count, first_seen_date, last_seen_date,
    is_top_10, route_rank, gold_refreshed_at
    NOTE: unique_aircraft_count (not unique_aircraft)

  mart_aircraft_activity (15):
    icao24, current_callsign, current_country, callsign_changes,
    total_flights, unique_routes, unique_airports, total_flight_hours,
    avg_flight_duration_min, first_seen_date, last_seen_date,
    active_days, most_common_departure, most_common_arrival, gold_refreshed_at

  mart_hourly_patterns (9):
    airport, hour_utc, avg_movements, avg_arrivals, avg_departures,
    peak_movements, sample_days, pct_of_daily_total, gold_refreshed_at

  Audit logs:
    Spark writes text part files containing NDJSON payloads. The dashboard scans
    both documented *.ndjson paths and real Spark part files.
"""

import os
import html
import math
import time
import duckdb
import pandas as pd
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="OpenSky Lakehouse",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# =============================================================================
# Config — reads from .env (same vars used by the pipeline)
# =============================================================================
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",    "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
GOLD_BUCKET      = os.getenv("MINIO_BUCKET_GOLD",  "gold")
SILVER_BUCKET    = os.getenv("MINIO_BUCKET_SILVER","silver")

_ep  = MINIO_ENDPOINT.replace("http://","").replace("https://","")
_ssl = "true" if MINIO_ENDPOINT.startswith("https") else "false"

# Exact Gold table S3 paths
G_PERF    = f"s3://{GOLD_BUCKET}/mart_airport_performance"
G_DAILY   = f"s3://{GOLD_BUCKET}/mart_daily_operations"
G_ROUTES  = f"s3://{GOLD_BUCKET}/mart_route_ranking"
G_AIRCRAFT= f"s3://{GOLD_BUCKET}/mart_aircraft_activity"
G_HOURLY  = f"s3://{GOLD_BUCKET}/mart_hourly_patterns"
S_AUDIT   = f"s3://{SILVER_BUCKET}/_audit"
G_AUDIT   = f"s3://{GOLD_BUCKET}/_audit"


# =============================================================================
# DuckDB — single cached connection per Streamlit session
# =============================================================================
@st.cache_resource(show_spinner="Connecting to MinIO…")
def _con():
    c = duckdb.connect(":memory:")
    c.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
    c.execute(f"""
        CREATE OR REPLACE SECRET minio (
            TYPE S3,
            KEY_ID '{MINIO_ACCESS_KEY}',
            SECRET '{MINIO_SECRET_KEY}',
            ENDPOINT '{_ep}',
            URL_STYLE 'path',
            USE_SSL {_ssl},
            REGION 'ap-south-1'
        );
    """)
    return c


@st.cache_data(ttl=300)
def q(sql: str) -> pd.DataFrame:
    """Execute SQL, return DataFrame. Error → df with '_error' column."""
    try:
        return _con().execute(sql).df()
    except Exception as e:
        return pd.DataFrame({"_error": [str(e)]})


def load(path: str) -> pd.DataFrame:
    """
    Load a Gold Delta table.
    delta_scan() reads _delta_log (always latest version).
    Parquet fallback used for mart_daily_operations where flight_date
    is a Hive partition column that delta_scan sometimes strips.
    """
    df = q(f"SELECT * FROM delta_scan('{path}')")
    if "_error" not in df.columns and len(df) > 0:
        return df
    df2 = q(f"SELECT * FROM read_parquet('{path}/**/*.parquet', hive_partitioning=true)")
    if "_error" not in df2.columns and len(df2) > 0:
        return df2
    # Return original error result if both fail
    return df


def bad(df: pd.DataFrame) -> bool:
    return "_error" in df.columns


def show_err(df: pd.DataFrame, label: str = ""):
    msg = df["_error"].iloc[0] if len(df) > 0 else "unknown"
    st.error(f"**{label}** — MinIO read failed:\n\n`{msg}`")
    st.info("Make sure `python gold_transform.py` has been run.")


def no_files_error(df: pd.DataFrame) -> bool:
    if not bad(df) or len(df) == 0:
        return False
    return "no files found" in str(df["_error"].iloc[0]).lower()


def empty_df(columns) -> pd.DataFrame:
    return pd.DataFrame({col: pd.Series(dtype="object") for col in columns})


def load_silver_audit() -> pd.DataFrame:
    cols = ["recorded_at", "tbl", "dt", "status", "input", "clean", "rejects", "sec", "error"]
    patterns = [
        f"{S_AUDIT}/**/*.ndjson",
        f"{S_AUDIT}/**/*.txt",
        f"{S_AUDIT}/**/part-*",
    ]
    first_real_error = None
    for pattern in patterns:
        df = q(f"""
            WITH files AS (
                SELECT content FROM read_text('{pattern}')
            ),
            lines AS (
                SELECT trim(line) AS line
                FROM files, unnest(string_split(content, '\n')) AS t(line)
                WHERE trim(line) <> ''
            )
            SELECT
                json_extract_string(line, '$.recorded_at')    AS recorded_at,
                json_extract_string(line, '$.table')          AS tbl,
                json_extract_string(line, '$.partition_date') AS dt,
                json_extract_string(line, '$.status')         AS status,
                TRY_CAST(json_extract(line,'$.input_records') AS INTEGER) AS input,
                TRY_CAST(json_extract(line,'$.clean_records') AS INTEGER) AS clean,
                TRY_CAST(json_extract(line,'$.reject_count')  AS INTEGER) AS rejects,
                TRY_CAST(json_extract(line,'$.duration_sec')  AS DOUBLE)  AS sec,
                json_extract_string(line, '$.error')          AS error
            FROM lines
            ORDER BY recorded_at DESC
            LIMIT 200
        """)
        if not bad(df):
            if len(df) > 0:
                return df
            continue
        if not no_files_error(df) and first_real_error is None:
            first_real_error = df
    return first_real_error if first_real_error is not None else empty_df(cols)


def load_gold_audit() -> pd.DataFrame:
    cols = ["recorded_at", "mart", "status", "rows", "sec", "error"]
    patterns = [
        f"{G_AUDIT}/**/*.ndjson",
        f"{G_AUDIT}/**/*.txt",
        f"{G_AUDIT}/**/part-*",
    ]
    first_real_error = None
    for pattern in patterns:
        df = q(f"""
            WITH files AS (
                SELECT content FROM read_text('{pattern}')
            ),
            lines AS (
                SELECT trim(line) AS line
                FROM files, unnest(string_split(content, '\n')) AS t(line)
                WHERE trim(line) <> ''
            )
            SELECT
                json_extract_string(line,'$.recorded_at') AS recorded_at,
                json_extract_string(line,'$.mart')        AS mart,
                json_extract_string(line,'$.status')      AS status,
                TRY_CAST(json_extract(line,'$.rows_written') AS INTEGER) AS rows,
                TRY_CAST(json_extract(line,'$.duration_sec') AS DOUBLE)  AS sec,
                json_extract_string(line,'$.error')       AS error
            FROM lines
            ORDER BY recorded_at DESC
            LIMIT 100
        """)
        if not bad(df):
            if len(df) > 0:
                return df
            continue
        if not no_files_error(df) and first_real_error is None:
            first_real_error = df
    return first_real_error if first_real_error is not None else empty_df(cols)


def fmt(n, suffix="") -> str:
    """Format a number with K/M suffix."""
    if n is None or (isinstance(n, float) and pd.isna(n)):
        return "—"
    try:
        n = float(n)
    except (TypeError, ValueError):
        return str(n)
    if abs(n) >= 1_000_000:
        return f"{n/1_000_000:.1f}M{suffix}"
    if abs(n) >= 1_000:
        return f"{n/1_000:.1f}K{suffix}"
    return f"{n:,.0f}{suffix}"


def finite_float(value):
    """Return a finite float, or None when a value cannot be charted safely."""
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def render_metric_grid(df: pd.DataFrame, cols_per_row: int = 5) -> None:
    """Render airport metrics in readable rows instead of one tiny column per airport."""
    if len(df) == 0:
        return
    for start in range(0, len(df), cols_per_row):
        chunk = df.iloc[start:start + cols_per_row]
        cols = st.columns(len(chunk))
        for col, (_, row) in zip(cols, chunk.iterrows()):
            col.metric(
                f"#{int(row['airport_rank'])} {row['airport']}",
                fmt(row["total_movements"]),
            )
            col.caption(
                f"Avg {fmt(row['avg_daily_movements'])}/day | "
                f"{int(row['active_days'])} active days"
            )


def render_heatmap_table(
    pivot: pd.DataFrame,
    palette: str = "orange",
    precision: int = 1,
    suffix: str = "",
) -> None:
    """
    Render a lightweight heatmap without Pandas Styler.background_gradient.
    That Styler path requires matplotlib, which is not part of this project.
    """
    if pivot.empty:
        st.info("No hourly rows match the selected filters.")
        return

    values = [
        v for v in (finite_float(x) for x in pivot.to_numpy().ravel())
        if v is not None
    ]
    if not values:
        st.dataframe(pivot, use_container_width=True)
        return

    min_v, max_v = min(values), max(values)
    span = max_v - min_v
    rgb = (37, 99, 235) if palette == "blue" else (234, 88, 12)

    def cell_style(value) -> str:
        f = finite_float(value)
        if f is None:
            return "background-color: #f8fafc; color: #94a3b8;"
        intensity = 0.5 if span == 0 else (f - min_v) / span
        alpha = 0.08 + (0.68 * intensity)
        return f"background-color: rgba({rgb[0]}, {rgb[1]}, {rgb[2]}, {alpha:.2f});"

    def cell_text(value) -> str:
        f = finite_float(value)
        if f is None:
            return "-"
        return f"{f:.{precision}f}{suffix}"

    header_cells = "".join(
        f"<th>{html.escape(str(col))}</th>" for col in pivot.columns
    )
    body_rows = []
    for idx, row in pivot.iterrows():
        cells = [f"<td class='row-label'>{html.escape(str(idx))}</td>"]
        for col in pivot.columns:
            value = row[col]
            cells.append(
                f"<td style='{cell_style(value)}'>{html.escape(cell_text(value))}</td>"
            )
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    st.markdown(
        """
        <style>
        .heatmap-wrap {
            overflow-x: auto;
            margin: 0.25rem 0 1rem;
        }
        .heatmap-table {
            border-collapse: collapse;
            min-width: 760px;
            width: 100%;
            font-size: 0.84rem;
        }
        .heatmap-table th,
        .heatmap-table td {
            border: 1px solid #e5e7eb;
            padding: 0.35rem 0.45rem;
            text-align: right;
            white-space: nowrap;
        }
        .heatmap-table thead th {
            background: #f1f5f9;
            color: #0f172a;
            font-weight: 700;
        }
        .heatmap-table .row-label {
            background: #f8fafc;
            color: #0f172a;
            font-weight: 700;
            left: 0;
            position: sticky;
            text-align: left;
            z-index: 1;
        }
        </style>
        """
        f"<div class='heatmap-wrap'><table class='heatmap-table'>"
        f"<thead><tr><th class='row-label'>Airport</th>{header_cells}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody></table></div>",
        unsafe_allow_html=True,
    )


# =============================================================================
# Sidebar
# =============================================================================
with st.sidebar:
    st.title("✈️ OpenSky Lakehouse")
    st.caption("Gold Layer Dashboard")
    st.divider()

    page = st.radio("Nav", [
        "🏠  Overview",
        "🏆  Airport Performance",
        "📅  Daily Operations",
        "🛫  Route Explorer",
        "✈️   Fleet & Aircraft",
        "🕐  Hourly Patterns",
        "🔍  Data Quality",
    ], label_visibility="collapsed")

    st.divider()
    st.caption(f"**MinIO:** `{_ep}`")
    st.caption(f"**Gold:** `{GOLD_BUCKET}`  |  **Silver:** `{SILVER_BUCKET}`")
    st.divider()
    if st.button("🔄 Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.caption("Cache: 5 min. Click Refresh to reload.")


# =============================================================================
# PAGE 1 — Overview
# =============================================================================
if page == "🏠  Overview":
    st.title("✈️ OpenSky Network — Overview")
    st.caption("Gold layer · all-time pre-aggregated analytics from Silver Delta tables")

    perf_df  = load(G_PERF)
    daily_df = load(G_DAILY)
    route_df = load(G_ROUTES)
    ac_df    = load(G_AIRCRAFT)

    if bad(perf_df) or bad(daily_df):
        st.warning("Could not load Gold tables — run `python gold_transform.py` first.")
        for d, lbl in [(perf_df,"airport_performance"),(daily_df,"daily_operations")]:
            if bad(d): show_err(d, lbl)
        st.stop()

    # ── KPI tiles ─────────────────────────────────────────────────────────────
    total_mvmt = int(perf_df["total_movements"].sum())
    n_airports = len(perf_df)
    n_aircraft = len(ac_df)   if not bad(ac_df)    else 0
    n_routes   = len(route_df)if not bad(route_df) else 0

    daily_df["flight_date"] = pd.to_datetime(daily_df["flight_date"], errors="coerce")
    daily_dates = daily_df["flight_date"].dropna()
    d0 = daily_dates.min().strftime("%Y-%m-%d") if len(daily_dates) else "N/A"
    d1 = daily_dates.max().strftime("%Y-%m-%d") if len(daily_dates) else "N/A"

    c1,c2,c3,c4,c5 = st.columns(5)
    c1.metric("Total Movements",  fmt(total_mvmt))
    c2.metric("Airports",         str(n_airports))
    c3.metric("Aircraft Tracked", fmt(n_aircraft))
    c4.metric("Routes Found",     fmt(n_routes))
    with c5:
        st.caption("Date Range")
        st.markdown(
            f"""
            <div style="font-size: 1.45rem; line-height: 1.25; font-weight: 500;">
                {html.escape(d0)}<br>
                <span style="font-size: 0.95rem; color: #64748b;">to {html.escape(d1)}</span>
            </div>
            """,
            unsafe_allow_html=True,
        )
    st.divider()

    # ── Airport leaderboard + recent daily side by side ────────────────────────
    left, right = st.columns([3, 2])

    with left:
        st.subheader("🏆 Airport Leaderboard")
        lboard = perf_df[[
            "airport_rank","airport","total_movements",
            "total_arrivals","total_departures",
            "avg_daily_movements","active_days",
        ]].sort_values("airport_rank").rename(columns={
            "airport_rank":"Rank","airport":"Airport",
            "total_movements":"Total","total_arrivals":"Arrivals",
            "total_departures":"Departures",
            "avg_daily_movements":"Avg/Day","active_days":"Days",
        })
        st.dataframe(lboard, use_container_width=True, hide_index=True)

    with right:
        st.subheader("📅 Recent Daily Activity")
        recent = (
            daily_df.sort_values("flight_date", ascending=False)
            .head(10)[[
                "flight_date","total_movements","unique_aircraft",
                "most_active_airport","dod_movements_change_pct",
            ]]
            .rename(columns={
                "flight_date":"Date","total_movements":"Movements",
                "unique_aircraft":"Aircraft","most_active_airport":"Busiest",
                "dod_movements_change_pct":"DoD %",
            })
        )
        st.dataframe(recent, use_container_width=True, hide_index=True)

    st.divider()
    st.subheader("📊 Arrivals vs Departures by Airport")
    st.bar_chart(perf_df.set_index("airport")[["total_arrivals","total_departures"]])


# =============================================================================
# PAGE 2 — Airport Performance
# =============================================================================
elif page == "🏆  Airport Performance":
    st.title("🏆 Airport Performance")
    st.caption("All-time KPIs per airport — sourced from silver.daily_airport_summary")

    df = load(G_PERF)
    if bad(df): show_err(df, "mart_airport_performance"); st.stop()
    if len(df) == 0: st.info("No data. Run gold_transform.py."); st.stop()

    df = df.sort_values("airport_rank")

    # ── One metric tile per airport ────────────────────────────────────────────
    render_metric_grid(df, cols_per_row=5)
    st.divider()

    # ── Full KPI table ─────────────────────────────────────────────────────────
    st.subheader("📋 Detailed KPIs")
    st.dataframe(
        df[[
            "airport_rank","airport","total_movements","total_arrivals",
            "total_departures","unique_routes","avg_daily_movements",
            "avg_flight_duration_min","busiest_single_day","busiest_day_movements",
            "most_common_hour_utc","pct_with_callsign",
            "active_days","first_seen_date","last_seen_date",
        ]].rename(columns={
            "airport_rank":"Rank","airport":"Airport",
            "total_movements":"Total Mvmts","total_arrivals":"Arrivals",
            "total_departures":"Departures","unique_routes":"Routes",
            "avg_daily_movements":"Avg/Day",
            "avg_flight_duration_min":"Avg Dur(min)",
            "busiest_single_day":"Busiest Day",
            "busiest_day_movements":"Busiest Mvmts",
            "most_common_hour_utc":"Peak Hour UTC",
            "pct_with_callsign":"% w/Callsign",
            "active_days":"Active Days",
            "first_seen_date":"First Seen","last_seen_date":"Last Seen",
        }),
        use_container_width=True, hide_index=True,
    )
    st.divider()

    # ── Charts ────────────────────────────────────────────────────────────────
    st.subheader("📊 Arrivals vs Departures")
    st.bar_chart(df.set_index("airport")[["total_arrivals","total_departures"]])

    st.subheader("⏱️ Average Flight Duration (min)")
    st.bar_chart(df.set_index("airport")[["avg_flight_duration_min"]])

    st.subheader("📅 Active Days per Airport")
    st.bar_chart(df.set_index("airport")[["active_days"]])


# =============================================================================
# PAGE 3 — Daily Operations
# =============================================================================
elif page == "📅  Daily Operations":
    st.title("📅 Daily Operations")
    st.caption("Network-wide daily summary — all airports combined per date")

    df = load(G_DAILY)
    if bad(df): show_err(df, "mart_daily_operations"); st.stop()
    if len(df) == 0: st.info("No data. Run gold_transform.py."); st.stop()

    df["flight_date"] = pd.to_datetime(df["flight_date"], errors="coerce")
    df = df.dropna(subset=["flight_date"])
    if len(df) == 0:
        st.info("No valid flight dates found in mart_daily_operations.")
        st.stop()
    df = df.sort_values("flight_date")

    min_d = df["flight_date"].min().date()
    max_d = df["flight_date"].max().date()
    c1, c2 = st.columns(2)
    start = c1.date_input("From", value=min_d, min_value=min_d, max_value=max_d)
    end   = c2.date_input("To",   value=max_d, min_value=min_d, max_value=max_d)
    if start > end:
        st.warning("Start date must be on or before end date.")
        st.stop()
    flt = df[(df["flight_date"].dt.date >= start) & (df["flight_date"].dt.date <= end)]

    if len(flt) == 0:
        st.warning("No data in selected range."); st.stop()

    c1,c2,c3,c4 = st.columns(4)
    c1.metric("Days",            str(len(flt)))
    c2.metric("Total Movements", fmt(flt["total_movements"].sum()))
    c3.metric("Unique Aircraft", fmt(flt["unique_aircraft"].sum()))
    c4.metric("Avg/Day",         fmt(flt["total_movements"].mean()))
    st.divider()

    st.subheader("📈 Daily Movements Trend")
    st.line_chart(flt.set_index("flight_date")[
                      ["total_movements","total_arrivals","total_departures"]
                  ])

    st.subheader("📊 Day-over-Day Movement Change (%)")
    dod = flt[["flight_date","dod_movements_change_pct"]].copy()
    dod["dod_movements_change_pct"] = pd.to_numeric(
        dod["dod_movements_change_pct"], errors="coerce"
    )
    dod = dod.dropna(subset=["dod_movements_change_pct"])
    dod = dod[dod["dod_movements_change_pct"].map(lambda v: math.isfinite(float(v)))]
    if len(dod) > 0:
        clip_limit = 100.0
        dod_chart = dod.copy()
        dod_chart["DoD Change (%)"] = dod_chart["dod_movements_change_pct"].clip(
            lower=-clip_limit, upper=clip_limit
        )
        st.bar_chart(dod_chart, x="flight_date", y="DoD Change (%)")
        n_capped = int((dod["dod_movements_change_pct"].abs() > clip_limit).sum())
        if n_capped:
            st.caption(
                f"{n_capped} extreme change value(s) are capped at +/-{clip_limit:.0f}% "
                "in the chart; raw values remain in the detail table."
            )
    else:
        st.info("Not enough days for DoD.")

    st.subheader("🛩️ Unique Aircraft per Day")
    st.area_chart(flt.set_index("flight_date")[["unique_aircraft"]])

    st.divider()
    st.subheader("📋 Full Daily Detail")
    st.dataframe(
        flt[[
            "flight_date","total_movements","total_arrivals","total_departures",
            "unique_aircraft","unique_airports","unique_routes",
            "avg_flight_duration_min","most_active_airport",
            "most_active_airport_movements","dod_movements_change_pct","longest_avg_route",
        ]].sort_values("flight_date", ascending=False),
        use_container_width=True, hide_index=True,
    )


# =============================================================================
# PAGE 4 — Route Explorer
# =============================================================================
elif page == "🛫  Route Explorer":
    st.title("🛫 Route Explorer")
    st.caption("Top routes by all-time flight count · sourced from silver.flight_routes")

    df = load(G_ROUTES)
    if bad(df): show_err(df, "mart_route_ranking"); st.stop()
    if len(df) == 0: st.info("No data. Run gold_transform.py."); st.stop()

    df = df.sort_values("route_rank")

    c1, c2, c3 = st.columns(3)
    top_n = c1.slider("Top N routes", 5, min(100, len(df)), 20)
    all_ap = sorted(set(df["departure_airport"].tolist() + df["arrival_airport"].tolist()))
    dep_f  = c2.selectbox("From airport", ["All"] + all_ap)
    arr_f  = c3.selectbox("To airport",   ["All"] + all_ap)

    flt = df.copy()
    if dep_f != "All": flt = flt[flt["departure_airport"] == dep_f]
    if arr_f != "All": flt = flt[flt["arrival_airport"]   == arr_f]
    flt = flt.head(top_n)

    if len(flt) == 0:
        st.warning("No routes match the selected filters."); st.stop()

    c1,c2,c3 = st.columns(3)
    c1.metric("Routes",            str(len(flt)))
    c2.metric("Total Flights",     fmt(flt["flight_count"].sum()))
    c3.metric("Avg Duration (min)",f"{flt['avg_duration_min'].mean():.1f}")
    st.divider()

    st.subheader("🏅 Flight Count by Route")
    st.bar_chart(flt.set_index("route")[["flight_count"]])

    st.subheader("⏱️ Duration Range (min)  —  min / avg / max")
    st.bar_chart(flt.set_index("route")[["min_duration_min","avg_duration_min","max_duration_min"]])

    st.divider()
    st.subheader("📋 Route Detail")
    st.dataframe(
        flt[[
            "route_rank","route","departure_airport","arrival_airport",
            "flight_count","avg_duration_min","min_duration_min","max_duration_min",
            "unique_aircraft_count","first_seen_date","last_seen_date","is_top_10",
        ]].rename(columns={
            "route_rank":"Rank","route":"Route",
            "departure_airport":"From","arrival_airport":"To",
            "flight_count":"Flights","avg_duration_min":"Avg(min)",
            "min_duration_min":"Min(min)","max_duration_min":"Max(min)",
            "unique_aircraft_count":"Aircraft",
            "first_seen_date":"First","last_seen_date":"Last","is_top_10":"Top10",
        }),
        use_container_width=True, hide_index=True,
    )


# =============================================================================
# PAGE 5 — Fleet & Aircraft
# =============================================================================
elif page == "✈️   Fleet & Aircraft":
    st.title("✈️ Fleet & Aircraft Activity")
    st.caption("Per-aircraft lifetime stats · current identity sourced from SCD2")

    df = load(G_AIRCRAFT)
    if bad(df): show_err(df, "mart_aircraft_activity"); st.stop()
    if len(df) == 0: st.info("No data. Run gold_transform.py."); st.stop()

    # Coerce callsign_changes to numeric safely
    df["callsign_changes"] = pd.to_numeric(df["callsign_changes"], errors="coerce").fillna(0)

    c1, c2 = st.columns(2)
    search  = c1.text_input("Search ICAO24 or callsign", "")
    countries = ["All"] + sorted(df["current_country"].dropna().unique().tolist())
    country = c2.selectbox("Filter by country", countries)

    flt = df.copy()
    if search:
        s = search.strip().upper()
        flt = flt[
            flt["icao24"].str.upper().str.contains(s, na=False) |
            flt["current_callsign"].fillna("").str.upper().str.contains(s, na=False)
            ]
    if country != "All":
        flt = flt[flt["current_country"] == country]

    c1,c2,c3,c4 = st.columns(4)
    c1.metric("Aircraft",          fmt(len(flt)))
    c2.metric("Total Flights",     fmt(flt["total_flights"].sum()))
    c3.metric("Total Flight Hours",fmt(flt["total_flight_hours"].sum()))
    c4.metric("Countries",         str(flt["current_country"].nunique()))
    st.divider()

    # SCD2 changers
    st.subheader("🔄 Identity Changes (SCD2)")
    st.caption("Aircraft whose callsign or country changed — callsign_changes > 1")
    changers = (
        flt[flt["callsign_changes"] > 1]
        .sort_values("callsign_changes", ascending=False)
        .head(10)[[
            "icao24","current_callsign","current_country",
            "callsign_changes","total_flights","first_seen_date","last_seen_date",
        ]]
    )
    if len(changers) > 0:
        st.dataframe(changers, use_container_width=True, hide_index=True)
    else:
        st.info("No multi-version aircraft yet. More historical days needed.")

    st.divider()

    st.subheader("🏆 Most Active Aircraft")
    top = (
        flt.sort_values("total_flights", ascending=False)
        .head(20)[[
            "icao24","current_callsign","current_country",
            "total_flights","total_flight_hours",
            "unique_routes","unique_airports",
            "most_common_departure","most_common_arrival",
        ]]
    )
    st.dataframe(top, use_container_width=True, hide_index=True)

    st.subheader("⏱️ Top 10 by Flight Hours")
    top10h = flt.sort_values("total_flight_hours", ascending=False).head(10)
    st.bar_chart(top10h.set_index("icao24")[["total_flight_hours"]])

    with st.expander("📋 Full aircraft table"):
        st.dataframe(flt, use_container_width=True, hide_index=True)


# =============================================================================
# PAGE 6 — Hourly Patterns
# =============================================================================
elif page == "🕐  Hourly Patterns":
    st.title("🕐 Hourly Traffic Patterns")
    st.caption("Average movements per hour of day (UTC) — aggregated across all ingested dates")

    df = load(G_HOURLY)
    if bad(df): show_err(df, "mart_hourly_patterns"); st.stop()
    if len(df) == 0: st.info("No data. Run gold_transform.py."); st.stop()

    df = df.sort_values(["airport","hour_utc"])
    airports = sorted(df["airport"].unique().tolist())

    sel = st.multiselect(
        "Select airports (empty = all)",
        airports,
        default=airports[:3] if len(airports) >= 3 else airports,
    )
    plot = df[df["airport"].isin(sel)] if sel else df

    # Heatmap — avg_movements
    st.subheader("🌡️ Movements Heatmap (Airport × Hour UTC)")
    st.caption("Higher = busier. Rows = airports, Columns = hours 0–23.")
    pivot = plot.pivot_table(
        index="airport", columns="hour_utc",
        values="avg_movements", aggfunc="mean",
    ).round(1)
    pivot.columns = [f"{int(h):02d}:00" for h in pivot.columns]
    render_heatmap_table(pivot, palette="orange", precision=1)

    st.divider()

    # Heatmap — % of daily total
    st.subheader("📊 % of Daily Traffic per Hour")
    pivot_pct = plot.pivot_table(
        index="airport", columns="hour_utc",
        values="pct_of_daily_total", aggfunc="mean",
    ).round(2)
    pivot_pct.columns = [f"{int(h):02d}:00" for h in pivot_pct.columns]
    render_heatmap_table(pivot_pct, palette="blue", precision=2, suffix="%")

    st.divider()

    # Per-airport line charts
    st.subheader("📈 Hourly Profile per Airport")
    for airport in (sel or airports):
        ap = plot[plot["airport"] == airport].sort_values("hour_utc")
        if len(ap) == 0:
            continue
        peak_h  = int(ap.loc[ap["avg_movements"].idxmax(), "hour_utc"])
        peak_v  = f"{ap['avg_movements'].max():.1f}"
        n_days  = str(int(ap["sample_days"].max()))
        with st.expander(f"✈️ {airport}", expanded=(len(sel or airports) <= 3)):
            ca,cb,cc = st.columns(3)
            ca.metric("Peak hour UTC",  f"{peak_h:02d}:00")
            cb.metric("Avg peak mvmts", peak_v)
            cc.metric("Sample days",    n_days)
            st.line_chart(
                ap.set_index("hour_utc")[["avg_movements","avg_arrivals","avg_departures"]]
            )


# =============================================================================
# PAGE 7 — Data Quality + Query Console
# =============================================================================
elif page == "🔍  Data Quality":
    st.title("🔍 Data Quality & Query Console")

    # Silver rejects
    st.subheader("⚠️ Silver Rejects")
    rej = q(f"""
        SELECT _reject_table AS tbl, _reject_reason AS reason, COUNT(*) AS n
        FROM read_parquet('s3://{SILVER_BUCKET}/_rejects/**/*.parquet', hive_partitioning=true)
        GROUP BY tbl, reason ORDER BY n DESC
    """)
    if bad(rej):
        st.success("✅ No rejects (or _rejects/ folder is empty — this is good!)")
    elif len(rej) == 0:
        st.success("✅ Zero rejects — all Silver records passed required-field validation.")
    else:
        st.warning(f"{int(rej['n'].sum()):,} total rejected records")
        st.dataframe(rej, use_container_width=True, hide_index=True)

    st.divider()
    # Silver audit
    st.subheader("📋 Silver Pipeline Audit")
    silver_aud = load_silver_audit()
    if bad(silver_aud):
        st.info(f"No Silver audit log files found under `{S_AUDIT}`.")
    elif len(silver_aud) == 0:
        st.info(f"No Silver audit records found under `{S_AUDIT}`.")
    else:
        sc = silver_aud.groupby("status").size().reset_index(name="count")
        cols = st.columns(len(sc))
        for col, (_, row) in zip(cols, sc.iterrows()):
            icon = "✅" if row["status"]=="success" else ("⏭️" if row["status"]=="skipped" else "❌")
            col.metric(f"{icon} {row['status'].title()}", str(int(row["count"])))
        st.dataframe(silver_aud, use_container_width=True, hide_index=True)

    st.divider()

    # Gold audit
    st.subheader("🥇 Gold Pipeline Audit")
    gold_aud = load_gold_audit()
    if bad(gold_aud):
        st.info(f"No Gold audit log files found under `{G_AUDIT}`.")
    elif len(gold_aud) == 0:
        st.info(f"No Gold audit records found under `{G_AUDIT}`.")
    else:
        st.dataframe(gold_aud, use_container_width=True, hide_index=True)

    st.divider()

    # DuckDB Query Console
    st.subheader("🔧 DuckDB Query Console")
    st.caption("Write any SQL — queries run directly against Gold Delta tables in MinIO")

    examples = {
        "Airport leaderboard":
            f"SELECT airport, total_movements, total_arrivals, total_departures,\n"
            f"       avg_daily_movements, active_days, airport_rank\n"
            f"FROM delta_scan('{G_PERF}')\nORDER BY airport_rank",

        "Daily trend (all dates)":
            f"SELECT flight_date, total_movements, total_arrivals, total_departures,\n"
            f"       unique_aircraft, dod_movements_change_pct\n"
            f"FROM read_parquet('{G_DAILY}/**/*.parquet', hive_partitioning=true)\n"
            f"ORDER BY flight_date DESC",

        "Top 10 routes":
            f"SELECT route, flight_count, avg_duration_min,\n"
            f"       min_duration_min, max_duration_min, route_rank\n"
            f"FROM delta_scan('{G_ROUTES}')\n"
            f"WHERE route_rank <= 10\nORDER BY route_rank",

        "EGLL hourly breakdown":
            f"SELECT hour_utc, avg_movements, avg_arrivals, avg_departures,\n"
            f"       pct_of_daily_total, peak_movements\n"
            f"FROM delta_scan('{G_HOURLY}')\n"
            f"WHERE airport = 'EGLL'\nORDER BY hour_utc",

        "Most active aircraft":
            f"SELECT icao24, current_callsign, current_country,\n"
            f"       total_flights, total_flight_hours, unique_airports\n"
            f"FROM delta_scan('{G_AIRCRAFT}')\n"
            f"ORDER BY total_flights DESC\nLIMIT 15",

        "SCD2: aircraft with identity changes":
            f"SELECT icao24, current_callsign, current_country,\n"
            f"       callsign_changes, total_flights, first_seen_date, last_seen_date\n"
            f"FROM delta_scan('{G_AIRCRAFT}')\n"
            f"WHERE callsign_changes > 1\nORDER BY callsign_changes DESC",

        "Routes through EGLL":
            f"SELECT route, flight_count, avg_duration_min,\n"
            f"       departure_airport, arrival_airport\n"
            f"FROM delta_scan('{G_ROUTES}')\n"
            f"WHERE departure_airport = 'EGLL' OR arrival_airport = 'EGLL'\n"
            f"ORDER BY flight_count DESC",

        "Busiest hour per airport":
            f"SELECT airport, hour_utc, avg_movements, pct_of_daily_total\n"
            f"FROM delta_scan('{G_HOURLY}')\n"
            f"QUALIFY ROW_NUMBER() OVER (PARTITION BY airport ORDER BY avg_movements DESC) = 1\n"
            f"ORDER BY avg_movements DESC",
    }

    chosen  = st.selectbox("Pick an example or write your own:",
                           ["Custom…"] + list(examples.keys()))
    default = examples.get(chosen, f"SELECT * FROM delta_scan('{G_PERF}') LIMIT 5")
    sql_in  = st.text_area("SQL", value=default, height=140)

    if st.button("▶ Run query", use_container_width=False):
        t0  = time.time()
        res = q(sql_in)
        ms  = (time.time() - t0) * 1000
        if bad(res):
            st.error(f"Query failed: {res['_error'].iloc[0]}")
        else:
            st.success(f"✅  {len(res):,} rows returned · {ms:.0f} ms")
            st.dataframe(res, use_container_width=True, hide_index=True)
