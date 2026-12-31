"""
Read-only DuckDB tools for querying local Silver Parquet files and Dimension CSVs.
Exposes two analytical views (vw_unit_generation_360 and vw_fuel_generation_360)
with external file access disabled after loading.
"""
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
import re
import duckdb

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_DIR = BASE_DIR / "data/silver"
RESOURCES_DIR = BASE_DIR / "resources"

MAX_RETURN_ROWS = 50

FORBIDDEN_KEYWORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|COPY|ATTACH|DETACH|EXPORT|PRAGMA|SET|CALL|INSTALL|LOAD)\b",
    re.IGNORECASE,
)

# Module-level cached in-memory DuckDB connection (loaded once per process)
_CON: duckdb.DuckDBPyConnection | None = None


def _get_connection() -> duckdb.DuckDBPyConnection:
    """Initialise an in-memory DuckDB instance, load Silver + Dimension tables, and lock down external access."""
    global _CON
    if _CON is not None:
        return _CON

    con = duckdb.connect(":memory:")

    unit_pq = (SILVER_DIR / "entsoe/unit_generation/**/*.parquet").as_posix()
    fuel_pq = (SILVER_DIR / "entsoe/fuel_generation/**/*.parquet").as_posix()
    price_pq = (SILVER_DIR / "entsoe/day_ahead_price/**/*.parquet").as_posix()
    weather_pq = (SILVER_DIR / "weather/finnish_weather/**/*.parquet").as_posix()

    units_csv = (RESOURCES_DIR / "fi_power_units_master.csv").as_posix()
    fuels_csv = (RESOURCES_DIR / "psr_fuel_type_mapping.csv").as_posix()
    cities_csv = (RESOURCES_DIR / "fi_cities_coordinates.csv").as_posix()
    regions_csv = (RESOURCES_DIR / "fi_regions_coordinates.csv").as_posix()

    # Load into in-memory tables so external file access can be disabled afterwards
    con.execute(f"CREATE TABLE fct_unit_generation AS SELECT * FROM read_parquet('{unit_pq}', hive_partitioning=true)")
    con.execute(f"CREATE TABLE fct_fuel_generation AS SELECT * FROM read_parquet('{fuel_pq}', hive_partitioning=true)")
    con.execute(f"CREATE TABLE fct_day_ahead_price AS SELECT * FROM read_parquet('{price_pq}', hive_partitioning=true)")
    con.execute(f"CREATE TABLE fct_weather AS SELECT * FROM read_parquet('{weather_pq}', hive_partitioning=true)")

    con.execute(f"CREATE TABLE dim_power_unit AS SELECT * FROM read_csv_auto('{units_csv}')")
    con.execute(f"CREATE TABLE dim_fuel_type AS SELECT * FROM read_csv_auto('{fuels_csv}')")
    con.execute(f"CREATE TABLE dim_fi_city AS SELECT * FROM read_csv_auto('{cities_csv}')")
    con.execute(f"CREATE TABLE dim_fi_region AS SELECT * FROM read_csv_auto('{regions_csv}')")

    # Analytical view mirroring BigQuery vw_unit_generation_360 (active units only)
    con.execute("""
        CREATE VIEW vw_unit_generation_360 AS
        SELECT
            f.start_time_utc,
            f.start_time_helsinki,
            CAST(f.start_time_helsinki AS DATE) AS date_start_helsinki,
            EXTRACT(YEAR FROM f.start_time_helsinki) AS year,
            EXTRACT(MONTH FROM f.start_time_helsinki) AS month,
            EXTRACT(HOUR FROM f.start_time_helsinki) AS hour_helsinki,
            f.unit_mrid,
            u.unit_name,
            u.operator,
            u.installed_capacity_mw,
            u.city_ascii AS city,
            u.region_fi,
            r.region AS region_en,
            u.entsoe_psr_code,
            ft.psr_type,
            ft.fuel_category,
            ft.source_category,
            ft.is_renewable,
            ft.is_dispatchable,
            ft.carbon_g_per_kwh,
            f.generation_mw,
            ROUND(f.generation_mw * 0.25, 3) AS generation_mwh,
            ROUND(f.generation_mw / NULLIF(u.installed_capacity_mw, 0), 4) AS capacity_factor,
            ROUND(f.generation_mw * 0.25 * ft.carbon_g_per_kwh / 1000.0, 3) AS est_co2_tonnes,
            p.price_eur_per_mwh,
            w.temp_c,
            w.wind_speed_ms
        FROM fct_unit_generation f
        INNER JOIN dim_power_unit u ON f.unit_mrid = u.unit_mrid
        INNER JOIN dim_fuel_type ft ON u.entsoe_psr_code = ft.entsoe_psr_code
        LEFT JOIN dim_fi_region r ON u.region_fi = r.region_fi
        LEFT JOIN fct_day_ahead_price p ON f.start_time_utc = p.start_time_utc
        LEFT JOIN fct_weather w ON f.start_time_utc = w.start_time_utc
        WHERE u.is_active = TRUE
    """)

    # Analytical view mirroring BigQuery vw_fuel_generation_360
    con.execute("""
        CREATE VIEW vw_fuel_generation_360 AS
        SELECT
            f.start_time_utc,
            f.start_time_helsinki,
            CAST(f.start_time_helsinki AS DATE) AS date_start_helsinki,
            EXTRACT(YEAR FROM f.start_time_helsinki) AS year,
            EXTRACT(MONTH FROM f.start_time_helsinki) AS month,
            EXTRACT(HOUR FROM f.start_time_helsinki) AS hour_helsinki,
            f.entsoe_psr_code,
            ft.psr_type,
            ft.fuel_category,
            ft.source_category,
            ft.is_renewable,
            ft.is_dispatchable,
            ft.carbon_g_per_kwh,
            f.generation_mw,
            ROUND(f.generation_mw * 0.25, 3) AS generation_mwh,
            ROUND(f.generation_mw * 0.25 * ft.carbon_g_per_kwh / 1000.0, 3) AS est_co2_tonnes,
            p.price_eur_per_mwh,
            w.temp_c,
            w.wind_speed_ms
        FROM fct_fuel_generation f
        INNER JOIN dim_fuel_type ft ON f.entsoe_psr_code = ft.entsoe_psr_code
        LEFT JOIN fct_day_ahead_price p ON f.start_time_utc = p.start_time_utc
        LEFT JOIN fct_weather w ON f.start_time_utc = w.start_time_utc
    """)

    # Block any subsequent file reads (e.g. read_csv_auto('.env')) at engine level
    con.execute("SET enable_external_access = false")

    _CON = con
    return _CON


def validate_readonly_sql(query: str) -> str | None:
    """Return an error string if query is unsafe or not a single SELECT/WITH query, else None."""
    cleaned = query.strip().rstrip(";").strip()
    if not cleaned:
        return "Empty SQL query."
    if "--" in cleaned or "/*" in cleaned:
        return "SQL comments (-- or /*) are not allowed."
    if ";" in cleaned:
        return "Multiple SQL statements are not allowed."
    if not re.match(r"^(SELECT|WITH)\b", cleaned, re.IGNORECASE):
        return "Only SELECT or WITH (CTE) queries are allowed."
    match = FORBIDDEN_KEYWORDS.search(cleaned)
    if match:
        return f"Forbidden SQL keyword detected: {match.group(1)}"
    return None


def _serialise_value(val):
    """Convert date/datetime and Decimal values so tool output is JSON-serialisable."""
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    return val


def get_schema() -> dict:
    """Return the available analytical DuckDB views and dimension metadata, their columns, types, and date coverage.

    Call this tool first before writing SQL so column names and data types are exact.
    """
    con = _get_connection()
    views = {}
    for view_name in ("vw_fuel_generation_360", "vw_unit_generation_360"):
        desc = con.execute(f"DESCRIBE {view_name}").fetchall()
        date_range = con.execute(
            f"SELECT MIN(date_start_helsinki), MAX(date_start_helsinki), COUNT(*) FROM {view_name}"
        ).fetchone()
        views[view_name] = {
            "columns": [{"name": row[0], "type": row[1]} for row in desc],
            "date_min": str(date_range[0]),
            "date_max": str(date_range[1]),
            "row_count": date_range[2],
        }

    dim_desc = con.execute("DESCRIBE dim_power_unit").fetchall()
    dim_count = con.execute("SELECT COUNT(*) FROM dim_power_unit").fetchone()[0]
    views["dim_power_unit"] = {
        "columns": [{"name": row[0], "type": row[1]} for row in dim_desc],
        "row_count": dim_count,
    }

    return {
        "ok": True,
        "views": views,
        "notes": [
            "Use vw_fuel_generation_360 for national totals, fuel mix, carbon intensity, spot prices, and weather.",
            "Use vw_unit_generation_360 for active individual power plants (filters WHERE is_active = TRUE).",
            "Use dim_power_unit to check whether a power plant exists or is retired (is_active = FALSE).",
            "Warning: in vw_fuel_generation_360, price_eur_per_mwh, temp_c, and wind_speed_ms repeat across each fuel row per 15-min timestamp; aggregate by start_time_utc first if computing unweighted averages.",
            "Weighted carbon intensity (gCO2/kWh) = SUM(est_co2_tonnes) * 1000.0 / SUM(generation_mwh).",
        ],
    }


def run_readonly_sql(query: str) -> dict:
    """Execute a single read-only DuckDB SQL query (SELECT or WITH) against the Finland power views.

    Args:
        query: A single SELECT or WITH SQL query using DuckDB SQL syntax.

    Returns:
        Dictionary with ok, columns, rows (capped at 50 rows), row_count, truncated, or error.
    """
    err = validate_readonly_sql(query)
    if err:
        return {"ok": False, "error": err}

    con = _get_connection()
    try:
        rel = con.execute(query)
        columns = [desc[0] for desc in rel.description]
        all_rows = rel.fetchmany(MAX_RETURN_ROWS + 1)
        truncated = len(all_rows) > MAX_RETURN_ROWS
        rows = [
            [_serialise_value(v) for v in row]
            for row in all_rows[:MAX_RETURN_ROWS]
        ]
        return {
            "ok": True,
            "columns": columns,
            "rows": rows,
            "row_count": len(rows),
            "truncated": truncated,
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def compare_wind_regimes(
    start_date: str = "2025-11-01",
    end_date: str = "2026-01-30",
) -> dict:
    """Compare high-wind (top 20%) vs low-wind (bottom 20%) 15-minute intervals for Finland.

    Use this specialized tool whenever the user asks about wind drought impact, low wind vs high wind,
    or how Vaasa wind speed affects fossil share, carbon intensity (gCO2/kWh), and spot prices.

    Args:
        start_date: Inclusive start date in YYYY-MM-DD format (Helsinki local date).
        end_date: Inclusive end date in YYYY-MM-DD format (Helsinki local date).

    Returns:
        Dictionary comparing high-wind and low-wind averages and multipliers (fossil, carbon, price).
    """
    for label, val in (("start_date", start_date), ("end_date", end_date)):
        try:
            datetime.strptime(val, "%Y-%m-%d")
        except ValueError:
            return {"ok": False, "error": f"{label} must be in YYYY-MM-DD format, got '{val}'."}

    if start_date > end_date:
        return {"ok": False, "error": "start_date must be earlier than or equal to end_date."}

    con = _get_connection()
    sql = """
        WITH per_ts AS (
            SELECT
                start_time_utc,
                SUM(generation_mwh) AS total_mwh,
                SUM(est_co2_tonnes) AS co2_tonnes,
                SUM(CASE WHEN entsoe_psr_code = 'B19' THEN generation_mwh ELSE 0 END) AS wind_mwh,
                SUM(CASE WHEN source_category = 'Fossil' THEN generation_mwh ELSE 0 END) AS fossil_mwh,
                SUM(CASE WHEN source_category IN ('Nuclear', 'Clean') THEN generation_mwh ELSE 0 END) AS zero_carbon_mwh,
                ANY_VALUE(price_eur_per_mwh) AS price_eur_per_mwh,
                ANY_VALUE(wind_speed_ms) AS wind_speed_ms
            FROM vw_fuel_generation_360
            WHERE date_start_helsinki BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
              AND wind_speed_ms IS NOT NULL
              AND price_eur_per_mwh IS NOT NULL
            GROUP BY start_time_utc
        ),
        bounds AS (
            SELECT
                QUANTILE_CONT(wind_speed_ms, 0.20) AS q20,
                QUANTILE_CONT(wind_speed_ms, 0.80) AS q80
            FROM per_ts
        ),
        labelled AS (
            SELECT
                p.*,
                b.q20,
                b.q80,
                CASE
                    WHEN p.wind_speed_ms <= b.q20 THEN 'low_wind'
                    WHEN p.wind_speed_ms >= b.q80 THEN 'high_wind'
                    ELSE 'mid'
                END AS regime
            FROM per_ts p
            CROSS JOIN bounds b
        )
        SELECT
            regime,
            COUNT(*) AS intervals,
            ROUND(ANY_VALUE(q20), 2) AS low_threshold_ms,
            ROUND(ANY_VALUE(q80), 2) AS high_threshold_ms,
            ROUND(AVG(wind_speed_ms), 2) AS avg_wind_ms,
            ROUND(SUM(wind_mwh) * 100.0 / NULLIF(SUM(total_mwh), 0), 1) AS wind_share_pct,
            ROUND(SUM(zero_carbon_mwh) * 100.0 / NULLIF(SUM(total_mwh), 0), 1) AS zero_carbon_share_pct,
            ROUND(SUM(fossil_mwh) * 100.0 / NULLIF(SUM(total_mwh), 0), 1) AS fossil_share_pct,
            ROUND(SUM(co2_tonnes) * 1000.0 / NULLIF(SUM(total_mwh), 0), 1) AS carbon_intensity_g_kwh,
            ROUND(AVG(price_eur_per_mwh), 1) AS avg_spot_price_eur_mwh
        FROM labelled
        WHERE regime IN ('low_wind', 'high_wind')
        GROUP BY regime
    """
    rows = con.execute(sql, [start_date, end_date]).fetchall()
    if not rows:
        return {"ok": False, "error": f"No data found between {start_date} and {end_date}."}

    cols = [
        "regime", "intervals", "low_threshold_ms", "high_threshold_ms",
        "avg_wind_ms", "wind_share_pct", "zero_carbon_share_pct",
        "fossil_share_pct", "carbon_intensity_g_kwh", "avg_spot_price_eur_mwh",
    ]
    regimes = {r[0]: dict(zip(cols[1:], r[1:])) for r in rows}
    return {
        "ok": True,
        "start_date": start_date,
        "end_date": end_date,
        "regimes": regimes,
    }
