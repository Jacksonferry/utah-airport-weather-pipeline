"""
gold_utils.py
Functions used only by the Gold layer.
"""

from datetime import timedelta

import pandas as pd

import config
import utils

log = utils.get_logger("gold")

# Columns kept in the observation-level Gold tables (observations and alerts)
OBSERVATION_COLUMNS = [
    "station_id", "station_name", "obs_ts", "event_date", "event_hr", "event_dow",
    "temp_c", "temp_f", "dewp_c", "dewp_f", "wind_dir_deg", "wind_speed_kt",
    "wind_speed_mph", "wind_gust_kt", "wind_gust_mph", "visibility_miles", "altimeter_inhg", "sea_level_pressure_hpa",
    "cloud_cover", "cloud_base_ft", "cloud_layer_count", "flight_category",
    "is_instrument", "is_low_visibility", "is_high_wind", "is_weather_alert",
    "metarType", "rawOb", "lat", "lon", "elevation_m", "receipt_delay_min", "load_ts",
]


def days_to_rebuild():
    """Today and the previous GOLD_REBUILD_DAYS-1 days, as 'YYYY-MM-DD' strings."""
    today = utils.now_utc().date()
    days = [(today - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(config.GOLD_REBUILD_DAYS)]
    log.info("Rebuilding Gold for %s", days)
    return days


def read_silver(fs, days):
    """Every Silver partition for the given days, as one DataFrame."""
    frames = []
    for day in days:
        pattern = f"{config.SILVER_PATH}/event_date={day}/event_hr=*/*.parquet"
        if not fs.glob(pattern):
            log.info("No Silver partitions for %s", day)
            continue
        frames.append(utils.read_parquet_folder(fs, pattern))
    if not frames:
        return pd.DataFrame()
    silver = pd.concat(frames, ignore_index=True)
    if "wind_gust_kt" not in silver.columns:
        silver["wind_gust_kt"] = pd.NA
    if "wind_gust_mph" not in silver.columns:
        silver["wind_gust_mph"] = pd.NA
    log.info("Read %d Silver rows", len(silver))
    return silver


# ---------- One function per Gold table. Each takes one day of Silver, returns one DataFrame ----------
def build_observations(s):
    """Cleaned observation-level rows for the map and detail views."""
    return s[OBSERVATION_COLUMNS]


def build_hourly_summary(s):
    """One row per hour, across all stations."""
    return s.groupby(["event_date", "event_hr"]).agg(
        observation_count=("station_id", "count"),
        station_count=("station_id", "nunique"),
        avg_temp_f=("temp_f", "mean"),
        max_wind_mph=("wind_speed_mph", "max"),
        max_wind_gust_mph=("wind_gust_mph", "max"),
        min_visibility_miles=("visibility_miles", "min"),
        instrument_count=("is_instrument", "sum"),
        low_visibility_count=("is_low_visibility", "sum"),
        high_wind_count=("is_high_wind", "sum"),
        alert_count=("is_weather_alert", "sum"),
    ).reset_index()


def build_station_daily(s):
    """One row per station per day."""
    return s.groupby(["event_date", "station_id"]).agg(
        station_name=("station_name", "first"),
        observation_count=("station_id", "count"),
        min_temp_f=("temp_f", "min"),
        max_temp_f=("temp_f", "max"),
        avg_temp_f=("temp_f", "mean"),
        max_wind_mph=("wind_speed_mph", "max"),
        max_wind_gust_mph=("wind_gust_mph", "max"),
        min_visibility_miles=("visibility_miles", "min"),
        instrument_count=("is_instrument", "sum"),
        alert_count=("is_weather_alert", "sum"),
    ).reset_index()


def build_alerts(s):
    """Observations worth a second look: IFR/LIFR, low visibility, or high wind."""
    mask = s["is_weather_alert"].fillna(False).astype(bool)
    return s[mask][OBSERVATION_COLUMNS]


BUILDERS = {
    "observations": build_observations,
    "hourly_summary": build_hourly_summary,
    "station_daily": build_station_daily,
    "alerts": build_alerts,
}


def write_day(fs, day, s):
    """Build every Gold table for one day and overwrite that day's partition."""
    for table in config.GOLD_TABLES:
        df = BUILDERS[table](s)
        path = f"{config.GOLD_PATH}/{table}/event_date={day}/part-0.parquet"
        utils.write_parquet(fs, path, df)
        log.info("Wrote %d rows to %s", len(df), path)


def export_csvs(fs):
    """Concatenate every day partition of each table into one CSV for Tableau."""
    for table in config.GOLD_TABLES:
        full = utils.read_parquet_folder(fs, f"{config.GOLD_PATH}/{table}/event_date=*/*.parquet")
        path = f"{config.GOLD_PATH}/tableau/{table}.csv"
        utils.write_csv(fs, path, full)
        log.info("Exported %d rows to %s", len(full), path)
