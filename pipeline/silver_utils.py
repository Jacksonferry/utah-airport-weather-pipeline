"""
silver_utils.py
Functions used only by the Silver layer.
"""

from datetime import datetime, timezone

import pandas as pd

import config
import utils

log = utils.get_logger("silver")


def get_watermark(fs):
    """Last Bronze load_ts that Silver already processed. First run: take everything."""
    watermark = utils.read_watermark(fs, config.SILVER_WATERMARK)
    if watermark is None:
        watermark = datetime(2000, 1, 1, tzinfo=timezone.utc)
    log.info("Processing Bronze lines with load_ts > %s", watermark)
    return watermark


def read_new_bronze(fs, watermark):
    """Read only the Bronze lines newer than the watermark.
    Two filters: skip whole partition folders that are too old (partition
    pruning), then keep only rows whose load_ts is newer than the watermark."""
    watermark_hour = watermark.replace(minute=0, second=0, microsecond=0)
    rows = []
    for path in fs.glob(f"{config.BRONZE_PATH}/load_date=*/load_hr=*/*.jsonl"):
        date_part = path.split("load_date=")[1][:10]            # 2026-11-01
        hr_part = path.split("load_hr=")[1][:2]                 # 13
        folder_time = datetime.strptime(f"{date_part}T{hr_part}", "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
        if folder_time < watermark_hour:
            continue                                             # too old, skip the whole folder
        rows.extend(utils.read_jsonl(fs, path))

    raw = pd.DataFrame(rows)
    if raw.empty:
        return raw
    raw["load_ts"] = pd.to_datetime(raw["load_ts"], utc=True)
    raw = raw[raw["load_ts"] > watermark].reset_index(drop=True)   # reset so flatten() lines up
    log.info("Read %d new Bronze lines", len(raw))
    return raw


def flatten(raw):
    """Select METAR fields and convert timestamps and numeric weather values."""
    columns = [
        "icaoId", "receiptTime", "obsTime", "reportTime", "temp", "dewp",
        "wdir", "wspd", "wgst", "visib", "altim", "slp", "qcField", "metarType",
        "rawOb", "lat", "lon", "elev", "name", "cover", "clouds", "fltCat",
        "load_ts",
    ]
    df = raw.reindex(columns=columns).copy()

    df = df.rename(columns={
        "icaoId": "station_id",
        "temp": "temp_c",
        "dewp": "dewp_c",
        "wdir": "wind_dir_deg",
        "wspd": "wind_speed_kt",
        "wgst": "wind_gust_kt",
        "visib": "visibility",
        "altim": "altimeter_inhg",
        "slp": "sea_level_pressure_hpa",
        "elev": "elevation_m",
        "name": "station_name",
        "cover": "cloud_cover",
        "fltCat": "flight_category",
    })

    df["obs_ts"] = pd.to_datetime(df["obsTime"], unit="s", utc=True)
    df["receipt_ts"] = pd.to_datetime(df["receiptTime"], utc=True, errors="coerce")
    df["report_ts"] = pd.to_datetime(df["reportTime"], utc=True, errors="coerce")
    df["load_ts"] = pd.to_datetime(df["load_ts"], utc=True, errors="coerce")

    numeric_columns = [
        "temp_c", "dewp_c", "wind_dir_deg", "wind_speed_kt", "wind_gust_kt",
        "altimeter_inhg", "sea_level_pressure_hpa", "lat", "lon",
        "elevation_m", "qcField",
    ]
    for column in numeric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    df["visibility_miles"] = pd.to_numeric(
        df["visibility"].fillna("").str.replace(r"[^0-9.]", "", regex=True),
        errors="coerce",
    )
    df["cloud_base_ft"] = df["clouds"].apply(
        lambda clouds: clouds[0].get("base") if isinstance(clouds, list) and clouds else None
    )
    df["cloud_base_ft"] = pd.to_numeric(df["cloud_base_ft"], errors="coerce")
    df["cloud_layer_count"] = df["clouds"].apply(
        lambda clouds: len(clouds) if isinstance(clouds, list) else 0
    )

    df = df.drop(columns=["obsTime", "receiptTime", "reportTime", "visibility", "clouds"], errors="ignore")
    return df


def dedupe(df):
    """Keep only the newest Bronze receipt for each station observation."""
    sort_columns = ["station_id", "obs_ts", "receipt_ts"]
    return (df.sort_values(sort_columns)
            .drop_duplicates(["station_id", "obs_ts"], keep="last")
            .reset_index(drop=True))


def add_columns(df):
    """Partition keys and dashboard-friendly derived weather columns."""
    df["event_date"] = df["obs_ts"].dt.strftime("%Y-%m-%d")
    df["event_hr"] = df["obs_ts"].dt.strftime("%H")
    df["event_dow"] = df["obs_ts"].dt.day_name()

    df["temp_f"] = df["temp_c"] * 9 / 5 + 32
    df["dewp_f"] = df["dewp_c"] * 9 / 5 + 32
    df["wind_speed_mph"] = df["wind_speed_kt"] * 1.15078
    df["wind_gust_mph"] = df["wind_gust_kt"] * 1.15078
    df["receipt_delay_min"] = (df["receipt_ts"] - df["obs_ts"]).dt.total_seconds() / 60

    df["flight_category"] = df["flight_category"].fillna("UNKNOWN").str.upper()
    df["cloud_cover"] = df["cloud_cover"].fillna("UNKNOWN").str.upper()
    df["is_instrument"] = df["flight_category"].isin(["IFR", "LIFR"])
    df["is_low_visibility"] = df["visibility_miles"].fillna(float("inf")) <= 3
    df["is_high_wind"] = (df[["wind_speed_kt", "wind_gust_kt"]].max(axis=1).fillna(0) >= 30)
    df["is_weather_alert"] = df["is_instrument"] | df["is_low_visibility"] | df["is_high_wind"]
    return df


def write_partitions(fs, df):
    """Merge each touched observation partition with existing Silver data, then overwrite it."""
    for (event_date, event_hr), new_part in df.groupby(["event_date", "event_hr"]):
        path = f"{config.SILVER_PATH}/event_date={event_date}/event_hr={event_hr}/part-0.parquet"
        if fs.exists(path):
            merged = dedupe(pd.concat([utils.read_parquet(fs, path), new_part], ignore_index=True))
        else:
            merged = new_part
        utils.write_parquet(fs, path, merged)
        log.info("Wrote %d rows to %s", len(merged), path)
