"""
bronze_utils.py
Functions used only by the Bronze layer.
"""

from datetime import datetime, timedelta, timezone
from math import ceil

import requests

import config
import utils

log = utils.get_logger("bronze")


def get_start_time(fs):
    """Where the last successful run stopped. On the very first run there is
    no watermark, so look back a few hours instead."""
    start = utils.read_watermark(fs, config.BRONZE_WATERMARK)
    if start is None:
        start = utils.now_utc() - timedelta(hours=config.FIRST_RUN_LOOKBACK_HOURS)
        log.info("First run, no watermark. Looking back %d hours.", config.FIRST_RUN_LOOKBACK_HOURS)
    log.info("Start time: %s", start)
    return start


def fetch_events(start):
    # Include an extra hour of observation history for late-arriving reports.
    end = utils.now_utc().replace(microsecond=0)
    elapsed_hours = (end - start).total_seconds() / 3600
    hours_remaining = max(1, ceil(elapsed_hours) + 1)
    stations = config.METAR_STATIONS.split(",")
    events = []

    # Use the dated windows and small station batches that worked for the backfill.
    window_end = end
    while hours_remaining > 0:
        window_hours = min(24, hours_remaining)
        window_start = window_end - timedelta(hours=window_hours)

        for offset in range(0, len(stations), 3):
            response = requests.get(
                config.METAR_URL,
                params={
                    "ids": ",".join(stations[offset:offset + 3]),
                    "format": "json",
                    "hours": window_hours,
                    "date": window_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
                headers={"User-Agent": "USU-DATA5330-UtahAirportWeather/1.0"},
                timeout=60,
            )
            response.raise_for_status()
            reports = [] if response.status_code == 204 else response.json()

            # Use observation time to assign each report to one request window.
            # Use receipt time to decide whether it is newer than the watermark.
            for report in reports:
                observed = datetime.fromtimestamp(report["obsTime"], timezone.utc)
                received = datetime.fromisoformat(
                    report["receiptTime"].replace("Z", "+00:00")
                )
                if window_start < observed <= window_end and received > start:
                    events.append(report)

        window_end = window_start
        hours_remaining -= window_hours

    log.info("METAR returned %d reports newer than %s", len(events), start)
    return events


def write_events(fs, events, run_ts):
    """Write the events, untouched except for a load_ts stamp, into this run's
    partition folder:  bronze/metar/load_date=YYYY-MM-DD/load_hr=HH/events_HHMMSS.jsonl
    The file name carries the run time so two runs in the same hour never overwrite each other."""
    for event in events:
        event["load_ts"] = utils.to_text(run_ts)
    path = (f"{config.BRONZE_PATH}/load_date={run_ts:%Y-%m-%d}/load_hr={run_ts:%H}"
            f"/events_{run_ts:%H%M%S}.jsonl")
    utils.write_jsonl(fs, path, events)
    log.info("Wrote %d lines to %s", len(events), path)
