"""
bronze_utils.py
Functions used only by the Bronze layer.
"""

from datetime import datetime, timedelta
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
    # Size the history request from the saved cutoff. Include an extra hour
    # for reports whose observation time precedes their receipt time.
    elapsed_hours = (utils.now_utc() - start).total_seconds() / 3600
    history_hours = max(1, ceil(elapsed_hours) + 1)

    response = requests.get(
        config.METAR_URL,
        params={"ids": config.METAR_STATIONS, "format": "json", "hours": history_hours},
        headers={"User-Agent": "USU-DATA5330-UtahAirportWeather/1.0"},
        timeout=60,
    )
    response.raise_for_status()

    reports = [] if response.status_code == 204 else response.json()
    events = [
        report for report in reports
        if datetime.fromisoformat(report["receiptTime"].replace("Z", "+00:00")) > start
    ]
    log.info("METAR returned %d reports, %d newer than %s", len(reports), len(events), start)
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
