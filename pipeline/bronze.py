"""
bronze.py  (Layer 1 of 3)

Pull every earthquake USGS added or changed since the last successful run
and save it exactly as received, one JSON record per line, partitioned by
the time we LOADED it.
"""

import config
import utils
import bronze_utils

log = utils.get_logger("bronze")


def main():
    # Connect to Azure and pick up where the last successful Bronze run ended.
    fs = utils.get_fs()
    start = bronze_utils.get_start_time(fs)

    # Match the whole-second format used to save the watermark.
    run_ts = utils.now_utc().replace(microsecond=0)
    events = bronze_utils.fetch_events(start)

    # Skip the file write when no new METAR reports have arrived.
    if not events:
        log.info("No new METAR reports. Watermark stays at %s.", start)
        return

    # Save the raw reports before advancing the cutoff so a failed write can be retried.
    bronze_utils.write_events(fs, events, run_ts)
    utils.write_watermark(fs, config.BRONZE_WATERMARK, run_ts)
    log.info("Watermark moved to %s. Bronze done.", run_ts)


if __name__ == "__main__":
    utils.run(main, "bronze")
