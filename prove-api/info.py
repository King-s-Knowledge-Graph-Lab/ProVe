# @repo: api
# @description: Aggregates API usage statistics from MongoDB into info.json, the data of the dashboard at /api/dashboard/ (prove-api refreshes it hourly; also runnable as a script). Reads go through the DataStore returned by get_database() — no raw pymongo here.
import json
import os
import sys
from collections import defaultdict
from pathlib import Path

from tqdm import tqdm
import numpy as np

from prove_shared.database import get_database

# User-Agents of ProVe's own requests (the API health-check cron job and the
# processing worker refreshing summaries); excluded from the stats.
INTERNAL_UAS = ("ProVe-HealthCheck", "ProVe-processing")


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------
# prove-api calls write_info() hourly (dashboard_mount.py) to keep the
# dashboard current; `python info.py` writes ./info.json once.
# ---------------------------------------------------------------------------
def build_info() -> dict:
    """Aggregate the production usage records into info.json's shape."""
    db = get_database()
    # Prod records — everything the @log_request decorator has written.
    return _build_location_stats(db.get_usage_records(use_dev_db=False))


def write_info(path="info.json") -> Path:
    """Write fresh stats to `path`, replacing it by rename so that a reader
    never sees a half-written file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w") as f:
        json.dump(build_info(), f, indent=4)
    os.replace(tmp, path)
    return path


def main() -> None:
    write_info("info.json")


def _build_location_stats(records: list[dict]) -> defaultdict:
    """
    Reduce a list of usage records into the per-type / per-location stats
    shape that `info.json` consumers expect.

    Pulled out of `main` so it's unit-testable without a live Mongo — give it
    a list of dicts and it returns a fully-populated aggregation.
    """
    locations: defaultdict = defaultdict(lambda: defaultdict(int))

    for doc in tqdm(records, total=len(records), disable=not sys.stderr.isatty()):
        # Skip ProVe's own requests (health check on the WMCloud relay, worker
        # summary refreshes) so they don't inflate usage stats.
        if (doc.get('headers') or {}).get('User-Agent', '').startswith(INTERNAL_UAS):
            continue
        try:
            # --- Request-type counters + execution-time stats ----------------
            request_type = doc['url'].split("api")[-1].split("?")[0].split("/")[-1]
            if request_type not in locations["request_type"]:
                locations["request_type"][request_type] = {
                    "count": 0,
                    "execution_time": [],
                    "min_execution_time": float('inf'),
                    "max_execution_time": float('-inf'),
                }
            bucket = locations["request_type"][request_type]
            bucket["count"] += 1

            exec_time = doc.get("execution_time")
            bucket["execution_time"].append(exec_time)
            if exec_time is not None:
                if exec_time < bucket["min_execution_time"]:
                    bucket["min_execution_time"] = exec_time
                if exec_time > bucket["max_execution_time"]:
                    bucket["max_execution_time"] = exec_time

            # --- Referer / location / timestamp buckets ----------------------
            headers = doc["headers"]
            # Records whose IP geolocation failed have no 'location' key;
            # still count them instead of dropping the whole record.
            location = headers.get('location') or {}
            location.pop('latitude', None)
            location.pop('longitude', None)
            location.pop('contry_code', None)
            try:
                locations['Referer'][headers['Referer']] += 1
            except KeyError:
                try:
                    locations['Referer'][headers['From']] += 1
                except KeyError:
                    locations['Referer'][headers['User-Agent']] += 1

            for key, value in location.items():
                locations[key][value] += 1

            locations['timestamp'][doc['timestamp'].split('T')[0]] += 1
            month_year = doc['timestamp'].split('T')[0].split('-')
            month_key = f"{month_year[1]}-{month_year[0]}"
            if month_key not in locations["month_year"]:
                locations["month_year"][month_key] = 0
            locations["month_year"][month_key] += 1

            # --- QID extraction ---------------------------------------------
            try:
                item = doc['url'].split("qid=")[-1]
                locations["qid"][item] += 1
            except KeyError:
                pass
        except (AttributeError, KeyError):
            # Individual malformed records shouldn't abort the whole pass.
            continue

    # Collapse execution_time lists into a single mean per request type.
    for value in locations["request_type"].values():
        value["average_execution_time"] = (
            float(np.mean(value["execution_time"])) if value["execution_time"] else None
        )
        del value["execution_time"]

    return locations


if __name__ == "__main__":
    main()
