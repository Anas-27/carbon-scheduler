"""
Archive NESO's 48-hour carbon intensity forecasts.

Run every 30 minutes (GitHub Actions does this for you). Each run saves:
  data/neso_forecasts/national/YYYY/MM/DD/HHMMZ.json.gz
  data/neso_forecasts/regional/YYYY/MM/DD/HHMMZ.json.gz

Why: the API only keeps the latest forecast for each half hour, not what NESO
predicted 24 or 48 hours earlier. Saving every forecast as it is published gives
a fair benchmark to compare your own 24h/48h forecasts against.
"""

import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = "https://api.carbonintensity.org.uk"
ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "neso_forecasts"
HEADERS = {"Accept": "application/json", "User-Agent": "carbon-scheduler-dissertation"}


def get_json(url, retries=4):
    """GET a URL and return its JSON, retrying on network errors and 5xx."""
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            if r.status_code == 200:
                return r.json()
            print(f"  {url} -> HTTP {r.status_code}", file=sys.stderr)
        except requests.RequestException as e:
            print(f"  {url} -> {e}", file=sys.stderr)
        time.sleep(5 * attempt)
    raise RuntimeError(f"Failed after {retries} attempts: {url}")


def save(kind, issued_at, payload):
    """Write one forecast snapshot as gzipped JSON, named by when we fetched it."""
    folder = OUT / kind / issued_at.strftime("%Y/%m/%d")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{issued_at.strftime('%H%M')}Z.json.gz"
    record = {"fetched_at": issued_at.strftime("%Y-%m-%dT%H:%M:%SZ"), "response": payload}
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    return path


def main():
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    stamp = now.strftime("%Y-%m-%dT%H:%MZ")

    national = get_json(f"{BASE}/intensity/{stamp}/fw48h")
    print("saved", save("national", now, national))

    regional = get_json(f"{BASE}/regional/intensity/{stamp}/fw48h")
    print("saved", save("regional", now, regional))


if __name__ == "__main__":
    main()
