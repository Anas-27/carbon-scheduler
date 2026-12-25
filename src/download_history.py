"""
Download historical data for the dissertation.

Usage (from the project folder):
    python src/download_history.py                     # everything, from 2024-01-01 to today
    python src/download_history.py --start 2023-01-01  # a different start date
    python src/download_history.py --only national     # one dataset: national | regional | genmix | weather

Saves Parquet files in data/raw/:
    national_intensity.parquet   half-hourly national forecast + actual (gCO2/kWh)
    regional_intensity.parquet   half-hourly forecast per region (14 regions + England/Scotland/Wales)
    regional_genmix.parquet      generation mix % per region and half hour
    neso_generation_mix.csv      NESO historic GB generation mix (from 2009)
    weather_forecasts.parquet    hourly historical weather FORECASTS per location (Open-Meteo)

Safe to re-run: each 14-day chunk is cached in data/raw/cache/, so an interrupted
download carries on where it stopped.
"""

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
CACHE = RAW / "cache"
CI_BASE = "https://api.carbonintensity.org.uk"
HEADERS = {"Accept": "application/json", "User-Agent": "carbon-scheduler-dissertation"}
CHUNK_DAYS = 14  # the API's maximum range per request (national endpoint)
REGIONAL_CHUNK_DAYS = 7  # the regional endpoint rejects 14-day ranges

# Rough centre of each region, used to fetch matching weather forecasts.
# Add offshore wind sites later if SHAP shows wind matters most.
LOCATIONS = {
    "north_scotland": (57.48, -4.22),
    "south_scotland": (55.86, -4.25),
    "north_west_england": (53.48, -2.24),
    "north_east_england": (54.97, -1.61),
    "yorkshire": (53.80, -1.55),
    "north_wales": (53.23, -3.82),
    "south_wales": (51.48, -3.18),
    "west_midlands": (52.49, -1.89),
    "east_midlands": (52.95, -1.15),
    "east_england": (52.63, 1.30),
    "south_west_england": (50.72, -3.53),
    "south_england": (51.07, -1.31),
    "london": (51.51, -0.13),
    "south_east_england": (51.28, 1.08),
}
WEATHER_VARS = ["wind_speed_100m", "shortwave_radiation", "temperature_2m", "cloud_cover"]


def get_json(url, params=None, retries=5):
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=60)
            if r.status_code == 200:
                return r.json()
            print(f"  HTTP {r.status_code} for {r.url}", file=sys.stderr)
            if r.status_code == 400:
                return None  # bad request (e.g. no data for that range): skip, don't retry
        except requests.RequestException as e:
            print(f"  {e}", file=sys.stderr)
        time.sleep(3 * attempt)
    raise RuntimeError(f"Failed after {retries} attempts: {url}")


def chunks(start, end, days=CHUNK_DAYS):
    cur = start
    while cur < end:
        nxt = min(cur + timedelta(days=days), end)
        yield cur, nxt
        cur = nxt


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%MZ")


def cached_json(name, url, params=None):
    """Fetch once and keep a copy on disk so re-runs skip finished chunks."""
    CACHE.mkdir(parents=True, exist_ok=True)
    path = CACHE / f"{name}.json"
    if path.exists():
        return json.loads(path.read_text())
    data = get_json(url, params)
    if data is None:
        return None  # don't cache failures, so a re-run tries again
    path.write_text(json.dumps(data))
    time.sleep(0.5)  # be polite to the API
    return data


# ---------- Carbon Intensity API ----------

def download_national(start, end):
    rows = []
    for a, b in chunks(start, end):
        js = cached_json(f"national_{a:%Y%m%d}", f"{CI_BASE}/intensity/{iso(a)}/{iso(b)}")
        for p in (js or {}).get("data", []):
            rows.append({
                "from": p["from"], "to": p["to"],
                "forecast": p["intensity"].get("forecast"),
                "actual": p["intensity"].get("actual"),
                "index": p["intensity"].get("index"),
            })
        print(f"national {a:%Y-%m-%d} -> {b:%Y-%m-%d}: {len(rows)} rows so far")
    df = pd.DataFrame(rows)
    df["from"] = pd.to_datetime(df["from"], utc=True)
    df["to"] = pd.to_datetime(df["to"], utc=True)
    df = df.drop_duplicates("from").sort_values("from")
    df.to_parquet(RAW / "national_intensity.parquet", index=False)
    print(f"saved national_intensity.parquet ({len(df)} rows)")


def download_regional(start, end):
    rows, mix = [], []
    failed = []
    # The regional endpoint rejects 14-day ranges (HTTP 400), so use 7-day chunks.
    for a, b in chunks(start, end, days=REGIONAL_CHUNK_DAYS):
        js = cached_json(f"regional7_{a:%Y%m%d}", f"{CI_BASE}/regional/intensity/{iso(a)}/{iso(b)}")
        if js is None:
            failed.append(f"{a:%Y-%m-%d}")
        for p in (js or {}).get("data", []):
            for reg in p.get("regions", []):
                rows.append({
                    "from": p["from"], "to": p["to"],
                    "regionid": reg["regionid"], "shortname": reg["shortname"],
                    "forecast": reg["intensity"].get("forecast"),
                    "index": reg["intensity"].get("index"),
                })
                for g in reg.get("generationmix", []):
                    mix.append({"from": p["from"], "regionid": reg["regionid"],
                                "fuel": g["fuel"], "perc": g["perc"]})
        print(f"regional {a:%Y-%m-%d} -> {b:%Y-%m-%d}: {len(rows)} rows so far")
    df = pd.DataFrame(rows)
    df["from"] = pd.to_datetime(df["from"], utc=True)
    df["to"] = pd.to_datetime(df["to"], utc=True)
    df = df.drop_duplicates(["from", "regionid"]).sort_values(["regionid", "from"])
    df.to_parquet(RAW / "regional_intensity.parquet", index=False)

    m = pd.DataFrame(mix)
    m["from"] = pd.to_datetime(m["from"], utc=True)
    m = (m.drop_duplicates(["from", "regionid", "fuel"])
           .pivot_table(index=["from", "regionid"], columns="fuel", values="perc")
           .reset_index())
    m.to_parquet(RAW / "regional_genmix.parquet", index=False)
    print(f"saved regional_intensity.parquet ({len(df)} rows) and regional_genmix.parquet")
    if failed:
        print(f"WARNING: {len(failed)} chunks failed (starting {', '.join(failed[:5])}...). "
              "Run the same command again to retry them.")


# ---------- NESO Data Portal ----------

def download_genmix():
    """Find the historic generation mix CSV through the portal's CKAN API and save it."""
    meta = get_json("https://api.neso.energy/api/3/action/package_show",
                    {"id": "historic-generation-mix"})
    resources = (meta or {}).get("result", {}).get("resources", [])
    csvs = [r for r in resources if str(r.get("format", "")).lower() == "csv"]
    if not csvs:
        print("Could not find the CSV automatically. Download it by hand from\n"
              "https://neso.energy/data-portal/historic-generation-mix and save it as\n"
              f"{RAW / 'neso_generation_mix.csv'}")
        return
    url = csvs[0]["url"]
    r = requests.get(url, headers=HEADERS, timeout=300)
    r.raise_for_status()
    (RAW / "neso_generation_mix.csv").write_bytes(r.content)
    print(f"saved neso_generation_mix.csv ({len(r.content) / 1e6:.1f} MB) from {url}")


# ---------- Open-Meteo historical weather forecasts ----------

def download_weather(start, end):
    """Weather FORECASTS as they were issued (not observations), to avoid data leakage."""
    frames = []
    for name, (lat, lon) in LOCATIONS.items():
        # Request in ~3-month blocks to keep each response small.
        for a, b in chunks(start, end, days=90):
            js = cached_json(
                f"weather_{name}_{a:%Y%m%d}",
                "https://historical-forecast-api.open-meteo.com/v1/forecast",
                {"latitude": lat, "longitude": lon,
                 "start_date": f"{a:%Y-%m-%d}", "end_date": f"{(b - timedelta(days=1)):%Y-%m-%d}",
                 "hourly": ",".join(WEATHER_VARS), "timezone": "UTC"},
            )
            if not js or "hourly" not in js:
                continue
            h = pd.DataFrame(js["hourly"])
            h["location"] = name
            frames.append(h)
        print(f"weather {name}: done")
    df = pd.concat(frames, ignore_index=True)
    df["time"] = pd.to_datetime(df["time"], utc=True)
    df = df.drop_duplicates(["time", "location"]).sort_values(["location", "time"])
    df.to_parquet(RAW / "weather_forecasts.parquet", index=False)
    print(f"saved weather_forecasts.parquet ({len(df)} rows)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2024-01-01", help="YYYY-MM-DD (UTC)")
    ap.add_argument("--end", default=None, help="YYYY-MM-DD (UTC), default today")
    ap.add_argument("--only", choices=["national", "regional", "genmix", "weather"])
    args = ap.parse_args()

    start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
    end_day = date.fromisoformat(args.end) if args.end else datetime.now(timezone.utc).date()
    end = datetime.combine(end_day, datetime.min.time(), tzinfo=timezone.utc)
    RAW.mkdir(parents=True, exist_ok=True)

    jobs = {
        "national": lambda: download_national(start, end),
        "regional": lambda: download_regional(start, end),
        "genmix": download_genmix,
        "weather": lambda: download_weather(start, end),
    }
    for name, job in jobs.items():
        if args.only and name != args.only:
            continue
        print(f"\n=== {name} ===")
        job()


if __name__ == "__main__":
    main()
