"""
Fetch NYC 311 noise complaints from 2020-01-01 to 2025-12-31
via the NYC Open Data Socrata API.

Strategy:
- Server-side filter: only noise-related complaints (complaint_type contains 'Noise')
- Server-side filter: only created_date in [2020, 2026)
- Only request the columns we need (smaller payload)
- Paginate with $limit + $offset until exhausted
- Save raw pulls as parquet (much smaller and faster than CSV)

Run this once. Output: data/311_noise_2020_2025.parquet
"""

from pathlib import Path
import time
import pandas as pd
import requests

# ---------- Config ----------
DATASET_ID = "erm2-nwe9"  # NYC 311 Service Requests 2020-Present
BASE_URL = f"https://data.cityofnewyork.us/resource/{DATASET_ID}.json"

# Columns we need (using API field names - lowercase, underscores)
COLS = [
    "created_date",
    "complaint_type",
    "descriptor",
    "borough",
    "incident_zip",
    "latitude",
    "longitude",
]

# Server-side filter: 2020-01-01 to 2026-01-01, noise complaints only
WHERE = (
    "created_date >= '2020-01-01T00:00:00' "
    "AND created_date < '2026-01-01T00:00:00' "
    "AND complaint_type LIKE '%Noise%'"
)

PAGE_SIZE = 50000  # Socrata max
OUT_DIR = Path("data")
OUT_DIR.mkdir(exist_ok=True)
OUT_PATH = OUT_DIR / "311_noise_2020_2025.parquet"


def fetch_page(offset: int) -> list[dict]:
    """Fetch a single page of results from the API."""
    params = {
        "$select": ",".join(COLS),
        "$where": WHERE,
        "$order": "created_date ASC",  # stable ordering across pages
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }
    # Optional: add an app token for higher rate limits
    # headers = {"X-App-Token": "YOUR_TOKEN"}
    r = requests.get(BASE_URL, params=params, timeout=120)
    r.raise_for_status()
    return r.json()


def main():
    all_chunks = []
    offset = 0
    page = 0

    while True:
        print(f"[page {page}] fetching offset={offset:,} ...", flush=True)
        rows = fetch_page(offset)
        if not rows:
            print("  -> empty page, done.")
            break

        df_chunk = pd.DataFrame(rows)
        all_chunks.append(df_chunk)
        print(f"  -> got {len(df_chunk):,} rows (running total: "
              f"{sum(len(c) for c in all_chunks):,})", flush=True)

        # If we got fewer than PAGE_SIZE, we've hit the end
        if len(df_chunk) < PAGE_SIZE:
            print("  -> last page reached.")
            break

        offset += PAGE_SIZE
        page += 1
        time.sleep(0.3)  # be polite to the API

    print("\nConcatenating chunks ...")
    df = pd.concat(all_chunks, ignore_index=True)

    # Type cleanup
    df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
    for col in ["latitude", "longitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    print(f"\nTotal rows: {len(df):,}")
    print(f"Date range: {df['created_date'].min()} -> {df['created_date'].max()}")
    print(f"Boroughs: {df['borough'].value_counts().to_dict()}")
    print(f"Top complaint_types:\n{df['complaint_type'].value_counts().head(10)}")

    df.to_parquet(OUT_PATH, index=False)
    size_mb = OUT_PATH.stat().st_size / 1024 / 1024
    print(f"\nSaved -> {OUT_PATH} ({size_mb:.1f} MB)")


if __name__ == "__main__":
    main()