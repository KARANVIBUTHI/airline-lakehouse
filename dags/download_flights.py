import csv
import shutil
import sys
import zipfile
from pathlib import Path

import requests

URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
REQUIRED = ["FlightDate", "Reporting_Airline", "Origin", "Dest", "DepDelay", "ArrDelay", "Cancelled"]


def download_flights(period):
    year, month = period.split("-")
    folder = Path.home() / "airline-project" / "landing" / "flights"
    folder.mkdir(parents=True, exist_ok=True)
    zip_path = folder / f"flights_{period}.zip"
    csv_path = folder / f"flights_{period}.csv"

    url = URL.format(year=year, month=int(month))
    with requests.get(url, stream=True, timeout=(10, 300)) as response:
        response.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)

    with zipfile.ZipFile(zip_path) as z:
        name = next(n for n in z.namelist() if n.endswith(".csv"))
        with z.open(name) as source, open(csv_path, "wb") as target:
            shutil.copyfileobj(source, target)

    zip_path.unlink()
    return csv_path


def check_file(csv_path, min_rows=1000):
    with open(csv_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader)
        missing = [c for c in REQUIRED if c not in header]
        if missing:
            raise ValueError(f"Missing columns: {missing}")
        rows = sum(1 for _ in reader)
    if rows < min_rows:
        raise ValueError(f"Only {rows} rows, expected at least {min_rows}")
    return rows


if __name__ == "__main__":
    path = download_flights(sys.argv[1])
    print(f"{path}: {check_file(path)} rows")