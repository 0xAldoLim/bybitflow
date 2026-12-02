"""Download three years of public Binance USDT-M one-minute candles (official monthly archives).

Static files from data.binance.vision: no API key, and no load on the live scanner's
REST rate limit. Output: one compressed numpy file per symbol in analysis/backtest/m1/.
Columns: open time (ms), open, high, low, close, base volume, quote volume, taker buy quote volume.
"""

import csv
import io
import os
import sys
import time
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "backtest", "m1")
SYMBOLS = (
    "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT,DOGEUSDT,LINKUSDT,ADAUSDT,AVAXUSDT,LTCUSDT,BCHUSDT,TRXUSDT"
).split(",")
BASE = "https://data.binance.vision/data/futures/um/monthly/klines/{s}/1m/{s}-1m-{m}.zip"


def months(count):
    now = time.gmtime()
    year, month = now.tm_year, now.tm_mon
    out = []
    for _ in range(count):
        month -= 1
        if month == 0:
            year, month = year - 1, 12
        out.append(f"{year}-{month:02d}")
    return list(reversed(out))


def fetch(symbol, month):
    url = BASE.format(s=symbol, m=month)
    for attempt in range(4):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "research-backtest"})
            with urllib.request.urlopen(request, timeout=60) as response:
                raw = response.read()
            break
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "code", None) == 404:
                return []
            time.sleep(3 * (attempt + 1))
    else:
        return []
    rows = []
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        with archive.open(archive.namelist()[0]) as handle:
            for line in csv.reader(io.TextIOWrapper(handle)):
                if not line or not line[0].isdigit():
                    continue  # header row in newer archives
                rows.append(
                    (int(line[0]), float(line[1]), float(line[2]), float(line[3]), float(line[4]),
                     float(line[5]), float(line[7]), float(line[10]))
                )
    return rows


def main(count=36):
    os.makedirs(OUT, exist_ok=True)
    wanted = months(count)
    for symbol in SYMBOLS:
        target = os.path.join(OUT, symbol + ".npz")
        if os.path.exists(target):
            continue
        with ThreadPoolExecutor(4) as pool:
            parts = list(pool.map(lambda m: fetch(symbol, m), wanted))
        rows = [r for part in parts for r in part]
        rows.sort()
        data = np.array(rows, dtype=np.float64)
        np.savez_compressed(target, data=data)
        print(symbol, len(rows), "rows", flush=True)
    print("done", flush=True)


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 36)
