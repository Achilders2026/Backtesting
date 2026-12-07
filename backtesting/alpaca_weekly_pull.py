"""Incrementally archive Alpaca SIP and BOATS bars to Google Drive via Actions.

One CSV per ticker/feed/timeframe/run. Colab should concatenate runs and remove
duplicates on (ticker, feed, timeframe, timestamp_utc), keeping the latest row.
The manifest records each successful request's end even when it yielded no bars.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
from pathlib import Path
import time
from zoneinfo import ZoneInfo

import requests


HERE = Path(__file__).resolve().parent
NY = ZoneInfo("America/New_York")
API = "https://data.alpaca.markets/v2/stocks/{symbol}/bars"
FIELDS = ["ticker", "feed", "timeframe", "timestamp_utc", "datetime_et", "open",
          "high", "low", "close", "volume", "trade_count", "vwap"]
MANIFEST_FIELDS = ["ticker", "feed", "timeframe", "requested_start_utc",
                   "requested_end_utc", "first_bar_utc", "last_bar_utc", "bars",
                   "status", "note"]
FEEDS = ("sip", "boats")
TIMEFRAMES = {"1m": ("1Min", 35), "5m": ("5Min", 105)}
PAUSE_SECONDS = 0.38  # below the Basic plan's 200 requests/minute, including pages
OVERLAP = dt.timedelta(days=2)


def tickers() -> list[str]:
    raw = (HERE / "tickers.txt").read_text().replace("\n", ",")
    watch = [s.split(":")[-1].strip().upper()
             for s in raw.split(",") if s.strip() and not s.split(":")[-1].strip().startswith("^")]
    return list(dict.fromkeys(["QQQ"] + watch))


def as_utc(value: str) -> dt.datetime:
    result = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError(f"Expected an aware UTC timestamp: {value}")
    return result.astimezone(dt.timezone.utc)


def progress(prev_dir: Path) -> dict[tuple[str, str, str], dt.datetime]:
    latest = {}
    for path in prev_dir.rglob("manifest_*.csv") if prev_dir.exists() else ():
        with path.open(newline="") as handle:
            for row in csv.DictReader(handle):
                if row.get("status") != "ok" or not row.get("requested_end_utc"):
                    continue
                key = (row["ticker"], row["feed"], row["timeframe"])
                value = as_utc(row["requested_end_utc"])
                if value > latest.get(key, dt.datetime.min.replace(tzinfo=dt.timezone.utc)):
                    latest[key] = value
    return latest


def fetch(session: requests.Session, symbol: str, feed: str, timeframe: str,
          start: dt.datetime, end: dt.datetime) -> list[dict]:
    params = {"timeframe": timeframe, "feed": feed, "start": start.isoformat(),
              "end": end.isoformat(), "limit": 10000, "sort": "asc", "adjustment": "raw"}
    rows = []
    for page in range(500):
        for attempt in range(7):
            response = session.get(API.format(symbol=symbol), params=params, timeout=90)
            if response.status_code not in (429, 500, 502, 503, 504):
                break
            retry = response.headers.get("Retry-After", "")
            try:
                delay = min(90.0, max(float(retry), 2.0 ** attempt))
            except ValueError:
                delay = min(90.0, 2.0 ** attempt)
            time.sleep(delay)
        if response.status_code != 200:
            raise RuntimeError(f"Alpaca HTTP {response.status_code}: {response.text[:180]}")
        payload = response.json()
        for bar in payload.get("bars") or []:
            utc = as_utc(bar["t"])
            rows.append({"ticker": symbol, "feed": feed, "timeframe": timeframe,
                         "timestamp_utc": utc.isoformat(), "datetime_et": utc.astimezone(NY).isoformat(),
                         "open": bar["o"], "high": bar["h"], "low": bar["l"],
                         "close": bar["c"], "volume": bar.get("v", 0),
                         "trade_count": bar.get("n", ""), "vwap": bar.get("vw", "")})
        token = payload.get("next_page_token")
        time.sleep(PAUSE_SECONDS)
        if not token:
            return rows
        params["page_token"] = token
    raise RuntimeError(f"Pagination exceeded 500 pages for {symbol} {feed} {timeframe}")


def write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prev-dir", type=Path, default=Path(os.getenv("PREV_DIR", "prev")))
    parser.add_argument("--out-dir", type=Path, default=Path(os.getenv("OUT_DIR", "out")))
    parser.add_argument("--run-date", default=None, help="Optional output folder override")
    args = parser.parse_args()

    key = os.getenv("ALPACA_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY")
    if not key or not secret:
        raise SystemExit("ALPACA_KEY_ID and ALPACA_SECRET_KEY repository secrets must be set.")
    symbols = tickers()
    now = dt.datetime.now(dt.timezone.utc)
    end = now - dt.timedelta(minutes=20)
    run_date = args.run_date or now.astimezone(NY).date().isoformat()
    out = args.out_dir / "alpaca" / run_date
    existing = set()
    directory_listing = args.prev_dir / "_dirs.txt"
    if directory_listing.exists():
        existing = {line.strip().strip("/") for line in directory_listing.read_text().splitlines()}
    if out.exists() or (args.prev_dir / run_date).exists() or run_date in existing:
        suffix = 2
        while (args.out_dir / "alpaca" / f"{run_date}_{suffix}").exists() or (args.prev_dir / f"{run_date}_{suffix}").exists() or f"{run_date}_{suffix}" in existing:
            suffix += 1
        run_date = f"{run_date}_{suffix}"
        out = args.out_dir / "alpaca" / run_date
    saved = progress(args.prev_dir)
    session = requests.Session()
    session.headers.update({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    rows = []
    print(f"Alpaca: {len(symbols)} symbols, {len(saved)} prior successful streams, run {run_date}", flush=True)
    for i, symbol in enumerate(symbols, 1):
        counts = []
        for label, (api_frame, lookback) in TIMEFRAMES.items():
            for feed in FEEDS:
                prior = saved.get((symbol, feed, label))
                start = max(now - dt.timedelta(days=lookback), prior - OVERLAP) if prior else now - dt.timedelta(days=lookback)
                record = {"ticker": symbol, "feed": feed, "timeframe": label,
                          "requested_start_utc": start.isoformat(), "requested_end_utc": end.isoformat(),
                          "first_bar_utc": "", "last_bar_utc": "", "bars": 0, "status": "ERROR", "note": ""}
                try:
                    if start >= end:
                        bars = []
                    else:
                        bars = fetch(session, symbol, feed, api_frame, start, end)
                    bars = list({bar["timestamp_utc"]: bar for bar in bars}.values())
                    bars.sort(key=lambda bar: bar["timestamp_utc"])
                    if bars:
                        write_csv(out / label / feed / f"{symbol}_{label}_{feed}_{run_date}.csv", FIELDS, bars)
                        record["first_bar_utc"] = bars[0]["timestamp_utc"]
                        record["last_bar_utc"] = bars[-1]["timestamp_utc"]
                    record["bars"] = len(bars)
                    record["status"] = "ok"
                    record["note"] = "first pull" if not prior else "2-day overlap; dedupe by timestamp in Colab"
                    counts.append(f"{label}/{feed}:{len(bars)}")
                except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
                    # Never include request headers or credentials in logs or manifests.
                    record["note"] = str(exc)[:180]
                    counts.append(f"{label}/{feed}:ERROR")
                rows.append(record)
        print(f"[{i}/{len(symbols)}] {symbol} " + " ".join(counts), flush=True)

    write_csv(out / f"manifest_{run_date}.csv", MANIFEST_FIELDS, rows)
    errors = [r for r in rows if r["status"] == "ERROR"]
    total = sum(r["bars"] for r in rows)
    summary = (f"## Alpaca weekly archive {run_date}\n\n"
               f"Symbols: {len(symbols)} | Bars: {total:,} | Stream errors: {len(errors)}/{len(rows)}\n\n"
               f"Drive: `backtesting/alpaca/{run_date}/` (SIP and BOATS, 1m and 5m).\n"
               "Overlapping runs must be deduplicated by ticker/feed/timeframe/UTC timestamp.\n")
    print(summary)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as handle:
            handle.write(summary)
    # Any stream error merits investigation; do not silently treat it as no trading.
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
