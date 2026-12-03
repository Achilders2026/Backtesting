"""Collect trade-backed one-minute SIP and BOATS bars alongside Yahoo snapshots.

Outputs are deliberately separate from the existing Yahoo 1m/2m/5m folders. The
Alpaca API keys are GitHub Actions secrets and are never written to CSV or logs.
"""
from __future__ import annotations

import datetime as dt
import glob
import os
from pathlib import Path
import sys
import time

import pandas as pd
import requests
from zoneinfo import ZoneInfo

from weekly_pull import load_tickers

NY = ZoneInfo('America/New_York')
NOW = dt.datetime.now(dt.timezone.utc)
PREV_DIR = Path(os.environ.get('PREV_DIR', 'prev'))
OUT_DIR = Path(os.environ.get('OUT_DIR', 'out'))
LOOKBACK_DAYS = int(os.environ.get('ALPACA_INITIAL_LOOKBACK_DAYS', '14'))
URL = 'https://data.alpaca.markets/v2/stocks/bars'
FEEDS = ('sip', 'boats')
COLUMNS = ['Datetime', 'Open', 'High', 'Low', 'Close', 'Volume', 'TradeCount', 'Feed']


def output_dir():
    existing = list(OUT_DIR.glob('*/manifest_*.csv'))
    if len(existing) == 1:
        return existing[0].parent
    if len(existing) > 1:
        raise RuntimeError('More than one Yahoo run directory; choose one explicitly')
    return OUT_DIR / NOW.astimezone(NY).strftime('%Y-%m-%d')


def previous_bars():
    files = glob.glob(str(PREV_DIR / '**' / 'alpaca_manifest_*.csv'), recursive=True)
    if not files:
        return {}
    frames = [pd.read_csv(path) for path in files]
    manifest = pd.concat(frames, ignore_index=True)
    manifest = manifest[manifest.status.astype(str).str.startswith('ok') & manifest.last_bar.notna()].copy()
    if manifest.empty:
        return {}
    manifest['last_bar'] = pd.to_datetime(manifest.last_bar, utc=True)
    return manifest.groupby(['ticker', 'feed']).last_bar.max().to_dict()


def fetch(symbol, feed, start, end, headers):
    params = {'symbols': symbol, 'feed': feed, 'timeframe': '1Min', 'sort': 'asc',
              'start': start.isoformat(), 'end': end.isoformat(), 'limit': 10000}
    records = []
    for page in range(200):
        for attempt in range(5):
            response = requests.get(URL, params=params, headers=headers, timeout=90)
            if response.status_code not in (429, 500, 502, 503, 504):
                break
            time.sleep(min(30, 2 ** attempt))
        response.raise_for_status()
        payload = response.json()
        for bar in payload.get('bars', {}).get(symbol, []):
            records.append((bar['t'], bar['o'], bar['h'], bar['l'], bar['c'], bar['v'], bar.get('n'), feed))
        token = payload.get('next_page_token')
        if not token:
            break
        params['page_token'] = token
        time.sleep(0.4)
    else:
        raise RuntimeError(f'Pagination limit exceeded: {symbol} {feed}')
    if not records:
        return pd.DataFrame(columns=COLUMNS)
    data = pd.DataFrame.from_records(records, columns=COLUMNS)
    data.Datetime = pd.to_datetime(data.Datetime, utc=True)
    data = data.drop_duplicates('Datetime', keep='last').sort_values('Datetime')
    # Don't let an inclusive API boundary duplicate the last saved bar.
    data = data[data.Datetime >= start]
    data.Datetime = data.Datetime.dt.tz_convert(NY)
    return data


def main():
    key = os.environ.get('ALPACA_KEY_ID')
    secret = os.environ.get('ALPACA_SECRET_KEY')
    if not key or not secret:
        print('Alpaca collection SKIPPED: add ALPACA_KEY_ID and ALPACA_SECRET_KEY as GitHub Actions secrets.')
        return
    headers = {'APCA-API-KEY-ID': key, 'APCA-API-SECRET-KEY': secret}
    out = output_dir()
    out.mkdir(parents=True, exist_ok=True)
    previous = previous_bars()
    rows = []
    symbols = load_tickers()
    floor = NOW - dt.timedelta(days=LOOKBACK_DAYS)
    for index, symbol in enumerate(symbols, 1):
        for feed in FEEDS:
            last = previous.get((symbol, feed))
            first = max(floor, last.to_pydatetime() + dt.timedelta(minutes=1)) if last is not None else floor
            note = ('Prior data gap: provider initial lookback exhausted' if
                    last is not None and first > last.to_pydatetime() + dt.timedelta(minutes=1) else '')
            if first >= NOW:
                data = pd.DataFrame(columns=COLUMNS)
                status = 'ok: no new bars'
            else:
                try:
                    data = fetch(symbol.replace('.', '-'), feed, first, NOW, headers)
                    status = 'ok'
                    if len(data):
                        folder = out / f'alpaca_{feed}_1m'
                        folder.mkdir(exist_ok=True)
                        data.to_csv(folder / f'{symbol}_1m_{out.name}.csv', index=False)
                    else:
                        status = 'ok: no new bars'
                except Exception as exc:
                    data = pd.DataFrame(columns=COLUMNS)
                    status = f'ERROR: {type(exc).__name__}: {str(exc)[:140]}'
            rows.append({'ticker': symbol, 'feed': feed, 'bars': len(data),
                         'first_bar': data.Datetime.min() if len(data) else None,
                         'last_bar': data.Datetime.max() if len(data) else None,
                         'status': status, 'note': note})
            time.sleep(0.4)
        if index % 25 == 0 or index == len(symbols):
            print(f'Alpaca trade-backed collection {index}/{len(symbols)} symbols')
    manifest = pd.DataFrame(rows)
    manifest.to_csv(out / f'alpaca_manifest_{out.name}.csv', index=False)
    errors = manifest[manifest.status.str.startswith('ERROR')]
    summary = (f'## Alpaca SIP + BOATS one-minute bars — {out.name}\n\n'
               f'Symbols: {len(symbols)} | Bars: {int(manifest.bars.sum()):,} | '
               f'Errors: {len(errors)}/{len(manifest)} | '
               f'Zero-volume bars: not treated as confirmed trades in downstream studies.\n')
    print(summary)
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as handle:
            handle.write(summary)
    if len(errors) > .10 * len(manifest):
        sys.exit('Too many Alpaca download errors; available files are still uploaded.')


if __name__ == '__main__':
    main()
