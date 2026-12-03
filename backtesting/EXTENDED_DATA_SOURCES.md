# Extended-hours data sources

The scheduled workflow collects two distinct one-minute datasets:

- `<run date>/1m`, `2m`, `5m`: existing Yahoo Finance collection. It calls yfinance with `prepost=True`. Extended-hours highs in these files may have zero reported volume and must not be treated as evidence that an order could fill.
- `<run date>/alpaca_sip_1m`: consolidated Alpaca SIP one-minute trade bars, including regular, after-hours, and premarket trading.
- `<run date>/alpaca_boats_1m`: Blue Ocean ATS overnight trade bars (8 p.m.–4 a.m. ET).

The Alpaca files include `Datetime,Open,High,Low,Close,Volume,TradeCount,Feed`. Their corresponding `alpaca_manifest_<run date>.csv` records ticker, feed, bar count, date range, status, and any gap. The next run reads earlier Alpaca manifests and only requests newer bars. On its first run, it requests the preceding 14 calendar days. Existing Yahoo snapshots remain available for older strategies and are not retroactively repaired.

## Enable the Alpaca run

Add `ALPACA_KEY_ID` and `ALPACA_SECRET_KEY` as **Actions repository secrets** under Settings → Secrets and variables → Actions. The paper account key pair used for Colab can be stored there; Colab Secrets are not shared with GitHub Actions. If either secret is absent, the workflow logs that Alpaca collection was skipped; the Yahoo collection still runs.

On future backtests, use SIP plus BOATS for price-touch analysis. Compare against the 3:45 entry and the actual order deadline in Eastern time. Treat 4:00 p.m. as a boundary/closing-print bar, separate from after-hours starting 4:01 p.m. A one-minute high and positive total bar volume show that the market reached a price, but do not prove that shares traded at that exact price or that a Schwab limit order would fill. Check bid/ask and order size for execution estimates. Archive prior Yahoo-only after-hours results as unverified instead of silently combining the feeds.

The weekly pull does not replace the older snapshots or backfill their history. Run a separate Alpaca backfill before relying on earlier dates that lack verified data.
