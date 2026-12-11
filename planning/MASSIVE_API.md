# Massive API (formerly Polygon.io): Stock Prices

Reference for getting real-time and end-of-day US stock prices for several tickers from Massive. Sources: the Massive REST docs (checked 2026-12-11) and the installed Python SDK `massive` 2.2.0 (`backend/.venv/.../site-packages/massive`).

## 1. Basics

| Item | Value |
|---|---|
| Base URL | `https://api.massive.com` |
| Auth | `?apiKey=KEY` query param, or `Authorization: Bearer KEY` header |
| Python SDK | `massive` on PyPI (`uv add massive`), `from massive import RESTClient` |
| SDK env var | `RESTClient()` reads `MASSIVE_API_KEY` if no `api_key` is passed |
| SDK style | Synchronous (urllib3). Call it via `asyncio.to_thread` from async code. |
| Errors | Non-2xx raises an exception; 401 = bad key, 403 = endpoint not in plan, 429 = rate limited |

```python
from massive import RESTClient

client = RESTClient(api_key="...")  # or RESTClient() with MASSIVE_API_KEY set
```

## 2. Plans and what they unlock

This table comes from the per-endpoint plan tables in the docs. The pricing page did not render its plan comparison, so the free-tier rate limit is the widely documented **5 requests/minute**; it was not confirmed on the page.

| Plan | Snapshots (v2 and v3) | Aggregates (prev, grouped, open-close, bars) | History |
|---|---|---|---|
| Basic (free) | **Not included** | End-of-day | 2 years |
| Starter | 15-min delayed | 15-min delayed | 5 years |
| Developer | 15-min delayed | 15-min delayed | 10 years |
| Advanced | Real-time | Real-time | All (from 2003) |
| Business | Real-time, plus `fmv` | Real-time | All |

**Consequence for FinAlly:** a free key cannot call the snapshot endpoint. It returns 403. Free users get end-of-day data only, through the aggregates endpoints (sections 5-7).

## 3. Timestamp units (easy to get wrong)

| Field | Unit |
|---|---|
| Snapshot `lastTrade.t`, `lastQuote.t`, `updated` | Unix **nanoseconds** (19 digits) |
| Snapshot `min.t` | Unix milliseconds |
| Aggregate bar `t` (prev, grouped, custom bars) | Unix milliseconds |
| v3 `last_trade.sip_timestamp`, `fmv_last_updated` | Unix nanoseconds |

In the SDK, snapshot `lastTrade.t` is mapped to **`last_trade.sip_timestamp`**. `LastTrade` has no `timestamp` attribute:

```python
>>> snap.last_trade
LastTrade(..., sip_timestamp=1733900000123456789, ..., price=190.5, size=100, ...)
>>> snap.last_trade.timestamp
AttributeError: 'LastTrade' object has no attribute 'timestamp'
```

## 4. Real-time: Full Market Snapshot (many tickers, one call)

`GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,TSLA`

- `tickers`: comma-separated and case-sensitive. Leave it empty to get the whole market.
- `include_otc`: bool, default false.
- Plans: Starter and up. Data is cleared daily at 9:00 PM ET (start of the overnight session) and refills as trades arrive.

Response (abridged):

```json
{"status": "OK", "count": 1, "tickers": [{
  "ticker": "AAPL",
  "todaysChange": 1.25, "todaysChangePerc": 0.66,
  "updated": 1605192894630916600,
  "day":      {"o": 189.1, "h": 191.0, "l": 188.7, "c": 190.4, "v": 41234567, "vw": 190.02},
  "prevDay":  {"o": 187.9, "h": 189.5, "l": 187.2, "c": 189.15, "v": 50123456, "vw": 188.6},
  "lastTrade": {"p": 190.5, "s": 100, "t": 1605192894630916600, "x": 4},
  "lastQuote": {"p": 190.49, "s": 3, "P": 190.51, "S": 2, "t": 1605192959994246100},
  "min":      {"o": 190.3, "h": 190.6, "l": 190.2, "c": 190.5, "v": 5000, "t": 1684428600000}
}]}
```

SDK:

```python
from massive.rest.models import SnapshotMarketType

snaps = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,
    tickers=["AAPL", "MSFT", "TSLA"],  # list is joined with commas
)
for s in snaps:
    price = s.last_trade.price
    ts_seconds = s.last_trade.sip_timestamp / 1e9
    prev_close = s.prev_day.close
    print(s.ticker, price, s.todays_change_percent, prev_close, ts_seconds)
```

Raw HTTP (httpx):

```python
import httpx

r = httpx.get(
    "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers",
    params={"tickers": "AAPL,MSFT,TSLA"},
    headers={"Authorization": f"Bearer {api_key}"},
    timeout=10,
)
r.raise_for_status()
prices = {t["ticker"]: t["lastTrade"]["p"] for t in r.json()["tickers"]}
```

Notes:
- `prevDay.c` is the previous close. Use it as the reference for "daily change %". `todaysChangePerc` is already computed.
- A ticker with no trades yet this session may be missing `lastTrade`. Fall back to `day.c` or `prevDay.c`.
- Single ticker: `GET /v2/snapshot/locale/us/markets/stocks/tickers/{ticker}` (`client.get_snapshot_ticker("stocks", "AAPL")`). The response wraps one object in `ticker`.

### Alternative: Unified Snapshot (v3)

`GET /v3/snapshot?ticker.any_of=AAPL,MSFT&limit=250`. It accepts up to 250 tickers, uses snake_case fields (`last_trade.price`, `session.previous_close`, `session.change_percent`, `market_status`), and returns a per-item `{"error": "NOT_FOUND"}` for unknown tickers. That makes it handy for validating tickers. SDK: `client.list_universal_snapshots(ticker_any_of=[...])`. Same plans as v2. FinAlly uses v2 because it is simpler and already works.

## 5. End-of-day: Previous Day Bar (one ticker)

`GET /v2/aggs/ticker/{ticker}/prev`. Available on all plans, including Basic.

```json
{"ticker": "AAPL", "status": "OK", "resultsCount": 1,
 "results": [{"T": "AAPL", "o": 115.55, "h": 117.59, "l": 114.13, "c": 115.97,
              "v": 131704427, "vw": 116.3058, "t": 1605042000000}]}
```

```python
aggs = client.get_previous_close_agg("AAPL")   # list with one PreviousCloseAgg
close = aggs[0].close
```

The call is per ticker, so 10 tickers cost 10 calls, which is two minutes of free-tier quota. For several tickers, use grouped daily instead.

## 6. End-of-day: Grouped Daily (whole market, one call)

`GET /v2/aggs/grouped/locale/us/market/stocks/{YYYY-MM-DD}`. Available on all plans. It returns OHLCV for every US stock on that date. Filter the results on the client side.

```python
from datetime import date, timedelta

def latest_closes(client, tickers: set[str]) -> dict[str, float]:
    """Return {ticker: close} from the most recent trading day with data."""
    day = date.today()
    for _ in range(7):  # step back over weekends/holidays
        day -= timedelta(days=1)
        bars = client.get_grouped_daily_aggs(day.isoformat())
        if bars:
            return {b.ticker: b.close for b in bars if b.ticker in tickers}
    return {}
```

An empty result means a non-trading day.

## 7. End-of-day: Daily Open/Close (one ticker, one date)

`GET /v1/open-close/{ticker}/{YYYY-MM-DD}`. This is the v1 path. Available on all plans.

```json
{"status": "OK", "symbol": "AAPL", "from": "2023-01-09",
 "open": 324.66, "high": 326.2, "low": 322.3, "close": 325.12,
 "volume": 26122646, "preMarket": 324.5, "afterHours": 322.1}
```

```python
oc = client.get_daily_open_close_agg("AAPL", "2023-01-09")
print(oc.close, oc.pre_market, oc.after_hours)
```

## 8. Historical bars (for charts)

`GET /v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from}/{to}`. Takes `adjusted`, `sort` (`asc`/`desc`) and `limit` (default 5000, max 50000). Pages through `next_url`; the SDK's `list_aggs` follows it for you.

```python
bars = list(client.list_aggs("AAPL", 1, "day", "2026-11-01", "2026-12-10"))
series = [(b.timestamp / 1000, b.close) for b in bars]  # ms -> s
```

Bars exist only for windows that contain qualifying trades. Since 2026-12-07, a daily bar's `t` is 9:00 PM ET on the evening before its date. FinAlly does not use this endpoint today (charts build from SSE), but it is the natural source if a price-history endpoint is added later.

## 9. Market status

`GET /v1/marketstatus/now` (`client.get_market_status()`) returns whether the market is open, early trading, late trading, overnight or closed. Use it to slow polling outside market hours.

## 10. Polling guidance for FinAlly

| Plan | Endpoint | Interval |
|---|---|---|
| Basic (free) | Grouped daily (one call) | Once at start, then rarely (prices are end-of-day and static) |
| Starter/Developer | v2 full snapshot | 15 s is fine (data is 15-min delayed anyway) |
| Advanced/Business | v2 full snapshot | 2-5 s |

One snapshot call covers the whole watchlist, so the cost per poll stays one request however many tickers are watched.
