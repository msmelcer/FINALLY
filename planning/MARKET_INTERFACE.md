# Market Data Interface

The unified Python API FinAlly uses for stock prices. If `MASSIVE_API_KEY` is set, prices come from Massive (see `MASSIVE_API.md`). Otherwise they come from the built-in simulator (see `MARKET_SIMULATOR.md`). Code lives in `backend/app/market/`.

## 1. Design

```
          create_market_data_source(cache)        <- reads MASSIVE_API_KEY
                     |
        +------------+-------------+
        |                          |
 SimulatorDataSource        MassiveDataSource       (both implement MarketDataSource)
  GBM step every 0.5s        REST poll every 15s
        |                          |
        +-----------> PriceCache <-+               (single writer, many readers)
                         |
        +----------------+-----------------+
        |                |                 |
  SSE /api/stream   portfolio valuation   trade execution
```

Principles:
- **Push, don't pull.** A data source writes into `PriceCache` on its own schedule. Nothing downstream calls a data source for a price; it reads the cache. That keeps API handlers fast and independent of where prices come from.
- **One interface, two implementations** (strategy pattern), chosen once at startup.
- **The source owns the ticker set.** Watchlist changes call `add_ticker` and `remove_ticker`.

## 2. Public API

```python
from app.market import (
    PriceUpdate,               # immutable price snapshot
    PriceCache,                # thread-safe latest-price store
    MarketDataSource,          # abstract interface
    create_market_data_source, # factory: simulator or Massive
    create_stream_router,      # FastAPI SSE router factory
)
```

### PriceUpdate (`models.py`)

```python
@dataclass(frozen=True, slots=True)
class PriceUpdate:
    ticker: str
    price: float
    previous_price: float
    timestamp: float          # Unix seconds
    # derived properties: change, change_percent, direction ("up"|"down"|"flat")
    def to_dict(self) -> dict: ...
```

### PriceCache (`cache.py`)

```python
class PriceCache:
    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate
    def get(self, ticker: str) -> PriceUpdate | None
    def get_price(self, ticker: str) -> float | None
    def get_all(self) -> dict[str, PriceUpdate]   # shallow copy
    def remove(self, ticker: str) -> None
    version: int                                   # bumped on every update (SSE change detection)
```

`update` sets `previous_price` from the last cached price and rounds to 2 decimals. On a ticker's first update, `previous_price == price`.

### MarketDataSource (`interface.py`)

```python
class MarketDataSource(ABC):
    async def start(self, tickers: list[str]) -> None   # begin background task; call once
    async def stop(self) -> None                         # cancel task; idempotent
    async def add_ticker(self, ticker: str) -> None      # no-op if present
    async def remove_ticker(self, ticker: str) -> None   # also removes from cache
    def get_tickers(self) -> list[str]
```

Contract:
- `start` must leave the cache populated before it returns when it can (the simulator seeds prices; Massive polls once right away). The first SSE event then has data.
- A failed poll or step is logged and retried on the next cycle. The background task never dies.
- Tickers are uppercase symbols. Normalise (`ticker.upper().strip()`) at the API boundary.

### Factory (`factory.py`)

```python
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    return SimulatorDataSource(price_cache=price_cache)
```

## 3. Wiring into FastAPI

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.market import PriceCache, create_market_data_source, create_stream_router

price_cache = PriceCache()
market = create_market_data_source(price_cache)

@asynccontextmanager
async def lifespan(app: FastAPI):
    tickers = db.tracked_tickers()   # watchlist UNION held positions
    await market.start(tickers)
    yield
    await market.stop()

app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(price_cache))
```

Downstream usage:

```python
# Trade execution
price = price_cache.get_price(ticker)
if price is None:
    raise HTTPException(400, detail=f"No price available for {ticker}")

# Watchlist add/remove
await market.add_ticker(ticker)
await market.remove_ticker(ticker)  # only if no open position (see 5)
```

## 4. SSE event format

`GET /api/stream/prices` sends one event about every 500 ms, but only when `price_cache.version` has changed. The payload maps every tracked ticker:

```
retry: 1000

data: {"AAPL": {"ticker": "AAPL", "price": 190.52, "previous_price": 190.48,
                "timestamp": 1733900000.12, "change": 0.04,
                "change_percent": 0.021, "direction": "up"}, ...}
```

`change` and `change_percent` are tick-to-tick, not daily.

## 5. Decisions and open items

1. **Tracked set = watchlist ∪ positions.** Removing a held ticker from the watchlist must not stop its price feed, or valuation breaks (PLAN 13.2 #5). The watchlist route calls `remove_ticker` only when there is no open position.
2. **Daily change reference.** For the simulator, it is the seed price. For Massive, `prevDay.c` from the snapshot is the true previous close. Suggest adding an optional `session_open: float` to `PriceUpdate`, set on a ticker's first cache update or from `prevDay.c`. The frontend then computes daily % with no extra logic.
3. **Massive client fixes (found during this research).** Both are in `massive_client.py`:
   - **Bug: wrong timestamp attribute.** The code reads `snap.last_trade.timestamp / 1000.0`. The SDK's `LastTrade` has no `timestamp` field, so every snapshot raises `AttributeError`, gets logged as "Skipping snapshot", and the cache is never filled from real data. The unit tests miss it because they use `MagicMock`. Fix: `snap.last_trade.sip_timestamp / 1e9` (nanoseconds). Build test fixtures with `TickerSnapshot.from_dict(...)` so they catch this kind of bug.
   - **Gap: free tier has no snapshot access.** A Basic key gets 403 on `/v2/snapshot/...`, so free users see no prices at all. Options: (a) on 403, fall back to grouped-daily end-of-day closes, fetched once (static prices), or (b) document that Massive mode needs Starter or above and that free users should use the simulator. (b) is simpler; recommend (b) plus a clear startup log message on 403.
4. **Poll interval** should be configurable (for example `MASSIVE_POLL_INTERVAL`, default 15 s). Paid real-time plans can use 2-5 s.
5. **Missing `lastTrade`.** Fall back to `day.c`, then `prevDay.c`, rather than skipping the ticker.

## 6. Testing

- Interface conformance: both sources pass the same lifecycle tests (`start`, `add_ticker`, `remove_ticker`, `stop`, cache populated).
- Massive: mock `RESTClient.get_snapshot_all` to return real `TickerSnapshot.from_dict` objects built from the sample JSON in `MASSIVE_API.md`, not `MagicMock`.
- Factory: env var set, empty and whitespace-only.
