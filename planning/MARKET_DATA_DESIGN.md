# Market Data Backend — Detailed Design

**Status:** Design for the next revision of `backend/app/market/`. Written 2026-12-16.
**Reads with:** `PLAN.md` (§6, §13), `MARKET_INTERFACE.md`, `MARKET_SIMULATOR.md`, `MASSIVE_API.md`, `planning-review.md`.

This document gives implementation-ready code for every part of FinAlly's market data layer: the unified interface, the shared price cache, the GBM simulator, the Massive (Polygon.io) client, the factory, the SSE stream, and how the rest of the backend wires into it.

A first version of this subsystem already exists (8 modules, 73 passing tests; see `MARKET_DATA_SUMMARY.md`). This design keeps its shape and public API, and fixes the problems that later research and the plan review found:

| # | Problem in the current code | Fixed in |
|---|---|---|
| 1 | `massive_client.py` reads `snap.last_trade.timestamp`, which does not exist in the SDK (`LastTrade` has `sip_timestamp`, in nanoseconds). Every real snapshot is skipped and the cache never fills. Tests miss it because they use `MagicMock`. | §7.3 |
| 2 | A free (Basic) Massive key gets 403 on the snapshot endpoint, so free users see no prices at all. | §7.4 |
| 3 | A ticker with no `lastTrade` yet (pre-market, thinly traded) is skipped instead of falling back to `day.c` / `prevDay.c`. | §7.3 |
| 4 | "Daily change %" has no reference price (PLAN §13.2 #4). `change_percent` is tick-to-tick. | §2 |
| 5 | Removing a watchlist ticker that the user still holds deletes its price, which breaks portfolio valuation (PLAN §13.2 #5, review #3). | §10 |
| 6 | `create_stream_router()` registers its route on a module-level router, so calling it twice registers `/prices` twice. | §9 |
| 7 | `PriceCache.remove()` does not bump `version`, so SSE clients don't learn about a removal until the next price tick (up to 15 s with Massive). | §3 |
| 8 | `PriceCache.update(..., timestamp=0)` is treated as "no timestamp" (`timestamp or time.time()`). | §3 |
| 9 | Poll interval is hard-coded; there is no seed for deterministic simulator runs in E2E tests. | §8, §13 |
| 10 | No ticker normalisation or format check at the boundary (PLAN §13.2 #7). | §4 |
| 11 | Massive `add_ticker` waits up to a full poll interval before the new ticker has a price. | §7.5 |

---

## Contents

1. [Architecture and file layout](#1-architecture-and-file-layout)
2. [Data model — `models.py`](#2-data-model--modelspy)
3. [Price cache — `cache.py`](#3-price-cache--cachepy)
4. [Ticker rules — `tickers.py`](#4-ticker-rules--tickerspy)
5. [Abstract interface — `interface.py`](#5-abstract-interface--interfacepy)
6. [Simulator — `seed_prices.py`, `simulator.py`](#6-simulator)
7. [Massive client — `massive_client.py`](#7-massive-client--massive_clientpy)
8. [Configuration and factory — `config.py`, `factory.py`](#8-configuration-and-factory)
9. [SSE stream — `stream.py`](#9-sse-stream--streampy)
10. [Tracked tickers — `subscriptions.py`](#10-tracked-tickers--subscriptionspy)
11. [FastAPI wiring and downstream use](#11-fastapi-wiring-and-downstream-use)
12. [Frontend contract](#12-frontend-contract)
13. [Testing](#13-testing)
14. [Error handling and edge cases](#14-error-handling-and-edge-cases)
15. [Implementation checklist](#15-implementation-checklist)

---

## 1. Architecture and file layout

```
                       create_market_data_source(cache, settings)
                                       │  reads MASSIVE_API_KEY
                     ┌─────────────────┴──────────────────┐
                     ▼                                    ▼
           SimulatorDataSource                    MassiveDataSource
           GBM step every 0.5 s                   REST poll every 15 s
                     │      (both implement MarketDataSource)    │
                     └──────────────► PriceCache ◄───────────────┘
                                 (latest price per ticker,
                                  version counter, thread-safe)
                                          │
          ┌───────────────────┬───────────┴───────┬────────────────────┐
          ▼                   ▼                   ▼                    ▼
  GET /api/stream/prices   portfolio valuation   trade execution   watchlist / chat
  (SSE, every 0.5 s if       (cash + Σ qty×price)  (fill price)      (price in response)
   version changed)

  TickerSubscriptions ── decides which tickers the source tracks:
                         watchlist ∪ open positions
```

Three rules hold the design together:

1. **Push, don't pull.** A data source writes into `PriceCache` on its own schedule. Nothing downstream asks a data source for a price; it reads the cache. API handlers stay fast and do not care where prices come from.
2. **One interface, two implementations.** The strategy is chosen once, at startup, by the factory.
3. **One owner for the ticker set.** Routes never call `source.add_ticker()` / `remove_ticker()` directly. They tell `TickerSubscriptions` why they need a ticker (watchlist, position), and it adds or removes the ticker at the source when the union changes.

```
backend/app/market/
├── __init__.py          # public API re-exports
├── models.py            # PriceUpdate (frozen dataclass)
├── cache.py             # PriceCache
├── tickers.py           # NEW: normalize_ticker(), InvalidTickerError
├── interface.py         # MarketDataSource ABC
├── seed_prices.py       # seed prices, GBM params, correlation groups
├── simulator.py         # GBMSimulator (pure math) + SimulatorDataSource (async adapter)
├── massive_client.py    # MassiveDataSource + parse_snapshot() + EOD fallback
├── config.py            # NEW: MarketSettings.from_env()
├── factory.py           # create_market_data_source()
├── stream.py            # create_stream_router() — SSE
└── subscriptions.py     # NEW: TickerSubscriptions (watchlist ∪ positions)
```

The market package knows nothing about SQLite. Anything that needs the database (the initial watchlist, held positions) is passed in by `app/main.py`.

### Public API (`__init__.py`)

```python
"""Market data subsystem for FinAlly.

Downstream code imports only from here:

    from app.market import PriceCache, PriceUpdate, MarketDataSource, ...
"""

from .cache import PriceCache
from .config import MarketSettings
from .factory import create_market_data_source
from .interface import MarketDataSource
from .models import PriceUpdate
from .stream import create_stream_router
from .subscriptions import TickerSubscriptions
from .tickers import InvalidTickerError, normalize_ticker

__all__ = [
    "InvalidTickerError",
    "MarketDataSource",
    "MarketSettings",
    "PriceCache",
    "PriceUpdate",
    "TickerSubscriptions",
    "create_market_data_source",
    "create_stream_router",
    "normalize_ticker",
]
```

---

## 2. Data model — `models.py`

`PriceUpdate` is the only type that leaves the market layer. It is immutable, so it can be shared between the event loop and worker threads without copying.

The one new field is `session_open`: the reference price for "daily change %" (PLAN §13.2 #4).

- **Simulator:** the seed price (the first price the cache sees for the ticker).
- **Massive:** `prevDay.c`, the real previous close.

Every derived value is a property, so it can never disagree with `price` / `previous_price`.

```python
"""Data models for market data."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Literal

Direction = Literal["up", "down", "flat"]


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of one ticker's price at a point in time."""

    ticker: str
    price: float
    previous_price: float
    timestamp: float = field(default_factory=time.time)  # Unix seconds
    session_open: float | None = None  # reference for "daily change"; None = unknown

    # --- tick-to-tick (drives the green/red flash) ---

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> Direction:
        if self.price > self.previous_price:
            return "up"
        if self.price < self.previous_price:
            return "down"
        return "flat"

    # --- since session open (drives the watchlist "daily change %") ---

    @property
    def session_change(self) -> float:
        if self.session_open is None:
            return 0.0
        return round(self.price - self.session_open, 4)

    @property
    def session_change_percent(self) -> float:
        if not self.session_open:  # None or 0
            return 0.0
        return round((self.price - self.session_open) / self.session_open * 100, 4)

    def to_dict(self) -> dict:
        """The one serialisation used by SSE and REST responses."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
            "session_open": self.session_open,
            "session_change": self.session_change,
            "session_change_percent": self.session_change_percent,
        }
```

Example:

```python
>>> u = PriceUpdate("AAPL", price=191.90, previous_price=191.85,
...                 timestamp=1765900000.5, session_open=190.00)
>>> u.direction, u.change, u.change_percent
('up', 0.05, 0.0261)
>>> u.session_change, u.session_change_percent
(1.9, 1.0)
```

The new fields have defaults, so the existing `PriceUpdate(ticker, price, previous_price, timestamp)` calls and the existing `to_dict()` tests keep working. The SSE payload only gains keys.

---

## 3. Price cache — `cache.py`

The cache holds only the latest `PriceUpdate` per ticker, so memory is O(tickers). It uses `threading.Lock`, not `asyncio.Lock`, because the Massive SDK runs in a worker thread through `asyncio.to_thread()`. The critical sections are a dict lookup and an assignment, so contention is negligible.

Changes from the current code:
- `timestamp is None` instead of `timestamp or ...` (problem 8).
- `session_open` is carried forward from the ticker's previous update unless the writer passes a new one. On the first update it defaults to the first price.
- `remove()` bumps `version`, so SSE clients see removals at once (problem 7).
- `version` is read under the lock (safe on free-threaded Python builds).

```python
"""Thread-safe in-memory price cache."""

from __future__ import annotations

import time
from threading import Lock

from .models import PriceUpdate


class PriceCache:
    """Latest price per ticker.

    Writers: exactly one MarketDataSource.
    Readers: SSE stream, portfolio valuation, trade execution, watchlist/chat routes.
    """

    def __init__(self) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._lock = Lock()
        self._version = 0  # bumped on every mutation (update or remove)

    def update(
        self,
        ticker: str,
        price: float,
        timestamp: float | None = None,
        session_open: float | None = None,
    ) -> PriceUpdate:
        """Record a new price and return the stored PriceUpdate.

        previous_price is the last cached price (== price on the first update,
        so the first direction is "flat").
        session_open: pass it to set or reset the daily reference (Massive passes
        prevDay.c). If omitted, the previous value is kept, or on the first update
        this price is used.
        """
        with self._lock:
            prev = self._prices.get(ticker)
            previous_price = prev.price if prev else price
            if session_open is None:
                session_open = prev.session_open if prev else price

            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=round(previous_price, 2),
                timestamp=time.time() if timestamp is None else timestamp,
                session_open=round(session_open, 2),
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_price(self, ticker: str) -> float | None:
        update = self.get(ticker)
        return update.price if update else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy; safe to iterate while writers continue."""
        with self._lock:
            return dict(self._prices)

    def remove(self, ticker: str) -> None:
        with self._lock:
            if self._prices.pop(ticker, None) is not None:
                self._version += 1

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: object) -> bool:
        with self._lock:
            return ticker in self._prices
```

Example:

```python
cache = PriceCache()
cache.update("AAPL", 190.00)            # first: previous=190.00, session_open=190.00, flat
u = cache.update("AAPL", 190.37)         # previous=190.00, up, session_open kept at 190.00
assert (u.direction, u.session_change_percent) == ("up", 0.1947)
cache.version                             # 2
cache.remove("AAPL"); cache.version       # 3
```

---

## 4. Ticker rules — `tickers.py`

One place decides what a valid symbol looks like. Every route (watchlist, trade, chat actions) calls this before touching the database or the market layer. That resolves PLAN §13.2 #7 and review item #4.

The rule is 1–5 letters, with an optional one-letter share class after a dot (`BRK.B`). The simulator would accept any string, so the format check is what stops typos such as `APPL1` becoming fake assets.

```python
"""Ticker normalisation and validation."""

from __future__ import annotations

import re

_TICKER_RE = re.compile(r"^[A-Z]{1,5}(\.[A-Z])?$")


class InvalidTickerError(ValueError):
    """Raised for a symbol that fails the format check. Message is user-facing."""


def normalize_ticker(raw: str) -> str:
    """Return the canonical upper-case symbol, or raise InvalidTickerError.

    >>> normalize_ticker("  aapl ")
    'AAPL'
    >>> normalize_ticker("brk.b")
    'BRK.B'
    """
    ticker = (raw or "").strip().upper()
    if not _TICKER_RE.fullmatch(ticker):
        raise InvalidTickerError(f"Invalid ticker symbol: {raw!r}")
    return ticker
```

Data sources still call `ticker.upper().strip()` defensively, but validation belongs at the API boundary:

```python
try:
    ticker = normalize_ticker(body.ticker)
except InvalidTickerError as e:
    raise HTTPException(status_code=400, detail=str(e))
```

---

## 5. Abstract interface — `interface.py`

Unchanged in shape; the contract is now written down.

```python
"""Abstract interface for market data providers."""

from __future__ import annotations

from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Contract for market data providers.

    Implementations push PriceUpdates into a shared PriceCache from a background
    asyncio task. Downstream code reads the cache, never the source.

    Contract:
      * start(tickers) is called once. Before it returns, the cache should already
        hold a price for each ticker when the source can provide one (the simulator
        seeds; Massive polls once). The first SSE event then has data.
      * The background task never dies: a failed step/poll is logged and retried
        on the next cycle.
      * add_ticker / remove_ticker are idempotent. remove_ticker also removes the
        ticker from the cache.
      * stop() is idempotent and leaves no running tasks.
      * Tickers are already normalised (see tickers.py) by the caller.
    """

    @abstractmethod
    async def start(self, tickers: list[str]) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None: ...

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None: ...

    @abstractmethod
    def get_tickers(self) -> list[str]: ...

    @property
    def name(self) -> str:
        """Short label for logs and /api/health, e.g. "simulator" or "massive"."""
        return type(self).__name__
```

Typical lifecycle:

```python
cache = PriceCache()
source = create_market_data_source(cache)
await source.start(["AAPL", "GOOGL", "MSFT"])
await source.add_ticker("PYPL")
await source.remove_ticker("GOOGL")
await source.stop()
```

---

## 6. Simulator

The simulator is the default. It needs no key and no network, only `numpy`. The math is described in `MARKET_SIMULATOR.md`; this section gives the code.

### 6.1 Seed data — `seed_prices.py`

Constants only, so tuning needs no code change.

```python
"""Seed prices and per-ticker parameters for the market simulator."""

SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00, "GOOGL": 175.00, "MSFT": 420.00, "AMZN": 185.00, "TSLA": 250.00,
    "NVDA": 800.00, "META": 500.00, "JPM": 195.00, "V": 280.00, "NFLX": 600.00,
}

# sigma: annualised volatility; mu: annualised drift
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL": {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},
    "AMZN": {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},  # high volatility
    "NVDA": {"sigma": 0.40, "mu": 0.08},  # high volatility, strong drift
    "META": {"sigma": 0.30, "mu": 0.05},
    "JPM": {"sigma": 0.18, "mu": 0.04},   # low volatility (bank)
    "V": {"sigma": 0.17, "mu": 0.04},     # low volatility (payments)
    "NFLX": {"sigma": 0.35, "mu": 0.05},
}

DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Unknown tickers start uniformly in this range
UNKNOWN_SEED_RANGE: tuple[float, float] = (50.0, 300.0)

CORRELATION_GROUPS: dict[str, set[str]] = {
    "tech": {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

INTRA_TECH_CORR = 0.6
INTRA_FINANCE_CORR = 0.5
CROSS_GROUP_CORR = 0.3   # between sectors, and for unknown tickers
TSLA_CORR = 0.3          # TSLA does its own thing

# Shock events: per ticker, per tick
EVENT_PROBABILITY = 0.001
EVENT_MAGNITUDE = (0.02, 0.05)  # 2-5 %
```

The correlation matrix is positive definite for any ticker set: every off-diagonal entry is between 0.3 and 0.6, so `C = 0.3·J + 0.7·I + (block extras ≥ 0)` (`J` is the all-ones matrix), and each term is positive semi-definite with `0.7·I` strictly positive. Cholesky always succeeds.

### 6.2 `GBMSimulator` — pure math, no asyncio

Each tick multiplies each price by a log-normal factor:

```
S(t+dt) = S(t) · exp((μ − σ²/2)·dt + σ·√dt·Z),     Z = L·ε,  ε ~ N(0, I),  L = cholesky(C)
dt = 0.5 s / (252 · 6.5 · 3600 s) ≈ 8.48e-8
```

Changes from the current code:
- One `numpy.random.Generator` and one `random.Random`, both seedable, instead of the global RNGs. Tests and E2E runs become reproducible (`MARKET_SIM_SEED`).
- The per-tick loop is vectorised: one `exp` over arrays instead of a Python loop doing `math.exp`.
- `seed_price(ticker)` exposes the starting price so the adapter can set `session_open`.

```python
"""GBM-based market simulator."""

from __future__ import annotations

import asyncio
import logging
import random

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import (
    CORRELATION_GROUPS,
    CROSS_GROUP_CORR,
    DEFAULT_PARAMS,
    EVENT_MAGNITUDE,
    EVENT_PROBABILITY,
    INTRA_FINANCE_CORR,
    INTRA_TECH_CORR,
    SEED_PRICES,
    TICKER_PARAMS,
    TSLA_CORR,
    UNKNOWN_SEED_RANGE,
)

logger = logging.getLogger(__name__)

TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800


class GBMSimulator:
    """Correlated Geometric Brownian Motion for a changing set of tickers.

    Synchronous and side-effect free apart from its own state, so it is easy to
    unit test. Internal prices keep full precision; step() returns them rounded
    to cents.
    """

    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR  # ≈ 8.48e-8

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = EVENT_PROBABILITY,
        seed: int | None = None,
    ) -> None:
        self._dt = dt
        self._event_prob = event_probability
        self._np_rng = np.random.default_rng(seed)
        self._py_rng = random.Random(seed)

        self._tickers: list[str] = []
        self._prices: dict[str, float] = {}
        self._seeds: dict[str, float] = {}
        self._mu = np.empty(0)
        self._sigma = np.empty(0)
        self._cholesky: np.ndarray | None = None

        for t in tickers:
            self._add_internal(t)
        self._rebuild()

    # --- public API ---

    def step(self) -> dict[str, float]:
        """Advance every ticker one tick. Returns {ticker: price rounded to cents}."""
        n = len(self._tickers)
        if n == 0:
            return {}

        eps = self._np_rng.standard_normal(n)
        z = self._cholesky @ eps if self._cholesky is not None else eps

        log_ret = (self._mu - 0.5 * self._sigma**2) * self._dt + self._sigma * np.sqrt(self._dt) * z
        factors = np.exp(log_ret)

        result: dict[str, float] = {}
        for i, ticker in enumerate(self._tickers):
            price = self._prices[ticker] * float(factors[i])

            if self._py_rng.random() < self._event_prob:
                shock = self._py_rng.uniform(*EVENT_MAGNITUDE) * self._py_rng.choice((-1, 1))
                price *= 1 + shock
                logger.debug("Shock event on %s: %+.1f%%", ticker, shock * 100)

            self._prices[ticker] = price
            result[ticker] = round(price, 2)
        return result

    def add_ticker(self, ticker: str) -> None:
        if ticker in self._prices:
            return
        self._add_internal(ticker)
        self._rebuild()

    def remove_ticker(self, ticker: str) -> None:
        if ticker not in self._prices:
            return
        self._tickers.remove(ticker)
        del self._prices[ticker]
        del self._seeds[ticker]
        self._rebuild()

    def get_price(self, ticker: str) -> float | None:
        return self._prices.get(ticker)

    def seed_price(self, ticker: str) -> float | None:
        return self._seeds.get(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- internals ---

    def _add_internal(self, ticker: str) -> None:
        if ticker in self._prices:
            return
        seed = SEED_PRICES.get(ticker)
        if seed is None:
            seed = round(self._py_rng.uniform(*UNKNOWN_SEED_RANGE), 2)
        self._tickers.append(ticker)
        self._prices[ticker] = seed
        self._seeds[ticker] = seed

    def _rebuild(self) -> None:
        """Recompute parameter arrays and the Cholesky factor. O(n³), n < 50."""
        params = [TICKER_PARAMS.get(t, DEFAULT_PARAMS) for t in self._tickers]
        self._mu = np.array([p["mu"] for p in params], dtype=float)
        self._sigma = np.array([p["sigma"] for p in params], dtype=float)

        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None
            return
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                corr[i, j] = corr[j, i] = self._pairwise_correlation(
                    self._tickers[i], self._tickers[j]
                )
        self._cholesky = np.linalg.cholesky(corr)

    @staticmethod
    def _pairwise_correlation(t1: str, t2: str) -> float:
        if t1 == "TSLA" or t2 == "TSLA":
            return TSLA_CORR
        tech, finance = CORRELATION_GROUPS["tech"], CORRELATION_GROUPS["finance"]
        if t1 in tech and t2 in tech:
            return INTRA_TECH_CORR
        if t1 in finance and t2 in finance:
            return INTRA_FINANCE_CORR
        return CROSS_GROUP_CORR
```

Example:

```python
>>> sim = GBMSimulator(["AAPL", "MSFT", "JPM"], seed=42)
>>> sim.step()
{'AAPL': 190.0, 'MSFT': 419.98, 'JPM': 195.01}
>>> sim.add_ticker("PYPL"); sim.seed_price("PYPL")   # unknown → uniform(50, 300)
105.8
```

What it looks like on screen: with σ = 0.22, one tick moves AAPL about σ·√dt ≈ 0.0064 % (≈ 1.2 ¢); over 6.5 simulated hours of real time, about 1.4 %. With 10 tickers at 2 ticks/s and p = 0.001, a 2–5 % shock lands somewhere about every 50 s.

### 6.3 `SimulatorDataSource` — async adapter

```python
class SimulatorDataSource(MarketDataSource):
    """Runs GBMSimulator in a background task and writes into PriceCache."""

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = EVENT_PROBABILITY,
        seed: int | None = None,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._seed = seed
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    @property
    def name(self) -> str:
        return "simulator"

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("SimulatorDataSource.start() called twice")
        self._sim = GBMSimulator(
            tickers=tickers, event_probability=self._event_prob, seed=self._seed
        )
        for t in self._sim.get_tickers():
            self._seed_cache(t)
        self._task = asyncio.create_task(self._run_loop(), name="market-simulator")
        logger.info("Simulator started: %d tickers, %.2fs tick", len(tickers), self._interval)

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Simulator stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        if self._sim is None or ticker in self._sim.get_tickers():
            return
        self._sim.add_ticker(ticker)
        self._seed_cache(ticker)  # price is available immediately, no tick wait
        logger.info("Simulator: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        if self._sim is not None:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)
        logger.info("Simulator: removed %s", ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    def _seed_cache(self, ticker: str) -> None:
        assert self._sim is not None
        seed = self._sim.seed_price(ticker)
        if seed is not None:
            self._cache.update(ticker, seed, session_open=seed)

    async def _run_loop(self) -> None:
        while True:
            try:
                if self._sim is not None:
                    for ticker, price in self._sim.step().items():
                        self._cache.update(ticker, price)
            except Exception:
                logger.exception("Simulator step failed; continuing")
            await asyncio.sleep(self._interval)
```

Notes:
- `step()` for 10–50 tickers takes microseconds, so it runs on the event loop. There is no need for `to_thread`.
- `add_ticker` is synchronous internally, so there is no await between the check and the add, and two concurrent calls cannot add a ticker twice.
- Prices restart from the seeds on every process start. Positions are then valued at the new prices, so P&L can jump after a restart. That is acceptable for a demo; it is documented in `MARKET_SIMULATOR.md` §7.

---

## 7. Massive client — `massive_client.py`

Massive (formerly Polygon.io) is used when `MASSIVE_API_KEY` is set. The `massive` SDK is synchronous (urllib3), so every call runs via `asyncio.to_thread`. Field names and units below are taken from the installed SDK (`massive/rest/models/snapshot.py`, `trades.py`).

### 7.1 Endpoints used

| Purpose | Endpoint | SDK call | Plans |
|---|---|---|---|
| Live prices for all tracked tickers, one request | `GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=A,B,C` | `client.get_snapshot_all(SnapshotMarketType.STOCKS, tickers=[...])` | Starter+ (15-min delayed), Advanced+ (real-time) |
| End-of-day closes, free tier fallback | `GET /v2/aggs/grouped/locale/us/market/stocks/{date}` | `client.get_grouped_daily_aggs(date)` | All, incl. Basic |

The SDK raises `massive.exceptions.BadResponse(body_text)` for any non-200 status. The exception carries the **body only, not the status code**, so 401/403 are recognised from the body (`"NOT_AUTHORIZED"`, `"not entitled"`, `"Unknown API Key"`). It retries 429 and 5xx itself (urllib3 `Retry`, backoff 0.1 s doubling).

### 7.2 Snapshot fields we read

```
TickerSnapshot
├── ticker: str
├── last_trade: LastTrade | None     .price (float), .sip_timestamp (int, Unix NANOseconds)
├── day: Agg | None                  .close  (today's running close)
├── prev_day: Agg | None             .close  (previous session close)  ← session_open
├── min: MinuteSnapshot | None       .close, .timestamp (ms)
├── todays_change_percent: float | None
└── updated: int | None              (Unix nanoseconds)
```

`LastTrade` has **no `timestamp` attribute**. That is the bug in the current code (problem 1).

### 7.3 Parsing one snapshot (pure function)

Kept outside the class so it can be unit-tested against real `TickerSnapshot.from_dict(...)` objects.

```python
"""Massive (Polygon.io) REST client for real market data."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import date, timedelta

from massive import RESTClient
from massive.exceptions import BadResponse
from massive.rest.models import SnapshotMarketType, TickerSnapshot

from .cache import PriceCache
from .interface import MarketDataSource

logger = logging.getLogger(__name__)

NS_PER_S = 1_000_000_000


@dataclass(frozen=True, slots=True)
class ParsedQuote:
    ticker: str
    price: float
    timestamp: float               # Unix seconds
    previous_close: float | None


def _positive(x: float | None) -> float | None:
    return x if isinstance(x, (int, float)) and x > 0 else None


def parse_snapshot(snap: TickerSnapshot) -> ParsedQuote | None:
    """Turn one SDK snapshot into a quote, or None if it has no usable price.

    Price fallback order: last trade → today's running close → previous close.
    Timestamp fallback: last trade sip_timestamp → snapshot `updated` → now.
    """
    if not snap.ticker:
        return None

    lt = snap.last_trade
    prev_close = _positive(snap.prev_day.close if snap.prev_day else None)
    price = (
        _positive(lt.price if lt else None)
        or _positive(snap.day.close if snap.day else None)
        or prev_close
    )
    if price is None:
        return None

    ts_ns = (lt.sip_timestamp if lt else None) or snap.updated
    timestamp = ts_ns / NS_PER_S if ts_ns else time.time()

    return ParsedQuote(snap.ticker, float(price), timestamp, prev_close)
```

Example with the response from `MASSIVE_API.md` §4:

```python
>>> snap = TickerSnapshot.from_dict({
...     "ticker": "AAPL",
...     "day": {"o": 189.1, "h": 191.0, "l": 188.7, "c": 190.4, "v": 41234567},
...     "prevDay": {"c": 189.15},
...     "lastTrade": {"p": 190.5, "s": 100, "t": 1605192894630916600, "x": 4},
...     "updated": 1605192894630916600,
... })
>>> parse_snapshot(snap)
ParsedQuote(ticker='AAPL', price=190.5, timestamp=1605192894.6309166, previous_close=189.15)
```

### 7.4 Two modes: live snapshots and end-of-day fallback

A free key cannot call the snapshot endpoint (403). Rather than showing an empty dashboard (problem 2), the source switches itself to **EOD mode** on the first 403. It fetches the latest grouped-daily bar (one request for the whole market), writes those closes once, and refreshes them hourly. Prices are then static, which the startup log says plainly:

```
WARNING Massive: snapshot endpoint not in your plan (403). Falling back to end-of-day
        closes (static prices). Use a Starter+ plan for live data, or unset
        MASSIVE_API_KEY to use the simulator.
```

A 401 (bad key) does not fall back: it is logged as an error every poll so the user notices and fixes `.env`.

```python
class MassiveMode:
    SNAPSHOT = "snapshot"
    EOD = "eod"


def _is_not_entitled(err: Exception) -> bool:
    text = str(err).lower()
    return "not_authorized" in text or "not entitled" in text or "upgrade your plan" in text


def _is_bad_key(err: Exception) -> bool:
    text = str(err).lower()
    return "unknown api key" in text or "invalid api key" in text or "unauthorized" in text
```

### 7.5 `MassiveDataSource`

Additions compared with the current code:
- The poll loop waits on an `asyncio.Event` with a timeout, so `add_ticker` can wake it for an immediate poll (problem 11). Polls are never closer together than `min_poll_gap` seconds, to respect rate limits.
- A lock serialises polls, so a wake-up poll and a scheduled poll never overlap.
- Results are written only for tickers still tracked. A ticker removed while a request was in flight does not reappear.
- `session_open` comes from `prevDay.c`.

```python
class MassiveDataSource(MarketDataSource):
    """Polls Massive for all tracked tickers in one request per cycle."""

    EOD_REFRESH_SECONDS = 3600.0

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
        min_poll_gap: float = 2.0,
        client: RESTClient | None = None,   # injectable for tests
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._interval = poll_interval
        self._min_gap = min_poll_gap
        self._client = client
        self._tickers: list[str] = []
        self._mode = MassiveMode.SNAPSHOT
        self._task: asyncio.Task | None = None
        self._wake = asyncio.Event()
        self._poll_lock = asyncio.Lock()
        self._last_poll = 0.0
        self._eod_closes: dict[str, float] = {}

    @property
    def name(self) -> str:
        return f"massive ({self._mode})"

    # --- lifecycle ---

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("MassiveDataSource.start() called twice")
        if self._client is None:
            self._client = RESTClient(api_key=self._api_key)
        self._tickers = list(dict.fromkeys(t.upper().strip() for t in tickers))
        await self._poll_once()  # fill the cache before the first SSE event
        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, %.1fs interval, mode=%s",
            len(self._tickers), self._interval, self._mode,
        )

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Massive poller stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        if ticker in self._tickers:
            return
        self._tickers.append(ticker)
        if self._mode == MassiveMode.EOD and ticker in self._eod_closes:
            close = self._eod_closes[ticker]
            self._cache.update(ticker, close, session_open=close)
        else:
            self._wake.set()  # poll soon instead of waiting a full interval
        logger.info("Massive: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)
        logger.info("Massive: removed %s", ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- polling ---

    async def _poll_loop(self) -> None:
        while True:
            timeout = self.EOD_REFRESH_SECONDS if self._mode == MassiveMode.EOD else self._interval
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=timeout)
            except TimeoutError:
                pass
            self._wake.clear()

            gap = time.monotonic() - self._last_poll
            if gap < self._min_gap:
                await asyncio.sleep(self._min_gap - gap)
            await self._poll_once()

    async def _poll_once(self) -> None:
        async with self._poll_lock:
            self._last_poll = time.monotonic()
            tickers = list(self._tickers)
            if not tickers or self._client is None:
                return
            try:
                if self._mode == MassiveMode.SNAPSHOT:
                    await self._poll_snapshots(tickers)
                else:
                    await self._poll_eod(tickers)
            except BadResponse as e:
                if self._mode == MassiveMode.SNAPSHOT and _is_not_entitled(e):
                    logger.warning(
                        "Massive: snapshot endpoint not in your plan (403). Falling back to "
                        "end-of-day closes (static prices). Use a Starter+ plan for live data, "
                        "or unset MASSIVE_API_KEY to use the simulator."
                    )
                    self._mode = MassiveMode.EOD
                    await self._safe_poll_eod(tickers)
                elif _is_bad_key(e):
                    logger.error("Massive: API key rejected (401). Check MASSIVE_API_KEY. %s", e)
                else:
                    logger.error("Massive poll failed: %s", e)
            except Exception:
                logger.exception("Massive poll failed; will retry next cycle")

    async def _poll_snapshots(self, tickers: list[str]) -> None:
        snaps = await asyncio.to_thread(
            self._client.get_snapshot_all,
            market_type=SnapshotMarketType.STOCKS,
            tickers=tickers,
        )
        tracked = set(self._tickers)  # re-read: a ticker may have been removed meanwhile
        updated = 0
        for snap in snaps:
            quote = parse_snapshot(snap)
            if quote is None:
                logger.warning("Massive: no usable price for %s", getattr(snap, "ticker", "?"))
                continue
            if quote.ticker not in tracked:
                continue
            self._cache.update(
                quote.ticker, quote.price,
                timestamp=quote.timestamp,
                session_open=quote.previous_close,
            )
            updated += 1

        missing = tracked.intersection(tickers) - {s.ticker for s in snaps}
        if missing:
            logger.warning("Massive: no snapshot returned for %s (unknown symbol?)", sorted(missing))
        logger.debug("Massive poll: %d/%d tickers updated", updated, len(tickers))

    async def _safe_poll_eod(self, tickers: list[str]) -> None:
        try:
            await self._poll_eod(tickers)
        except Exception:
            logger.exception("Massive EOD fetch failed; will retry")

    async def _poll_eod(self, tickers: list[str]) -> None:
        closes = await asyncio.to_thread(self._fetch_latest_closes)
        if closes:
            self._eod_closes = closes
        tracked = set(self._tickers)
        for t in tickers:
            if t in tracked and t in self._eod_closes:
                close = self._eod_closes[t]
                self._cache.update(t, close, session_open=close)

    def _fetch_latest_closes(self) -> dict[str, float]:
        """Grouped daily bars for the most recent trading day (sync; runs in a thread).

        One request returns every US stock. Walk back over weekends/holidays.
        """
        day = date.today()
        for _ in range(7):
            day -= timedelta(days=1)
            bars = self._client.get_grouped_daily_aggs(day.isoformat())
            if bars:
                return {b.ticker: b.close for b in bars if b.ticker and b.close}
        return {}
```

### 7.6 Poll interval by plan

| Plan | Mode used | Suggested `MASSIVE_POLL_INTERVAL` |
|---|---|---|
| Basic (free) | EOD fallback (automatic) | ignored; refresh hourly |
| Starter / Developer | Snapshot (15-min delayed) | 15 (default) |
| Advanced / Business | Snapshot (real-time) | 2–5 |

The cost per poll is one request however many tickers are tracked.

### 7.7 Market hours

The snapshot keeps returning the last trade outside market hours, so prices just stop moving, which is correct. A later improvement could call `client.get_market_status()` every few minutes and stretch the interval to 60 s while the market is closed. That is not needed for v1.

---

## 8. Configuration and factory

### 8.1 `config.py`

All market settings come from the environment in one place. Values are read once at startup.

```python
"""Market data settings read from the environment."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass

logger = logging.getLogger(__name__)


def _float(name: str, default: float, minimum: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        logger.warning("%s=%r is not a number; using %s", name, raw, default)
        return default
    return max(value, minimum)


def _int_or_none(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    try:
        return int(raw) if raw else None
    except ValueError:
        logger.warning("%s=%r is not an integer; ignoring", name, raw)
        return None


@dataclass(frozen=True)
class MarketSettings:
    massive_api_key: str = ""
    massive_poll_interval: float = 15.0   # seconds
    sim_update_interval: float = 0.5      # seconds
    sim_seed: int | None = None           # set for reproducible E2E runs
    sse_interval: float = 0.5             # seconds

    @classmethod
    def from_env(cls) -> MarketSettings:
        return cls(
            massive_api_key=os.environ.get("MASSIVE_API_KEY", "").strip(),
            massive_poll_interval=_float("MASSIVE_POLL_INTERVAL", 15.0, minimum=1.0),
            sim_update_interval=_float("MARKET_SIM_INTERVAL", 0.5, minimum=0.05),
            sim_seed=_int_or_none("MARKET_SIM_SEED"),
        )
```

| Variable | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | empty | Non-empty (after trimming) → Massive; otherwise the simulator |
| `MASSIVE_POLL_INTERVAL` | `15` | Seconds between snapshot polls (min 1) |
| `MARKET_SIM_INTERVAL` | `0.5` | Seconds between simulator ticks |
| `MARKET_SIM_SEED` | unset | Integer seed: same prices on every run (E2E tests) |

Add the two user-facing ones to `.env.example`:

```bash
# Optional: seconds between Massive polls (15 for Starter, 2-5 for real-time plans)
MASSIVE_POLL_INTERVAL=15
# Optional: fixed seed for reproducible simulated prices (tests)
MARKET_SIM_SEED=
```

### 8.2 `factory.py`

```python
"""Selects the market data source from settings."""

from __future__ import annotations

import logging

from .cache import PriceCache
from .config import MarketSettings
from .interface import MarketDataSource
from .massive_client import MassiveDataSource
from .simulator import SimulatorDataSource

logger = logging.getLogger(__name__)


def create_market_data_source(
    price_cache: PriceCache,
    settings: MarketSettings | None = None,
) -> MarketDataSource:
    """Return an unstarted source. The caller awaits source.start(tickers)."""
    settings = settings or MarketSettings.from_env()

    if settings.massive_api_key:
        logger.info("Market data source: Massive API (poll every %.1fs)", settings.massive_poll_interval)
        return MassiveDataSource(
            api_key=settings.massive_api_key,
            price_cache=price_cache,
            poll_interval=settings.massive_poll_interval,
        )

    logger.info("Market data source: GBM simulator")
    return SimulatorDataSource(
        price_cache=price_cache,
        update_interval=settings.sim_update_interval,
        seed=settings.sim_seed,
    )
```

`settings` is optional, so the existing call `create_market_data_source(cache)` and its tests keep working (they set `MASSIVE_API_KEY` with `monkeypatch`).

---

## 9. SSE stream — `stream.py`

`GET /api/stream/prices` holds the connection open and pushes the whole price map as one JSON event about every 500 ms, but only when `cache.version` has changed.

Changes from the current code:
- A fresh `APIRouter` is created per call (problem 6).
- A comment line (`: keep-alive`) is sent every 15 s when nothing changed (EOD mode, or a quiet Massive interval), so proxies and load balancers do not close an idle connection.
- An empty cache still sends `data: {}` once, so the client knows the stream is live and there is nothing to show. Removing the last ticker is also delivered.
- Each event gets an `id:` (the cache version), which is useful when debugging in browser devtools.
- The generator is a public function (`price_event_stream`) so tests can drive it without a server.

```python
"""SSE endpoint for live price updates."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from typing import Protocol

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

logger = logging.getLogger(__name__)

RETRY_MS = 1000
KEEPALIVE_SECONDS = 15.0


class _Disconnectable(Protocol):
    async def is_disconnected(self) -> bool: ...


def create_stream_router(price_cache: PriceCache, interval: float = 0.5) -> APIRouter:
    router = APIRouter(prefix="/api/stream", tags=["streaming"])

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            price_event_stream(price_cache, request, interval=interval),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # disable proxy buffering (nginx etc.)
            },
        )

    return router


def format_event(data: dict, event_id: int | None = None) -> str:
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"data: {json.dumps(data, separators=(',', ':'))}")
    return "\n".join(lines) + "\n\n"


async def price_event_stream(
    price_cache: PriceCache,
    request: _Disconnectable,
    interval: float = 0.5,
) -> AsyncIterator[str]:
    """Yield SSE frames until the client disconnects."""
    yield f"retry: {RETRY_MS}\n\n"

    last_version = -1
    last_sent = time.monotonic()
    try:
        while not await request.is_disconnected():
            version = price_cache.version
            if version != last_version:
                last_version = version
                payload = {t: u.to_dict() for t, u in price_cache.get_all().items()}
                yield format_event(payload, event_id=version)
                last_sent = time.monotonic()
            elif time.monotonic() - last_sent >= KEEPALIVE_SECONDS:
                yield ": keep-alive\n\n"
                last_sent = time.monotonic()
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        pass  # server shutdown or client gone
    logger.debug("SSE stream closed")
```

### Wire format

```
retry: 1000

id: 1742
data: {"AAPL":{"ticker":"AAPL","price":190.52,"previous_price":190.48,"timestamp":1765900000.12,"change":0.04,"change_percent":0.021,"direction":"up","session_open":190.0,"session_change":0.52,"session_change_percent":0.2737},"MSFT":{...}}

: keep-alive

```

| Field | Type | Meaning |
|---|---|---|
| `ticker` | string | Upper-case symbol |
| `price` | number | Latest price, 2 dp |
| `previous_price` | number | Price at the previous update, 2 dp |
| `timestamp` | number | Unix seconds (float) |
| `change`, `change_percent` | number | Tick-to-tick; drive the green/red flash. Percent is in percent units (`0.021` = 0.021 %) |
| `direction` | `"up"`/`"down"`/`"flat"` | Sign of `change` |
| `session_open` | number or null | Daily reference (seed price or previous close) |
| `session_change`, `session_change_percent` | number | Since `session_open`; the watchlist "daily change %" |

Each event is a **full snapshot** of all tracked tickers, not a diff. A ticker missing from an event has been removed.

---

## 10. Tracked tickers — `subscriptions.py`

The set of tickers the source tracks is **watchlist ∪ open positions** (PLAN §13.2 #5, review #3). That lets a user drop a stock from the watchlist while still holding it, without breaking valuation. It also lets the AI buy a ticker that is not on the watchlist (PLAN §13.2 #6): the trade route asks for a price first, which starts tracking the ticker.

`TickerSubscriptions` keeps, per ticker, the set of reasons it is needed. The source is told to add a ticker when it gains its first reason and to remove it when it loses its last one. Routes never call the source directly.

```python
"""Which tickers the market source tracks: the union of every reason to need one."""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Literal

from .cache import PriceCache
from .interface import MarketDataSource

logger = logging.getLogger(__name__)

Reason = Literal["watchlist", "position", "pending_trade"]


class TickerSubscriptions:
    def __init__(self, source: MarketDataSource, cache: PriceCache) -> None:
        self._source = source
        self._cache = cache
        self._reasons: dict[str, set[str]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def start(self, watchlist: list[str], positions: list[str]) -> None:
        """Seed from the database and start the source with the union."""
        for t in watchlist:
            self._reasons[t].add("watchlist")
        for t in positions:
            self._reasons[t].add("position")
        await self._source.start(sorted(self._reasons))

    async def add(self, ticker: str, reason: Reason) -> None:
        async with self._lock:
            first = not self._reasons.get(ticker)
            self._reasons[ticker].add(reason)
            if first:
                await self._source.add_ticker(ticker)

    async def discard(self, ticker: str, reason: Reason) -> None:
        async with self._lock:
            reasons = self._reasons.get(ticker)
            if not reasons or reason not in reasons:
                return
            reasons.discard(reason)
            if not reasons:
                del self._reasons[ticker]
                await self._source.remove_ticker(ticker)

    def tracked(self) -> list[str]:
        return sorted(self._reasons)

    async def wait_for_price(self, ticker: str, timeout: float = 5.0) -> float | None:
        """Price from the cache, waiting briefly for a newly added Massive ticker."""
        deadline = asyncio.get_running_loop().time() + timeout
        while (price := self._cache.get_price(ticker)) is None:
            if asyncio.get_running_loop().time() >= deadline:
                return None
            await asyncio.sleep(0.1)
        return price
```

How each flow uses it:

| Event | Call |
|---|---|
| Startup | `await subs.start(db.watchlist_tickers(), db.position_tickers())` |
| `POST /api/watchlist` | `await subs.add(t, "watchlist")` |
| `DELETE /api/watchlist/{t}` | `await subs.discard(t, "watchlist")`. The price stays if a position is open. |
| Trade on a ticker with no price | `await subs.add(t, "pending_trade")`, then `wait_for_price(t)` |
| Trade leaves quantity > 0 | `await subs.add(t, "position")` |
| Trade closes the position (qty → 0) | `await subs.discard(t, "position")` |
| After any trade | `await subs.discard(t, "pending_trade")` |

With the simulator, `wait_for_price` returns at once (it seeds the cache in `add_ticker`). With Massive it waits for the wake-up poll (§7.5), normally well under a second on a paid plan. If no price arrives (unknown symbol), the trade route returns 400.

---

## 11. FastAPI wiring and downstream use

### 11.1 Lifespan (`backend/app/main.py`)

The market layer starts after the database is initialised, because the initial ticker set comes from the watchlist and positions tables.

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import db
from app.market import (
    MarketSettings,
    PriceCache,
    TickerSubscriptions,
    create_market_data_source,
    create_stream_router,
)

settings = MarketSettings.from_env()
price_cache = PriceCache()


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init()  # create schema + seed if needed (fails loudly at startup)

    source = create_market_data_source(price_cache, settings)
    subs = TickerSubscriptions(source, price_cache)
    await subs.start(
        watchlist=db.watchlist_tickers(),   # ["AAPL", "GOOGL", ...]
        positions=db.position_tickers(),    # tickers with quantity > 0
    )

    app.state.price_cache = price_cache
    app.state.market_source = source
    app.state.subscriptions = subs
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(title="FinAlly", lifespan=lifespan)
app.include_router(create_stream_router(price_cache, interval=settings.sse_interval))
# ... other /api routers, then the static-files mount LAST so /api/* never falls through
```

`price_cache` exists at import time, so the SSE router is registered once, outside the lifespan. Including routers inside the lifespan is fragile.

Dependency helpers (`backend/app/deps.py`):

```python
from fastapi import Request

from app.market import MarketDataSource, PriceCache, TickerSubscriptions


def get_price_cache(request: Request) -> PriceCache:
    return request.app.state.price_cache


def get_market_source(request: Request) -> MarketDataSource:
    return request.app.state.market_source


def get_subscriptions(request: Request) -> TickerSubscriptions:
    return request.app.state.subscriptions
```

### 11.2 Watchlist routes

```python
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from app import db
from app.deps import get_price_cache, get_subscriptions
from app.market import InvalidTickerError, PriceCache, TickerSubscriptions, normalize_ticker

router = APIRouter(prefix="/api/watchlist", tags=["watchlist"])


class WatchlistAdd(BaseModel):
    ticker: str


def _row(ticker: str, cache: PriceCache) -> dict:
    u = cache.get(ticker)
    return {"ticker": ticker, **(u.to_dict() if u else {"price": None})}


@router.get("")
async def list_watchlist(cache: PriceCache = Depends(get_price_cache)):
    return {"tickers": [_row(t, cache) for t in db.watchlist_tickers()]}


@router.post("", status_code=201)
async def add_to_watchlist(
    body: WatchlistAdd,
    cache: PriceCache = Depends(get_price_cache),
    subs: TickerSubscriptions = Depends(get_subscriptions),
):
    try:
        ticker = normalize_ticker(body.ticker)
    except InvalidTickerError as e:
        raise HTTPException(400, detail=str(e))
    db.add_watchlist(ticker)              # INSERT ... ON CONFLICT DO NOTHING
    await subs.add(ticker, "watchlist")
    return _row(ticker, cache)


@router.delete("/{ticker}")
async def remove_from_watchlist(
    ticker: str, subs: TickerSubscriptions = Depends(get_subscriptions)
):
    try:
        ticker = normalize_ticker(ticker)
    except InvalidTickerError as e:
        raise HTTPException(400, detail=str(e))
    if not db.remove_watchlist(ticker):
        raise HTTPException(404, detail=f"{ticker} is not on the watchlist")
    await subs.discard(ticker, "watchlist")  # price kept if a position is open
    return {"ticker": ticker, "removed": True}
```

Response example, `POST /api/watchlist {"ticker": "pypl"}`:

```json
{"ticker": "PYPL", "price": 187.33, "previous_price": 187.33, "timestamp": 1765900000.5,
 "change": 0.0, "change_percent": 0.0, "direction": "flat",
 "session_open": 187.33, "session_change": 0.0, "session_change_percent": 0.0}
```

### 11.3 Trade execution: getting the fill price

The trade service owns the whole sequence, so the ticker never drops out of the source between the fill and the position update:

```python
async def execute_market_order(
    ticker: str, side: str, quantity: float, subs: TickerSubscriptions
) -> dict:
    await subs.add(ticker, "pending_trade")          # start tracking if needed
    try:
        price = await subs.wait_for_price(ticker, timeout=5.0)
        if price is None:
            raise HTTPException(400, detail=f"No price available for {ticker}")
        result = db.execute_trade(ticker, side, quantity, price)  # one SQLite transaction
        if result["new_quantity"] > 0:
            await subs.add(ticker, "position")
        else:
            await subs.discard(ticker, "position")   # position closed
        return result
    finally:
        await subs.discard(ticker, "pending_trade")
```

Manual trades (`POST /api/portfolio/trade`) and AI trades from chat both call this function, so they get the same validation and the same tracking behaviour.

### 11.4 Portfolio valuation

```python
def portfolio_value(cash: float, positions: list[dict], cache: PriceCache) -> dict:
    rows, total = [], cash
    for p in positions:
        price = cache.get_price(p["ticker"]) or p["avg_cost"]   # fallback: never 0
        value = p["quantity"] * price
        pnl = (price - p["avg_cost"]) * p["quantity"]
        rows.append({
            **p,
            "current_price": price,
            "market_value": round(value, 2),
            "unrealized_pnl": round(pnl, 2),
            "pnl_percent": round((price / p["avg_cost"] - 1) * 100, 2) if p["avg_cost"] else 0.0,
        })
        total += value
    return {"cash_balance": round(cash, 2), "total_value": round(total, 2), "positions": rows}
```

Because held tickers are always tracked, the `avg_cost` fallback only matters in the first moments after a restart with Massive before the first poll returns.

### 11.5 Chat context

The LLM prompt reads the same cache:

```python
def market_context(cache: PriceCache, tickers: list[str]) -> str:
    lines = []
    for t in tickers:
        u = cache.get(t)
        if u:
            lines.append(f"{t}: ${u.price:.2f} ({u.session_change_percent:+.2f}% today)")
    return "\n".join(lines)
```

### 11.6 Health endpoint

```python
@app.get("/api/health")
async def health(request: Request):
    src = request.app.state.market_source
    return {"status": "ok", "market_source": src.name, "tickers": len(price_cache)}
```

`market_source` is `"simulator"`, `"massive (snapshot)"` or `"massive (eod)"`, which is handy for confirming which mode a deployment is in.

---

## 12. Frontend contract

The frontend uses only `EventSource` and the shape in §9.

```ts
export interface PriceTick {
  ticker: string;
  price: number;
  previous_price: number;
  timestamp: number;            // Unix seconds
  change: number;
  change_percent: number;       // tick-to-tick, percent units
  direction: "up" | "down" | "flat";
  session_open: number | null;
  session_change: number;
  session_change_percent: number; // "daily change %"
}

export type PriceSnapshot = Record<string, PriceTick>;

export function connectPrices(
  onSnapshot: (s: PriceSnapshot) => void,
  onStatus: (s: "connected" | "reconnecting" | "disconnected") => void,
): () => void {
  const es = new EventSource("/api/stream/prices");
  es.onopen = () => onStatus("connected");
  es.onmessage = (e) => onSnapshot(JSON.parse(e.data) as PriceSnapshot);
  es.onerror = () =>
    onStatus(es.readyState === EventSource.CLOSED ? "disconnected" : "reconnecting");
  return () => es.close();
}
```

Frontend rules:
- **Flash:** compare `price` with the last price the component rendered for that ticker, not with `direction`. With Massive the same snapshot can repeat after a reconnect.
- **Sparklines and the main chart:** append `(timestamp, price)` only when `timestamp` is newer than the last point for that ticker. That drops duplicates after reconnects and repeated Massive values.
- **Removed tickers:** a ticker missing from a snapshot has been removed; drop it from the grid.
- **Header total value:** recompute on each snapshot from cached positions × `price` plus cash (PLAN §13.2 #10).

---

## 13. Testing

Tests live in `backend/tests/market/`. Run them with `uv run --extra dev pytest -v`. The existing 73 tests should keep passing; `test_massive.py` fixtures switch from `MagicMock` snapshots to real SDK objects.

### 13.1 Interface conformance (both sources, one test)

```python
# tests/market/test_conformance.py
from unittest.mock import MagicMock

import pytest
from massive.rest.models import TickerSnapshot

from app.market import PriceCache
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource


def _snap(ticker: str, price: float) -> TickerSnapshot:
    return TickerSnapshot.from_dict({
        "ticker": ticker,
        "lastTrade": {"p": price, "t": 1_765_900_000_000_000_000},
        "prevDay": {"c": price - 1},
    })


def _fake_client():
    client = MagicMock()
    client.get_snapshot_all.side_effect = lambda market_type, tickers: [
        _snap(t, 100.0 + i) for i, t in enumerate(tickers)
    ]
    return client


@pytest.fixture(params=["simulator", "massive"])
def source_and_cache(request):
    cache = PriceCache()
    if request.param == "simulator":
        src = SimulatorDataSource(cache, update_interval=0.05, seed=1)
    else:
        src = MassiveDataSource("k", cache, poll_interval=60, min_poll_gap=0, client=_fake_client())
    return src, cache


async def test_lifecycle(source_and_cache):
    src, cache = source_and_cache
    await src.start(["AAPL", "MSFT"])
    assert set(cache.get_all()) == {"AAPL", "MSFT"}          # populated before start() returns

    await src.add_ticker("PYPL")
    await src.add_ticker("PYPL")                              # idempotent
    assert src.get_tickers().count("PYPL") == 1

    await src.remove_ticker("MSFT")
    assert "MSFT" not in src.get_tickers() and "MSFT" not in cache

    await src.stop()
    await src.stop()                                          # idempotent
```

### 13.2 Massive parsing against real SDK objects

```python
# tests/market/test_massive_parse.py
from massive.rest.models import TickerSnapshot

from app.market.massive_client import parse_snapshot

T_NS = 1_605_192_894_630_916_600


def test_last_trade_used_and_nanoseconds_converted():
    q = parse_snapshot(TickerSnapshot.from_dict({
        "ticker": "AAPL", "lastTrade": {"p": 190.5, "t": T_NS},
        "day": {"c": 190.4}, "prevDay": {"c": 189.15},
    }))
    assert q.price == 190.5
    assert abs(q.timestamp - 1_605_192_894.63) < 0.01
    assert q.previous_close == 189.15


def test_falls_back_to_day_close_then_prev_close():
    q = parse_snapshot(TickerSnapshot.from_dict({"ticker": "X", "day": {"c": 12.3}, "updated": T_NS}))
    assert q.price == 12.3 and q.previous_close is None
    q = parse_snapshot(TickerSnapshot.from_dict({"ticker": "Y", "day": {"c": 0}, "prevDay": {"c": 9.9}}))
    assert q.price == 9.9


def test_no_price_returns_none():
    assert parse_snapshot(TickerSnapshot.from_dict({"ticker": "Z"})) is None
```

### 13.3 Massive behaviour: 403 fallback, 401, removal race

```python
# tests/market/test_massive_modes.py
from unittest.mock import MagicMock

from massive.exceptions import BadResponse

from app.market import PriceCache
from app.market.massive_client import MassiveDataSource, MassiveMode


def _bar(ticker, close):
    b = MagicMock()
    b.ticker, b.close = ticker, close
    return b


async def test_403_switches_to_eod():
    client = MagicMock()
    client.get_snapshot_all.side_effect = BadResponse(
        '{"status":"NOT_AUTHORIZED","message":"You are not entitled to this data."}'
    )
    client.get_grouped_daily_aggs.return_value = [_bar("AAPL", 191.2), _bar("MSFT", 415.0)]
    cache = PriceCache()
    src = MassiveDataSource("k", cache, client=client)

    await src.start(["AAPL"])
    assert src._mode == MassiveMode.EOD
    assert cache.get_price("AAPL") == 191.2

    await src.add_ticker("MSFT")                 # served from stored closes, no request
    assert cache.get_price("MSFT") == 415.0
    await src.stop()


async def test_401_stays_in_snapshot_mode_and_does_not_crash():
    client = MagicMock()
    client.get_snapshot_all.side_effect = BadResponse('{"status":"ERROR","error":"Unknown API Key"}')
    src = MassiveDataSource("bad", PriceCache(), client=client)
    await src.start(["AAPL"])
    assert src._mode == MassiveMode.SNAPSHOT
    await src.stop()
```

### 13.4 Simulator statistics (deterministic)

```python
# tests/market/test_simulator_stats.py
import numpy as np

from app.market.seed_prices import SEED_PRICES
from app.market.simulator import GBMSimulator


def test_correlation_and_volatility_match_parameters():
    # Daily dt for a strong signal; read the unrounded internal prices.
    sim = GBMSimulator(["AAPL", "MSFT"], dt=1 / 252, event_probability=0.0, seed=7)
    path = []
    for _ in range(5_000):
        sim.step()
        path.append([sim.get_price("AAPL"), sim.get_price("MSFT")])
    path = np.array(path)
    r = np.diff(np.log(path), axis=0)
    assert (path > 0).all()
    assert abs(np.corrcoef(r.T)[0, 1] - 0.6) < 0.05        # tech-tech rho
    assert abs(r[:, 0].std() - 0.22 * np.sqrt(1 / 252)) < 0.002  # AAPL sigma


def test_same_seed_same_path():
    a, b = GBMSimulator(["AAPL", "PYPL"], seed=3), GBMSimulator(["AAPL", "PYPL"], seed=3)
    assert [a.step() for _ in range(50)] == [b.step() for _ in range(50)]


def test_full_default_set_and_many_unknowns_factor_cleanly():
    sim = GBMSimulator(list(SEED_PRICES) + [f"ZZ{i}" for i in range(30)])
    assert len(sim.step()) == 40
```

(The statistics test uses a daily `dt` so that 5,000 steps give a strong signal; the model behaves the same at any `dt`.)

### 13.5 Cache and subscriptions

```python
# tests/market/test_subscriptions.py
from app.market import PriceCache, TickerSubscriptions
from app.market.simulator import SimulatorDataSource


async def test_held_ticker_survives_watchlist_removal():
    cache = PriceCache()
    src = SimulatorDataSource(cache, seed=1)
    subs = TickerSubscriptions(src, cache)
    await subs.start(watchlist=["AAPL", "TSLA"], positions=["TSLA"])

    await subs.discard("TSLA", "watchlist")
    assert "TSLA" in cache                       # still held → still priced
    await subs.discard("TSLA", "position")
    assert "TSLA" not in cache                   # no reason left → removed

    await subs.add("PYPL", "pending_trade")
    assert await subs.wait_for_price("PYPL") is not None
    await src.stop()


def test_cache_remove_bumps_version_and_session_open_carries():
    cache = PriceCache()
    cache.update("AAPL", 100.0)
    u = cache.update("AAPL", 101.0)
    assert u.session_open == 100.0 and u.session_change_percent == 1.0
    v = cache.version
    cache.remove("AAPL")
    assert cache.version == v + 1
    cache.update("X", 5.0, timestamp=0.0)
    assert cache.get("X").timestamp == 0.0
```

### 13.6 SSE generator (no server needed)

```python
# tests/market/test_stream.py
import json

from app.market import PriceCache
from app.market.stream import create_stream_router, price_event_stream


class FakeRequest:
    def __init__(self, polls_before_disconnect: int):
        self.n = polls_before_disconnect

    async def is_disconnected(self) -> bool:
        self.n -= 1
        return self.n < 0


async def test_emits_retry_then_snapshot_then_only_on_change():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    frames = [f async for f in price_event_stream(cache, FakeRequest(3), interval=0)]
    assert frames[0] == "retry: 1000\n\n"
    data_frames = [f for f in frames if "data:" in f]
    assert len(data_frames) == 1                          # version unchanged afterwards
    payload = json.loads(data_frames[0].split("data: ", 1)[1])
    assert payload["AAPL"]["price"] == 190.0
    assert payload["AAPL"]["session_open"] == 190.0


def test_router_factory_is_independent():
    a, b = create_stream_router(PriceCache()), create_stream_router(PriceCache())
    assert len(a.routes) == 1 and len(b.routes) == 1
```

### 13.7 Manual check

```bash
cd backend && uv run market_data_demo.py
```

Then with the app running:

```bash
curl -N http://localhost:8000/api/stream/prices
```

---

## 14. Error handling and edge cases

| Situation | Behaviour |
|---|---|
| Empty watchlist and no positions at startup | The source starts with no tickers. SSE sends `data: {}` once, then keep-alives. Adding a ticker starts its feed. |
| Simulator step raises | Logged with traceback; the next tick runs normally. |
| Massive network error / 5xx / 429 | SDK retries; if it still fails, logged and retried next cycle. The cache keeps last-known prices, so SSE keeps streaming (stale is better than empty). |
| Massive 401 (bad key) | Logged as error each cycle. No prices until the key is fixed and the app restarted. `/api/health` still reports `massive (snapshot)`. |
| Massive 403 (plan lacks snapshots) | Automatic switch to EOD mode: static last closes, refreshed hourly (§7.4). |
| Unknown symbol, Massive | No snapshot comes back; logged as a warning. `wait_for_price` times out and the trade returns 400 `No price available for XYZ`. The watchlist row shows `price: null`. |
| Unknown symbol, simulator | Gets a generated price in $50–300. The format check (§4) stops obvious typos. |
| Ticker removed while a Massive request is in flight | Result is dropped (only tracked tickers are written). |
| Trade on a ticker not tracked yet | `pending_trade` subscription → price → fill → `position` subscription. |
| Process restart (simulator) | Prices restart from seeds; P&L may jump. Documented, acceptable. |
| Two SSE clients | Each runs its own generator over the same cache; there is no per-client state in the market layer. |
| Client disconnects | `is_disconnected()` ends the generator within one interval; server shutdown cancels it. |

---

## 15. Implementation checklist

In order. Each step leaves the test suite green.

1. `models.py`: add `session_open`, `session_change`, `session_change_percent`; extend `to_dict()`.
2. `cache.py`: `session_open` param and carry-forward; `timestamp is None`; `remove()` bumps version; `version` under lock.
3. `tickers.py`: `normalize_ticker`, `InvalidTickerError` + tests.
4. `seed_prices.py`: add `UNKNOWN_SEED_RANGE`, `EVENT_PROBABILITY`, `EVENT_MAGNITUDE`.
5. `simulator.py`: seedable RNGs, vectorised step, `seed_price()`, `name`, seed `session_open`.
6. `massive_client.py`: `parse_snapshot()` (fixes the `sip_timestamp` bug), injectable client, wake-up event + `min_poll_gap`, removal race guard, `session_open` from `prevDay.c`, 403 → EOD fallback. Rewrite `test_massive.py` fixtures with `TickerSnapshot.from_dict`.
7. `config.py` + `factory.py`: `MarketSettings.from_env()`; factory takes optional settings.
8. `stream.py`: router per call, keep-alive, `id:`, empty snapshot, public `price_event_stream`.
9. `subscriptions.py`: `TickerSubscriptions` + tests.
10. `__init__.py`: export the new names. Update `backend/CLAUDE.md` and `MARKET_DATA_SUMMARY.md`.
11. PLAN.md: record the SSE payload (§9 table), the tracked-set rule (watchlist ∪ positions), the ticker format rule, and the new env vars, closing §13.2 items 4–7 and §13.1 item 1 for the stream.
