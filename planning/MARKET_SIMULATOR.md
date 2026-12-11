# Market Simulator

How FinAlly makes realistic live prices when no `MASSIVE_API_KEY` is set. The simulator implements `MarketDataSource` (see `MARKET_INTERFACE.md`), so the rest of the app cannot tell it apart from real data. Code: `backend/app/market/simulator.py` and `seed_prices.py`.

## 1. Goals

- Prices that look real: they move continuously, never go negative, and each stock has its own volatility.
- Stocks move together where you would expect it (tech with tech).
- Occasional drama: sudden 2-5% jumps.
- Fast (a tick every 500 ms), in-process, no dependencies beyond `numpy`.
- Any ticker works, including ones added at runtime.

## 2. Model: Geometric Brownian Motion

Each tick, every price is multiplied by a log-normal factor:

```
S(t+dt) = S(t) * exp((mu - sigma^2 / 2) * dt + sigma * sqrt(dt) * Z)
```

| Symbol | Meaning |
|---|---|
| `mu` | annualised drift (expected return), e.g. 0.05 |
| `sigma` | annualised volatility, e.g. 0.22 |
| `dt` | tick length as a fraction of a trading year: `0.5 / (252 * 6.5 * 3600)` ≈ 8.5e-8 |
| `Z` | standard normal draw, correlated across tickers |

Why GBM: it is the standard model behind Black-Scholes. It keeps prices positive (an exponential factor), makes percentage moves independent of price level, and is one line of math. With a real-time `dt`, a stock with `sigma=0.22` moves about 0.006% per tick and around 1.4% over a simulated trading day, which looks believable on screen.

## 3. Correlated moves (Cholesky)

Independent draws would make every ticker wander alone. To correlate them:

1. Build an `n x n` correlation matrix `C` from sector rules.
2. Factor it once: `L = cholesky(C)`.
3. Each tick: `z = L @ standard_normal(n)`. The vector `z` now has correlation `C`.

Sector rules (`seed_prices.py`):

| Pair | rho |
|---|---|
| Both in tech (AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX) | 0.6 |
| Both in finance (JPM, V) | 0.5 |
| Any pair with TSLA | 0.3 |
| Cross-sector or unknown ticker | 0.3 |

Every off-diagonal entry is ≥ 0.3 and the in-group values are larger, so the matrix stays positive definite and Cholesky succeeds. `L` is rebuilt only when tickers are added or removed. That costs O(n³), which is trivial for n < 50.

## 4. Random events

After the GBM step, each ticker has probability `event_probability = 0.001` of a shock:

```python
if random.random() < event_prob:
    price *= 1 + random.uniform(0.02, 0.05) * random.choice([-1, 1])
```

With 10 tickers at 2 ticks/s, that is about one event every 50 s, enough to keep the heatmap and flash animations interesting.

## 5. Seed data and parameters

`seed_prices.py` holds plain dicts, so changing them needs no code change:

```python
SEED_PRICES   = {"AAPL": 190.0, "GOOGL": 175.0, "MSFT": 420.0, "AMZN": 185.0, "TSLA": 250.0,
                 "NVDA": 800.0, "META": 500.0, "JPM": 195.0, "V": 280.0, "NFLX": 600.0}
TICKER_PARAMS = {"AAPL": {"sigma": 0.22, "mu": 0.05}, "TSLA": {"sigma": 0.50, "mu": 0.03},
                 "NVDA": {"sigma": 0.40, "mu": 0.08}, "JPM": {"sigma": 0.18, "mu": 0.04}, ...}
DEFAULT_PARAMS = {"sigma": 0.25, "mu": 0.05}
```

A ticker that is not in the table (e.g. `PYPL` added via chat) starts at `random.uniform(50, 300)` with `DEFAULT_PARAMS` and cross-sector correlation.

## 6. Code structure

Two classes keep the pure math apart from the async plumbing:

```python
class GBMSimulator:
    """Pure, synchronous price model. No asyncio, no cache. Easy to unit-test."""
    def __init__(self, tickers: list[str], dt: float = DEFAULT_DT, event_probability: float = 0.001)
    def step(self) -> dict[str, float]          # advance one tick, return {ticker: price}
    def add_ticker(self, ticker: str) -> None   # rebuilds Cholesky
    def remove_ticker(self, ticker: str) -> None
    def get_price(self, ticker: str) -> float | None
    def get_tickers(self) -> list[str]


class SimulatorDataSource(MarketDataSource):
    """Adapter: runs GBMSimulator in an asyncio task and writes to PriceCache."""
    def __init__(self, price_cache: PriceCache, update_interval: float = 0.5, event_probability: float = 0.001)
    async def start(self, tickers)    # create sim, seed cache, launch _run_loop
    async def stop(self)              # cancel task
    async def add_ticker(self, t)     # sim.add_ticker + seed cache immediately
    async def remove_ticker(self, t)  # sim.remove_ticker + cache.remove
    def get_tickers(self)
```

Core loop:

```python
async def _run_loop(self) -> None:
    while True:
        try:
            for ticker, price in self._sim.step().items():
                self._cache.update(ticker=ticker, price=price)
        except Exception:
            logger.exception("Simulator step failed")
        await asyncio.sleep(self._interval)
```

Hot path for `step()`: one vectorised normal draw, one matrix-vector multiply, then a short Python loop. This takes microseconds for 10-50 tickers.

## 7. Behaviour worth knowing

- Prices restart from the seed values on every process start. The simulator keeps no state between runs. Positions are valued at the new prices, so P&L can jump after a restart. This is acceptable for a demo.
- `step()` rounds the returned price to 2 decimals, but the internal state keeps full precision, so rounding error does not build up.
- The simulator has no notion of market hours. It runs 24/7.
- "Daily change %" for simulated tickers should use the seed price (the first cached price) as the reference.

## 8. Testing

- `step()` returns a positive price for every ticker; prices change between steps.
- Statistical check: over many steps with `event_probability=0`, the sample correlation of log-returns for two tech tickers is about 0.6, and the sample standard deviation is about `sigma * sqrt(dt)`.
- With `event_probability=1`, every tick moves by 2-5% beyond GBM noise.
- Adding or removing tickers keeps the Cholesky factor valid (no `LinAlgError`) and preserves existing prices.
- An unknown ticker gets a price in [50, 300] and the default params.
- For determinism, seed `np.random` and `random` in tests.

A visual check: `cd backend && uv run market_data_demo.py` shows a live terminal dashboard.
