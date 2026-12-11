# Review of `planning/PLAN.md`

**Reviewed:** 2026-12-09  
**Scope:** Buildability, consistency, and decisions needed before the remaining application is implemented.

## Overall assessment

The plan gives a clear product direction and the market-data component is already implemented. The main remaining risk is that several important behaviors are described in prose but not fixed as contracts. The open questions in Section 13 correctly identify many of these; they should be resolved in the plan before frontend and backend work proceeds in parallel. In addition, the items below need attention.

## High-priority findings

### 1. Publish API contracts before frontend/backend work splits

Section 8 names endpoints but leaves request validation, response shapes, numeric units, and errors open. This affects nearly every screen and makes independent implementation likely to diverge. Section 13.1 recognizes this, but the plan still does not contain the contracts.

**Recommendation:** Add representative JSON schemas/examples for every endpoint, including empty portfolio/history cases, trade success and failure, watchlist mutation, and chat action results. Specify whether prices and percentages are decimal numbers, and standardize errors (for example, FastAPI's `{"detail":"..."}` response). Treat the existing SSE shape as the contract: each event is a ticker-keyed object whose values include `ticker`, `price`, `previous_price`, `timestamp`, `change`, `change_percent`, and `direction`.

### 2. Define atomic trade and portfolio accounting rules

The plan says trades fill instantly and validates cash/shares, but it does not specify how concurrent manual and AI trades are serialized or how cash, positions, trade history, and snapshots stay consistent if a write fails. Floating-point SQLite `REAL` balances also invite rounding drift over repeated trades.

**Recommendation:** Require each trade to run in one SQLite transaction: read the latest price and state, validate, update cash/position, append the trade, and record a snapshot. Serialize trade writes (or otherwise prevent two requests from spending the same cash/shares). Define currency rounding (for example, round cash to cents after each fill) and quantity precision. State whether a failed trade rolls back all writes and returns a 4xx response.

### 3. Resolve market-data ticker lifecycle with held positions

The implemented `MarketDataSource.remove_ticker()` also removes a ticker from `PriceCache` (see `backend/app/market/interface.py` and `planning/MARKET_DATA_SUMMARY.md`). The plan's SSE/cache description says the stream covers tickers known to the system, while watchlist removal can therefore erase the price needed to value a held position. Section 13.2 item 5 calls this out, but no choice has been adopted.

**Recommendation:** Track the union of watchlist tickers and held-position tickers as active market subscriptions. Removing a ticker from the watchlist must not remove its quote while the user still holds it; remove it from the source only when it is in neither set. Specify how the initial subscription is seeded and how updates are made when either set changes.

### 4. Define behavior for symbols without a usable quote

The plan allows arbitrary user-entered symbols and says Massive is selected when a key exists, but it does not define what happens when a symbol is invalid, unsupported by the provider, or has no current quote. A trade at a missing/stale price should not silently use an old value or invent a simulator price. The simulator's arbitrary-symbol behavior can also make typos look like valid assets.

**Recommendation:** Specify ticker normalization and validation, quote availability/freshness requirements for trades, and the response when a quote is unavailable. Define whether adding a symbol is checked against the selected provider before it appears in the watchlist. For simulator mode, either limit symbols to a documented supported universe or clearly label generated prices as simulated.

### 5. Constrain LLM actions and report per-action outcomes

The model's structured output is treated as executable instructions. The plan does not state limits on the number/size of actions, handling of unknown fields, or how a response represents partial success (for example, one trade succeeds and another fails). The mock mode also has no fixed contract. Because chat history and user text are untrusted input to the model, the system prompt alone is not a validation boundary.

**Recommendation:** Validate every action with application code independently of the model; cap action count and quantity, normalize symbols/sides, and reject malformed or out-of-schema output without executing it. Execute actions in a documented order and define whether each action is independent or the whole batch is atomic. Return explicit per-action success/error results. Make both action arrays required in the schema (possibly empty), and document deterministic mock cases. Keep the UI's simulated-trading context explicit.

### 6. Specify initialization, configuration, and static routing

The database paragraph says initialization occurs at startup *or* first request. Environment handling says the backend reads a root `.env` *or* receives it through Docker. These choices affect local development and container behavior. Static export also needs a concrete path/fallback rule so deep links do not return 404, and API/stream paths must never fall through to the frontend fallback.

**Recommendation:** Choose FastAPI lifespan startup initialization, define one `DB_PATH` setting with a local default and container override, and state how local `.env` loading works versus Docker `--env-file`. Specify static asset location and fallback behavior after API routes are mounted. Ensure startup fails visibly on an unusable database rather than deferring the error to the first browser request.

## Other decisions to settle

- **Portfolio history retention:** Define the query window and ordering for `/api/portfolio/history`; the 30-second cadence accumulates about 2,880 rows/day. A bounded default window (with an optional limit) is enough for the chart and avoids unbounded responses.
- **Snapshot semantics:** Clarify whether snapshots include cash plus marked-to-market positions, when a snapshot is taken after a trade, and what happens before the first market quote is available.
- **LLM availability:** `OPENROUTER_API_KEY` is marked required even though `LLM_MOCK=true` is described as supporting development without a key. Make it conditionally required or make chat return a clear unavailable response when absent.
- **Chart expectations:** Confirm that price charts and sparklines start empty on page load and accumulate only while connected. Clarify handling of SSE reconnects and duplicate/stale timestamps.
- **Runtime support:** Section 11 specifies Node 20, but Section 13.3 notes it reaches end of life in April 2026. Select a currently supported Node LTS image and record supported Python/SQLite versions.
- **Tests versus scope:** The testing section is extensive for a capstone. Keep tests tied to critical invariants (trade accounting, action validation, market-source behavior, and key E2E flows) and align the stated Playwright/container setup with the actual launch path.

## Suggested order of work

1. Resolve the Section 13 questions that affect shared behavior, especially API contracts, ticker lifecycle, trade rules, and error handling.
2. Update the plan with the contracts and accounting/action invariants above.
3. Build the backend endpoints against those contracts, then connect the frontend and document the Docker/local run path.

