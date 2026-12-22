# V3 Signal Engine — SIGNAL_ONLY

`v1_backend_final.py` remains the entry point. No credentials, private API,
orders, positions, paper trading, frontend or prediction model are involved.
Scanner weights and V2.5 REST bootstrap requests remain unchanged.

`SignalEngine` runs in its own thread every `SIGNAL_INTERVAL=1.0` seconds.
Only the current Scanner Top 20 are evaluated. Feature snapshots briefly lock
individual windows; scoring and risk calculation do not hold websocket locks.
Removed candidates become inactive HOLD, so an old BUY cannot survive removal.

## Direction and confidence

Direction is bounded to [-100,100] and has five components:

| Component | Maximum absolute weight | Calculation |
| --- | ---: | --- |
| Momentum | 35 | 0.6 tanh(change_1m/0.003) + 0.4 tanh(change_5m/0.01) |
| Trade pressure | 20 | 2 buy_trade_ratio - 1 |
| Orderbook | 15 | signed orderbook_imbalance |
| Activity confirmation | 20 | signed momentum × relative activity × trade frequency quality |
| Trend consistency | 10 | weaker of aligned 1m and 5m normalized momentum; otherwise zero |

Activity averages the four volume/trade-value ratios, each mapped from ratio
1..3 to strength 0..1. Trade frequency maps 0..60/minute to 0..1. Flat price
(within the configurable 0.0001 change deadband) adds no activity direction.
Missing/not-ready values add zero to the affected component. Raw token quantity
is not compared across assets. Scanner score never enters direction.

Confidence [0,100] combines readiness 20, Scanner score 10, liquidity quality 10,
spread quality 10, signed feature agreement 40, freshness 5, volatility quality 5.
Agreement is abs(sum)/sum(abs) for normalized 1m/5m momentum, pressure and book.
Exactly neutral observations count as consistent, but cannot create direction.
Liquidity quality reaches full weight at 100× the minimum. Confidence components
and directional components are included in every state for inspection.

All six readiness flags and finite essential features are required. Invalid price,
spread outside [0,0.02], liquidity below KRW 1 billion, incomplete/failed bootstrap,
errors or stale streams immediately force HOLD and report `blocked_reasons`.
Blocked confidence is capped at half the entry minimum. Event timestamps come
only from actual WS ticker/trade/orderbook messages; historical bootstrap and
feature reads cannot refresh them. Missing wire timestamps are rejected.
Default maximum ages: ticker 10s, trade 15s, orderbook 10s. Ages at the limit are
stale. Timestamps more than 1s in the future are blocked. API reads also invalidate
stale cached states or evaluations older than max(3×interval,3s).

## State and events

Defaults: BUY >=40, SELL <=-40, confidence >=60. Entry requires 3 consecutive
confirmations. BUY remains BUY down to +20; SELL remains SELL up to -20, with
maintenance confidence >=50. Other transitions also require confirmation and a
5s cooldown. Safety gates bypass both. A repeated same-state evaluation updates
the current state without creating an event. History holds the last 1,000
transitions; the lifetime event counter is separate. Runtime p95 uses the latest
3,600 runs; average uses all completed runs.

Every state/event has `mode=SIGNAL_ONLY`, `actionable=false`. SELL means bearish,
avoid new entry, or a future existing-position exit candidate; it never means a
short order. SELL has null stop/target and explicit exit-only semantics.

## Reference risk plan

A long reference uses 10 consecutive closed minute candles with valid high/low/
close. Historical OHLC is retained from the existing bootstrap response; complete
observed trade minutes supersede it. No extra REST requests are made. Current
partial minutes and intervals without known full coverage are excluded. The
mean high-low range gives stop distance = 1.5×mean range, reward = 2×distance.
Stop/target are null if history is insufficient, has gaps, has zero range, the
stop would be nonpositive, or its newest bar is >=180s old. These are informational
price levels, including on HOLD, not instructions or executions.

## Configuration and APIs

Every field of `SignalConfig` can be set through its same-named environment
variable. Invalid configuration fails at startup. Defaults and names are kept
in one place: `signal_engine.py`.

- GET `/api/signals`: active Scanner targets, sorted BUY, HOLD, SELL, then confidence
  descending, absolute direction descending, market ascending. Optional `?signal=BUY`.
- GET `/api/signals/history`: oldest-to-newest retained transitions. Registered
  before the dynamic market route.
- GET `/api/signals/{market}`: latest observed state; inactive candidates are
  explicitly inactive HOLD. Unseen markets return 404, uninitialized engine 503.
- GET `/api/system/status`: running/runs, average/p95 runtime, current BUY/HOLD/SELL
  counts, event/history counts, errors and last evaluation timestamp.

## Optional PostgreSQL correction

The previous synchronous `create_engine`/`sessionmaker` used the async-only
`postgresql+asyncpg` dialect. Its failed sync connect left an unawaited coroutine.
The optional sync path now uses `postgresql+psycopg` and SQLAlchemy `text('SELECT 1')`.
If psycopg or the database is absent, the existing optional-service catch disables
PostgreSQL; no async connection coroutine is created. No database dependency is
required for signals. See SQLAlchemy's official asyncpg and psycopg dialect docs:
https://docs.sqlalchemy.org/en/20/dialects/postgresql.html

## Permanent validation

`python -m py_compile v1_backend_final.py`

`python -m pytest -q`

`test_signal_engine.py` covers signed direction, synthetic A/B/C/D outcomes,
safety/readiness/freshness gates, confidence, persistence, hysteresis, cooldown,
transition-only bounded events, range plans, APIs, real window wiring, and
nonblocking WS updates during deliberately delayed signal calculation.
Synthetic tests are offline tests only. Live evidence comes from actual `main()`
and real HTTP, with observation wrappers forwarding every original call unchanged.
