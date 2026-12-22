# V2.5 historical bootstrap

`v1_backend_final.py` starts the KRW market manager, Scanner and WebSockets,
then starts the bounded bootstrap worker pool without waiting for REST work.
BTC, ETH and XRP are submitted first. No order or signal functionality is added.

## Data and time semantics

- Closed one-minute candles provide at least 12 minutes of known bucket coverage,
  actual candle volume/value and price anchors at the completed minute's end.
  REST candle `timestamp` is an update timestamp and can lie just after its
  minute; a live response observed +42ms. It is not treated as a synthetic trade.
  Candle aggregates never enter raw trade/frequency/pressure lists.
- Recent trades are paginated by the returned cursor until at least the last
  60 seconds are covered, or the configured page bound is reached. UTC midnight
  pagination explicitly queries the previous day when needed.
- `sequential_id` is a uniqueness key, not a sorting key. Execution timestamps
  determine time order: REST `timestamp`, WebSocket `trade_timestamp`, normalized
  to seconds. Without an ID the fallback key uses timestamp/price/volume/side.
- Duplicate historical trades are ignored; a live copy replaces its historical
  copy. Historical loading does not reset or overwrite a newer live price/book.
- BID means buy initiated and ASK means sell initiated.

One-minute candles cannot reveal the distribution of trades inside a minute.
During bootstrap, volume/value windows therefore use complete UTC minute buckets,
not an invented proportional split. `volume_window_basis_1m/5m=closed_minutes`
and `volume_window_end_1m/5m` expose this boundary through scanner APIs. For example,
at 12:10:30, the initial 1m ratio compares [12:09,12:10) with [12:08,12:09).

For each minute, use either its complete individual trades or its candle aggregate,
never both. Once REST plus continuously connected WebSocket coverage spans a full
120/600 seconds, that horizon switches to the original exact rolling trade window
(`rolling_trades`). Connection gaps do not extend complete coverage. Missing
handoff minutes keep ratios unavailable. A zero previous denominator remains null.
Raw token quantities remain excluded from cross-market scoring; weights are unchanged.

Readiness means usable coverage, not message count. `ready_trade_pressure` requires
a complete observed minute; paginated trade history can be partial when the page
bound is reached, so inspect this flag before treating pressure as complete.
`ready_orderbook` requires an actual live orderbook with valid spread and imbalance.

Each market exposes bootstrap_started/completed/failed, age_seconds since completion,
and an error if failed. Partial historical loading is rolled back on failure,
preserving all live copies and resuming live-only warm-up.
`/api/system/status` exposes aggregate progress, runtime,
REST requests, 429s and retries. A failed market keeps receiving live data.

## Configuration and retry policy

| Environment variable | Default |
|---|---:|
| BOOTSTRAP_WORKERS | 8 |
| BOOTSTRAP_REQUESTS_PER_SECOND | 8 per group |
| BOOTSTRAP_REQUEST_RETRIES | 3 |
| BOOTSTRAP_TIMEOUT | 10 seconds |
| BOOTSTRAP_TRADE_PAGES | 8 (500 trades/page) |
| BOOTSTRAP_HISTORY_SECONDS | 720 |

The official candle and trade groups each permit at most 10 requests/second/IP.
All workers share one limiter per group; setting a rate above 10 is rejected.
`Remaining-Req: sec=0` defers the group's next requests. 429, timeout, connection
errors and 5xx responses retry with bounded exponential backoff and jitter;
429 also respects Retry-After. HTTP 418 stops bootstrap REST activity while
the WebSocket service continues. Other processes using the same public IP share
the exchange's limit and are not coordinated by this process-local limiter.

Official sources checked 2026-09-21:

- https://docs.upbit.com/kr/kr/reference/rate-limits
- https://docs.upbit.com/kr/reference/list-candles-minutes
- https://docs.upbit.com/kr/reference/list-pair-trades
- https://docs.upbit.com/kr/reference/websocket-trade

## Verification

Run `python -m py_compile v1_backend_final.py`, then `python -m pytest -q`.
`test_historical_bootstrap.py` permanently covers merge, time windows, readiness,
failure isolation, pagination, rate limits and retry behavior with offline inputs.
Existing live parser regression now asserts the documented trade execution
timestamp instead of the message-generation timestamp.
