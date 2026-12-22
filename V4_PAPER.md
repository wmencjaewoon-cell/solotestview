# V4 Real-time Paper Trading

`v1_backend_final.py` starts the existing public-data pipeline plus `PaperEngine`.
`TRADING_MODE=PAPER` is the default; `SIGNAL_ONLY` disables paper processing.
All other modes, including LIVE, are rejected before services start. There is
no exchange order client, private endpoint, API key, balance lookup or real asset
access. Paper responses, orders, positions and trades identify `mode=PAPER` and
`real_order=false`. IDs start with `paper-order-`/`paper-trade-`.

## Simulation assumptions

Every `PaperConfig` field is configurable through the same-named environment
variable. Defaults are baseline simulation parameters, not optimized strategy
settings and not claims about current exchange fees:

- Initial cash: KRW 10,000,000.
- Configured simulation fee: 0.0005 on BOTH entry and exit.
- Simulated slippage: 5 bps beyond live best ask (BUY) or best bid (SELL).
- Immediate full fills; no depth, partial fills or queue position model. Using
  bid/ask incorporates the quoted spread without charging a second spread term.
- Interval 0.1s; position allocation 10%, total exposure 50%, at most 5 positions.
- Price-risk budget 0.5% of equity. With a valid stop, quantity is capped by
  equity×risk_fraction/(fill-stop). This price-risk estimate does not guarantee
  realized loss under gaps, fees or slippage. Missing/invalid stops use a smaller
  2% allocation. Post-fill equity is used to enforce allocation/exposure caps;
  fee-inclusive cash affordability also caps quantity. Simulation minimum KRW 5,000.
- BUY requires a confirmed transition, direction >=40 and confidence >=60.
  Current state must still be an active, unblocked BUY. Signal/event age <3s;
  ticker <10s, trade <15s, book <10s; spread <=2%; liquidity >=KRW 1 billion.
  Live V3 configuration and signal thresholds remain unchanged.
- Take-profit enabled. Trailing stop enabled, 2% below the highest observed price;
  it never falls and never weakens the fixed stop. Re-entry cooldown: 30s after exit.
- Daily loss 3%, drawdown 10%, consecutive losses 5 block new entries. Risk halts
  latch until paper reset, except the daily guard clears on a new Asia/Seoul day.
  The new day starts at the last known equity before applying its first update.
  `EXIT_ON_RISK_HALT=false` by default; when true, exits record `RISK_LIMIT`.

## Data flow and state

The existing SignalStore is read as a coherent snapshot. Its monotonically
increasing transition IDs are consumed once. Repeated BUY states never pyramid;
SELL without a position creates no order. Blocked entry transitions are consumed
and recorded, not retried every polling cycle. No held position is required to
remain in Scanner Top 20. All existing positions continue to receive price and
risk checks.

WS ticker/trade callbacks only publish held-market prices to a bounded queue
without taking the account lock. Paper processing drains it every 0.1s, preserving
transient stop touches. Latest price/time/book snapshots are O(1), without
recomputing Scanner or Signal features. Before-entry late ticks are ignored;
after-entry late ticks can trigger a fixed stop/target without moving the mark
backward. Trailing comparisons require chronological updates.

Exit reasons: `SIGNAL_SELL`, `STOP_LOSS`, `TAKE_PROFIT`, `TRAILING_STOP`,
`RISK_LIMIT`. Price-risk exits latch and retry when a fresh valid bid becomes
available. A stale orderbook never fills. A delayed SELL intent is canceled if
the current confirmed SELL disappears; stop/risk exits remain active. Queue
overflow or missing Signal history is visible and halts new entries. Engine
errors halt new entries while the background loop continues risk management.
Stopping the engine preserves positions and does not invent liquidation fills.

## Accounting and metrics

Entry cash debit = fill×quantity + entry fee. Exit cash credit = fill×quantity -
exit fee. `gross_pnl=(exit_fill-entry_fill)×quantity`; `net_pnl=gross_pnl-entry_fee-exit_fee`.
Slippage is already embedded in fills and is not subtracted again. Its separately
reported cost is sum(abs(fill-reference)×quantity), explicitly simulated.

Open net unrealized PnL = current market value - entry notional - paid entry fee.
It excludes a hypothetical exit fee that has not yet been charged. Thus:

`equity=cash+open market value`

`equity-initial_cash=realized_net_pnl+unrealized_net_pnl`

Net trade return % uses fee-inclusive entry cost as denominator. Win rate is
wins/closed trades (fraction); breakeven trades count in the denominator.
Average loss is negative. Profit factor = sum(positive NET trades)/abs(sum(negative
NET trades)); null if the denominator is zero. Expectancy KRW and % are the
arithmetic mean of closed-trade net PnL and net return %, respectively. Empty
trade statistics are null, not fabricated zero win rates or Infinity.

Drawdown is (equity-peak)/peak, a nonpositive fraction. Max drawdown is its largest
absolute magnitude, a nonnegative fraction. MFE/MAE are gross price excursions
relative to average entry fill, also fractions. Entries/exits, fees, profit/loss
sums, holding times, drawdown and consecutive losses are lifetime aggregates.
Orders, closed trades, blocked entry examples, runtime samples and equity curve
are bounded (default 2,000 each); eviction never resets lifetime metrics. Store
methods provide an in-memory persistence boundary for a future database adapter.
No database is required.

## API

All responses have top-level `mode=PAPER`, `real_order=false`, including disabled
and protected-reset responses.

- GET `/api/paper/account`
- GET `/api/paper/positions` (`positions` array)
- GET `/api/paper/trades` (`trades` array, retained closed trades)
- GET `/api/paper/orders` (`orders` array, retained simulated orders)
- GET `/api/paper/performance`
- GET `/api/paper/status` (lifetime counts, limits, blocked reasons, queue/error
  counts and runtime metrics; avg is lifetime, p95 is latest retained samples)
- POST `/api/paper/reset?confirm=RESET_PAPER`: disabled by default. Requires
  `PAPER_RESET_ENABLED=true` and explicit confirmation. Clears PAPER accounting,
  histories and pending price queue only. It advances the event cursor so old
  BUY events cannot replay. Scanner/Signal/WS and their histories are preserved.
  Enable only in a protected development environment; no production auth system
  is added in V4.

## Validation

`python -m py_compile v1_backend_final.py`

`python -m pytest -q`

Permanent `test_paper_trading.py` covers synthetic profitable/loss/target cases,
repeated BUY, no short selling, risk guards, sizing, fee/slippage accounting,
mark-to-market, bounded history, APIs/reset, stale data and nonblocking WS handoff.
Synthetic inputs are exclusively offline validation. Live validation calls the
real backend `main()`, actual Upbit public REST/WS and actual localhost HTTP for
at least 10 minutes with unchanged V3 parameters.
