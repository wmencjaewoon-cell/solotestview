"""Read-only dashboard projections over existing stores. No collectors or strategy."""
import math
import time

from fastapi import HTTPException, Query
from paper_trading import envelope


def candles_snapshot(window, interval=60, limit=300, now=None):
    now = time.time() if now is None else now
    # Copy under the same lock used by ingestion, then aggregate outside it.
    with window._lock:
        candles = {k: dict(v) for k, v in window._chart_candles.items()}
        records = [dict(v) for v in window._trade_keys.values()
                   if now - 3600 <= v['timestamp'] <= now]
        coverage = window._raw_interval(now)
        historical = window._candle_coverage
        updated = window._latest_price_timestamp
    observed = {}
    for record in sorted(records, key=lambda r: r['timestamp']):
        minute = math.floor(record['timestamp'] / 60) * 60
        price = record['price']
        row = observed.setdefault(minute, dict(time=minute, open=price, high=price,
            low=price, close=price, volume=0., source='observed_trades', partial=True))
        row.update(high=max(row['high'], price), low=min(row['low'], price), close=price)
        row['volume'] += record['volume']
    for minute, row in observed.items():
        complete = bool(coverage and coverage[0] <= minute and coverage[1] >= minute + 60)
        row['partial'] = not complete
        if complete or minute not in candles:
            candles[minute] = row
    def covered(start, end):
        # An omitted Upbit candle is a no-trade minute only inside known coverage.
        return bool((historical and historical[0] <= start and end <= historical[1])
                    or (coverage and coverage[0] <= start and end <= coverage[1]))
    result = {}
    for minute, row in sorted(candles.items()):
        bucket = int(minute // interval * interval)
        if bucket not in result:
            result[bucket] = {**row, 'time': bucket}
        else:
            target = result[bucket]
            target.update(high=max(target['high'], row['high']), low=min(target['low'], row['low']),
                          close=row['close'], volume=target['volume'] + row['volume'],
                          partial=target['partial'] or row['partial'], source='aggregated_existing_history')
    for bucket, row in result.items():
        row['partial'] = row['partial'] or any(not covered(m, m + 60)
            for m in range(bucket, bucket + interval, 60))
    return dict(market=window.market, timeframe='1m' if interval == 60 else '5m',
                candles=list(result.values())[-limit:], updated_at=updated if math.isfinite(updated) else None,
                history_scope='existing_bootstrap_and_observed_trades', server_time=now)


def dashboard_system(scanner, paper):
    latest = {'ticker': None, 'trade': None, 'orderbook': None}
    if scanner:
        with scanner._lock:
            windows = list(scanner.windows.values())
        for window in windows:
            with window._lock:
                for name, attr in [('ticker', 'last_ticker_at'), ('trade', 'last_trade_at'),
                                   ('orderbook', '_last_orderbook_timestamp')]:
                    value = getattr(window, attr, None)
                    if isinstance(value, (int, float)) and math.isfinite(value):
                        latest[name] = max(latest[name] or 0, value)
    status = paper.status() if paper else {}
    return dict(server_time=time.time(), feed_updated_at=latest,
                trading_mode=paper.config.TRADING_MODE if paper else 'SIGNAL_ONLY', real_order=False,
                scanner_running=bool(scanner and scanner._running),
                paper_running=status.get('running', False),
                **{key: status.get(key) for key in ['paper_run_count', 'paper_avg_runtime_ms',
                   'paper_p95_runtime_ms', 'paper_error_count']})


def register_dashboard_routes(app, scanner_reader, paper_reader):
    @app.get('/api/market/{market}/candles')
    def get_candles(market: str, timeframe: str = Query('1m', pattern='^(1m|5m)$'),
                    limit: int = Query(300, ge=1, le=500)):
        scanner = scanner_reader()
        if scanner is None:
            raise HTTPException(503, 'Scanner not initialized')
        with scanner._lock:
            window = scanner.windows.get(market)
        if window is None:
            raise HTTPException(404, 'Market history not available')
        return candles_snapshot(window, 60 if timeframe == '1m' else 300, limit)

    @app.get('/api/paper/equity')
    def get_equity(limit: int = Query(300, ge=2, le=500)):
        paper = paper_reader()
        if paper is None or paper.config.TRADING_MODE != 'PAPER':
            raise HTTPException(503, 'Paper engine is not enabled')
        with paper.store.lock:
            rows = [dict(row) for row in paper.store.equity_curve]
        count = len(rows)
        if count > limit:
            rows = [rows[round(i * (count - 1) / (limit - 1))] for i in range(limit)]
        return envelope(points=rows, retained_count=count, returned_count=len(rows),
                        updated_at=rows[-1]['timestamp'] if rows else None)
