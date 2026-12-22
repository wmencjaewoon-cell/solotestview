"""Historical state for MarketDataWindow, kept separate from raw live events."""
import math

from historical_bootstrap import finite_number, seconds, utc_timestamp


class HistoricalWindowMixin:
    def _init_bootstrap_state(self):
        self._chart_candles = {}  # Read-only dashboard OHLCV; never used by strategy.
        self._candle_buckets = {}
        self._candle_prices = {}
        self._risk_candles = {}
        self._risk_trade_candles = {}
        self.last_ticker_at = None
        self.last_trade_at = None
        self._candle_coverage = None
        self._rest_trade_coverage = None
        self._trade_keys = {}
        self._latest_price_timestamp = float('-inf')
        self._live_connected_since = None
        self._live_active = False
        self._last_orderbook_timestamp = None
        self.bootstrap_started = False
        self.bootstrap_completed = False
        self.bootstrap_failed = False
        self.bootstrap_started_at = None
        self.bootstrap_completed_at = None
        self.bootstrap_error = None
        self.bootstrap_trade_count = 0
        self.duplicate_trade_count = 0

    def mark_bootstrap_started(self, now):
        with self._lock:
            self.bootstrap_started = True
            self.bootstrap_started_at = now
            self.bootstrap_failed = False
            self.bootstrap_completed = False
            self.bootstrap_completed_at = None
            self.bootstrap_error = None

    def mark_bootstrap_completed(self, now):
        with self._lock:
            self.bootstrap_completed = True
            self.bootstrap_failed = False
            self.bootstrap_completed_at = now

    def mark_bootstrap_failed(self, error, now):
        with self._lock:
            # A partly loaded bootstrap is not a successful historical source.
            # Roll it back without touching any live copies received meanwhile.
            for key, old in list(self._trade_keys.items()):
                if old['live']:
                    continue
                self._remove_trade_record(old)
                del self._trade_keys[key]
            self._chart_candles.clear()
            self._candle_buckets.clear()
            self._candle_prices.clear()
            self._risk_candles.clear()
            self._risk_trade_candles.clear()
            for record in self._trade_keys.values():
                self._record_risk_trade(record["price"], record["timestamp"])
            self._candle_coverage = None
            self._rest_trade_coverage = None
            self.bootstrap_trade_count = 0
            if self.price_history:
                timestamp, price = max(reversed(self.price_history), key=lambda item: item[0])
                self.latest_price, self._latest_price_timestamp = price, timestamp
            else:
                self.latest_price, self._latest_price_timestamp = 0.0, float('-inf')
            self.bootstrap_failed = True
            self.bootstrap_completed = False
            self.bootstrap_completed_at = None
            self.bootstrap_error = error

    def mark_live_connected(self, now):
        with self._lock:
            if not self._live_active:
                self._live_connected_since = seconds(now)
            self._live_active = True

    def mark_live_disconnected(self):
        with self._lock:
            self._live_active = False

    def _set_latest_price(self, price, timestamp):
        if timestamp >= self._latest_price_timestamp:
            self.latest_price = price
            self._latest_price_timestamp = timestamp

    def _record_trade(self, price, volume, timestamp, is_buy, sequential_id=None, live=True):
        """Caller holds _lock. A live duplicate replaces its historical copy."""
        key = ('id', str(sequential_id)) if sequential_id is not None else (
            'event', timestamp, price, volume, is_buy)
        old = self._trade_keys.get(key)
        if old is not None:
            self.duplicate_trade_count += 1
            if old['live'] or not live:
                return False
            self._remove_trade_record(old)
        self._trade_keys[key] = dict(timestamp=timestamp, price=price, volume=volume, is_buy=is_buy, live=live)
        self.price_history.append((timestamp, price))
        self.volume_history.append((timestamp, volume))
        self.trade_value_history.append((timestamp, price * volume))
        self.trade_history.append((timestamp, volume, is_buy))
        self._set_latest_price(price, timestamp)
        self._record_risk_trade(price, timestamp)
        return True

    def _remove_trade_record(self, old):
        for history, value in [
            (self.price_history, (old['timestamp'], old['price'])),
            (self.volume_history, (old['timestamp'], old['volume'])),
            (self.trade_value_history, (old['timestamp'], old['price'] * old['volume'])),
            (self.trade_history, (old['timestamp'], old['volume'], old['is_buy'])),
        ]:
            history.remove(value)

    def bootstrap_candles(self, rows, coverage_start, coverage_end):
        """Load only closed minute aggregates; never call add_trade here.

        Coverage is the successful API query range. Upbit omits no-trade
        minutes; such minutes have zero totals, not invented trade records.
        """
        start, end = seconds(coverage_start), seconds(coverage_end)
        if start % 60 or end % 60 or end <= start:
            raise ValueError('Candle coverage must use complete minute boundaries')
        buckets, prices, risk_candles, chart_candles = {}, {}, {}, {}
        for row in rows:
            if row.get('market', self.market) != self.market:
                raise ValueError('Candle market mismatch')
            minute = utc_timestamp(row['candle_date_time_utc'])
            if minute % 60:
                raise ValueError('Invalid minute candle boundary')
            if minute + 60 > end:
                continue  # The current partial candle must not unlock readiness.
            price = finite_number(row['trade_price'], positive=True)
            # REST timestamp is the candle's last update and can arrive after
            # its minute (observed +42ms). Anchor the completed aggregate at
            # its period end, not at that update time or a fabricated trade.
            seconds(row['timestamp'])  # Validate/normalize the wire timestamp.
            timestamp = minute + 60
            volume = finite_number(row['candle_acc_trade_volume'])
            value = finite_number(row['candle_acc_trade_price'])
            prices[timestamp] = price
            high, low = row.get('high_price'), row.get('low_price')
            if (isinstance(high, (int, float)) and isinstance(low, (int, float)) and
                    math.isfinite(high) and math.isfinite(low) and 0 < low <= price <= high):
                risk_candles[minute] = dict(end=timestamp, high=high, low=low, close=price,
                                            source='historical_minute_candle')
            opening = row.get('opening_price')
            if (isinstance(opening, (int, float)) and math.isfinite(opening)
                    and minute in risk_candles and low <= opening <= high
                    and start <= minute < end):
                chart_candles[minute] = dict(time=minute, open=opening, high=high,
                    low=low, close=price, volume=volume, partial=False,
                    source='historical_minute_candle')
            if start <= minute < end:
                buckets[minute] = (volume, value)
        with self._lock:
            self._chart_candles.update(chart_candles)
            self._candle_buckets.update(buckets)
            self._candle_prices.update(prices)
            self._risk_candles.update(risk_candles)
            self._candle_coverage = (start, end)
            if prices:
                timestamp = max(prices)
                if timestamp > self._latest_price_timestamp:
                    self._set_latest_price(prices[timestamp], timestamp)

    def bootstrap_trades(self, rows, coverage_start=None, coverage_end=None):
        records = []
        for row in rows:
            if row.get('market', self.market) != self.market:
                raise ValueError('Trade market mismatch')
            side = row['ask_bid']
            if side not in ('ASK', 'BID'):
                raise ValueError('Expected ASK or BID trade side')
            records.append((finite_number(row['trade_price'], positive=True),
                            finite_number(row['trade_volume']), seconds(row['timestamp']),
                            side == 'BID', row.get('sequential_id')))
        coverage = None
        if coverage_start is not None and coverage_end is not None:
            coverage = (seconds(coverage_start), seconds(coverage_end))
            if coverage[0] > coverage[1]:
                raise ValueError('Invalid trade query coverage')
        with self._lock:
            for record in sorted(records, key=lambda item: item[2]):
                if self._record_trade(*record, live=False):
                    self.bootstrap_trade_count += 1
            for history in [self.price_history, self.volume_history, self.trade_value_history, self.trade_history]:
                history.sort(key=lambda item: item[0])
            if coverage:
                self._rest_trade_coverage = coverage

    def _raw_interval(self, now):
        """Known complete REST range, extended only by a connected live stream."""
        historical = self._rest_trade_coverage
        if self._live_active and self._live_connected_since is not None:
            start = self._live_connected_since
            if historical and historical[1] >= start:
                start = min(start, historical[0])
            return (start, now)
        return historical

    def _bootstrap_features(self, features, now):
        """Called under the window lock, after ordinary V2 feature calculation."""
        raw = self._raw_interval(now)
        for label, length in [('1m', 60), ('5m', 300)]:
            features[f'volume_window_basis_{label}'] = 'rolling_trades'
            features[f'volume_window_end_{label}'] = now
            if self._candle_coverage is None:
                continue
            if raw and raw[0] <= now - 2 * length and raw[1] >= now:
                # All required individual trades are present: retain exact V2 rolling sums.
                features[f'ready_ratio_{label}'] = True
            else:
                end = math.floor(now / 60) * 60
                start = end - 2 * length
                sums = {'recent': [0.0, 0.0], 'previous': [0.0, 0.0]}
                complete = True
                candle_start, candle_end = self._candle_coverage
                for minute in range(int(start), int(end), 60):
                    part = 'recent' if minute >= end - length else 'previous'
                    # A fully observed live/REST minute supersedes its candle.
                    if raw and raw[0] <= minute and raw[1] >= minute + 60:
                        volume = sum(v for ts, v in self.volume_history if minute <= ts < minute + 60)
                        value = sum(v for ts, v in self.trade_value_history if minute <= ts < minute + 60)
                    elif candle_start <= minute and minute + 60 <= candle_end:
                        volume, value = self._candle_buckets.get(minute, (0.0, 0.0))
                    else:
                        complete = False
                        break
                    sums[part][0] += volume
                    sums[part][1] += value
                features[f'volume_window_basis_{label}'] = 'closed_minutes'
                features[f'volume_window_end_{label}'] = end
                features[f'ready_ratio_{label}'] = complete
                for index, name in enumerate(['volume', 'trade_value']):
                    features[f'{name}_{label}'] = sums['recent'][index] if complete else None
                    features[f'previous_{name}_{label}'] = sums['previous'][index] if complete else None
            for name in ['volume', 'trade_value']:
                recent = features[f'{name}_{label}']
                previous = features[f'previous_{name}_{label}']
                features[f'{name}_ratio_{label}'] = (
                    recent / previous if features[f'ready_ratio_{label}'] and previous and previous > 0 else None)
        features.update(
            last_ticker_at=self.last_ticker_at,
            last_trade_at=self.last_trade_at,
            last_orderbook_at=self._last_orderbook_timestamp,
            bootstrap_started=self.bootstrap_started,
            bootstrap_completed=self.bootstrap_completed,
            bootstrap_failed=self.bootstrap_failed,
            bootstrap_age_seconds=max(0.0, now - self.bootstrap_completed_at) if self.bootstrap_completed_at else None,
            bootstrap_error=self.bootstrap_error,
            bootstrap_trade_count=self.bootstrap_trade_count,
            duplicate_trade_count=self.duplicate_trade_count,
            ready_trade_pressure=bool(raw and raw[0] <= now - 60 and raw[1] >= now),
            ready_orderbook=(self._last_orderbook_timestamp is not None and
                             features['spread'] is not None and features['orderbook_imbalance'] is not None),
        )

    def _record_risk_trade(self, price, timestamp):
        """Called under the window lock, only for a deduplicated actual trade."""
        if not (math.isfinite(price) and price > 0 and math.isfinite(timestamp)):
            return
        minute = math.floor(timestamp / 60) * 60
        candle = self._risk_trade_candles.get(minute)
        if candle is None:
            self._risk_trade_candles[minute] = dict(end=minute + 60, high=price, low=price,
                                                   close=price, last_at=timestamp, source='observed_trades')
        else:
            candle['high'] = max(candle['high'], price)
            candle['low'] = min(candle['low'], price)
            if timestamp >= candle['last_at']:
                candle.update(close=price, last_at=timestamp)
        if len(self._risk_trade_candles) > 61:
            cutoff = max(self._risk_trade_candles) - 3600
            self._risk_trade_candles = {k: v for k, v in self._risk_trade_candles.items() if k >= cutoff}

    def get_risk_candles(self, now):
        # Copy small bounded OHLC state; risk calculation takes place outside this lock.
        with self._lock:
            candles = {k: dict(v) for k, v in self._risk_candles.items()}
            raw = self._raw_interval(now)
            if raw:
                for minute, candle in self._risk_trade_candles.items():
                    if raw[0] <= minute and minute + 60 <= min(now, raw[1]):
                        candles[minute] = dict(candle)
        return sorted((v for v in candles.values() if v['end'] <= now), key=lambda v: v['end'])[-30:]
