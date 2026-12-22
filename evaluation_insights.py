"""V5.5.1 read-only evaluation. Returns are percentages; excess is percentage points."""
from collections import deque, defaultdict
from copy import deepcopy
import hashlib
import math
from statistics import median
import threading
import time

from evaluation_storage import STRATEGY_VERSION

HORIZONS = (1, 5, 15, 30, 60)

def valid(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)

def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:32]


class Means:
    def __init__(self):
        self.sums = defaultdict(float)
        self.samples = defaultdict(int)
        self.count = 0

    def add(self, key, value):
        if valid(value):
            self.sums[key] += value
            self.samples[key] += 1

    def mean(self, key):
        return self.sums[key] / self.samples[key] if self.samples[key] else None

    def opportunity(self, row):
        self.count += 1
        for key in ('scanner_rank', 'confidence', 'directional_score'):
            self.add(key, row.get(key))
        for h in HORIZONS:
            self.add(f'return_{h}m', row.get(f'return_{h}m'))
            for benchmark in ('krw_median', 'btc'):
                outcome = row.get('benchmarks', {}).get(benchmark, {}).get(f'{h}m') or {}
                # Paired means: never subtract means from different sets of observations.
                if all(valid(outcome.get(k)) for k in ('asset_forward_return', 'benchmark_forward_return', 'excess_forward_return')):
                    for key in ('asset_forward_return', 'benchmark_forward_return', 'excess_forward_return'):
                        self.add(f'{benchmark}_{h}m_{key}', outcome[key])

    def result(self):
        return dict(count=self.count,
            forward_return={f'return_{h}m': self.mean(f'return_{h}m') for h in HORIZONS},
            forward_samples={f'return_{h}m': self.samples[f'return_{h}m'] for h in HORIZONS},
            **{f'avg_{k}': self.mean(k) for k in ('scanner_rank', 'confidence', 'directional_score')},
            feature_samples={k: self.samples[k] for k in ('scanner_rank', 'confidence', 'directional_score')},
            benchmarks={b: {f'{h}m': {**{k: self.mean(f'{b}_{h}m_{k}') for k in
                ('asset_forward_return', 'benchmark_forward_return', 'excess_forward_return')},
                'samples': self.samples[f'{b}_{h}m_excess_forward_return']} for h in HORIZONS}
                for b in ('krw_median', 'btc')})


def episodes(rows, gap):
    """Stream groups from chronological raw opportunities; HOLD is not an opportunity.

    Opposite direction or a gap > policy seconds ends an episode. The first
    opportunity supplies outcomes, preventing repeated signals from inflating N.
    Raw records are never edited or deleted by this projection.
    """
    current = {}
    for row in rows:
        if row.get('signal') not in ('BUY', 'SELL'):
            continue
        key = (row['run_id'], row.get('strategy_version', STRATEGY_VERSION), row['market'])
        previous = current.get(key)
        if previous and row['signal'] == previous['signal'] and 0 <= row['timestamp'] - previous['last_at'] <= gap:
            previous['last_at'] = row['timestamp']
            previous['raw_opportunities'] += 1
            previous['entered_opportunities'] += int(bool(row.get('entered')))
        else:
            if previous:
                yield previous
            current[key] = dict(episode_id=digest(f'{key}:{gap}:{row["opportunity_id"]}'),
                run_id=row['run_id'], strategy_version=key[1], market=row['market'], signal=row['signal'],
                started_at=row['timestamp'], last_at=row['timestamp'], raw_opportunities=1,
                entered_opportunities=int(bool(row.get('entered'))), episode_gap_seconds=gap,
                representative_opportunity=deepcopy(row), mode='PAPER', real_order=False)
    yield from current.values()


class EvaluationInsights:
    def __init__(self, service, market_reader=None):
        self.service = service
        self.store = service.store
        self.market_reader = market_reader
        self.lock = threading.RLock()
        self.frames = deque(maxlen=16)
        self.baselines = {}  # At most one frame/second during the largest horizon.
        self.post_exits = {}
        self.cache = {}
        self.cache_lock = threading.Lock()
        known = set()
        for row in self.store.iter_records('post_exits'):
            known.add((row['run_id'], row['trade_id']))
            if row.get('tracking_status') == 'PENDING':
                row['tracking_status'] = 'INTERRUPTED'
                for h in HORIZONS:
                    if row.get(f'return_{h}m') is None:
                        row[f'outcome_{h}m_status'] = 'INTERRUPTED'
                self.store.put('post_exits', row['post_exit_id'], row, row['strategy_version'])
                self._drain_if_needed()
        for trade in self.store.iter_records('trades'):
            if trade.get('exit_reason') == 'STOP_LOSS' and (trade['run_id'], trade['trade_id']) not in known:
                self.on_stop_loss(trade, observed=False)
                self._drain_if_needed()

    def _drain_if_needed(self):
        if self.store.queue.qsize() > self.store.config.EVALUATION_QUEUE_SIZE // 2:
            self.store.flush()

    def capture_market(self, now):
        if not self.market_reader or not self.service.quote_reader:
            return
        with self.lock:
            if self.frames and now - self.frames[-1]['timestamp'] < .9:
                return
        markets = sorted({m for m in self.market_reader() if m.startswith('KRW-')})
        quotes = {}
        age = self.store.config.EVALUATION_BENCHMARK_MAX_QUOTE_AGE_SECONDS
        for market in markets:
            q = self.service.quote_reader(market) or {}
            price, at = q.get('price'), q.get('last_price_at')
            if valid(price) and price > 0 and valid(at) and 0 <= now - at <= age:
                quotes[market] = dict(price=price, timestamp=at)
        frame = dict(snapshot_id=digest(repr(now)), timestamp=now, universe_count=len(markets),
                     markets=markets, quotes=quotes)
        with self.lock:
            self.frames.append(frame)
            expired = [key for key, value in self.baselines.items() if now - value['timestamp'] > 3600 + 30]
            for key in expired:
                self.baselines.pop(key, None)

    def _frame_at(self, at):
        lag = self.store.config.EVALUATION_BENCHMARK_ALIGNMENT_SECONDS
        return next((f for f in reversed(self.frames) if 0 <= at - f['timestamp'] <= lag), None)

    def attach_benchmark(self, row):
        row['benchmark_baseline_id'] = None
        row['benchmarks'] = {b: {f'{h}m': None for h in HORIZONS} for b in ('krw_median', 'btc')}
        with self.lock:
            frame = self._frame_at(row['timestamp'])
            if frame is None:
                return
            key = digest(f"{row['run_id']}:{frame['snapshot_id']}")
            row['benchmark_baseline_id'] = key
            if key not in self.baselines:
                self.baselines[key] = frame
                self.store.put('benchmark_baselines', key, dict(frame, snapshot_id=key, run_id=row['run_id']))

    def benchmark_outcome(self, row, patch):
        with self.lock:
            base = self.baselines.get(row.get('benchmark_baseline_id'))
            if not base:
                return
            outcomes = deepcopy(row.get('benchmarks', {}))
            for h in HORIZONS:
                asset = patch.get(f'return_{h}m')
                end_at = patch.get(f'observed_at_{h}m')
                if not valid(asset) or not valid(end_at):
                    continue
                end = self._frame_at(end_at)
                if end is None:
                    continue
                paired = {m: (end['quotes'][m]['price'] / q['price'] - 1) * 100
                          for m, q in base['quotes'].items() if m in end['quotes']}
                coverage = len(paired) / base['universe_count'] if base['universe_count'] else 0.
                for benchmark in ('krw_median', 'btc'):
                    value = paired.get('KRW-BTC') if benchmark == 'btc' else (
                        median(paired.values()) if paired and coverage >= self.store.config.EVALUATION_BENCHMARK_MIN_COVERAGE else None)
                    outcomes.setdefault(benchmark, {})[f'{h}m'] = dict(
                        asset_forward_return=asset, benchmark_forward_return=value,
                        excess_forward_return=asset - value if value is not None else None,
                        reference_snapshot_at=base['timestamp'], observed_snapshot_at=end['timestamp'],
                        universe_count=base['universe_count'], matched_markets=len(paired), coverage=coverage,
                        alignment_seconds=self.store.config.EVALUATION_BENCHMARK_ALIGNMENT_SECONDS,
                        max_quote_age_seconds=self.store.config.EVALUATION_BENCHMARK_MAX_QUOTE_AGE_SECONDS)
            patch['benchmarks'] = outcomes

    def on_stop_loss(self, trade, observed=True):
        if trade.get('exit_reason') != 'STOP_LOSS':
            return
        run, trade_id = trade['run_id'], trade['trade_id']
        key = digest(f'{run}:{trade_id}')
        observed = observed and all(valid(trade.get(k)) and trade[k] > 0 for k in ('exit_time', 'exit_price', 'entry_price')) and bool(trade.get('market'))
        row = dict(post_exit_id=key, trade_id=trade_id, run_id=run, timestamp=trade.get('exit_time', trade.get('timestamp')),
            market=trade.get('market'), exit_price=trade.get('exit_price'), entry_price=trade.get('entry_price'),
            exit_reason='STOP_LOSS', tracking_status='PENDING' if observed else 'NOT_OBSERVED',
            post_exit_max_return=None, post_exit_min_return=None, extrema_observation_count=0,
            first_recovered_at=None, last_price_observed_at=None, coverage_complete=True if observed else False,
            sampling_seconds=1, recovery_definition='observed_price_at_least_entry_fill_within_horizon',
            source='live' if observed else 'historical_unobserved')
        for h in HORIZONS:
            row.update({f'return_{h}m': None, f'price_{h}m': None, f'observed_at_{h}m': None,
                        f'post_exit_max_return_{h}m': None, f'post_exit_min_return_{h}m': None,
                        f'outcome_{h}m_status': 'PENDING' if observed else 'NOT_OBSERVED'})
        for h in (5, 15, 30):
            row[f'stop_loss_recovered_{h}m'] = None
        with self.lock:
            if observed:
                if len(self.post_exits) < self.store.config.EVALUATION_MAX_ACTIVE_OPPORTUNITIES:
                    self.post_exits[key] = dict(row=row, last_poll=trade['exit_time'], last_saved=trade['exit_time'],
                        extrema={h: [None, None] for h in HORIZONS}, last_quote=trade['exit_time'])
                else:
                    row['tracking_status'] = 'CAPACITY_EXCEEDED'
                    self.store.dropped_records += 1
        self.store.put('post_exits', key, row, trade.get('strategy_version', STRATEGY_VERSION))

    def observe_post_exits(self, now):
        with self.lock:
            for key, tracking in list(self.post_exits.items()):
                row = tracking['row']; started = row['timestamp']
                gap = self.store.config.EVALUATION_POST_EXIT_MAX_OBSERVATION_GAP_SECONDS
                if now - tracking['last_poll'] > gap:
                    row['coverage_complete'] = False
                tracking['last_poll'] = now
                q = self.service.quote_reader(row['market']) or {}
                price, at = q.get('price'), q.get('last_price_at')
                new_quote = valid(price) and price > 0 and valid(at) and tracking['last_quote'] < at <= now
                if now - tracking['last_quote'] > gap:
                    row['coverage_complete'] = False
                if new_quote and at <= started + 3600:
                    change = (price / row['exit_price'] - 1) * 100
                    row['post_exit_max_return'] = max(row['post_exit_max_return'], change) if row['post_exit_max_return'] is not None else change
                    row['post_exit_min_return'] = min(row['post_exit_min_return'], change) if row['post_exit_min_return'] is not None else change
                    row['extrema_observation_count'] += 1
                    row['last_price_observed_at'] = at
                    if price >= row['entry_price'] and row['first_recovered_at'] is None:
                        row['first_recovered_at'] = at
                    for h in HORIZONS:
                        if at <= started + h * 60:
                            bounds = tracking['extrema'][h]
                            bounds[0] = max(bounds[0], change) if bounds[0] is not None else change
                            bounds[1] = min(bounds[1], change) if bounds[1] is not None else change
                if new_quote:
                    tracking['last_quote'] = at
                changed = False
                for h in HORIZONS:
                    target = started + h * 60
                    deadline = target + self.store.config.EVALUATION_FORWARD_MAX_DELAY_SECONDS
                    if now < target or row[f'outcome_{h}m_status'] != 'PENDING':
                        continue
                    if valid(price) and price > 0 and valid(at) and target <= at <= min(now, deadline):
                        row[f'return_{h}m'] = (price / row['exit_price'] - 1) * 100
                        row[f'price_{h}m'] = price
                        row[f'observed_at_{h}m'] = at
                        row[f'outcome_{h}m_status'] = 'COMPLETE'
                    elif now > deadline:
                        row[f'outcome_{h}m_status'] = 'MISSED'
                    else:
                        continue
                    row[f'post_exit_max_return_{h}m'], row[f'post_exit_min_return_{h}m'] = tracking['extrema'][h]
                    if h in (5, 15, 30):
                        recovered = row['first_recovered_at']
                        row[f'stop_loss_recovered_{h}m'] = True if recovered is not None and recovered <= target else (
                            False if row['coverage_complete'] and row[f'outcome_{h}m_status'] == 'COMPLETE' else None)
                    changed = True
                if all(row[f'outcome_{h}m_status'] != 'PENDING' for h in HORIZONS):
                    row['tracking_status'] = 'COMPLETE' if all(row[f'return_{h}m'] is not None for h in HORIZONS) else 'PARTIAL'
                    self.post_exits.pop(key)
                    changed = True
                if changed or now - tracking['last_saved'] >= 10:
                    self.store.put('post_exits', key, row)
                    tracking['last_saved'] = now

    def close(self):
        with self.lock:
            for key, tracking in self.post_exits.items():
                row = tracking['row']
                row['tracking_status'] = 'INTERRUPTED'
                for h in HORIZONS:
                    if row[f'outcome_{h}m_status'] == 'PENDING':
                        row[f'outcome_{h}m_status'] = 'INTERRUPTED'
                self.store.put('post_exits', key, row)
                self._drain_if_needed()
            self.post_exits.clear()

    def analysis(self, run=None, version=STRATEGY_VERSION):
        cache_key = (run, version)
        with self.cache_lock:
            cached = self.cache.get(cache_key)
            if cached and time.monotonic() - cached[0] < 10:
                return deepcopy(cached[1])
            groups = {side: Means() for side in ('BUY', 'SELL')}
            entered = Means()
            for row in self.store.iter_records('opportunities', run, version):
                side = row.get('signal')
                if side not in groups:
                    continue
                groups[side].opportunity(row)
                if side == 'BUY' and row.get('entered'):
                    entered.opportunity(row)
            grouped = {side: Means() for side in ('BUY', 'SELL')}
            gap = self.store.config.EVALUATION_EPISODE_GAP_SECONDS
            for episode in episodes(self.store.iter_records('opportunities', run, version), gap):
                grouped[episode['signal']].opportunity(episode['representative_opportunity'])
            stop = Means(); statuses = defaultdict(int)
            for row in self.store.iter_records('post_exits', run, version):
                stop.count += 1
                statuses[row['tracking_status']] += 1
                for h in HORIZONS:
                    stop.add(f'return_{h}m', row.get(f'return_{h}m'))
                    for kind in ('max', 'min'):
                        stop.add(f'post_exit_{kind}_return_{h}m', row.get(f'post_exit_{kind}_return_{h}m'))
                for h in (5, 15, 30):
                    value = row.get(f'stop_loss_recovered_{h}m')
                    if isinstance(value, bool):
                        stop.add(f'recovered_{h}m', int(value))
            result = dict(strategy_version=version, run_id=run, mode='PAPER', real_order=False,
                episode_gap_seconds=gap, scope='retained_raw_opportunities',
                raw={side: acc.result() for side, acc in groups.items()},
                episodes={side: acc.result() for side, acc in grouped.items()},
                entry_comparison=dict(confirmed_buy=groups['BUY'].result(), entered_buy=entered.result()),
                stop_loss=dict(count=stop.count, tracking_status_counts=dict(statuses),
                    forward_return={f'return_{h}m': stop.mean(f'return_{h}m') for h in HORIZONS},
                    forward_samples={f'return_{h}m': stop.samples[f'return_{h}m'] for h in HORIZONS},
                    **{f'post_exit_{kind}_return': {f'{h}m': stop.mean(f'post_exit_{kind}_return_{h}m') for h in HORIZONS} for kind in ('max', 'min')},
                    recovered={f'{h}m': dict(rate=stop.mean(f'recovered_{h}m'), recovered_count=int(stop.sums[f'recovered_{h}m']), samples=stop.samples[f'recovered_{h}m']) for h in (5, 15, 30)}))
            if len(self.cache) >= 32:
                self.cache.pop(next(iter(self.cache)))
            self.cache[cache_key] = (time.monotonic(), result)
            return deepcopy(result)
