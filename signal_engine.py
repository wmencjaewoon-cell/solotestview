"""V3 spot-market signals. Public data only; no execution or position layer."""
from collections import deque
from copy import deepcopy
from dataclasses import dataclass, fields
import logging
import math
import os
import threading
import time

logger = logging.getLogger(__name__)
DIRECTION_WEIGHTS = dict(momentum=35, trade_pressure=20, orderbook=15, activity=20, trend=10)
READINESS = ('ready_change_1m', 'ready_change_5m', 'ready_ratio_1m', 'ready_ratio_5m',
             'ready_trade_pressure', 'ready_orderbook')
RATIOS = ('volume_ratio_1m', 'volume_ratio_5m', 'trade_value_ratio_1m', 'trade_value_ratio_5m')
REQUIRED = ('change_1m', 'change_5m', *RATIOS, 'trade_frequency_1m', 'buy_trade_ratio',
            'orderbook_imbalance', 'spread', 'realized_volatility')


def finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def clamp(value, low=0.0, high=1.0):
    return max(low, min(high, value))


def clean(value):
    """Invalid inputs remain unavailable, and never emit JSON NaN/Infinity."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clean(item) for item in value]
    return value


@dataclass(frozen=True)
class SignalConfig:
    SIGNAL_INTERVAL: float = 1.0
    BUY_DIRECTION_THRESHOLD: float = 40.0
    SELL_DIRECTION_THRESHOLD: float = -40.0
    MIN_SIGNAL_CONFIDENCE: float = 60.0
    BUY_EXIT_THRESHOLD: float = 20.0
    SELL_EXIT_THRESHOLD: float = -20.0
    EXIT_MIN_CONFIDENCE: float = 50.0
    SIGNAL_CONFIRMATIONS: int = 3
    SIGNAL_COOLDOWN_SECONDS: float = 5.0
    MAX_TICKER_AGE: float = 10.0
    MAX_TRADE_AGE: float = 15.0
    MAX_ORDERBOOK_AGE: float = 10.0
    MAX_SPREAD: float = 0.02
    MIN_LIQUIDITY: float = 1_000_000_000.0
    MOMENTUM_1M_SCALE: float = 0.003
    MOMENTUM_5M_SCALE: float = 0.01
    PRICE_DIRECTION_DEADBAND: float = 0.0001
    ACTIVITY_FULL_RATIO: float = 3.0
    ACTIVITY_FULL_FREQUENCY: float = 60.0
    HIGH_VOLATILITY: float = 0.003
    HISTORY_LIMIT: int = 1000
    RUNTIME_SAMPLES: int = 3600
    RISK_CANDLES: int = 10
    RISK_MAX_AGE: float = 180.0
    RISK_RANGE_MULTIPLIER: float = 1.5
    RISK_REWARD_RATIO: float = 2.0

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if not finite(value):
                raise ValueError(f'Non-finite configuration: {field.name}')
        for name in ('SIGNAL_CONFIRMATIONS', 'HISTORY_LIMIT', 'RUNTIME_SAMPLES', 'RISK_CANDLES'):
            if not isinstance(getattr(self, name), int) or getattr(self, name) < 1:
                raise ValueError(f'{name} must be a positive integer')
        for name in ('SIGNAL_INTERVAL', 'MAX_TICKER_AGE', 'MAX_TRADE_AGE', 'MAX_ORDERBOOK_AGE',
                     'MAX_SPREAD', 'MIN_LIQUIDITY', 'MOMENTUM_1M_SCALE', 'MOMENTUM_5M_SCALE',
                     'ACTIVITY_FULL_FREQUENCY', 'HIGH_VOLATILITY', 'RISK_MAX_AGE',
                     'RISK_RANGE_MULTIPLIER', 'RISK_REWARD_RATIO'):
            if getattr(self, name) <= 0:
                raise ValueError(f'{name} must be positive')
        if not (0 <= self.BUY_EXIT_THRESHOLD < self.BUY_DIRECTION_THRESHOLD <= 100 and
                -100 <= self.SELL_DIRECTION_THRESHOLD < self.SELL_EXIT_THRESHOLD <= 0 and
                0 <= self.EXIT_MIN_CONFIDENCE <= self.MIN_SIGNAL_CONFIDENCE <= 100):
            raise ValueError('Invalid entry/exit thresholds')
        if self.ACTIVITY_FULL_RATIO <= 1 or self.SIGNAL_COOLDOWN_SECONDS < 0 or self.PRICE_DIRECTION_DEADBAND < 0:
            raise ValueError('Invalid activity, cooldown or deadband configuration')

    @classmethod
    def from_env(cls):
        return cls(**{field.name: field.type(os.environ[field.name]) for field in fields(cls)
                      if field.name in os.environ})


def freshness(features, now, config):
    ages, blocked = {}, []
    for stream in ('ticker', 'trade', 'orderbook'):
        timestamp = features.get(f'last_{stream}_at')
        if not finite(timestamp):
            ages[stream] = None
            blocked.append(f'missing_{stream}_timestamp')
        else:
            ages[stream] = max(0.0, now - timestamp) * 1000
            if timestamp > now + 1:
                blocked.append(f'future_{stream}_timestamp')
            elif now - timestamp >= getattr(config, f'MAX_{stream.upper()}_AGE'):
                blocked.append(f'stale_{stream}')
    return ages, blocked


def risk_plan(price, candles, now, config):
    result = dict(entry_price=price if finite(price) and price > 0 else None, stop_loss=None,
                  take_profit=None, risk_pct=None, reward_pct=None, risk_reward_ratio=None,
                  risk_basis='closed_minute_range', risk_candle_count=0,
                  risk_last_candle_at=None, risk_plan_semantics='long_reference_only')
    valid = {c['end']: c for c in candles if all(finite(c.get(k)) for k in ('end', 'high', 'low', 'close'))
             and c['end'] <= now and 0 < c['low'] <= c['close'] <= c['high']}
    selected = sorted(valid.values(), key=lambda c: c['end'])[-config.RISK_CANDLES:]
    result['risk_candle_count'] = len(selected)
    result['risk_last_candle_at'] = selected[-1]['end'] if selected else None
    if (len(selected) < config.RISK_CANDLES or not result['entry_price'] or
            now - selected[-1]['end'] >= config.RISK_MAX_AGE):
        return result
    # Reject incomplete/gapped history; do not synthesize OHLC for empty minutes.
    if any(b['end'] - a['end'] != 60 for a, b in zip(selected, selected[1:])):
        return result
    mean_range = sum(c['high'] - c['low'] for c in selected) / len(selected)
    distance = mean_range * config.RISK_RANGE_MULTIPLIER
    if not 0 < distance < price:
        return result
    result.update(stop_loss=price - distance, take_profit=price + distance * config.RISK_REWARD_RATIO,
                  risk_pct=100 * distance / price,
                  reward_pct=100 * distance * config.RISK_REWARD_RATIO / price,
                  risk_reward_ratio=config.RISK_REWARD_RATIO, risk_mean_range=mean_range)
    return result


def evaluate_signal(market, features, scanner_score, liquidity, candles, now, config):
    """Pure signed baseline. Scanner ranking never enters directional components."""
    f = features
    value = lambda key, default=0.0: f[key] if finite(f.get(key)) else default
    m1 = math.tanh(value('change_1m') / config.MOMENTUM_1M_SCALE) if f.get('ready_change_1m') else 0.0
    m5 = math.tanh(value('change_5m') / config.MOMENTUM_5M_SCALE) if f.get('ready_change_5m') else 0.0
    pressure = clamp(2 * value('buy_trade_ratio', 0.5) - 1, -1, 1) if f.get('ready_trade_pressure') else 0.0
    book = clamp(value('orderbook_imbalance'), -1, 1) if f.get('ready_orderbook') else 0.0
    momentum = 0.6 * m1 + 0.4 * m5
    has_direction = any(f.get(f'ready_change_{label}') and abs(value(f'change_{label}')) > config.PRICE_DIRECTION_DEADBAND
                        for label in ('1m', '5m'))
    activity = sum(clamp((value(key) - 1) / (config.ACTIVITY_FULL_RATIO - 1))
                   if f.get('ready_ratio_' + key[-2:]) else 0 for key in RATIOS) / len(RATIOS)
    frequency = clamp(value('trade_frequency_1m') / config.ACTIVITY_FULL_FREQUENCY)
    units = dict(momentum=momentum, trade_pressure=pressure, orderbook=book,
                 activity=momentum * activity * frequency if has_direction else 0.0,
                 trend=math.copysign(min(abs(m1), abs(m5)), m1) if m1 * m5 > 0 else 0.0)
    components = {key: units[key] * weight for key, weight in DIRECTION_WEIGHTS.items()}
    directional_score = clamp(sum(components.values()), -100, 100)

    # Agreement measures cancellation across four independent signed observations.
    observations = (m1, m5, pressure, book)
    magnitude = sum(abs(v) for v in observations)
    agreement = abs(sum(observations)) / magnitude if magnitude > 1e-12 else 1.0
    ages, blocked = freshness(f, now, config)
    confidence_parts = dict(
        readiness=20 * sum(bool(f.get(key)) for key in READINESS) / len(READINESS),
        scanner=10 * clamp(scanner_score / 100) if finite(scanner_score) else 0.0,
        liquidity=10 * clamp(math.log10(max(1, liquidity / config.MIN_LIQUIDITY)) / 2)
                  if finite(liquidity) else 0.0,
        spread=10 * (1 - clamp(value('spread', config.MAX_SPREAD) / config.MAX_SPREAD)),
        agreement=40 * agreement,
        freshness=5.0 if not blocked else 0.0,
        volatility=5 * (1 - clamp(value('realized_volatility', config.HIGH_VOLATILITY) / config.HIGH_VOLATILITY)),
    )
    if not finite(f.get('price')) or f['price'] <= 0:
        blocked.append('invalid_price')
    if not finite(liquidity) or liquidity < config.MIN_LIQUIDITY:
        blocked.append('low_liquidity')
    if not finite(f.get('spread')) or f['spread'] < 0 or f['spread'] > config.MAX_SPREAD:
        blocked.append('invalid_or_wide_spread')
    if not f.get('bootstrap_completed'):
        blocked.append('bootstrap_incomplete')
    if f.get('bootstrap_failed') or f.get('bootstrap_error') or f.get('error'):
        blocked.append('error_state')
    for key in READINESS:
        if not f.get(key):
            blocked.append('not_' + key)
    for key in REQUIRED:
        if not finite(f.get(key)):
            blocked.append('missing_' + key)
    if finite(f.get('buy_trade_ratio')) and not 0 <= f['buy_trade_ratio'] <= 1:
        blocked.append('invalid_buy_trade_ratio')
    if finite(f.get('orderbook_imbalance')) and not -1 <= f['orderbook_imbalance'] <= 1:
        blocked.append('invalid_orderbook_imbalance')
    for key in (*RATIOS, 'trade_frequency_1m', 'realized_volatility'):
        if finite(f.get(key)) and f[key] < 0:
            blocked.append('invalid_' + key)
    confidence = clamp(sum(confidence_parts.values()), 0, 100)
    if blocked:
        confidence = min(confidence, config.MIN_SIGNAL_CONFIDENCE / 2)
    reasons, risks = [], []
    for label, v in [('1m momentum', m1), ('5m momentum', m5)]:
        if abs(v) > 0.01:
            reasons.append(('positive ' if v > 0 else 'negative ') + label)
    if abs(pressure) > 0.1:
        reasons.append('buy trade pressure' if pressure > 0 else 'sell trade pressure')
    if abs(book) > 0.1:
        reasons.append('bid-side orderbook support' if book > 0 else 'ask-side orderbook pressure')
    if activity > 0:
        reasons.append('elevated activity confirms price direction' if units['activity'] else 'activity without price direction')
    if agreement < 0.75:
        risks.append('conflicting directional features')
    if value('realized_volatility') >= config.HIGH_VOLATILITY:
        risks.append('high short-term volatility')
    plan = risk_plan(f.get('price'), candles, now, config)
    if plan['stop_loss'] is None:
        risks.append('insufficient or stale candle range for risk plan')
    return clean(dict(market=market, signal='HOLD', directional_score=directional_score,
                     confidence=confidence, price=f.get('price'), scanner_score=scanner_score,
                     trade_value_24h=liquidity, **{key: f.get(key) for key in REQUIRED + READINESS},
                     **{f'last_{s}_at': f.get(f'last_{s}_at') for s in ('ticker', 'trade', 'orderbook')},
                     directional_components=components, confidence_components=confidence_parts,
                     feature_agreement=agreement, reasons=reasons, risks=risks,
                     updated_at=now, evaluated_at=now, data_age_ms=ages,
                     blocked_reasons=blocked, active=True, mode='SIGNAL_ONLY', actionable=False,
                     **plan))


class SignalStore:
    """State machine and bounded transition history, atomically published."""
    def __init__(self, config=None):
        self.config = config or SignalConfig()
        self._lock = threading.RLock()
        self._current = {}
        self._machine = {}
        self._events = deque(maxlen=self.config.HISTORY_LIMIT)
        self.event_count = 0

    def update(self, evaluation, now):
        cfg = self.config
        with self._lock:
            state = deepcopy(evaluation)
            market = state['market']
            previous = self._current.get(market, {}).get('signal', 'HOLD')
            machine = self._machine.setdefault(market, dict(pending=None, count=0, transitioned_at=None,
                                                           pending_since=None))
            score, confidence = state['directional_score'], state['confidence']
            blocked = bool(state['blocked_reasons'])
            desired = 'HOLD'
            if not blocked:
                if confidence >= cfg.MIN_SIGNAL_CONFIDENCE:
                    if score >= cfg.BUY_DIRECTION_THRESHOLD:
                        desired = 'BUY'
                    elif score <= cfg.SELL_DIRECTION_THRESHOLD:
                        desired = 'SELL'
                if desired == 'HOLD' and confidence >= cfg.EXIT_MIN_CONFIDENCE:
                    if previous == 'BUY' and score >= cfg.BUY_EXIT_THRESHOLD:
                        desired = 'BUY'
                    elif previous == 'SELL' and score <= cfg.SELL_EXIT_THRESHOLD:
                        desired = 'SELL'
            next_signal = previous
            if blocked:  # Safety gates bypass BOTH persistence and cooldown.
                next_signal = 'HOLD'
                machine.update(pending=None, count=0, pending_since=None)
            elif desired == previous:
                machine.update(pending=None, count=0, pending_since=None)
            else:
                # Read-only progress metadata; confirmation and transition rules are unchanged.
                if machine['pending'] != desired:
                    machine['pending_since'] = now
                machine['count'] = machine['count'] + 1 if machine['pending'] == desired else 1
                machine['pending'] = desired
                cooled = (machine['transitioned_at'] is None or
                          now - machine['transitioned_at'] >= cfg.SIGNAL_COOLDOWN_SECONDS)
                if machine['count'] >= cfg.SIGNAL_CONFIRMATIONS and cooled:
                    next_signal = desired
                    machine.update(pending=None, count=0, pending_since=None)
            state.update(signal=next_signal, pending_signal=machine['pending'],
                         confirmation_count=machine['count'], updated_at=now,
                         confirmation_required=cfg.SIGNAL_CONFIRMATIONS,
                         pending_since=machine['pending_since'],
                         signal_semantics={'BUY': 'bullish_entry_candidate', 'HOLD': 'neutral_or_blocked',
                                           'SELL': 'bearish_avoid_entry_or_exit_candidate'}[next_signal])
            # A bearish spot signal must never display a short-position risk plan.
            if next_signal == 'SELL':
                for key in ('stop_loss', 'take_profit', 'risk_pct', 'reward_pct', 'risk_reward_ratio'):
                    state[key] = None
                state['risk_plan_semantics'] = 'exit_candidate_only_no_short'
            if next_signal != previous:
                machine['transitioned_at'] = now
                self.event_count += 1
                self._events.append(dict(event_id=self.event_count, market=market, previous_signal=previous,
                                         new_signal=next_signal, directional_score=score, confidence=confidence,
                                         price=state['price'], reasons=list(state['reasons']),
                                         blocked_reasons=list(state['blocked_reasons']), timestamp=now,
                                         mode='SIGNAL_ONLY', actionable=False))
            self._current[market] = state
            return deepcopy(state)

    def invalidate(self, market, reason, now, active=None):
        with self._lock:
            old = self._current.get(market)
            if old is None:
                return
            state = deepcopy(old)
            state['blocked_reasons'] = list(dict.fromkeys([*state['blocked_reasons'], reason]))
            state['data_age_ms'] = freshness(state, now, self.config)[0]
            state['confidence'] = min(state['confidence'], self.config.MIN_SIGNAL_CONFIDENCE / 2)
            if active is not None:
                state['active'] = active
            return self.update(state, now)

    def get(self, market):
        with self._lock:
            return deepcopy(self._current.get(market))

    def current(self, active_only=True, signal=None):
        with self._lock:
            values = [deepcopy(s) for s in self._current.values()
                      if (not active_only or s['active']) and (signal is None or s['signal'] == signal)]
        order = {'BUY': 0, 'HOLD': 1, 'SELL': 2}
        return sorted(values, key=lambda s: (order[s['signal']], -s['confidence'], -abs(s['directional_score']), s['market']))

    def history(self):
        with self._lock:
            return deepcopy(list(self._events))


class SignalEngine:
    def __init__(self, scanner, config=None):
        self.scanner = scanner
        self.config = config or SignalConfig.from_env()
        self.store = SignalStore(self.config)
        self._stop = threading.Event()
        self._thread = None
        self._stats_lock = threading.Lock()
        self._run_lock = threading.RLock()
        self._runtimes = deque(maxlen=self.config.RUNTIME_SAMPLES)
        self._run_count = 0
        self._runtime_sum = 0.0
        self._error_count = 0
        self._last_run_at = None

    def run_once(self, now=None):
        with self._run_lock:
            started = time.perf_counter()
            now = time.time() if now is None else now
            candidates = self.scanner.get_top_candidates()
            selected = {c['market'] for c in candidates}
            for state in self.store.current():
                if state['market'] not in selected:
                    self.store.invalidate(state['market'], 'not_scanner_candidate', now, active=False)
            for candidate in candidates:
                market = candidate['market']
                try:
                    # Snapshot only selected windows. Heavy evaluation holds no WS/window locks.
                    data = self.scanner.get_market_features(market)
                    if data is None:
                        raise ValueError('Market window unavailable')
                    with self.scanner._lock:
                        window = self.scanner.windows.get(market)
                    candles = window.get_risk_candles(now) if window else []
                    evaluation = evaluate_signal(market, data['features'], candidate.get('score'),
                                                 data['trade_value_24h'], candles, now, self.config)
                except Exception:
                    logger.exception('Signal evaluation failed for %s', market)
                    with self._stats_lock:
                        self._error_count += 1
                    evaluation = evaluate_signal(market, {'error': True}, candidate.get('score'),
                                                 None, [], now, self.config)
                self.store.update(evaluation, now)
            elapsed = (time.perf_counter() - started) * 1000
            with self._stats_lock:
                self._run_count += 1
                self._runtime_sum += elapsed
                self._runtimes.append(elapsed)
                self._last_run_at = now

    def _loop(self):
        while not self._stop.is_set():
            started = time.perf_counter()
            try:
                self.run_once()
            except Exception:
                logger.exception('Signal cycle failed')
                with self._stats_lock:
                    self._error_count += 1
                for state in self.store.current():
                    self.store.invalidate(state['market'], 'error_state', time.time())
            self._stop.wait(max(0, self.config.SIGNAL_INTERVAL - (time.perf_counter() - started)))

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name='signal-engine', daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=max(2, self.config.SIGNAL_INTERVAL + 1))
        with self._run_lock:
            for state in self.store.current():
                self.store.invalidate(state['market'], 'signal_engine_stopped', time.time())

    def guard_freshness(self, now=None):
        """An API read cannot expose a cached BUY/SELL if the producer stalls."""
        now = time.time() if now is None else now
        with self._run_lock:
            for state in self.store.current():
                ages, blocked = freshness(state, now, self.config)
                if now - state['evaluated_at'] >= max(3 * self.config.SIGNAL_INTERVAL, 3):
                    blocked.append('signal_evaluation_stale')
                for reason in blocked:
                    self.store.invalidate(state['market'], reason, now)

    def status(self):
        with self._stats_lock:
            ordered = sorted(self._runtimes)
            stats = dict(signal_engine_running=bool(self._thread and self._thread.is_alive() and not self._stop.is_set()),
                         signal_run_count=self._run_count,
                         signal_avg_runtime_ms=self._runtime_sum / self._run_count if self._run_count else 0.0,
                         signal_p95_runtime_ms=ordered[math.floor(.95 * (len(ordered) - 1))] if ordered else 0.0,
                         signal_error_count=self._error_count, last_signal_run_at=self._last_run_at)
        current = self.store.current()
        stats.update({s.lower() + '_count': sum(x['signal'] == s for x in current) for s in ('BUY', 'HOLD', 'SELL')})
        stats.update(signal_event_count=self.store.event_count, signal_history_size=len(self.store.history()))
        return stats
