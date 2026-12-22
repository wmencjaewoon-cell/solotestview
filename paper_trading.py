"""V4 public-data paper simulation. No exchange client, credentials or live mode."""
from collections import Counter, deque
from copy import deepcopy
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime
import logging
import math
import os
import queue
import threading
import time
from uuid import uuid4
from zoneinfo import ZoneInfo

from signal_engine import finite

logger = logging.getLogger(__name__)


def envelope(**values):
    return {**values, 'mode': 'PAPER', 'real_order': False}


@dataclass(frozen=True)
class PaperConfig:
    TRADING_MODE: str = 'PAPER'
    PAPER_INITIAL_CASH_KRW: float = 10_000_000.
    PAPER_INTERVAL: float = .1
    PAPER_FEE_RATE: float = .0005  # Configured simulation fee, not a claim about exchange fees.
    PAPER_SLIPPAGE_BPS: float = 5.
    MAX_POSITION_PCT: float = .10
    MAX_OPEN_POSITIONS: int = 5
    RISK_PER_TRADE_PCT: float = .005
    FALLBACK_POSITION_PCT: float = .02
    MAX_TOTAL_EXPOSURE_PCT: float = .50
    MAX_DAILY_LOSS_PCT: float = .03
    MAX_DRAWDOWN_PCT: float = .10
    MAX_CONSECUTIVE_LOSSES: int = 5
    PAPER_COOLDOWN_SECONDS: float = 30.
    PAPER_MIN_NOTIONAL_KRW: float = 5000.  # Simulation minimum.
    PAPER_MIN_CONFIDENCE: float = 60.
    PAPER_MIN_DIRECTION: float = 40.
    PAPER_MAX_SIGNAL_AGE: float = 3.
    PAPER_MAX_TICKER_AGE: float = 10.
    PAPER_MAX_TRADE_AGE: float = 15.
    PAPER_MAX_ORDERBOOK_AGE: float = 10.
    PAPER_MAX_SPREAD: float = .02
    PAPER_MIN_LIQUIDITY: float = 1_000_000_000.
    TAKE_PROFIT_ENABLED: bool = True
    TRAILING_STOP_ENABLED: bool = True
    TRAILING_STOP_PCT: float = .02
    EXIT_ON_RISK_HALT: bool = False
    PAPER_RESET_ENABLED: bool = False
    PAPER_HISTORY_LIMIT: int = 2000
    PAPER_PRICE_QUEUE_LIMIT: int = 10000
    PAPER_MAX_EVENTS_PER_RUN: int = 2000

    def __post_init__(self):
        if self.TRADING_MODE not in ('PAPER', 'SIGNAL_ONLY'):
            raise ValueError('Only PAPER and SIGNAL_ONLY modes are supported')
        for f in fields(self):
            v = getattr(self, f.name)
            if f.type is bool:
                if not isinstance(v, bool): raise ValueError(f'{f.name} must be boolean')
            elif f.type in (int, float):
                if not finite(v): raise ValueError(f'{f.name} must be finite')
                if f.type is int and (not isinstance(v, int) or v < 1):
                    raise ValueError(f'{f.name} must be a positive integer')
        for name in ('MAX_POSITION_PCT', 'RISK_PER_TRADE_PCT', 'FALLBACK_POSITION_PCT',
                     'MAX_TOTAL_EXPOSURE_PCT', 'MAX_DAILY_LOSS_PCT', 'MAX_DRAWDOWN_PCT', 'TRAILING_STOP_PCT'):
            if not 0 < getattr(self, name) < 1: raise ValueError(f'{name} must be in (0,1)')
        for name in ('PAPER_INITIAL_CASH_KRW', 'PAPER_INTERVAL', 'PAPER_MIN_NOTIONAL_KRW',
                     'PAPER_MAX_SIGNAL_AGE', 'PAPER_MAX_TICKER_AGE', 'PAPER_MAX_TRADE_AGE',
                     'PAPER_MAX_ORDERBOOK_AGE', 'PAPER_MAX_SPREAD', 'PAPER_MIN_LIQUIDITY'):
            if getattr(self, name) <= 0: raise ValueError(f'{name} must be positive')
        if not (0 <= self.PAPER_FEE_RATE < 1 and 0 <= self.PAPER_SLIPPAGE_BPS < 10000
                and self.PAPER_COOLDOWN_SECONDS >= 0 and 0 <= self.PAPER_MIN_CONFIDENCE <= 100
                and 0 < self.PAPER_MIN_DIRECTION <= 100):
            raise ValueError('Invalid paper fee, slippage, cooldown or signal threshold')

    @classmethod
    def from_env(cls):
        args = {}
        for f in fields(cls):
            if f.name not in os.environ: continue
            raw = os.environ[f.name]
            if f.type is bool:
                if raw.lower() not in ('true', 'false', '1', '0'): raise ValueError(f'Invalid boolean {f.name}')
                args[f.name] = raw.lower() in ('true', '1')
            else:
                args[f.name] = f.type(raw)
        return cls(**args)


class ExecutionModel:
    """Immediate full simulated fill at live best quote plus configured bps.

    Bid/ask already incorporate the spread. No invented second spread charge,
    depth, latency, partial fills or exchange matching simulation is claimed.
    """
    def __init__(self, config):
        self.config = config

    def quote(self, side, market_data, now):
        if side not in ('BUY', 'SELL'): raise ValueError('Unsupported paper side')
        ts = market_data.get('last_orderbook_at')
        if not finite(ts) or ts > now + 1 or now-ts >= self.config.PAPER_MAX_ORDERBOOK_AGE:
            raise ValueError('STALE_ORDERBOOK')
        bid, ask = market_data.get('best_bid'), market_data.get('best_ask')
        if not finite(bid) or not finite(ask) or not 0 < bid <= ask:
            raise ValueError('INVALID_ORDERBOOK')
        reference = ask if side == 'BUY' else bid
        fill = reference * (1 + (1 if side == 'BUY' else -1)*self.config.PAPER_SLIPPAGE_BPS/10000)
        if not finite(fill) or fill <= 0: raise ValueError('INVALID_FILL_PRICE')
        return dict(reference_price=reference, fill_price=fill, reference_timestamp=ts,
                    simulated_slippage_bps=self.config.PAPER_SLIPPAGE_BPS,
                    simulated_slippage_per_unit=abs(fill-reference),
                    fill_assumption='immediate_full_fill_no_depth_model')


@dataclass
class Position:
    market: str
    quantity: float
    entry_price: float
    average_entry_price: float
    entry_time: float
    current_price: float
    market_value: float
    unrealized_pnl: float
    unrealized_pnl_pct: float
    stop_loss: float | None
    take_profit: float | None
    highest_price_since_entry: float
    trailing_stop: float | None
    entry_signal_score: float
    entry_confidence: float
    fees_paid: float
    entry_signal: dict
    entry_order_id: str
    last_price_at: float
    lowest_price_since_entry: float
    pending_exit: str | None = None
    exit_trigger: dict | None = None
    status: str = 'OPEN'
    mode: str = 'PAPER'
    real_order: bool = False


@dataclass
class PaperAccount:
    initial_cash: float
    cash: float
    equity: float
    peak_equity: float
    day_start_equity: float
    day: str
    positions: dict = field(default_factory=dict)
    realized_pnl: float = 0.
    unrealized_pnl: float = 0.
    fees_paid: float = 0.
    simulated_slippage_cost: float = 0.
    drawdown: float = 0.
    max_drawdown: float = 0.
    risk_halt_reasons: set = field(default_factory=set)
    consecutive_losses: int = 0
    entries: int = 0
    exits: int = 0
    wins: int = 0
    losses: int = 0
    gross_profit: float = 0.
    gross_loss: float = 0.
    sum_net_return_pct: float = 0.
    total_holding_seconds: float = 0.
    last_update_at: float | None = None


class PaperStore:
    """In-memory persistence boundary. Lifetime aggregates survive bounded eviction."""
    def __init__(self, config, now=None):
        self.config = config
        self.lock = threading.RLock()
        self.reset(time.time() if now is None else now)

    def reset(self, now):
        with self.lock:
            cash = self.config.PAPER_INITIAL_CASH_KRW
            self.account = PaperAccount(cash, cash, cash, cash, cash, paper_day(now), last_update_at=now)
            self.orders = deque(maxlen=self.config.PAPER_HISTORY_LIMIT)
            self.closed_trades = deque(maxlen=self.config.PAPER_HISTORY_LIMIT)
            self.equity_curve = deque(maxlen=self.config.PAPER_HISTORY_LIMIT)
            self.blocked = deque(maxlen=self.config.PAPER_HISTORY_LIMIT)
            self.blocked_counts = Counter()
            self.blocked_entry_count = 0
            self.exit_blocked_counts = Counter()
            self.cooldowns = {}
            self.session_id = uuid4().hex
            self.order_sequence = 0

    def append_order(self, data):
        self.order_sequence += 1
        order = envelope(id=f'paper-order-{self.session_id}-{self.order_sequence}', status='FILLED', **data)
        self.orders.append(order)
        return order

    def append_trade(self, trade):
        self.closed_trades.append(envelope(trade_id=f'paper-trade-{self.session_id}-{self.account.exits}', **trade))


def paper_day(timestamp):
    return datetime.fromtimestamp(timestamp, ZoneInfo('Asia/Seoul')).date().isoformat()


class PaperEngine:
    def __init__(self, signal_engine, quote_reader, config=None, store=None):
        self.config = config or PaperConfig.from_env()
        self.signals = signal_engine
        self.quote_reader = quote_reader
        self.store = store or PaperStore(self.config)
        self.execution = ExecutionModel(self.config)
        self._run_lock = threading.RLock()
        self._stop = threading.Event()
        self._thread = None
        self._prices = queue.Queue(maxsize=self.config.PAPER_PRICE_QUEUE_LIMIT)
        self._active_markets = frozenset()
        self._overflow = threading.Event()
        self._event_cursor = 0
        self._runtime_samples = deque(maxlen=self.config.PAPER_HISTORY_LIMIT)
        self._runtime_sum = 0.
        self.run_count = 0
        self.error_count = 0
        self.queue_overflows = 0
        self.price_updates = 0
        self.signal_distribution = Counter()
        self.started_at = None
        self.last_run_at = None

    def publish_price(self, market, price, timestamp):
        # Called by WS threads: no account/window/engine lock and no calculations.
        if self.config.TRADING_MODE != 'PAPER' or market not in self._active_markets:
            return
        try:
            self._prices.put_nowait((market, price, timestamp))
        except queue.Full:
            self.queue_overflows += 1
            self._overflow.set()  # Visible halt, not silent loss of risk triggers.

    def _blocked_entry(self, market, event_id, reasons, now):
        reasons = list(dict.fromkeys(reasons))
        self.store.blocked_counts.update(reasons)
        self.store.blocked_entry_count += 1
        self.store.blocked.append(envelope(market=market, event_id=event_id, reasons=reasons, timestamp=now))

    def _revalue(self, now):
        a, cfg = self.store.account, self.config
        a.unrealized_pnl = 0.
        for p in a.positions.values():
            p.market_value = p.quantity*p.current_price
            p.unrealized_pnl = p.market_value-p.quantity*p.average_entry_price-p.fees_paid
            cost = p.quantity*p.average_entry_price+p.fees_paid
            p.unrealized_pnl_pct = p.unrealized_pnl/cost*100 if cost else 0.
            a.unrealized_pnl += p.unrealized_pnl
        a.equity = a.cash + sum(p.market_value for p in a.positions.values())
        a.peak_equity = max(a.peak_equity, a.equity)
        a.drawdown = (a.equity-a.peak_equity)/a.peak_equity if a.peak_equity else 0.
        a.max_drawdown = max(a.max_drawdown, -a.drawdown)
        if a.equity <= a.day_start_equity*(1-cfg.MAX_DAILY_LOSS_PCT):
            a.risk_halt_reasons.add('DAILY_LOSS_LIMIT')
        if a.max_drawdown >= cfg.MAX_DRAWDOWN_PCT:
            a.risk_halt_reasons.add('DRAWDOWN_LIMIT')
        if a.consecutive_losses >= cfg.MAX_CONSECUTIVE_LOSSES:
            a.risk_halt_reasons.add('CONSECUTIVE_LOSSES_LIMIT')
        a.last_update_at = now

    def _roll_day(self, now):
        a = self.store.account
        day = paper_day(now)
        if day != a.day:
            # Last known equity at the day boundary, before applying the new tick.
            a.day, a.day_start_equity = day, a.equity
            a.risk_halt_reasons.discard('DAILY_LOSS_LIMIT')

    def _entry(self, event, state, quote, now):
        a, cfg = self.store.account, self.config
        market = event['market']
        reasons = []
        if not state or state.get('signal') != 'BUY' or not state.get('active'):
            reasons.append('NO_CURRENT_CONFIRMED_BUY')
        else:
            if state.get('blocked_reasons'): reasons.append('SIGNAL_BLOCKED')
            for key, minimum in [('confidence',cfg.PAPER_MIN_CONFIDENCE), ('directional_score',cfg.PAPER_MIN_DIRECTION)]:
                if not finite(state.get(key)) or state[key] < minimum: reasons.append('SIGNAL_'+key.upper())
            evaluated = state.get('evaluated_at')
            if not finite(evaluated) or evaluated > now+1 or now-evaluated >= cfg.PAPER_MAX_SIGNAL_AGE:
                reasons.append('STALE_SIGNAL')
        ts = event.get('timestamp')
        if not finite(ts) or ts > now+1 or now-ts >= cfg.PAPER_MAX_SIGNAL_AGE:
            reasons.append('STALE_SIGNAL_EVENT')
        for stream in ('ticker','trade'):
            ts = quote.get(f'last_{stream}_at')
            if not finite(ts) or ts > now+1 or now-ts >= getattr(cfg,f'PAPER_MAX_{stream.upper()}_AGE'):
                reasons.append('STALE_'+stream.upper())
        price = quote.get('price')
        if not finite(price) or price <= 0: reasons.append('INVALID_PRICE')
        liquidity = quote.get('trade_value_24h')
        if not finite(liquidity) or liquidity < cfg.PAPER_MIN_LIQUIDITY: reasons.append('LOW_LIQUIDITY')
        if market in a.positions: reasons.append('EXISTING_POSITION')
        if now < self.store.cooldowns.get(market, -math.inf): reasons.append('COOLDOWN')
        if len(a.positions) >= cfg.MAX_OPEN_POSITIONS: reasons.append('MAX_OPEN_POSITIONS')
        if a.risk_halt_reasons: reasons.extend(sorted(a.risk_halt_reasons))
        try:
            execution = self.execution.quote('BUY',quote,now)
            spread = (quote['best_ask']-quote['best_bid'])/((quote['best_ask']+quote['best_bid'])/2)
            if spread > cfg.PAPER_MAX_SPREAD: reasons.append('WIDE_SPREAD')
        except ValueError as error:
            execution = None
            reasons.append(str(error))
        if reasons:
            self._blocked_entry(market,event['event_id'],reasons,now)
            return
        fill = execution['fill_price']
        stop = state.get('stop_loss')
        stop = stop if finite(stop) and 0 < stop < fill else None
        target = state.get('take_profit')
        target = target if finite(target) and target > fill else None
        if stop is not None and price <= stop:
            self._blocked_entry(market,event['event_id'],['STOP_ALREADY_HIT'],now)
            return
        exposure = sum(p.market_value for p in a.positions.values())
        # Solve allocation limits against POST-fill equity E-q*(cost-mark).
        # This includes fee/spread/slippage drag in both the numerator and equity.
        unit_cost = fill*(1+cfg.PAPER_FEE_RATE)
        drag = unit_cost-price
        allocation_quantity = a.equity*cfg.MAX_POSITION_PCT/(price+cfg.MAX_POSITION_PCT*drag)
        exposure_quantity = max(0.,a.equity*cfg.MAX_TOTAL_EXPOSURE_PCT-exposure)/(price+cfg.MAX_TOTAL_EXPOSURE_PCT*drag)
        quantity = min(allocation_quantity,exposure_quantity,max(0.,a.cash)/unit_cost)
        if stop is not None:
            quantity = min(quantity,a.equity*cfg.RISK_PER_TRADE_PCT/(fill-stop))
            sizing_basis = 'stop_price_risk'
        else:
            quantity = min(quantity,a.equity*cfg.FALLBACK_POSITION_PCT/(fill*(1+cfg.PAPER_FEE_RATE)))
            sizing_basis = 'fallback_allocation'
        notional = quantity*fill
        if notional < cfg.PAPER_MIN_NOTIONAL_KRW:
            reason = 'INSUFFICIENT_CASH' if a.cash < cfg.PAPER_MIN_NOTIONAL_KRW*(1+cfg.PAPER_FEE_RATE) else 'EXPOSURE_OR_SIZE_LIMIT'
            self._blocked_entry(market,event['event_id'],[reason],now)
            return
        fee = notional*cfg.PAPER_FEE_RATE
        signal = {k:state.get(k) for k in ('market','signal','directional_score','confidence','evaluated_at','reasons','stop_loss','take_profit')}
        order = self.store.append_order(dict(market=market,side='BUY',requested_at=event['timestamp'],filled_at=now,
                                            quantity=quantity,notional=notional,fee=fee,
                                            configured_fee_rate=cfg.PAPER_FEE_RATE,signal_event_id=event['event_id'],
                                            signal_directional_score=state['directional_score'],signal_confidence=state['confidence'],
                                            sizing_basis=sizing_basis,**execution,
                                            simulated_slippage_cost=execution['simulated_slippage_per_unit']*quantity))
        a.cash -= notional+fee
        a.entries += 1
        a.fees_paid += fee
        a.simulated_slippage_cost += order['simulated_slippage_cost']
        trailing = price*(1-cfg.TRAILING_STOP_PCT) if cfg.TRAILING_STOP_ENABLED else None
        if trailing is not None and stop is not None: trailing = max(stop,trailing)
        a.positions[market] = Position(market,quantity,fill,fill,now,price,quantity*price,0.,0.,stop,target,
                                       price,trailing,state['directional_score'],state['confidence'],fee,signal,
                                       order['id'],quote.get('last_price_at',now),price)
        self._active_markets = frozenset(a.positions)
        self._revalue(now)

    def _mark(self, market, price, timestamp, now):
        p = self.store.account.positions.get(market)
        if p is None or not finite(price) or price <= 0 or not finite(timestamp) or timestamp > now+1:
            return
        if timestamp < p.entry_time: return
        if timestamp == p.last_price_at and price == p.current_price: return
        delayed = timestamp < p.last_price_at
        if not delayed:
            p.current_price, p.last_price_at = price,timestamp
        p.highest_price_since_entry = max(p.highest_price_since_entry,price)
        p.lowest_price_since_entry = min(p.lowest_price_since_entry,price)
        if self.config.TRAILING_STOP_ENABLED and not delayed:
            p.trailing_stop = max(p.trailing_stop or 0,p.stop_loss or 0,
                                  p.highest_price_since_entry*(1-self.config.TRAILING_STOP_PCT))
        if p.pending_exit is None:
            reason = None
            if p.stop_loss is not None and price <= p.stop_loss: reason = 'STOP_LOSS'
            elif not delayed and self.config.TRAILING_STOP_ENABLED and p.trailing_stop is not None and price <= p.trailing_stop: reason = 'TRAILING_STOP'
            elif self.config.TAKE_PROFIT_ENABLED and p.take_profit is not None and price >= p.take_profit: reason = 'TAKE_PROFIT'
            if reason:
                p.pending_exit = reason
                p.exit_trigger = dict(price=price,timestamp=timestamp)
        self.price_updates += 1
        self._revalue(now)

    def _exit(self, market, quote, now):
        a, cfg = self.store.account, self.config
        p = a.positions.get(market)
        if p is None or p.pending_exit is None: return
        try:
            execution = self.execution.quote('SELL',quote,now)
        except ValueError as error:
            self.store.exit_blocked_counts[str(error)] += 1
            return
        fill = execution['fill_price']
        notional = p.quantity*fill
        fee = notional*cfg.PAPER_FEE_RATE
        gross = (fill-p.average_entry_price)*p.quantity
        net = gross-p.fees_paid-fee
        cost = p.quantity*p.average_entry_price+p.fees_paid
        pct = net/cost*100
        holding = max(0.,now-p.entry_time)
        order = self.store.append_order(dict(market=market,side='SELL',requested_at=p.exit_trigger['timestamp'],filled_at=now,
                                            quantity=p.quantity,notional=notional,fee=fee,
                                            configured_fee_rate=cfg.PAPER_FEE_RATE,exit_reason=p.pending_exit,
                                            signal_directional_score=None,signal_confidence=None,**execution,
                                            simulated_slippage_cost=execution['simulated_slippage_per_unit']*p.quantity))
        a.cash += notional-fee
        a.realized_pnl += net
        a.fees_paid += fee
        a.simulated_slippage_cost += order['simulated_slippage_cost']
        a.exits += 1
        if net > 0:
            a.wins += 1; a.gross_profit += net; a.consecutive_losses = 0
        elif net < 0:
            a.losses += 1; a.gross_loss += -net; a.consecutive_losses += 1
        else:
            a.consecutive_losses = 0
        a.sum_net_return_pct += pct
        a.total_holding_seconds += holding
        self.store.append_trade(dict(market=market,entry_time=p.entry_time,exit_time=now,
                                     entry_price=p.average_entry_price,exit_price=fill,quantity=p.quantity,
                                     gross_pnl=gross,entry_fee=p.fees_paid,exit_fee=fee,total_fee=p.fees_paid+fee,
                                     net_pnl=net,net_pnl_pct=pct,holding_seconds=holding,
                                     entry_signal=p.entry_signal,exit_reason=p.pending_exit,exit_trigger=p.exit_trigger,
                                     max_favorable_excursion=max(0.,(p.highest_price_since_entry-p.average_entry_price)/p.average_entry_price),
                                     max_adverse_excursion=min(0.,(p.lowest_price_since_entry-p.average_entry_price)/p.average_entry_price),
                                     entry_order_id=p.entry_order_id,exit_order_id=order['id']))
        del a.positions[market]
        self.store.cooldowns[market] = now+cfg.PAPER_COOLDOWN_SECONDS
        self._active_markets = frozenset(a.positions)
        self._revalue(now)

    def run_once(self, now=None):
        if self.config.TRADING_MODE != 'PAPER': return
        started = time.perf_counter()
        now = time.time() if now is None else now
        with self._run_lock, self.store.lock:
            self._roll_day(now)
            if self._overflow.is_set():
                self.store.account.risk_halt_reasons.add('PRICE_QUEUE_OVERFLOW')
            for _ in range(self.config.PAPER_MAX_EVENTS_PER_RUN):
                try: market,price,ts = self._prices.get_nowait()
                except queue.Empty: break
                self._mark(market,price,ts,now)
            # Existing positions stay managed even after leaving Scanner Top 20.
            quotes = {}
            for market in list(self.store.account.positions):
                quote = self.quote_reader(market) or {}
                quotes[market] = quote
                self._mark(market,quote.get('price'),quote.get('last_price_at'),now)
            self._revalue(now)
            # One coherent snapshot of the existing thread-safe signal store.
            with self.signals.store._lock:
                events = self.signals.store.history()
                states = {e['market']: self.signals.store.get(e['market']) for e in events
                          if e['event_id'] > self._event_cursor}
                for market in self.store.account.positions:
                    states.setdefault(market, self.signals.store.get(market))
            if events and events[0]['event_id'] > self._event_cursor+1:
                self.store.account.risk_halt_reasons.add('SIGNAL_HISTORY_GAP')
            new_events = [e for e in events if e['event_id'] > self._event_cursor]
            # Only the latest transition for each market may cause an action.
            latest = {e['market']:e for e in new_events}
            for event in new_events:
                self._event_cursor = max(self._event_cursor,event['event_id'])
                self.signal_distribution[event['new_signal']] += 1
                if latest[event['market']]['event_id'] != event['event_id']: continue
                market = event['market']
                state = states.get(market)
                if event['new_signal'] == 'SELL' and market in self.store.account.positions:
                    if (state and state.get('signal') == 'SELL' and not state.get('blocked_reasons')
                            and now-event['timestamp'] < self.config.PAPER_MAX_SIGNAL_AGE):
                        p = self.store.account.positions[market]
                        if p.pending_exit is None:
                            p.pending_exit, p.exit_trigger = 'SIGNAL_SELL', dict(timestamp=event['timestamp'],signal=deepcopy(state))
            for market in list(self.store.account.positions):
                p = self.store.account.positions[market]
                if p.pending_exit == 'SIGNAL_SELL':
                    state = states.get(market)
                    if (not state or state.get('signal') != 'SELL' or state.get('blocked_reasons')
                            or now-state.get('evaluated_at',0) >= self.config.PAPER_MAX_SIGNAL_AGE):
                        p.pending_exit = p.exit_trigger = None
                if self.config.EXIT_ON_RISK_HALT and self.store.account.risk_halt_reasons and p.pending_exit is None:
                    p.pending_exit, p.exit_trigger = 'RISK_LIMIT', dict(timestamp=now,reasons=sorted(self.store.account.risk_halt_reasons))
                self._exit(market,quotes[market],now)
            for event in new_events:
                if event['new_signal'] != 'BUY' or latest[event['market']]['event_id'] != event['event_id']: continue
                market = event['market']
                self._entry(event,states.get(market),self.quote_reader(market) or {},now)
            self.store.equity_curve.append(dict(timestamp=now,equity=self.store.account.equity,
                                                unrealized_pnl=self.store.account.unrealized_pnl))
            self.last_run_at = now
            elapsed = (time.perf_counter()-started)*1000
            self._runtime_samples.append(elapsed)
            self._runtime_sum += elapsed
            self.run_count += 1

    def _loop(self):
        while not self._stop.is_set():
            started = time.perf_counter()
            try:
                self.run_once()
            except Exception:
                logger.exception('Paper engine cycle failed')
                with self.store.lock:
                    self.error_count += 1
                    self.store.account.risk_halt_reasons.add('PAPER_ENGINE_ERROR')
            self._stop.wait(max(0,self.config.PAPER_INTERVAL-(time.perf_counter()-started)))

    def start(self):
        if self.config.TRADING_MODE != 'PAPER' or (self._thread and self._thread.is_alive()): return
        self._stop.clear()
        self.started_at = time.time()
        self._thread = threading.Thread(target=self._loop,name='paper-engine',daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread and self._thread.is_alive(): self._thread.join(timeout=3)

    def reset(self, now=None):
        now = time.time() if now is None else now
        with self._run_lock, self.store.lock:
            self._active_markets = frozenset()
            self.store.reset(now)
            while True:
                try: self._prices.get_nowait()
                except queue.Empty: break
            self._overflow.clear()
            self._event_cursor = self.signals.store.event_count
            self.signal_distribution.clear()
            return self.account_snapshot()

    def performance(self):
        with self.store.lock:
            a = self.store.account
            count = a.exits
            return envelope(initial_equity=a.initial_cash,current_equity=a.equity,
                            total_return_pct=(a.equity/a.initial_cash-1)*100,
                            realized_pnl=a.realized_pnl,unrealized_pnl=a.unrealized_pnl,
                            net_pnl=a.equity-a.initial_cash,trade_count=count,wins=a.wins,losses=a.losses,
                            win_rate=a.wins/count if count else None,
                            average_win=a.gross_profit/a.wins if a.wins else None,
                            average_loss=-a.gross_loss/a.losses if a.losses else None,
                            gross_profit=a.gross_profit,gross_loss=a.gross_loss,
                            profit_factor=a.gross_profit/a.gross_loss if a.gross_loss else None,
                            expectancy=a.realized_pnl/count if count else None,
                            expectancy_pct=a.sum_net_return_pct/count if count else None,
                            expectancy_definition='arithmetic_mean_closed_trade_net_pnl',
                            max_drawdown=a.max_drawdown,average_holding_seconds=a.total_holding_seconds/count if count else None,
                            fees_paid=a.fees_paid,simulated_slippage_cost=a.simulated_slippage_cost,
                            configured_fee_rate=self.config.PAPER_FEE_RATE,configured_slippage_bps=self.config.PAPER_SLIPPAGE_BPS)

    def account_snapshot(self):
        with self.store.lock:
            a = self.store.account
            return envelope(initial_cash=a.initial_cash,cash=a.cash,equity=a.equity,
                            realized_pnl=a.realized_pnl,unrealized_pnl=a.unrealized_pnl,fees_paid=a.fees_paid,
                            peak_equity=a.peak_equity,drawdown=a.drawdown,max_drawdown=a.max_drawdown,
                            exposure=sum(p.market_value for p in a.positions.values()),
                            day=a.day,day_start_equity=a.day_start_equity,
                            risk_halt=bool(a.risk_halt_reasons),risk_halt_reason=sorted(a.risk_halt_reasons),
                            open_positions=len(a.positions),closed_trades=a.exits,last_update_at=a.last_update_at)

    def positions_snapshot(self):
        with self.store.lock:
            return envelope(positions=[asdict(p) for _,p in sorted(self.store.account.positions.items())])

    def history_snapshot(self, kind):
        with self.store.lock:
            source = self.store.orders if kind == 'orders' else self.store.closed_trades
            return envelope(**{kind:deepcopy(list(source))})

    def status(self):
        with self.store.lock:
            a = self.store.account
            samples = sorted(self._runtime_samples)
            return envelope(**{**self.account_snapshot(),**self.performance(),
                            'running':bool(self._thread and self._thread.is_alive() and not self._stop.is_set()),
                            'trading_mode':self.config.TRADING_MODE,'orders':self.store.order_sequence,
                            'entries':a.entries,'exits':a.exits,'consecutive_losses':a.consecutive_losses,
                            'paper_run_count':self.run_count,
                            'paper_avg_runtime_ms':self._runtime_sum/self.run_count if self.run_count else 0.,
                            'paper_p95_runtime_ms':samples[math.floor(.95*(len(samples)-1))] if samples else 0.,
                            'runtime_sample_count':len(samples),'paper_error_count':self.error_count,
                            'queue_overflows':self.queue_overflows,'price_updates':self.price_updates,
                            'queue_size':self._prices.qsize(),'last_signal_event_id':self._event_cursor,
                            'signal_distribution':dict(self.signal_distribution),
                            'blocked_entries':dict(self.store.blocked_counts),
                            'blocked_exit_attempts':dict(self.store.exit_blocked_counts),
                            'blocked_entry_event_count':self.store.blocked_entry_count,
                            'retained_blocked_entries':len(self.store.blocked),
                            'last_run_at':self.last_run_at,'started_at':self.started_at,
                            'runtime_seconds':max(0.,(self.last_run_at or self.started_at)-self.started_at) if self.started_at else 0.})
