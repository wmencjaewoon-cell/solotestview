"""Paper-only session lifecycle and durable archives; no strategy or exchange client."""
from collections import Counter, deque
from copy import deepcopy
from dataclasses import asdict, dataclass, fields
import json
import math
import os
from pathlib import Path
import queue
import tempfile
import time

from fastapi import Body, HTTPException
from pydantic import BaseModel, ConfigDict, StrictStr, Field, field_validator

from paper_trading import PaperAccount, PaperEngine, PaperStore, Position, envelope

_DEFAULT_INITIAL_CASH = object()


def minimum_initial_cash(config):
    # Necessary cash for the existing minimum fill plus fee. Existing sizing and
    # risk checks may still reject an entry; this is not a promise of a fill.
    return config.PAPER_MIN_NOTIONAL_KRW * (1 + config.PAPER_FEE_RATE)


def validate_initial_cash(value, config):
    try:
        finite = math.isfinite(value)
    except (TypeError, OverflowError):
        finite = False
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not finite or value <= 0
            or value < minimum_initial_cash(config)):
        raise ValueError('Initial cash must be finite and cover the minimum Paper fill plus fee')
    return float(value)


@dataclass(frozen=True)
class PaperSession:
    run_id: str
    started_at: float
    ended_at: float | None
    status: str
    initial_cash: float
    ending_equity: float
    risk_halt: bool
    risk_halt_reason: list
    consecutive_losses: int
    trade_count: int
    net_pnl: float
    recovery_policy: str = 'NEXT_SESSION'
    mode: str = 'PAPER'
    real_order: bool = False


class SessionConflict(ValueError):
    pass


def summary(engine, started_at, ended_at=None):
    a = engine.store.account
    halted = bool(a.risk_halt_reasons)
    return asdict(PaperSession(engine.store.session_id, started_at, ended_at,
        'HALTED' if halted else ('COMPLETED' if ended_at is not None else 'RUNNING'),
        a.initial_cash, a.equity, halted, sorted(a.risk_halt_reasons),
        a.consecutive_losses, a.exits, a.equity-a.initial_cash))


def store_state(store):
    account = asdict(store.account)
    account['risk_halt_reasons'] = sorted(account['risk_halt_reasons'])
    return dict(account=account, session_id=store.session_id, order_sequence=store.order_sequence,
        orders=deepcopy(list(store.orders)), closed_trades=deepcopy(list(store.closed_trades)),
        equity_curve=deepcopy(list(store.equity_curve)), blocked=deepcopy(list(store.blocked)),
        blocked_counts=dict(store.blocked_counts), blocked_entry_count=store.blocked_entry_count,
        exit_blocked_counts=dict(store.exit_blocked_counts), cooldowns=dict(store.cooldowns))


def restore_store(store, state):
    values = deepcopy(state['account'])
    values['risk_halt_reasons'] = set(values['risk_halt_reasons'])
    values['positions'] = {k: Position(**v) for k, v in values['positions'].items()}
    store.account = PaperAccount(**values)
    for name in ('session_id', 'order_sequence', 'blocked_entry_count', 'cooldowns'):
        setattr(store, name, deepcopy(state[name]))
    for name in ('orders', 'closed_trades', 'equity_curve', 'blocked'):
        setattr(store, name, deque(deepcopy(state[name]), maxlen=store.config.PAPER_HISTORY_LIMIT))
    for name in ('blocked_counts', 'exit_blocked_counts'):
        setattr(store, name, Counter(state[name]))


class SessionPaperEngine(PaperEngine):
    """Serializes session changes with the existing Paper run lock, keeping all engines alive."""
    def __init__(self, *args, session_path=None, import_path=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.session_path = Path(session_path) if session_path else None
        self.session_started_at = self.store.account.last_update_at
        self._archives = []
        self._retained_orders = {}
        self._retained_trades = {}
        self._retained_signals = {}
        self._source_export = None
        self._session_event_floor = self.signals.store.event_count if self.signals else 0
        self._saved_at = 0.
        self._saved_signature = None
        if self.session_path and self.session_path.exists():
            ledger = json.loads(self.session_path.read_text())
            if ledger.get('schema_version') != 1:
                raise ValueError('Unsupported Paper session archive')
            self._archives = ledger['archives']
            active = ledger['active']
            if active['mode'] != 'PAPER' or active['real_order'] is not False:
                raise ValueError('Only PAPER session archives are supported')
            restore_store(self.store, active['_store'])
            self.session_started_at = active['started_at']
            self._source_export = active.get('source_export')
            self._remember_document(active)
            self._active_markets = frozenset(self.store.account.positions)
            self._event_cursor = self.signals.store.event_count if self.signals else 0
        elif import_path:
            self._import_legacy(json.loads(Path(import_path).read_text()))
        if self.config.TRADING_MODE == 'PAPER':
            self._checkpoint()

    def _remember_document(self, doc):
        for row in doc['orders']['orders']:
            self._retained_orders[row['id']] = deepcopy(row)
        for row in doc['trades']['trades']:
            self._retained_trades[row['trade_id']] = deepcopy(row)
        for row in doc['signal_history']:
            # Event IDs restart with a process; timestamps distinguish imported history.
            self._retained_signals[(row['timestamp'], row['event_id'], row['market'])] = deepcopy(row)

    def _document(self, ended_at=None):
        doc = {**summary(self, self.session_started_at, ended_at),
            'account': self.account_snapshot(), 'performance': self.performance(),
            'positions': self.positions_snapshot(), 'orders': self.history_snapshot('orders'),
            'trades': self.history_snapshot('trades'),
            'signal_history': [e for e in self.signals.store.history()
                               if e['event_id'] > self._session_event_floor] if self.signals else [],
            'paper_status': super().status(), 'equity': envelope(points=list(self.store.equity_curve)),
            'configuration': asdict(self.config), '_store': store_state(self.store)}
        self._remember_document(doc)
        doc['orders'] = envelope(orders=deepcopy(list(self._retained_orders.values())))
        doc['trades'] = envelope(trades=deepcopy(list(self._retained_trades.values())))
        doc['signal_history'] = deepcopy(list(self._retained_signals.values()))
        if self._source_export:
            doc['source_export'] = deepcopy(self._source_export)
            # The imported halted, flat session cannot trade. Preserve the original public
            # performance exactly, including rounding of aggregate statistics.
            if doc['trade_count'] == self._source_export['performance']['trade_count']:
                doc['performance'] = deepcopy(self._source_export['performance'])
        return doc

    def _write_ledger(self, archives, active):
        if not self.session_path:
            return
        self.session_path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(dict(schema_version=1, recovery_policy='NEXT_SESSION',
            archives=archives, active=active), ensure_ascii=False, allow_nan=False)
        fd, name = tempfile.mkstemp(prefix='.paper-session-', dir=self.session_path.parent)
        try:
            with os.fdopen(fd, 'w') as output:
                output.write(payload)
                output.flush()
                os.fsync(output.fileno())
            os.replace(name, self.session_path)
        finally:
            if os.path.exists(name):
                os.unlink(name)

    def _checkpoint(self):
        with self._run_lock, self.store.lock:
            self._write_ledger(self._archives, self._document())
            self._saved_at = time.monotonic()
            self._saved_signature = (self.store.order_sequence, tuple(sorted(self.store.account.risk_halt_reasons)))

    def run_once(self, now=None):
        with self._run_lock:
            super().run_once(now)
            if self.config.TRADING_MODE == 'PAPER':
                signature = (self.store.order_sequence, tuple(sorted(self.store.account.risk_halt_reasons)))
                if signature != self._saved_signature or time.monotonic()-self._saved_at >= 5:
                    self._checkpoint()

    def stop(self):
        super().stop()
        if self.config.TRADING_MODE == 'PAPER':
            self._checkpoint()

    def session(self, run_id=None):
        with self._run_lock, self.store.lock:
            if run_id is None:
                return summary(self, self.session_started_at)
            if run_id == self.store.session_id:
                doc = self._document()
            else:
                doc = next((d for d in self._archives if d['run_id'] == run_id), None)
                if doc is None:
                    raise KeyError(run_id)
            return deepcopy({k:v for k,v in doc.items() if k != '_store'})

    def sessions(self):
        with self._run_lock, self.store.lock:
            keys = {f.name for f in fields(PaperSession)}
            historical = [{k:deepcopy(d[k]) for k in keys} for d in self._archives]
            return envelope(active_run_id=self.store.session_id, recovery_policy='NEXT_SESSION',
                sessions=[summary(self, self.session_started_at), *reversed(historical)])

    def new_session(self, expected_run_id, now=None, *, initial_cash_krw=_DEFAULT_INITIAL_CASH):
        if self.config.TRADING_MODE != 'PAPER':
            raise SessionConflict('Paper engine is not enabled')
        # Omission retains the configured legacy default, including existing API callers.
        cash = (self.config.PAPER_INITIAL_CASH_KRW if initial_cash_krw is _DEFAULT_INITIAL_CASH
                else validate_initial_cash(initial_cash_krw, self.config))
        now = time.time() if now is None else now
        with self._run_lock, self.store.lock:
            if expected_run_id != self.store.session_id:
                raise SessionConflict('Paper session changed; refresh before confirming')
            old = self._document(ended_at=now)
            clean_store = PaperStore(self.config, now)
            clean_store.account = PaperAccount(cash, cash, cash, cash, cash,
                clean_store.account.day, last_update_at=now)
            clean = PaperEngine(self.signals, self.quote_reader, self.config, clean_store)
            active = {**summary(clean, now), 'account':clean.account_snapshot(),
                'performance':clean.performance(), 'positions':clean.positions_snapshot(),
                'orders':clean.history_snapshot('orders'), 'trades':clean.history_snapshot('trades'),
                'signal_history':[], '_store':store_state(clean_store)}
            archives = [*self._archives, old]
            # Persist both sides in one atomic replacement BEFORE changing the active account.
            # A write failure leaves the previous session/account and engine threads intact.
            self._write_ledger(archives, active)
            self._archives = archives
            self._active_markets = frozenset()
            restore_store(self.store, active['_store'])
            self.session_started_at = now
            self._retained_orders, self._retained_trades, self._retained_signals = {}, {}, {}
            self._source_export = None
            while True:
                try: self._prices.get_nowait()
                except queue.Empty: break
            self._overflow.clear()
            self._event_cursor = self.signals.store.event_count if self.signals else 0
            self._session_event_floor = self._event_cursor
            self._saved_signature = (0, ())
            self._saved_at = time.monotonic()
            return envelope(**summary(self, now), account=self.account_snapshot())

    def reset(self, now=None):
        # Preserve the legacy explicitly gated reset API, now with archival semantics.
        self.new_session(self.store.session_id, now)
        return self.account_snapshot()

    def _import_legacy(self, raw):
        if (raw.get('mode') != 'PAPER' or raw.get('real_order') is not False
                or not raw['account']['risk_halt'] or raw['positions']['positions']):
            raise ValueError('Legacy import requires a halted, flat PAPER export')
        a, account, perf, status = self.store.account, raw['account'], raw['performance'], raw['status']
        for f in fields(PaperAccount):
            if f.name in account and f.name != 'positions':
                setattr(a, f.name, deepcopy(account[f.name]))
        for name in ('wins','losses','gross_profit','gross_loss','simulated_slippage_cost'):
            setattr(a, name, perf[name])
        a.sum_net_return_pct = (perf['expectancy_pct'] or 0)*perf['trade_count']
        a.total_holding_seconds = (perf['average_holding_seconds'] or 0)*perf['trade_count']
        a.entries, a.exits = status['entries'], status['exits']
        a.consecutive_losses = status['consecutive_losses']
        a.risk_halt_reasons = set(account['risk_halt_reason'])
        self.store.session_id = raw['run_id']
        self.store.order_sequence = status['orders']
        self.store.orders.extend(deepcopy(raw['orders']['orders']))
        self.store.closed_trades.extend(deepcopy(raw['trades']['trades']))
        self.store.equity_curve.extend(deepcopy(raw.get('equity',{}).get('points',[])))
        self.store.blocked_counts.update(status['blocked_entries'])
        self.store.blocked_entry_count = status['blocked_entry_event_count']
        self.store.exit_blocked_counts.update(status['blocked_exit_attempts'])
        self.session_started_at = raw['started_at']
        self._source_export = deepcopy(raw)
        self._remember_document(raw)
        self._event_cursor = self.signals.store.event_count if self.signals else 0


class NewSessionRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    confirm: StrictStr
    expected_run_id: StrictStr
    initial_cash_krw: float | None = Field(default=None, strict=True, gt=0, allow_inf_nan=False)

    @field_validator('initial_cash_krw', mode='before')
    @classmethod
    def cash_is_number(cls, value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError('Initial cash must be a JSON number')
        try:
            finite = math.isfinite(value)
        except OverflowError:
            finite = False
        if not finite:
            # Do not echo NaN/Infinity in FastAPI's JSON validation response.
            raise HTTPException(422, 'Initial cash must be finite')
        return value


def register_session_routes(app, paper_reader):
    def require_paper():
        engine = paper_reader()
        if (engine is None or engine.config.TRADING_MODE != 'PAPER'
                or not isinstance(engine, SessionPaperEngine)):
            raise HTTPException(503, 'Paper sessions are not enabled')
        return engine

    @app.get('/api/paper/session')
    def get_session(run_id: str | None = None):
        try:
            return require_paper().session(run_id)
        except KeyError:
            raise HTTPException(404, 'Paper session not found')

    @app.get('/api/paper/sessions')
    def get_sessions():
        return require_paper().sessions()

    @app.get('/api/paper/session/options')
    def session_options():
        config = require_paper().config
        return envelope(default_initial_cash_krw=config.PAPER_INITIAL_CASH_KRW,
            minimum_initial_cash_krw=minimum_initial_cash(config), currency='KRW')

    @app.post('/api/paper/session/new')
    def new_session(body: NewSessionRequest = Body(...)):
        engine = require_paper()
        if body.confirm != 'NEW_PAPER_SESSION':
            raise HTTPException(400, 'Explicit Paper session confirmation required')
        try:
            kwargs = ({'initial_cash_krw': body.initial_cash_krw}
                      if 'initial_cash_krw' in body.model_fields_set else {})
            return engine.new_session(body.expected_run_id, **kwargs)
        except SessionConflict as error:
            raise HTTPException(409, str(error))
        except ValueError as error:
            raise HTTPException(422, str(error))
        except OSError:
            raise HTTPException(503, 'Paper session could not be saved; previous session retained')
