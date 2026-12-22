"""Read-only confirmation progress must not change signal or Paper execution semantics."""
from types import SimpleNamespace
import time

from fastapi.testclient import TestClient
import pytest

import v1_backend_final as backend
from signal_engine import SignalConfig, SignalEngine, SignalStore
from paper_trading import PaperConfig, PaperEngine, PaperStore
from test_signal_engine import NOW, transition
from test_paper_trading import quote


@pytest.mark.parametrize('score,side', [(80, 'BUY'), (-80, 'SELL')])
def test_progress_preserves_first_timestamp_until_confirmed(score, side):
    store = SignalStore()
    for i in range(2):
        state = transition(store, score, NOW+i)
        assert state['signal'] == 'HOLD'
        assert state['pending_signal'] == side
        assert state['confirmation_count'] == i+1
        assert state['confirmation_required'] == 3
        assert state['pending_since'] == NOW
        assert store.history() == []
    state = transition(store, score, NOW+2)
    assert state['signal'] == side
    assert state['pending_signal'] is None and state['pending_since'] is None
    assert state['confirmation_count'] == 0  # Existing wire semantics are retained.
    assert state['confirmation_required'] == 3
    assert [(e['new_signal'], e['timestamp']) for e in store.history()] == [(side, NOW+2)]


def test_interruption_and_direction_switch_restart_pending_since():
    store = SignalStore()
    transition(store, 80, NOW)
    stopped = transition(store, 0, NOW+1)
    assert stopped['pending_since'] is None and stopped['confirmation_count'] == 0
    assert transition(store, 80, NOW+2)['pending_since'] == NOW+2
    switched = transition(store, -80, NOW+3)
    assert switched['pending_signal'] == 'SELL'
    assert switched['pending_since'] == NOW+3 and switched['confirmation_count'] == 1
    assert store.event_count == 0


@pytest.mark.parametrize('reason', ['stale_trade', 'not_scanner_candidate', 'signal_engine_stopped'])
def test_invalidation_clears_pending_progress(reason):
    store = SignalStore()
    transition(store, 80, NOW)
    store.invalidate('KRW-AAA', reason, NOW+1)
    state = store.get('KRW-AAA')
    assert state['signal'] == 'HOLD'
    assert state['pending_signal'] is None and state['pending_since'] is None
    assert state['confirmation_count'] == 0


def test_confirmation_target_does_not_bypass_existing_cooldown():
    store = SignalStore()
    for i in range(3): transition(store, 80, NOW+i)
    for i in range(3, 7):
        state = transition(store, -80, NOW+i)
        assert state['signal'] == 'BUY'
        assert state['pending_signal'] == 'SELL'
        assert state['pending_since'] == NOW+3
        assert state['confirmation_count'] == i-2
    assert transition(store, -80, NOW+7)['signal'] == 'SELL'
    assert [e['new_signal'] for e in store.history()] == ['BUY', 'SELL']


def test_required_comes_from_config_and_markets_are_independent():
    store = SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=4))
    transition(store, 80, NOW, market='KRW-AAA')
    transition(store, -80, NOW+1, market='KRW-BBB')
    a = transition(store, 80, NOW+2, market='KRW-AAA')
    b = store.get('KRW-BBB')
    assert a['confirmation_required'] == b['confirmation_required'] == 4
    assert a['pending_since'] == NOW and b['pending_since'] == NOW+1
    a['pending_since'] = 0
    assert store.get('KRW-AAA')['pending_since'] == NOW


def test_bulk_and_detail_api_expose_pending_but_buy_filter_remains_confirmed_only(monkeypatch):
    engine = SignalEngine(SimpleNamespace())
    now = time.time()
    transition(engine.store, 80, now)
    monkeypatch.setattr(backend, 'signal_engine', engine)
    with TestClient(backend.app) as client:
        bulk = client.get('/api/signals').json()
        detail = client.get('/api/signals/KRW-AAA').json()
        for state in (bulk[0], detail):
            assert state['signal'] == 'HOLD' and state['pending_signal'] == 'BUY'
            assert state['confirmation_count'] == 1 and state['confirmation_required'] == 3
            assert state['pending_since'] == now
            assert state['actionable'] is False
        assert client.get('/api/signals?signal=BUY').json() == []
        assert client.get('/api/signals/history').json() == []


def test_pending_buy_and_sell_do_not_generate_paper_orders():
    signals = SimpleNamespace(store=SignalStore())
    config = PaperConfig()
    quotes = {'KRW-AAA': quote(NOW)}
    paper = PaperEngine(signals, quotes.get, config, PaperStore(config, NOW))
    for i in range(3):
        now = NOW+i
        quotes['KRW-AAA'] = quote(now)
        state = transition(signals.store, 80, now)
        paper.run_once(now+.01)
        assert len(paper.store.orders) == (1 if i == 2 else 0)
        if i < 2: assert state['pending_signal'] == 'BUY'
    assert paper.store.account.entries == 1
    for i in range(3, 8):
        now = NOW+i
        quotes['KRW-AAA'] = quote(now)
        state = transition(signals.store, -80, now)
        paper.run_once(now+.01)
        assert len(paper.store.orders) == (2 if i == 7 else 1)
        if i < 7:
            assert state['pending_signal'] == 'SELL'
            assert len(paper.store.account.positions) == 1
    assert [o['side'] for o in paper.store.orders] == ['BUY', 'SELL']
    assert all(o['mode'] == 'PAPER' and o['real_order'] is False for o in paper.store.orders)
