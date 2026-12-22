"""Permanent regression of session lifecycle; live proof is collected separately."""
from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path
from types import SimpleNamespace
import time

from fastapi.testclient import TestClient
import pytest

import v1_backend_final as backend
from paper_sessions import SessionPaperEngine, SessionConflict
from paper_trading import PaperConfig, PaperStore
from test_paper_trading import Harness, NOW


def harness(tmp_path=None, **config):
    h = Harness(**config)
    h.engine = SessionPaperEngine(h.signals, lambda m:h.quotes.get(m), h.config,
        PaperStore(h.config, h.now), session_path=tmp_path/'sessions.json' if tmp_path else None)
    return h


def halted(h):
    # Reach the actual configured limit with filled losing trades, without lowering it.
    for i in range(h.config.MAX_CONSECUTIVE_LOSSES):
        market = f'KRW-LOSS{i}'
        h.signal(market=market)
        h.close(99., market)
    assert h.engine.session()['status'] == 'HALTED'
    return h.engine.session()['run_id']


def test_halted_session_preserves_trades_pnl_and_performance(tmp_path):
    h=harness(tmp_path); old=halted(h)
    before=h.engine.session(old); config=asdict(h.config)
    current=h.engine.new_session(old,h.now+1)
    saved=h.engine.session(old)
    assert saved['status']=='HALTED' and saved['ended_at']==h.now+1
    assert saved['consecutive_losses']==h.config.MAX_CONSECUTIVE_LOSSES
    for key in ('orders','trades','performance','positions','net_pnl','ending_equity'):
        assert saved[key]==before[key]
    assert current['run_id']!=old and current['status']=='RUNNING'
    assert current['initial_cash']==h.config.PAPER_INITIAL_CASH_KRW
    assert current['account']['open_positions']==0
    assert current['consecutive_losses']==0 and current['risk_halt'] is False
    assert current['account']['realized_pnl']==0 and current['account']['unrealized_pnl']==0
    assert current['trade_count']==0 and current['net_pnl']==0
    assert current['mode']=='PAPER' and current['real_order'] is False
    assert asdict(h.engine.config)==config
    assert h.engine.sessions()['recovery_policy']=='NEXT_SESSION'
    assert len(h.engine.sessions()['sessions'])==2
    restarted=SessionPaperEngine(h.signals,lambda _:None,h.config,session_path=tmp_path/'sessions.json')
    assert restarted.session(old)==saved
    assert restarted.session()['run_id']==current['run_id']


def test_cooldown_and_next_day_do_not_clear_consecutive_loss_halt(tmp_path):
    h=harness(tmp_path); old=halted(h)
    h.now+=86400*2
    h.signal(market='KRW-NEW')
    assert not h.engine.store.account.positions
    assert h.engine.session()['run_id']==old
    assert h.engine.session()['consecutive_losses']==h.config.MAX_CONSECUTIVE_LOSSES
    assert h.engine.session()['risk_halt'] is True
    assert h.engine.store.blocked_counts['CONSECUTIVE_LOSSES_LIMIT']>0
    restarted=SessionPaperEngine(h.signals,lambda _:None,h.config,session_path=tmp_path/'sessions.json')
    assert restarted.session()['status']=='HALTED'
    assert restarted.session()['consecutive_losses']==h.config.MAX_CONSECUTIVE_LOSSES


def test_new_session_consumes_preexisting_buy_and_preserves_signal_state():
    h=harness(); h.signal()
    old=h.engine.session()['run_id']; states=deepcopy(h.signals.store.history())
    count=h.engine.run_count; reader=h.engine.quote_reader; store=h.signals.store
    h.engine.new_session(old,h.now)
    h.engine.run_once(h.now)
    assert h.engine.run_count==count+1
    assert h.engine.quote_reader is reader and h.engine.signals.store is store
    assert h.signals.store.history()==states
    assert not h.engine.store.orders and not h.engine.store.account.positions
    assert h.engine.session(h.engine.store.session_id)['signal_history']==[]
    assert h.engine.session(old)['positions']['positions']
    assert h.engine.session(old)['status']=='COMPLETED'


def test_stale_confirmation_cannot_create_two_new_sessions():
    h=harness(); old=h.engine.session()['run_id']
    new=h.engine.new_session(old)
    with pytest.raises(SessionConflict): h.engine.new_session(old)
    assert h.engine.session()['run_id']==new['run_id']
    assert len(h.engine.sessions()['sessions'])==2


def test_storage_failure_keeps_old_account_and_halt(tmp_path,monkeypatch):
    h=harness(tmp_path); old=halted(h); before=h.engine.session(old)
    def fail(*args): raise OSError('disk unavailable')
    monkeypatch.setattr(h.engine,'_write_ledger',fail)
    with pytest.raises(OSError): h.engine.new_session(old)
    assert h.engine.session(old)==before
    assert h.engine.session()['risk_halt'] and len(h.engine.sessions()['sessions'])==1


def test_retained_trades_survive_bounded_cache_and_session_rotation(tmp_path):
    h=harness(tmp_path,PAPER_HISTORY_LIMIT=2)
    for i in range(5):
        h.signal(market=f'KRW-PROFIT{i}'); h.close(105.,f'KRW-PROFIT{i}')
    assert len(h.engine.store.closed_trades)==2
    old=h.engine.session()['run_id']; h.engine.new_session(old,h.now)
    saved=h.engine.session(old)
    assert len(saved['trades']['trades'])==5 and len(saved['orders']['orders'])==10
    assert saved['net_pnl']==pytest.approx(sum(t['net_pnl'] for t in saved['trades']['trades']))


def test_legacy_export_import_preserves_actual_values(tmp_path):
    h=harness(); old=halted(h)
    raw=dict(mode='PAPER',real_order=False,run_id=old,started_at=NOW,
        account=h.engine.account_snapshot(),performance=h.engine.performance(),
        positions=h.engine.positions_snapshot(),orders=h.engine.history_snapshot('orders'),
        trades=h.engine.history_snapshot('trades'),signal_history=h.signals.store.history(),
        status=h.engine.status())
    source=tmp_path/'import.json'; source.write_text(json.dumps(raw))
    imported=SessionPaperEngine(h.signals,lambda _:None,h.config,
        session_path=tmp_path/'sessions.json',import_path=source)
    assert imported.session()['run_id']==old and imported.session()['status']=='HALTED'
    imported.new_session(old)
    saved=imported.session(old)
    for key in ('orders','trades','performance'):
        assert saved[key]==raw[key]
    assert saved['source_export']==raw
    assert json.loads(source.read_text())==raw


def test_session_routes_confirmation_paper_only_and_archive(monkeypatch,tmp_path):
    h=harness(tmp_path); old=halted(h)
    monkeypatch.setattr(backend,'paper_engine',h.engine)
    scanner=object(); websocket=object()
    monkeypatch.setattr(backend,'scanner_manager',scanner)
    monkeypatch.setattr(backend,'ws_manager',websocket)
    monkeypatch.setattr(backend,'signal_engine',h.signals)
    c=TestClient(backend.app)
    assert c.get('/api/paper/session').json()['status']=='HALTED'
    assert c.post('/api/paper/session/new',json={}).status_code==422
    assert c.post('/api/paper/session/new',json=dict(confirm='yes',expected_run_id=old)).status_code==400
    payload=dict(confirm='NEW_PAPER_SESSION',expected_run_id=old)
    r=c.post('/api/paper/session/new',json=payload)
    assert r.status_code==200 and r.json()['risk_halt'] is False
    assert c.post('/api/paper/session/new',json=payload).status_code==409
    assert len(c.get('/api/paper/sessions').json()['sessions'])==2
    archived=c.get('/api/paper/session',params=dict(run_id=old)).json()
    assert archived['status']=='HALTED' and archived['trades']['trades']
    assert c.get('/api/paper/session?run_id=unknown').status_code==404
    assert backend.scanner_manager is scanner and backend.ws_manager is websocket
    assert backend.signal_engine is h.signals
    assert r.json()['mode']=='PAPER' and r.json()['real_order'] is False


def test_signal_only_cannot_create_paper_session(monkeypatch):
    h=harness(TRADING_MODE='SIGNAL_ONLY')
    monkeypatch.setattr(backend,'paper_engine',h.engine)
    c=TestClient(backend.app)
    assert c.get('/api/paper/session').status_code==503
    assert c.post('/api/paper/session/new',json=dict(confirm='NEW_PAPER_SESSION',expected_run_id=h.engine.store.session_id)).status_code==503


def test_thread_keeps_running_across_session_change():
    h=harness(); h.engine.start()
    try:
        thread=h.engine._thread
        for _ in range(30):
            if h.engine.run_count: break
            time.sleep(.01)
        before=h.engine.run_count
        h.engine.new_session(h.engine.session()['run_id'])
        for _ in range(30):
            if h.engine.run_count>before: break
            time.sleep(.01)
        assert h.engine._thread is thread and thread.is_alive()
        assert h.engine.run_count>before and h.engine.status()['running']
    finally: h.engine.stop()


def test_legacy_reset_archives_instead_of_deleting():
    h=harness(); old=halted(h); trades=h.engine.history_snapshot('trades')
    h.engine.reset(h.now)
    assert h.engine.session(old)['trades']==trades
    assert h.engine.session()['run_id']!=old
