"""V5.5.2 permanent offline tests; synthetic fills are never live evidence."""
from copy import deepcopy
from dataclasses import asdict
import json
import pytest
from fastapi.testclient import TestClient
import v1_backend_final as backend
from paper_sessions import SessionPaperEngine, minimum_initial_cash
from test_paper_sessions import harness, halted
from evaluation_api import session_metrics


def test_custom_cash_clean_account_immutable_config_and_restart(tmp_path):
    h=harness(tmp_path);old=halted(h);before=h.engine.session(old)
    config=asdict(h.config);signal_config=asdict(h.signals.store.config)
    result=h.engine.new_session(old,h.now+1,initial_cash_krw=12_345_678)
    run=result['run_id'];a=result['account']
    assert run!=old and result['initial_cash']==12_345_678
    assert a['initial_cash']==a['cash']==a['equity']==12_345_678
    assert a['open_positions']==a['realized_pnl']==a['unrealized_pnl']==0
    assert result['consecutive_losses']==0 and result['risk_halt'] is False
    assert result['mode']=='PAPER' and result['real_order'] is False
    for key in ('orders','trades','performance','initial_cash','net_pnl','ending_equity'):
        assert h.engine.session(old)[key]==before[key]
    assert asdict(h.engine.config)==config and asdict(h.signals.store.config)==signal_config
    ledger=json.loads((tmp_path/'sessions.json').read_text())
    assert ledger['active']['initial_cash']==ledger['active']['_store']['account']['initial_cash']==12_345_678
    restarted=SessionPaperEngine(h.signals,lambda _:None,h.config,session_path=tmp_path/'sessions.json')
    assert restarted.session()['run_id']==run
    assert restarted.account_snapshot()['initial_cash']==restarted.account_snapshot()['cash']==12_345_678
    public=restarted.session(run);public['initial_cash']=1
    restarted.run_once(h.now+2)
    assert restarted.session()['initial_cash']==12_345_678
    archived=deepcopy(restarted.session(old))
    next_session=restarted.new_session(run,h.now+3)
    assert next_session['initial_cash']==config['PAPER_INITIAL_CASH_KRW']
    assert restarted.session(old)==archived
    assert restarted.session(run)['initial_cash']==12_345_678


@pytest.mark.parametrize('value',[None,True,False,'10000000','',0,-1,float('nan'),float('inf'),-float('inf'),5000])
def test_invalid_cash_leaves_session_and_ledger_unchanged(tmp_path,value):
    h=harness(tmp_path);run=h.engine.store.session_id
    before=(tmp_path/'sessions.json').read_bytes()
    with pytest.raises(ValueError):h.engine.new_session(run,initial_cash_krw=value)
    assert h.engine.store.session_id==run
    assert (tmp_path/'sessions.json').read_bytes()==before


@pytest.mark.parametrize('value',[None,True,False,'12345678','',0,-1,5000,{},[]])
def test_api_rejects_invalid_initial_cash(monkeypatch,value):
    h=harness();monkeypatch.setattr(backend,'paper_engine',h.engine)
    run=h.engine.store.session_id
    c=TestClient(backend.app)
    r=c.post('/api/paper/session/new',json=dict(confirm='NEW_PAPER_SESSION',expected_run_id=run,initial_cash_krw=value))
    assert r.status_code==422
    assert h.engine.store.session_id==run


def test_api_default_custom_options_and_no_mutation_endpoint(monkeypatch):
    h=harness(PAPER_INITIAL_CASH_KRW=9_000_000);monkeypatch.setattr(backend,'paper_engine',h.engine)
    c=TestClient(backend.app)
    options=c.get('/api/paper/session/options').json()
    assert options['default_initial_cash_krw']==9_000_000
    assert options['minimum_initial_cash_krw']==minimum_initial_cash(h.config)==5002.5
    for cash in (None,12_345_678,5002.5):
        payload=dict(confirm='NEW_PAPER_SESSION',expected_run_id=h.engine.store.session_id)
        if cash is not None:payload['initial_cash_krw']=cash
        r=c.post('/api/paper/session/new',json=payload)
        assert r.status_code==200
        assert r.json()['account']['cash']==(cash if cash is not None else 9_000_000)
    before=h.engine.session()
    assert c.patch('/api/paper/session',json={'initial_cash':1}).status_code==405
    assert h.engine.session()==before


@pytest.mark.parametrize('token',['NaN','Infinity','-Infinity','1e999'])
def test_nonfinite_json_never_becomes_server_error(monkeypatch,token):
    h=harness();monkeypatch.setattr(backend,'paper_engine',h.engine)
    run=h.engine.store.session_id
    body=json.dumps(dict(confirm='NEW_PAPER_SESSION',expected_run_id=run))[:-1]+',"initial_cash_krw":'+token+'}'
    r=TestClient(backend.app).post('/api/paper/session/new',content=body,headers={'Content-Type':'application/json'})
    assert r.status_code==422 and h.engine.store.session_id==run


def test_eval_projection_reuses_existing_metrics_without_history_mutation():
    original=dict(initial_cash=20_000_000,ending_equity=21_000_000,net_pnl=1_000_000,max_drawdown=.02)
    before=deepcopy(original);result=session_metrics(original)
    assert result['net_pnl_krw']==1_000_000
    assert result['net_return_pct']==pytest.approx(5)
    assert result['max_drawdown_pct']==2
    assert original==before
    assert session_metrics(dict(initial_cash=10,ending_equity=10,net_pnl=0))['max_drawdown_pct'] is None
    assert session_metrics(dict(initial_cash=10,ending_equity=10,performance={'max_drawdown':.03}))['max_drawdown_pct']==3


def test_sizing_scales_with_equity_using_unchanged_original_formula():
    results=[]
    for cash in (10_000_000,20_000_000):
        h=harness();h.engine.new_session(h.engine.store.session_id,h.now,initial_cash_krw=cash)
        h.signal()
        assert len(h.engine.store.orders)==1
        results.append(h.engine.store.orders[-1]['notional'])
        assert h.engine.store.account.initial_cash==cash
    assert results[1]==pytest.approx(2*results[0])


def test_evaluation_adapter_persists_custom_cash_and_scanner_identity(tmp_path):
    from evaluation_runtime import EvaluationPaperEngine
    from evaluation_storage import EvaluationStore
    from types import SimpleNamespace
    from signal_engine import SignalConfig, SignalStore
    h=harness();scanner=None;signals=SimpleNamespace(config=SignalConfig(),store=SignalStore(),scanner=scanner)
    path=tmp_path/'evaluation.db';ledger=tmp_path/'session.json'
    store=EvaluationStore(path=path)
    engine=EvaluationPaperEngine(signals,lambda _:None,h.config,session_path=ledger,evaluation_store=store)
    try:
        old=engine.store.session_id
        new=engine.new_session(old,h.now,initial_cash_krw=12_345_678)
        assert engine.signals is signals and engine.signals.scanner is scanner
        engine.run_once(h.now+1);assert engine.run_count>0
        assert store.flush()
        row=store.query('sessions',new['run_id'])[0]
        assert row['initial_cash']==12_345_678
        assert row['config_snapshot']['paper']==asdict(h.config)
    finally:engine.stop()
    store=EvaluationStore(path=path)
    engine=EvaluationPaperEngine(signals,lambda _:None,h.config,session_path=ledger,evaluation_store=store)
    try:
        assert engine.store.session_id==new['run_id']
        assert engine.account_snapshot()['initial_cash']==12_345_678
        assert engine.account_snapshot()['cash']==12_345_678
    finally:engine.stop()
