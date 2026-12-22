"""Permanent offline evaluation regressions. Synthetic data is never live evidence."""
from dataclasses import replace
from types import SimpleNamespace
import time
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from evaluation_storage import EvaluationStore, EvaluationConfig, STRATEGY_VERSION
from evaluation_service import EvaluationService, HORIZONS, bucket
from evaluation_runtime import EvaluationPaperEngine
from evaluation_api import register_evaluation_routes
from signal_engine import SignalConfig, SignalStore
from paper_trading import PaperConfig, PaperStore
from test_signal_engine import NOW, transition
from test_paper_trading import quote

@pytest.fixture
def store(tmp_path):
    s=EvaluationStore(path=tmp_path/'evaluation.db');yield s;s.close()

def event(side='BUY',at=NOW,number=1):
    return dict(event_id=number,market='KRW-AAA',new_signal=side,previous_signal='HOLD',timestamp=at,price=100.,directional_score=80 if side=='BUY' else -80,confidence=90.)

def add_op(svc,side='BUY',run='r1'):
    e=event(side);svc.on_transition(run,e,dict(scanner_rank=2,scanner_score=80,confirmation_required=3,confidence=90,directional_score=e['directional_score']),dict(at=NOW-2,price=99));return e

def test_restart_session_and_strategy_persistence(tmp_path):
    path=tmp_path/'persistent.db';s=EvaluationStore(path=path)
    s.put('sessions','run',dict(run_id='run',timestamp=NOW,status='HALTED'));assert s.flush();s.close()
    s=EvaluationStore(path=path)
    try:
        r=s.query('sessions')[0];assert r['run_id']=='run' and r['status']=='HALTED'
        assert r['strategy_version']==STRATEGY_VERSION and r['mode']=='PAPER' and r['real_order'] is False
    finally:s.close()

@pytest.mark.parametrize('horizon',HORIZONS)
@pytest.mark.parametrize('side',['BUY','SELL'])
def test_forward_horizons_and_sell_is_not_short(store,horizon,side):
    q={};svc=EvaluationService(store,lambda m:q);add_op(svc,side)
    q.update(price=110.,last_price_at=NOW+horizon*60);svc.observe_outcomes(NOW+horizon*60);store.flush()
    row=store.query('opportunities')[0]
    assert row[f'return_{horizon}m']==pytest.approx(10.) and row[f'price_{horizon}m']==110
    assert row[f'observed_at_{horizon}m']==q['last_price_at'] and row['signal']==side
    assert row['entered'] is False and store.query('orders')==[]

def test_stale_price_is_not_a_forward_outcome(store):
    svc=EvaluationService(store,lambda m:dict(price=130,last_price_at=NOW+59));add_op(svc)
    svc.observe_outcomes(NOW+60);store.flush();assert store.query('opportunities')[0]['return_1m'] is None
    svc.observe_outcomes(NOW+80);store.flush();row=store.query('opportunities')[0]
    assert row['return_1m'] is None and row['outcome_1m_status']=='MISSED' and row['return_5m'] is None

def test_restart_never_fabricates_missing_horizons(tmp_path):
    path=tmp_path/'restart.db';s=EvaluationStore(path=path);svc=EvaluationService(s,lambda m:dict(price=101,last_price_at=NOW+60))
    add_op(svc);svc.observe_outcomes(NOW+60);s.flush();s.close()
    s=EvaluationStore(path=path);svc=EvaluationService(s,lambda m:dict(price=999,last_price_at=NOW+300));svc.observe_outcomes(NOW+300);s.flush()
    try:
        r=s.query('opportunities')[0];assert r['return_1m']==pytest.approx(1.) and r['return_5m'] is None and r['outcome_status']=='INTERRUPTED'
    finally:s.close()

def test_blocked_opportunity_and_confirmation_metrics(store):
    svc=EvaluationService(store,lambda m:dict(price=95,last_price_at=NOW+60));e=add_op(svc)
    svc.update_opportunity('r1',e,dict(entered=False,blocked_reason=['MAX_OPEN_POSITIONS']));svc.observe_outcomes(NOW+60);store.flush();r=store.query('opportunities')[0]
    assert r['blocked_reason']==['MAX_OPEN_POSITIONS'] and r['return_1m']==pytest.approx(-5)
    assert r['confirmation_latency_ms']==2000 and r['first_condition_price']==99 and r['confirmed_price']==100
    assert r['confirmation_price_change_pct']==pytest.approx((100/99-1)*100)

def test_run_and_strategy_isolation(store):
    for run,version in [('a',STRATEGY_VERSION),('b',STRATEGY_VERSION),('a','FUTURE_TEST_ONLY')]:store.put('trades',run,dict(run_id=run,timestamp=NOW,net_pnl=1),version)
    store.flush()
    assert len(store.query('trades','a'))==len(store.query('trades','b'))==len(store.query('trades','a','FUTURE_TEST_ONLY'))==1
    assert len(store.query('trades',version=None))==3

def test_database_failure_is_nonblocking_and_replayed(store,monkeypatch):
    original=store._write_batch
    monkeypatch.setattr(store,'_write_batch',lambda rows:(_ for _ in ()).throw(OSError('offline')))
    start=time.perf_counter();assert store.put('orders','o1',dict(run_id='r',timestamp=NOW));assert time.perf_counter()-start<.1
    store.flush();assert store.query('orders')[0]['run_id']=='r'
    assert store.storage()['persistence']=='IN_MEMORY_FALLBACK' and store.write_errors>0
    monkeypatch.setattr(store,'_write_batch',original);store.drain_once()
    assert store.storage()['fallback_records']==0

def test_bounded_queue_and_dropped_metric(tmp_path):
    s=EvaluationStore(EvaluationConfig(EVALUATION_QUEUE_SIZE=1),path=tmp_path/'q.db',start=False)
    try:
        assert s.put('signals','1',dict(run_id='r',timestamp=NOW))
        assert not s.put('signals','2',dict(run_id='r',timestamp=NOW))
        assert s.dropped_records==1 and s.max_queue_depth==1
        s.flush();assert len(s.query('signals'))==1
    finally:s.close()

def test_retention_opt_in_and_protected_records(store):
    for k in ('sessions','trades','orders','signals','summaries'):store.put(k,k,dict(run_id='r',timestamp=NOW-100*86400))
    store.flush();assert store.cleanup(NOW)==0
    store.config=replace(store.config,EVALUATION_CLEANUP_ENABLED=True);assert store.cleanup(NOW)==1
    assert store.query('signals')==[]
    for k in ('sessions','trades','orders','summaries'):assert store.query(k)

@pytest.mark.parametrize('value,kind,expected',[(60,'confidence','60~70'),(70,'confidence','70~80'),(80,'confidence','80~90'),(100,'confidence','90~100'),(40,'direction','40~50'),(-59,'direction','50~60'),(65,'direction','60~70'),(-90,'direction','70+'),(1,'rank','1~5'),(6,'rank','6~10'),(20,'rank','11~20'),(None,'rank','UNKNOWN'),(2000,'confirmation','2~3s')])
def test_bucket_boundaries(value,kind,expected):assert bucket(value,kind)==expected

def test_aggregation_fee_slippage_exit_and_cost_loss(store):
    rows=[dict(trade_id='a',run_id='r',timestamp=NOW,net_pnl=-1,gross_pnl=3,total_fee=4,simulated_slippage=2,exit_reason='STOP_LOSS',confidence=65,directional_score=45,scanner_rank=3,mfe_pct=2,mae_pct=-1,holding_seconds=60),dict(trade_id='b',run_id='r',timestamp=NOW+1,net_pnl=9,gross_pnl=10,total_fee=1,simulated_slippage=1,exit_reason='TAKE_PROFIT',confidence=95,directional_score=75,scanner_rank=8,mfe_pct=5,mae_pct=-2,holding_seconds=120)]
    for r in rows:store.put('trades',r['trade_id'],r)
    store.flush();a=EvaluationService(store).analysis('r');s=a['summary']
    assert s['fees']==5 and s['simulated_slippage']==3 and s['gross_pnl']==13 and s['net_pnl']==8
    assert s['profit_factor']==9 and s['expectancy']==4 and s['win_rate']==.5
    assert s['gross_positive_net_negative_count']==1 and s['avg_mfe']==3.5 and s['avg_mae']==-1.5
    assert {r['bucket'] for r in a['by-exit-reason']}=={'STOP_LOSS','TAKE_PROFIT'}
    assert {r['bucket'] for r in a['by-rank']}=={'1~5','6~10'}

def test_apis_storage_csv_json_and_filters(store):
    svc=EvaluationService(store);add_op(svc);store.put('trades','t',dict(run_id='r1',timestamp=NOW,market='=danger',net_pnl=1));store.flush()
    app=FastAPI();register_evaluation_routes(app,lambda:SimpleNamespace(config=PaperConfig(),evaluation=svc))
    with TestClient(app) as c:
        for p in ('summary','storage','sessions','trades','opportunities','blocked','by-market','by-confidence','by-direction','by-rank','by-exit-reason'):assert c.get('/api/evaluation/'+p).status_code==200
        s=c.get('/api/evaluation/storage').json();assert s['database_size_bytes']>0 and s['record_counts']['opportunities']==1
        text=c.get('/api/evaluation/export/trades.csv').text;assert STRATEGY_VERSION in text and "'=danger" in text
        assert c.get('/api/evaluation/export/trades.json').json()[0]['mode']=='PAPER'
        assert c.get('/api/evaluation/export/paper_state.json').status_code==404
        assert c.get('/api/evaluation/trades?run_id=other').json()['records']==[]
        assert c.get('/api/evaluation/trades?limit=1001').status_code==422

class Harness:
    def __init__(self,p):
        self.q=quote(NOW);self.signals=SimpleNamespace(config=SignalConfig(),store=SignalStore(),scanner=None)
        self.db=EvaluationStore(path=p/'eval.db');cfg=PaperConfig()
        self.engine=EvaluationPaperEngine(self.signals,lambda m:self.q,cfg,PaperStore(cfg,NOW),session_path=p/'paper.json',evaluation_store=self.db)
    def signal(self,score,offset):
        now=NOW+offset;self.q=quote(now);s=transition(self.signals.store,score,now)
        self.engine.run_once(now+.01);self.db.flush();return s
    def close(self):self.engine.stop()

def test_entry_exit_mfe_mae_equity_and_pending(tmp_path):
    h=Harness(tmp_path)
    try:
        h.signal(80,0);h.signal(80,1);assert h.db.query('orders')==[]
        h.signal(80,2);entry=h.db.query('entry_snapshots')[0]
        assert entry['fill_price']>100 and entry['quantity']>0 and entry['fee']>0
        assert entry['confirmation_required']==entry['confirmation_count']==3
        assert entry['pending_since']==NOW and entry['first_condition_price']==100
        h.engine._mark('KRW-AAA',101,NOW+3,NOW+3);h.engine._mark('KRW-AAA',99.8,NOW+4,NOW+4)
        for i in range(5,8):h.signal(-80,i)
        t=h.db.query('trades')[0];x=h.db.query('exit_snapshots')[0]
        assert t['mfe_pct']>0 and t['mae_pct']<0
        assert t['mfe_krw']==pytest.approx((101-entry['fill_price'])*entry['quantity'])
        assert t['highest_price']==101 and t['lowest_price']==99.8
        assert x['exit_reason']=='SIGNAL_SELL' and x['current_signal']=='SELL' and x['total_fee']>0
        assert len(h.db.query('equity'))==1
        h.engine.run_once(NOW+10.02);h.db.flush();assert len(h.db.query('equity'))==2
        assert [o['side'] for o in h.db.query('orders')]==['BUY','SELL']
    finally:h.close()

def test_runtime_halt_persists_blocked_buy(tmp_path):
    h=Harness(tmp_path)
    try:
        h.engine.store.account.risk_halt_reasons.add('CONSECUTIVE_LOSSES_LIMIT')
        for i in range(3):h.signal(80,i)
        assert h.db.query('orders')==[] and h.db.query('blocked')[0]['blocked_reason']==['CONSECUTIVE_LOSSES_LIMIT']
        assert h.db.query('opportunities')[0]['entered'] is False
    finally:h.close()

def test_new_session_preserves_old_rows(tmp_path):
    h=Harness(tmp_path)
    try:
        for i in range(3):h.signal(80,i)
        old=h.engine.store.session_id;new=h.engine.new_session(old,NOW+5)['run_id'];h.db.flush()
        assert old!=new and len(h.db.query('sessions'))==2
        assert len(h.db.query('orders',old))==1 and h.db.query('orders',new)==[]
        assert h.engine.store.account.positions=={} and h.engine.store.account.consecutive_losses==0
    finally:h.close()

def test_import_never_invents_features(store):
    doc=dict(run_id='old',started_at=NOW,status='HALTED',mode='PAPER',real_order=False,account={'cash':100},orders={'orders':[]},trades={'trades':[]},signal_history=[event()])
    EvaluationService(store).import_document(doc);r=store.query('opportunities')[0]
    assert r['scanner_rank'] is None and r['volume_ratio_1m'] is None and r['return_60m'] is None
    assert r['source']=='legacy_import' and r['strategy_version']==STRATEGY_VERSION

def test_paper_account_and_position_restore_from_background_checkpoint(tmp_path):
    h=Harness(tmp_path)
    for i in range(3):h.signal(80,i)
    run=h.engine.store.session_id;cash=h.engine.store.account.cash;order=h.db.query('orders')[0]
    h.close();resumed=Harness(tmp_path)
    try:
        assert resumed.engine.store.session_id==run and resumed.engine.store.account.cash==cash
        assert 'KRW-AAA' in resumed.engine.store.account.positions
        assert resumed.db.query('orders')[0]==order
        assert resumed.db.query('entry_snapshots')[0]['first_condition_price']==100
    finally:resumed.close()

def test_observations_leave_original_paper_algorithm_unchanged(tmp_path):
    from dataclasses import asdict
    from paper_trading import PaperEngine
    h=Harness(tmp_path)
    baseline_signals=SimpleNamespace(store=SignalStore())
    cfg=PaperConfig();baseline_store=PaperStore(cfg,NOW);baseline_store.session_id=h.engine.store.session_id
    baseline=PaperEngine(baseline_signals,lambda m:h.q,cfg,baseline_store)
    try:
        for i,score in enumerate([80,80,80,25,0,-80,-80,-80,0,80,80,80]):
            now=NOW+i;h.q=quote(now)
            transition(h.signals.store,score,now);transition(baseline_signals.store,score,now)
            h.engine.run_once(now+.01);baseline.run_once(now+.01)
            assert asdict(h.engine.store.account)==asdict(baseline.store.account)
        original=[{k:v for k,v in o.items() if k not in ('strategy_version','run_id')} for o in h.engine.store.orders]
        assert original==list(baseline.store.orders)
    finally:h.close()

def test_pagination_and_streaming_aggregation(store):
    for i in range(40):store.put('opportunities',str(i),dict(run_id='r',timestamp=NOW+i,signal='BUY',confidence=70,return_1m=1))
    store.flush()
    page=store.query('opportunities','r',limit=3,offset=10)
    assert len(page)==3 and page[0]['timestamp']==NOW+10
    result=EvaluationService(store).analysis('r')['summary']
    assert result['signal_count']==40 and result['forward_return']['BUY']['return_1m']==1

def test_retention_preserves_forward_and_confirmation_summary(store):
    svc=EvaluationService(store);add_op(svc);store.flush()
    old=svc.analysis('r1')['summary']
    store.config=replace(store.config,EVALUATION_CLEANUP_ENABLED=True)
    store.cleanup(NOW+31*86400)
    assert store.query('opportunities')==[]
    new=EvaluationService(store).analysis('r1')['summary']
    assert new['signal_count']==old['signal_count']==1
    assert new['avg_confirmation_latency_ms']==old['avg_confirmation_latency_ms']==2000


def test_confirmation_observations_include_unchanged_cooldown(tmp_path):
    h=Harness(tmp_path)
    try:
        for i in range(3):h.signal(80,i)
        for i in range(3,8):state=h.signal(-80,i)
        assert state['signal']=='SELL' and state['confirmation_count']==0
        sell=next(r for r in h.db.query('opportunities') if r['signal']=='SELL')
        assert sell['confirmation_required']==3 and sell['confirmation_count']==5
        assert sell['first_condition_at']==NOW+3 and sell['confirmed_at']==NOW+7
        assert sell['confirmation_latency_ms']==4000
    finally:h.close()
