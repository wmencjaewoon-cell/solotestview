"""Permanent offline V5.5.1 regressions; synthetic quotes are never live evidence."""
from copy import deepcopy
from dataclasses import replace
import json
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from evaluation_storage import EvaluationStore, EvaluationConfig, STRATEGY_VERSION
from evaluation_service import EvaluationService
from evaluation_insights import HORIZONS, episodes
from evaluation_api import register_evaluation_routes
from test_evaluation import event, NOW, Harness
from types import SimpleNamespace
from paper_trading import PaperConfig

@pytest.fixture
def db(tmp_path):
    store=EvaluationStore(path=tmp_path/'evaluation.db',start=False)
    yield store
    store.close()


def setup_benchmark(db):
    quotes={m:dict(price=100.,last_price_at=NOW) for m in ('KRW-AAA','KRW-BTC','KRW-CCC')}
    svc=EvaluationService(db,lambda m:quotes.get(m),lambda:list(quotes))
    svc.insights.capture_market(NOW)
    svc.on_transition('r',event(),dict(confirmation_required=3),dict(at=NOW-2,price=99,count=3))
    return svc,quotes

@pytest.mark.parametrize('h',HORIZONS)
@pytest.mark.parametrize('side',('BUY','SELL'))
def test_benchmark_and_paired_excess_returns(db,h,side):
    svc,q=setup_benchmark(db)
    if side=='SELL':
        svc.on_transition('r',event('SELL',number=2),{},None)
    for m,p in [('KRW-AAA',110),('KRW-BTC',104),('KRW-CCC',98)]:q[m]=dict(price=p,last_price_at=NOW+h*60)
    svc.observe_outcomes(NOW+h*60);db.flush()
    row=next(r for r in db.query('opportunities') if r['signal']==side)
    for b in ('btc','krw_median'):
        o=row['benchmarks'][b][f'{h}m']
        assert o['asset_forward_return']==pytest.approx(10)
        assert o['benchmark_forward_return']==pytest.approx(4)
        assert o['excess_forward_return']==pytest.approx(6)
        assert o['coverage']==1 and o['matched_markets']==3
    assert db.query('benchmark_baselines')[0]['run_id']=='r'
    assert db.query('orders')==[]


def test_benchmark_missing_or_stale_is_not_zero(db):
    svc,q=setup_benchmark(db)
    q['KRW-AAA']=dict(price=110,last_price_at=NOW+60)
    q['KRW-BTC']=dict(price=999,last_price_at=NOW-500)
    svc.observe_outcomes(NOW+60);db.flush();r=db.query('opportunities')[0]
    assert r['return_1m']==pytest.approx(10)
    assert r['benchmarks']['btc']['1m']['excess_forward_return'] is None
    assert r['benchmarks']['krw_median']['1m']['benchmark_forward_return'] is None


def test_benchmark_no_future_frame_and_legacy_returns_are_not_backfilled(db):
    svc,q=setup_benchmark(db)
    svc.insights.capture_market(NOW+10)
    row=dict(timestamp=NOW-1,run_id='r')
    svc.insights.attach_benchmark(row)
    assert row['benchmark_baseline_id'] is None
    db.put('opportunities','legacy',dict(opportunity_id='legacy',run_id='legacy',timestamp=NOW,market='KRW-AAA',signal='BUY',return_1m=15))
    db.flush();summary=svc.insights.analysis('legacy')['raw']['BUY']
    assert summary['forward_return']['return_1m']==15
    assert summary['benchmarks']['btc']['1m']['samples']==0
    assert summary['benchmarks']['btc']['1m']['excess_forward_return'] is None


def opportunity(i,at,side='BUY',run='r',market='KRW-AAA',version=STRATEGY_VERSION):
    return dict(opportunity_id=str(i),timestamp=at,run_id=run,market=market,signal=side,strategy_version=version,entered=False)


def test_episode_grouping_gap_opposite_direction_and_raw_preservation(db):
    rows=[opportunity(0,NOW),opportunity(1,NOW+1),opportunity(2,NOW+2),opportunity(3,NOW+3),
          opportunity(4,NOW+4,'SELL'),opportunity(5,NOW+5),opportunity(6,NOW+306)]
    for r in rows:db.put('opportunities',r['opportunity_id'],r)
    db.flush();before=deepcopy(db.query('opportunities'))
    result=list(episodes(before,300))
    assert result[0]['raw_opportunities']==4 and result[0]['representative_opportunity']['opportunity_id']=='0'
    assert sum(r['signal']=='BUY' for r in result)==3
    assert sum(r['signal']=='SELL' for r in result)==1
    assert sum(r['raw_opportunities'] for r in result)==7
    svc=EvaluationService(db);a=svc.insights.analysis('r')
    assert a['raw']['BUY']['count']==6 and a['episodes']['BUY']['count']==3
    assert db.query('opportunities')==before
    assert list(episodes(before,300))==result


def test_episode_policy_is_configurable_and_isolated():
    rows=[opportunity(0,NOW),opportunity(1,NOW+10),opportunity(2,NOW+11,run='other'),
          opportunity(3,NOW+12,market='KRW-BTC'),opportunity(4,NOW+13,version='FUTURE')]
    assert len(list(episodes(rows,10)))==4
    assert len(list(episodes(rows,9)))==5


def stop_trade(at=NOW,reason='STOP_LOSS'):
    return dict(trade_id='t',run_id='r',market='KRW-AAA',exit_time=at,exit_price=90.,entry_price=100.,exit_reason=reason)

@pytest.mark.parametrize('h',HORIZONS)
def test_stop_loss_post_exit_actual_horizons(db,h):
    q={};svc=EvaluationService(db,lambda m:q)
    svc.insights.on_stop_loss(stop_trade())
    q.update(price=99.,last_price_at=NOW+h*60)
    svc.observe_outcomes(NOW+h*60);db.flush();r=db.query('post_exits')[0]
    assert r[f'return_{h}m']==pytest.approx(10)
    assert r[f'price_{h}m']==99 and r[f'observed_at_{h}m']==NOW+h*60
    assert db.query('orders')==[]


def test_stop_loss_recovery_extrema_and_unknown_coverage(db):
    q={};svc=EvaluationService(db,lambda m:q);svc.insights.on_stop_loss(stop_trade())
    for second,price in [(1,88),(2,101),(3,92),(300,96)]:
        q.update(price=price,last_price_at=NOW+second);svc.observe_outcomes(NOW+second)
    db.flush();r=db.query('post_exits')[0]
    assert r['stop_loss_recovered_5m'] is True
    assert r['post_exit_max_return_5m']==pytest.approx((101/90-1)*100)
    assert r['post_exit_min_return_5m']==pytest.approx((88/90-1)*100)
    assert r['stop_loss_recovered_15m'] is None
    assert r['coverage_complete'] is False


def test_recovery_false_requires_continuous_observation(db):
    q={};svc=EvaluationService(db,lambda m:q);svc.insights.on_stop_loss(stop_trade())
    for second in range(1,301):
        q.update(price=95,last_price_at=NOW+second);svc.observe_outcomes(NOW+second)
        if second%30==0:db.flush()
    db.flush();r=db.query('post_exits')[0]
    assert r['stop_loss_recovered_5m'] is False and r['coverage_complete'] is True


def test_missing_quote_does_not_claim_no_recovery(db):
    svc=EvaluationService(db,lambda m:dict(price=95,last_price_at=NOW))
    svc.insights.on_stop_loss(stop_trade());svc.observe_outcomes(NOW+311);db.flush()
    row=db.query('post_exits')[0]
    assert row['return_5m'] is None and row['stop_loss_recovered_5m'] is None


def test_old_stop_loss_is_null_and_non_stop_exit_is_not_tracked(db):
    trade=stop_trade();db.put('trades','t',trade);db.flush()
    svc=EvaluationService(db,lambda m:dict(price=999,last_price_at=NOW+3600));svc.observe_outcomes(NOW+3600);db.flush()
    row=db.query('post_exits')[0]
    assert row['tracking_status']=='NOT_OBSERVED'
    assert all(row[f'return_{h}m'] is None for h in HORIZONS)
    svc.insights.on_stop_loss(stop_trade(reason='TAKE_PROFIT'));db.flush()
    assert len(db.query('post_exits'))==1
    assert all(db.query('trades')[0][k]==v for k,v in trade.items())


def test_restart_preserves_post_exit_completed_only(tmp_path):
    path=tmp_path/'p.db';db=EvaluationStore(path=path,start=False)
    svc=EvaluationService(db,lambda m:dict(price=99,last_price_at=NOW+60))
    svc.insights.on_stop_loss(stop_trade());svc.observe_outcomes(NOW+60);svc.close()
    db=EvaluationStore(path=path,start=False)
    try:
        resumed=EvaluationService(db,lambda m:dict(price=999,last_price_at=NOW+300))
        resumed.observe_outcomes(NOW+300);db.flush();r=db.query('post_exits')[0]
        assert r['return_1m']==pytest.approx(10) and r['return_5m'] is None
        assert r['tracking_status']=='INTERRUPTED'
    finally:db.close()


def test_entered_subset_uses_buy_only_same_reference_and_missing_denominators(db):
    for i,side,entered,value in [(1,'BUY',False,2),(2,'BUY',True,-4),(3,'BUY',False,None),(4,'SELL',True,99)]:
        r=opportunity(i,NOW+i,side);r.update(entered=entered,return_1m=value,confidence=80+i,scanner_rank=i,directional_score=i*10)
        db.put('opportunities',i,r)
    db.flush();a=EvaluationService(db).insights.analysis('r')['entry_comparison']
    assert a['confirmed_buy']['count']==3 and a['entered_buy']['count']==1
    assert a['confirmed_buy']['forward_return']['return_1m']==-1
    assert a['confirmed_buy']['forward_samples']['return_1m']==2
    assert a['entered_buy']['forward_return']['return_1m']==-4
    assert a['entered_buy']['avg_scanner_rank']==2 and a['entered_buy']['avg_directional_score']==20
    assert a['entered_buy']['forward_return']['return_5m'] is None


def test_wal_shm_total_actual_files_and_auxiliary_separation(db,tmp_path):
    original=db.path;db.path=tmp_path/'sizes.db'
    try:
        for suffix,n in [('',100),('-wal',200),('-shm',30)]:
            (tmp_path/('sizes.db'+suffix)).write_bytes(b'x'*n)
        (tmp_path/'exports').mkdir();(tmp_path/'exports'/'orders.csv').write_bytes(b'x'*70)
        (tmp_path/'paper_sessions.json').write_bytes(b'x'*90)
        s=db.storage()
        assert (s['database_main_size_bytes'],s['database_wal_size_bytes'],s['database_shm_size_bytes'])==(100,200,30)
        assert s['total_database_storage_bytes']==s['database_size_bytes']==330
        assert s['auxiliary_storage']['exports']['size_bytes']==70
        assert s['auxiliary_storage']['archives']['size_bytes']==90
        (tmp_path/'sizes.db-shm').unlink()
        assert db.storage()['database_shm_size_bytes']==0
    finally:db.path=original


def test_growth_is_measured_durable_and_not_a_daily_forecast(db,tmp_path):
    assert db.storage_growth()['records_per_hour'] is None
    db.sample_storage(NOW)
    db.put('orders','a',dict(run_id='r',timestamp=NOW));db.flush();db.sample_storage(NOW+3600)
    growth=db.storage_growth()
    assert growth['records_per_hour']==1 and growth['windows']['1h']['ready']
    assert not growth['windows']['6h']['ready'] and growth['windows']['24h']['database_growth_bytes_per_hour'] is None
    db.sample_storage(NOW+6*3600);assert db.storage_growth()['windows']['6h']['ready']
    db.sample_storage(NOW+24*3600);assert db.storage_growth()['windows']['24h']['ready']
    other=EvaluationStore(path=db.path,start=False)
    try:assert other.storage_growth()['sample_count']==4
    finally:other.close()


def test_insights_episodes_and_post_exit_api_filtering(db):
    db.put('opportunities','o',opportunity('o',NOW));db.flush();svc=EvaluationService(db)
    app=FastAPI();register_evaluation_routes(app,lambda:SimpleNamespace(config=PaperConfig(),evaluation=svc))
    with TestClient(app) as client:
        for route in ('insights','episodes','post_exits','storage'):
            assert client.get('/api/evaluation/'+route).status_code==200
        assert client.get('/api/evaluation/insights?run_id=other').json()['raw']['BUY']['count']==0
        assert client.get('/api/evaluation/episodes').json()['records'][0]['raw_opportunities']==1
        assert client.get('/api/evaluation/episodes?limit=1001').status_code==422


def test_real_paper_stop_loss_hook_is_observational(tmp_path):
    h=Harness(tmp_path)
    try:
        for i in range(3):h.signal(80,i)
        position=h.engine.store.account.positions['KRW-AAA']
        h.q.update(price=position.stop_loss*.99,best_bid=position.stop_loss*.99,last_price_at=NOW+3)
        h.engine.run_once(NOW+3);h.db.flush()
        assert h.db.query('post_exits')[0]['trade_id']==h.db.query('trades')[0]['trade_id']
        assert [o['side'] for o in h.db.query('orders')]==['BUY','SELL']
    finally:h.close()
