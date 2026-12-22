"""Permanent V3 regression tests; synthetic inputs are only for offline tests."""
from datetime import datetime, timezone
import json
import math
import threading
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest
import signal_engine as signals
from signal_engine import DIRECTION_WEIGHTS, READINESS, SignalConfig, SignalEngine, SignalStore, evaluate_signal, risk_plan
import v1_backend_final as backend

NOW = 1_800_000_000.0


def features(now=NOW, **overrides):
    return dict(dict(price=100., change_1m=.01, change_5m=.03,
                volume_ratio_1m=3., volume_ratio_5m=3., trade_value_ratio_1m=3., trade_value_ratio_5m=3.,
                trade_frequency_1m=90, buy_trade_ratio=.9, orderbook_imbalance=.8, spread=.001,
                realized_volatility=.0001, bootstrap_completed=True, bootstrap_failed=False,
                last_ticker_at=now, last_trade_at=now, last_orderbook_at=now,
                **dict.fromkeys(READINESS, True)), **overrides)


def candles(now=NOW, width=2., count=12):
    end = math.floor(now / 60) * 60
    return [dict(end=end-i*60, high=100+width/2, low=100-width/2, close=100.) for i in range(count)]


def evaluation(f=None, config=None, market='KRW-AAA', now=NOW, score=80., liquidity=100_000_000_000.):
    return evaluate_signal(market, features(now) if f is None else f, score, liquidity, candles(now), now, config or SignalConfig())


def transition(store, score, now=NOW, confidence=90., market='KRW-AAA', blocked=()):
    state = evaluation(now=now, market=market)
    state.update(directional_score=score, confidence=confidence, blocked_reasons=list(blocked))
    return store.update(state, now)


@pytest.mark.parametrize('direction', [1, -1, 0])
def test_signed_momentum(direction):
    state = evaluation(features(change_1m=direction*.01, change_5m=direction*.03, buy_trade_ratio=.5, orderbook_imbalance=0.))
    assert state['directional_score'] * direction > 0 if direction else state['directional_score'] == 0
    assert -100 <= state['directional_score'] <= 100
    assert 0 <= state['confidence'] <= 100
    assert sum(DIRECTION_WEIGHTS.values()) == 100


@pytest.mark.parametrize('key,value,component,sign', [
    ('buy_trade_ratio', .9, 'trade_pressure', 1), ('buy_trade_ratio', .1, 'trade_pressure', -1),
    ('orderbook_imbalance', .8, 'orderbook', 1), ('orderbook_imbalance', -.8, 'orderbook', -1)])
def test_signed_pressure_and_book(key, value, component, sign):
    assert evaluation(features(**{key: value}))['directional_components'][component] * sign > 0


def test_four_synthetic_scenarios():
    cfg = SignalConfig()
    scenarios = {
        'A': features(),
        'B': features(change_1m=-.01, change_5m=-.03, buy_trade_ratio=.1, orderbook_imbalance=-.8),
        'C': features(buy_trade_ratio=.1, orderbook_imbalance=-.8),
        'D': features(change_1m=0., change_5m=0., buy_trade_ratio=.5, orderbook_imbalance=0.,
                      volume_ratio_1m=1000., volume_ratio_5m=1000., trade_value_ratio_1m=1000., trade_value_ratio_5m=1000.),
    }
    results, store = {}, SignalStore(cfg)
    for name, f in scenarios.items():
        for i in range(cfg.SIGNAL_CONFIRMATIONS):
            result = store.update(evaluation(f, market='KRW-'+name), NOW+i)
        results[name] = result
    assert results['A']['signal'] == 'BUY'
    assert results['B']['signal'] == 'SELL'
    assert results['C']['signal'] == 'HOLD' or results['C']['confidence'] < cfg.MIN_SIGNAL_CONFIDENCE
    assert results['D']['signal'] == 'HOLD' and results['D']['directional_score'] == 0
    assert results['B']['actionable'] is False and results['B']['mode'] == 'SIGNAL_ONLY'
    assert results['B']['signal_semantics'] == 'bearish_avoid_entry_or_exit_candidate'
    assert results['B']['risk_plan_semantics'] == 'exit_candidate_only_no_short'
    assert results['B']['stop_loss'] is None and results['B']['take_profit'] is None
    print(json.dumps({k: {field:v[field] for field in ('signal','directional_score','confidence')}
                      for k,v in results.items()}, sort_keys=True))


def test_activity_strengthens_bearish_direction():
    bearish = features(change_1m=-.01, change_5m=-.03, buy_trade_ratio=.1, orderbook_imbalance=-.8)
    quiet = {**bearish, **dict.fromkeys(signals.RATIOS, 1.)}
    assert evaluation(bearish)['directional_score'] < evaluation(quiet)['directional_score'] < 0


def test_scanner_score_never_enters_direction():
    low, high = evaluation(score=0), evaluation(score=100)
    assert low['directional_score'] == high['directional_score']
    assert low['confidence'] < high['confidence']


def test_conflict_reduces_confidence():
    aligned, conflict = evaluation(), evaluation(features(buy_trade_ratio=.1, orderbook_imbalance=-.8))
    assert conflict['confidence'] < aligned['confidence']
    assert conflict['feature_agreement'] < aligned['feature_agreement']
    assert 'conflicting directional features' in conflict['risks']


@pytest.mark.parametrize('stream', ['ticker','trade','orderbook'])
def test_stale_stream_blocks_at_threshold(stream):
    cfg = SignalConfig(SIGNAL_CONFIRMATIONS=1)
    f = features(**{f'last_{stream}_at': NOW-getattr(cfg, f'MAX_{stream.upper()}_AGE')})
    result = SignalStore(cfg).update(evaluation(f, cfg), NOW)
    assert result['signal'] == 'HOLD' and 'stale_'+stream in result['blocked_reasons']


@pytest.mark.parametrize('overrides,block', [
    ({'price':None}, 'invalid_price'), ({'price':0},'invalid_price'), ({'price':float('nan')},'invalid_price'),
    ({'price':float('inf')},'invalid_price'), ({'spread':.03},'invalid_or_wide_spread'),
    ({'spread':-.1},'invalid_or_wide_spread'), ({'bootstrap_completed':False},'bootstrap_incomplete'),
    ({'bootstrap_failed':True},'error_state'), ({'error':'failure'},'error_state'),
    ({'change_5m':None},'missing_change_5m'), ({'volume_ratio_1m':None},'missing_volume_ratio_1m'),
    ({'buy_trade_ratio':1.1},'invalid_buy_trade_ratio'), ({'orderbook_imbalance':-2},'invalid_orderbook_imbalance'),
    ({'last_trade_at':None},'missing_trade_timestamp'), ({'last_orderbook_at':NOW+5},'future_orderbook_timestamp')])
def test_quality_gates(overrides, block):
    cfg = SignalConfig(SIGNAL_CONFIRMATIONS=1)
    state = SignalStore(cfg).update(evaluation(features(**overrides), cfg), NOW)
    assert state['signal'] == 'HOLD' and block in state['blocked_reasons']
    json.dumps(state, allow_nan=False)


def test_low_liquidity_gate():
    state = evaluation(liquidity=999_999_999.)
    assert 'low_liquidity' in state['blocked_reasons']
    assert SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1)).update(state,NOW)['signal'] == 'HOLD'


@pytest.mark.parametrize('flag', READINESS)
def test_each_readiness_gate(flag):
    state = evaluation(features(**{flag:False}))
    assert 'not_'+flag in state['blocked_reasons']
    if flag == 'ready_ratio_1m':
        baseline = evaluation(features(volume_ratio_1m=None,trade_value_ratio_1m=None,ready_ratio_1m=False))
        assert state['directional_components']['activity'] == baseline['directional_components']['activity']


@pytest.mark.parametrize('score,confidence,expected', [(40,60,'BUY'),(-40,60,'SELL'),(39.99,100,'HOLD'),
                                                     (-39.99,100,'HOLD'),(90,59.99,'HOLD'),(0,91,'HOLD')])
def test_thresholds(score, confidence, expected):
    assert transition(SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1)),score,confidence=confidence)['signal'] == expected


def test_confirmations_and_duplicate_buy_events():
    store = SignalStore()
    assert transition(store,80,NOW)['signal'] == 'HOLD'
    assert transition(store,80,NOW+1)['signal'] == 'HOLD'
    assert transition(store,80,NOW+2)['signal'] == 'BUY'
    for i in range(3,12): assert transition(store,80,NOW+i)['signal'] == 'BUY'
    assert len(store.history()) == store.event_count == 1
    event = store.history()[0]
    assert event['previous_signal'] == 'HOLD' and event['new_signal'] == 'BUY'
    assert set(('market','directional_score','confidence','price','reasons','timestamp')) <= event.keys()


def test_interrupted_confirmation_sequence():
    store = SignalStore()
    for score in (80,80,0,80,80): assert transition(store,score)['signal'] == 'HOLD'
    assert transition(store,80)['signal'] == 'BUY'


@pytest.mark.parametrize('sign', [1,-1])
def test_hysteresis_both_directions(sign):
    store = SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1,SIGNAL_COOLDOWN_SECONDS=0))
    expected = 'BUY' if sign>0 else 'SELL'
    assert transition(store,sign*80)['signal'] == expected
    assert transition(store,sign*25,NOW+1)['signal'] == expected
    assert transition(store,sign*19,NOW+2)['signal'] == 'HOLD'
    assert store.history()[-1]['previous_signal'] == expected and store.history()[-1]['new_signal'] == 'HOLD'


def test_cooldown_then_buy_to_hold_event():
    store = SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1))
    assert transition(store,80,NOW)['signal'] == 'BUY'
    assert transition(store,0,NOW+4.99)['signal'] == 'BUY'
    assert transition(store,0,NOW+5)['signal'] == 'HOLD'
    assert len(store.history()) == 2


def test_safety_gate_overrides_cooldown_and_persistence():
    store = SignalStore()
    for i in range(3): transition(store,80,NOW+i)
    state = transition(store,80,NOW+2.1,blocked=['stale_trade'])
    assert state['signal'] == 'HOLD' and state['confirmation_count'] == 0
    assert store.history()[-1]['blocked_reasons'] == ['stale_trade']


def test_bounded_events_and_copy_isolation():
    store = SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1,SIGNAL_COOLDOWN_SECONDS=0,HISTORY_LIMIT=3))
    for i,score in enumerate((80,0,-80,0,80,0)): transition(store,score,NOW+i)
    assert len(store.history()) == 3 and store.event_count == 6
    assert [s['event_id'] for s in store.history()] == [4,5,6]
    store.get('KRW-AAA')['reasons'].append('mutated')
    store.history()[0]['reasons'].append('mutated')
    assert 'mutated' not in store.get('KRW-AAA')['reasons'] and 'mutated' not in store.history()[0]['reasons']


def test_risk_plan_uses_actual_range():
    a, b = risk_plan(100,candles(width=2),NOW,SignalConfig()), risk_plan(100,candles(width=4),NOW,SignalConfig())
    assert a['stop_loss'] == 97 and a['take_profit'] == 106
    assert b['stop_loss'] == 94 and b['take_profit'] == 112
    assert a['risk_reward_ratio'] == b['risk_reward_ratio'] == 2


@pytest.mark.parametrize('history', [[],candles(count=2),candles(now=NOW-240),candles()[::2]])
def test_insufficient_stale_or_gapped_risk_history_is_null(history):
    result = risk_plan(100,history,NOW,SignalConfig())
    assert result['stop_loss'] is None and result['take_profit'] is None


def real_scanner(now=None):
    now = time.time() if now is None else now
    manager = backend.ScannerManager(SimpleNamespace(get_markets=lambda: ['KRW-AAA']))
    manager._ensure_window('KRW-AAA'); w = manager.windows['KRW-AAA']
    w.mark_live_connected(now-700)
    for i in range(700,0,-1): w.add_trade(100+(700-i)/1000,1.,now-i,True,sequential_id=i)
    w.add_ticker(101.,now); w.add_orderbook(100.9,101.1,9,1,now); w.mark_bootstrap_completed(now)
    backend.latest_ticker_store.update('KRW-AAA',dict(trade_value=100_000_000_000.))
    manager.top_candidates=[dict(market='KRW-AAA',score=80.)]
    return manager,w


def test_event_freshness_never_changes_on_feature_read():
    w = backend.MarketDataWindow('KRW-AAA')
    w.add_ticker(100.,NOW-2); w.add_trade(100.,1.,NOW-3,True); w.add_orderbook(99.,101.,1.,2.,NOW-4)
    w.add_ticker(99.,NOW-20)
    f = w.get_features(NOW+100)
    assert f['last_ticker_at'] == NOW-2 and f['last_trade_at'] == NOW-3 and f['last_orderbook_at'] == NOW-4
    assert f['updated_at'] == NOW+100


def test_historical_data_does_not_freshen_live_timestamps():
    w=backend.MarketDataWindow('KRW-AAA')
    w.bootstrap_trades([dict(timestamp=NOW*1000,trade_price=100.,trade_volume=1.,ask_bid='BID')],NOW-60,NOW)
    f=w.get_features(NOW)
    assert all(f['last_'+s+'_at'] is None for s in ('ticker','trade','orderbook'))


def test_risk_candles_from_real_raw_trade_coverage():
    w=backend.MarketDataWindow('KRW-AAA'); w.mark_live_connected(NOW-120)
    for offset,price in [(-119,100),(-100,105),(-65,99),(-59,101),(-10,103),(0,200)]: w.add_trade(price,1,NOW+offset,True)
    c=w.get_risk_candles(NOW)
    assert len(c)==2
    assert c[0]['high']==105 and c[0]['low']==99 and c[0]['close']==99
    assert c[1]['high']==103


def test_historical_risk_candles_and_failed_bootstrap_rollback():
    w=backend.MarketDataWindow('KRW-AAA')
    row=dict(market='KRW-AAA',candle_date_time_utc=datetime.fromtimestamp(NOW-60,timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
             timestamp=NOW*1000,trade_price=100,high_price=110,low_price=90,candle_acc_trade_volume=10,candle_acc_trade_price=1000)
    w.bootstrap_candles([row],NOW-60,NOW)
    assert w.get_risk_candles(NOW)[0]['high']==110
    w.mark_bootstrap_failed('failed',NOW)
    assert w.get_risk_candles(NOW)==[]


def test_engine_only_evaluates_top_candidates_and_retires_removed():
    manager,w=real_scanner(); manager._ensure_window('KRW-IGNORED'); engine=SignalEngine(manager)
    engine.run_once()
    assert [s['market'] for s in engine.store.current()]==['KRW-AAA']
    manager.top_candidates=[]; engine.run_once()
    assert engine.store.current()==[]
    assert engine.store.get('KRW-AAA')['active'] is False and engine.store.get('KRW-AAA')['signal']=='HOLD'
    assert 'not_scanner_candidate' in engine.store.get('KRW-AAA')['blocked_reasons']


def test_heavy_signal_evaluation_does_not_block_websocket_updates(monkeypatch):
    manager,w=real_scanner(); engine=SignalEngine(manager)
    entered,release,updated=threading.Event(),threading.Event(),threading.Event()
    original=signals.evaluate_signal
    def slow_evaluate(*args,**kwargs):
        entered.set(); assert release.wait(3)
        return original(*args,**kwargs)
    monkeypatch.setattr(signals,'evaluate_signal',slow_evaluate)
    signal_thread=threading.Thread(target=engine.run_once); signal_thread.start(); assert entered.wait(2)
    def incoming():
        manager.update_trade('KRW-AAA',102.,2.,time.time(),True,sequential_id='new-live-trade'); updated.set()
    ws_thread=threading.Thread(target=incoming); ws_thread.start()
    try:
        assert updated.wait(1), 'Signal evaluation held a WS/window lock'
        assert signal_thread.is_alive()
    finally:
        release.set(); ws_thread.join(3); signal_thread.join(3)
    assert not signal_thread.is_alive()


def test_engine_cycle_error_publishes_hold(monkeypatch):
    manager,w=real_scanner(); engine=SignalEngine(manager)
    def broken(_): raise RuntimeError('synthetic window failure')
    monkeypatch.setattr(manager,'get_market_features',broken); engine.run_once()
    assert engine.store.get('KRW-AAA')['signal']=='HOLD'
    assert 'error_state' in engine.store.get('KRW-AAA')['blocked_reasons']
    assert engine.status()['signal_error_count']==1


def test_background_runs_and_stop():
    manager,w=real_scanner(); engine=SignalEngine(manager,SignalConfig(SIGNAL_INTERVAL=.02)); engine.start()
    try:
        deadline=time.monotonic()+2
        while engine.status()['signal_run_count']<3 and time.monotonic()<deadline: time.sleep(.01)
        assert engine.status()['signal_run_count']>=3 and engine.status()['signal_engine_running'] is True
        assert engine.status()['signal_avg_runtime_ms']>0 and engine.status()['signal_p95_runtime_ms']>0
    finally: engine.stop()
    assert engine.status()['signal_engine_running'] is False and engine.store.get('KRW-AAA')['signal']=='HOLD'


@pytest.fixture
def api_engine(monkeypatch):
    engine=SignalEngine(SimpleNamespace(),SignalConfig(SIGNAL_CONFIRMATIONS=1,SIGNAL_COOLDOWN_SECONDS=0)); now=time.time()
    for market,score in [('KRW-BBB',0),('KRW-AAA',80),('KRW-CCC',-80),('KRW-AA2',80)]: transition(engine.store,score,now,market=market)
    monkeypatch.setattr(backend,'signal_engine',engine)
    return engine


def test_signals_api_and_deterministic_sort(api_engine):
    with TestClient(backend.app) as client:
        r=client.get('/api/signals')
        assert r.status_code==200 and [s['market'] for s in r.json()]==['KRW-AA2','KRW-AAA','KRW-BBB','KRW-CCC']
        assert all(s['actionable'] is False and s['mode']=='SIGNAL_ONLY' for s in r.json())
        assert [s['signal'] for s in client.get('/api/signals?signal=BUY').json()]==['BUY','BUY']
        assert client.get('/api/signals?signal=SHORT').status_code==422


def test_signal_detail_api(api_engine):
    with TestClient(backend.app) as client:
        assert client.get('/api/signals/KRW-AAA').json()['signal']=='BUY'
        assert client.get('/api/signals/KRW-UNKNOWN').status_code==404


def test_history_route_precedes_dynamic_market(api_engine):
    with TestClient(backend.app) as client:
        response=client.get('/api/signals/history')
        assert response.status_code==200 and len(response.json())==3
        assert all(e['previous_signal']!=e['new_signal'] for e in response.json())


def test_system_status_signal_metrics(api_engine):
    with TestClient(backend.app) as client: state=client.get('/api/system/status').json()
    assert state['buy_count']==2 and state['hold_count']==1 and state['sell_count']==1
    assert state['signal_event_count']==3
    assert set(('signal_run_count','signal_avg_runtime_ms','signal_p95_runtime_ms','last_signal_run_at'))<=state.keys()


def test_api_does_not_serve_stale_buy(api_engine):
    api_engine.guard_freshness(time.time()+20); state=api_engine.store.get('KRW-AAA')
    assert state['signal']=='HOLD' and 'stale_ticker' in state['blocked_reasons']
    assert api_engine.store.history()[-1]['new_signal']=='HOLD'


def test_api_uninitialized():
    with TestClient(backend.app) as client: assert client.get('/api/signals').status_code==503


def test_config_from_environment(monkeypatch):
    monkeypatch.setenv('SIGNAL_INTERVAL','2.5'); monkeypatch.setenv('SIGNAL_CONFIRMATIONS','4'); cfg=SignalConfig.from_env()
    assert cfg.SIGNAL_INTERVAL==2.5 and cfg.SIGNAL_CONFIRMATIONS==4


@pytest.mark.parametrize('kwargs',[{'SIGNAL_INTERVAL':0},{'MAX_TRADE_AGE':float('nan')},{'BUY_EXIT_THRESHOLD':50},{'SIGNAL_CONFIRMATIONS':0}])
def test_invalid_config_rejected(kwargs):
    with pytest.raises(ValueError): SignalConfig(**kwargs)


@pytest.mark.parametrize('stream', ['ticker', 'trade', 'orderbook'])
def test_missing_wire_timestamp_cannot_refresh_window(stream, monkeypatch):
    manager, window = real_scanner()
    monkeypatch.setattr(backend, 'scanner_manager', manager)
    handler = backend.WebSocketManager.__new__(backend.WebSocketManager)
    handler.metrics = backend.Metrics()
    before = window.get_features(time.time())
    message = dict(type=stream, code='KRW-AAA', trade_price=100., trade_volume=1., ask_bid='BID',
                   orderbook_units=[dict(bid_price=99., ask_price=101., bid_size=1., ask_size=1.)])
    handler._on_message(None, json.dumps(message))
    after = window.get_features(time.time())
    assert after['last_'+stream+'_at'] == before['last_'+stream+'_at']
    assert handler.metrics.malformed_count == 1


def test_rest_incomplete_trade_minute_does_not_replace_historical_range():
    w = backend.MarketDataWindow('KRW-AAA')
    row = dict(market='KRW-AAA', candle_date_time_utc=datetime.fromtimestamp(NOW-60, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
               timestamp=NOW*1000, trade_price=100., high_price=110., low_price=90., candle_acc_trade_volume=10., candle_acc_trade_price=1000.)
    w.bootstrap_candles([row], NOW-60, NOW)
    w.bootstrap_trades([dict(timestamp=(NOW-10)*1000, trade_price=100., trade_volume=1., ask_bid='BID')], NOW-20, NOW)
    assert w.get_risk_candles(NOW)[0]['high'] == 110.
    assert w.get_risk_candles(NOW)[0]['source'] == 'historical_minute_candle'
