"""Permanent dashboard read API regressions; fixtures are offline inputs only."""
from datetime import datetime, timezone
from types import SimpleNamespace
import threading

from fastapi.testclient import TestClient
import pytest

import v1_backend_final as backend
from dashboard_api import candles_snapshot, dashboard_system
from paper_trading import PaperConfig, PaperEngine

BASE = 1_800_000_000


def row(minute, opening=100, close=102, volume=7):
    return dict(market='KRW-BTC', candle_date_time_utc=datetime.fromtimestamp(minute, timezone.utc).isoformat(),
                timestamp=(minute+59)*1000, opening_price=opening, high_price=110, low_price=90,
                trade_price=close, candle_acc_trade_volume=volume, candle_acc_trade_price=volume*close)


def window():
    w = backend.MarketDataWindow('KRW-BTC')
    w.bootstrap_candles([row(BASE-60)], BASE-60, BASE)
    return w


def test_candles_retain_actual_open_not_previous_close():
    result = candles_snapshot(window(), now=BASE)['candles']
    assert len(result) == 1
    assert result[0] == dict(time=BASE-60, open=100, high=110, low=90, close=102,
                             volume=7, partial=False, source='historical_minute_candle')


def test_missing_open_does_not_invent_ohlc():
    w = backend.MarketDataWindow('KRW-BTC')
    r = row(BASE-60); r.pop('opening_price')
    w.bootstrap_candles([r], BASE-60, BASE)
    assert candles_snapshot(w, now=BASE)['candles'] == []
    assert w._risk_candles  # Existing strategy data is still retained.


def test_live_partial_candle_updates_and_deduplicates_volume():
    w = window(); w.mark_live_connected(BASE)
    for price, timestamp, seq in [(103, BASE+2, 1), (108, BASE+8, 2), (108, BASE+8, 2)]:
        w.add_trade(price, 2, timestamp, True, seq)
    r = candles_snapshot(w, now=BASE+10)['candles'][-1]
    assert (r['open'], r['close'], r['high'], r['low'], r['volume']) == (103, 108, 108, 103, 4)
    assert r['partial'] is True
    assert candles_snapshot(w, now=BASE+61)['candles'][-1]['partial'] is False


def test_out_of_order_trades_use_event_time_for_open_close():
    w = window();w.mark_live_connected(BASE)
    w.add_trade(108, 2, BASE+8, True, 2); w.add_trade(103, 3, BASE+2, False, 1)
    r = candles_snapshot(w, now=BASE+10)['candles'][-1]
    assert (r['open'],r['close'],r['volume']) == (103,108,5)


def test_partial_trade_slice_never_overwrites_complete_bootstrap_candle():
    w=window();w.add_trade(105,1,BASE-5,True,1)
    r=candles_snapshot(w,now=BASE)['candles'][0]
    assert r['open']==100 and r['volume']==7 and not r['partial']


def test_5m_aggregation_and_missing_minutes_not_fabricated():
    w=backend.MarketDataWindow('KRW-BTC')
    w.bootstrap_candles([row(BASE+i*60, opening=100+i, close=102+i,volume=i+1) for i in range(5)],BASE,BASE+300)
    r=candles_snapshot(w,interval=300,now=BASE+300)['candles']
    assert len(r)==1 and r[0]['open']==100 and r[0]['close']==106 and r[0]['volume']==15
    assert r[0]['partial'] is False
    assert candles_snapshot(w,now=BASE+600)['candles'][-1]['time']==BASE+240


def test_insufficient_5m_coverage_is_marked_partial():
    assert candles_snapshot(window(),interval=300,now=BASE)['candles'][0]['partial'] is True


def test_failed_bootstrap_rolls_back_display_only_history():
    w=window();w.mark_bootstrap_failed('failed',BASE)
    assert candles_snapshot(w,now=BASE)['candles']==[]


def test_reads_do_not_change_strategy_features():
    w=window();before=w.get_features(BASE)
    candles_snapshot(w,now=BASE)
    assert w.get_features(BASE)==before


@pytest.fixture
def client(monkeypatch):
    scanner=backend.ScannerManager(SimpleNamespace(get_markets=lambda:['KRW-BTC']))
    scanner.windows['KRW-BTC']=window()
    monkeypatch.setattr(backend,'scanner_manager',scanner)
    return TestClient(backend.app)


def test_candles_endpoint_and_unknown_market(client):
    assert client.get('/api/market/KRW-BTC/candles').status_code==200
    assert client.get('/api/market/KRW-UNKNOWN/candles').status_code==404


@pytest.mark.parametrize('query',['timeframe=1h','limit=0','limit=501'])
def test_candle_parameter_bounds(client,query):
    assert client.get('/api/market/KRW-BTC/candles?'+query).status_code==422


def test_uninitialized_read_endpoints():
    c=TestClient(backend.app)
    assert c.get('/api/market/KRW-BTC/candles').status_code==503
    assert c.get('/api/paper/equity').status_code==503


def test_equity_downsample_preserves_endpoints_and_does_not_mutate(monkeypatch):
    engine=PaperEngine(None,lambda market:None,PaperConfig(TRADING_MODE='PAPER'))
    for i in range(1000):engine.store.equity_curve.append(dict(timestamp=BASE+i,equity=1000+i))
    monkeypatch.setattr(backend,'paper_engine',engine)
    c=TestClient(backend.app);r=c.get('/api/paper/equity?limit=20').json()
    assert r['mode']=='PAPER' and r['real_order'] is False
    assert r['retained_count']==1000 and len(r['points'])==20
    assert r['points'][0]['timestamp']==BASE and r['points'][-1]['timestamp']==BASE+999
    assert len(engine.store.equity_curve)==1000
    assert c.get('/api/paper/equity?limit=501').status_code==422


def test_equity_empty_and_disabled(monkeypatch):
    engine=PaperEngine(None,lambda market:None,PaperConfig(TRADING_MODE='PAPER'))
    monkeypatch.setattr(backend,'paper_engine',engine)
    assert TestClient(backend.app).get('/api/paper/equity').json()['points']==[]
    engine.config=PaperConfig(TRADING_MODE='SIGNAL_ONLY')
    assert TestClient(backend.app).get('/api/paper/equity').status_code==503


def test_feed_freshness_uses_event_timestamps_not_http_clock():
    w=window();w.last_ticker_at=BASE-100;w.last_trade_at=BASE-200
    scanner=SimpleNamespace(_lock=threading.Lock(),windows={'KRW-BTC':w},_running=True)
    result=dashboard_system(scanner,None)
    assert result['feed_updated_at']==dict(ticker=BASE-100,trade=BASE-200,orderbook=None)
    assert result['real_order'] is False and result['trading_mode']=='SIGNAL_ONLY'
