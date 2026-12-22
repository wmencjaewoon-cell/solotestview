"""Offline paper simulation regressions; never presented as live evidence."""
from dataclasses import replace
import json
import math
import threading
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest

import v1_backend_final as backend
from paper_trading import PaperConfig, PaperEngine, PaperStore, ExecutionModel
from signal_engine import SignalConfig, SignalStore
from test_signal_engine import evaluation

NOW=1_800_000_000.


def quote(now=NOW, price=100., **overrides):
    return {**dict(price=price,last_price_at=now,best_bid=price-.05,best_ask=price+.05,
                   last_ticker_at=now,last_trade_at=now,last_orderbook_at=now,trade_value_24h=10_000_000_000.),**overrides}


class Harness:
    def __init__(self, **config):
        self.now=NOW
        self.config=PaperConfig(**config)
        self.signals=SimpleNamespace(store=SignalStore(SignalConfig(SIGNAL_CONFIRMATIONS=1,SIGNAL_COOLDOWN_SECONDS=0)))
        self.quotes={}
        self.engine=PaperEngine(self.signals,lambda market:self.quotes.get(market),self.config,PaperStore(self.config,self.now))

    def signal(self, side='BUY',market='KRW-AAA',price=100.,stop=95.,target=110.,**overrides):
        self.quotes[market]=quote(self.now,price)
        state=evaluation(now=self.now,market=market)
        state.update(price=price,directional_score={'BUY':80.,'SELL':-80.,'HOLD':0.}[side],confidence=90.,
                     stop_loss=stop,take_profit=target)
        state.update(overrides)
        self.signals.store.update(state,self.now)
        self.engine.run_once(self.now)
        return self.engine.store.account.positions.get(market)

    def tick(self, price, market='KRW-AAA', **overrides):
        self.now+=1
        self.quotes[market]=quote(self.now,price,**overrides)
        self.engine.publish_price(market,price,self.now)
        self.engine.run_once(self.now)
        return self.engine.store.account.positions.get(market)

    def close(self,price=105.,market='KRW-AAA'):
        self.now+=1
        self.signal('SELL',market,price)
        return self.engine.store.closed_trades[-1]


def test_buy_opens_position_with_required_fields():
    h=Harness();p=h.signal()
    assert p is not None and p.quantity>0 and h.engine.store.account.cash<10_000_000
    assert p.status=='OPEN' and p.mode=='PAPER' and p.real_order is False
    assert p.entry_price==p.average_entry_price
    assert p.entry_signal_score==80 and p.entry_confidence==90
    assert p.stop_loss==95 and p.take_profit==110


def test_synthetic_a_profit_after_fee_and_slippage():
    h=Harness();h.signal();h.tick(104.);trade=h.close(105.)
    assert trade['gross_pnl']>trade['net_pnl']>0
    assert trade['entry_fee']>0 and trade['exit_fee']>0
    assert h.engine.store.account.equity>10_000_000
    assert trade['mode']=='PAPER' and trade['real_order'] is False


def test_repeated_buy_thirty_times_one_entry():
    h=Harness()
    for _ in range(30): h.signal()
    assert h.engine.store.account.entries==1
    assert h.engine.store.order_sequence==1 and len(h.engine.store.account.positions)==1


def test_sell_without_position_never_shorts():
    h=Harness();h.signal('SELL')
    assert h.engine.store.order_sequence==0 and h.engine.store.account.positions=={}


def test_sell_closes_position():
    h=Harness();h.signal();trade=h.close()
    assert trade['exit_reason']=='SIGNAL_SELL'
    assert h.engine.store.account.positions=={} and h.engine.store.order_sequence==2


@pytest.mark.parametrize('price,reason,profitable',[(94.,'STOP_LOSS',False),(111.,'TAKE_PROFIT',True)])
def test_price_exits(price,reason,profitable):
    h=Harness();h.signal();h.tick(price)
    trade=h.engine.store.closed_trades[-1]
    assert trade['exit_reason']==reason
    assert (trade['net_pnl']>0)==profitable


def test_trailing_stop_moves_up_never_down_and_exits():
    h=Harness(TAKE_PROFIT_ENABLED=False,TRAILING_STOP_PCT=.02);p=h.signal()
    old=p.trailing_stop
    h.tick(105);raised=p.trailing_stop
    h.tick(104)
    assert raised>old and p.trailing_stop==raised
    h.tick(102)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='TRAILING_STOP'


def test_take_profit_can_be_disabled():
    h=Harness(TAKE_PROFIT_ENABLED=False);h.signal();h.tick(115)
    assert len(h.engine.store.account.positions)==1


def test_buy_and_sell_execution_use_actual_sides_and_simulated_slip():
    cfg=PaperConfig(PAPER_SLIPPAGE_BPS=10.)
    model=ExecutionModel(cfg)
    q=quote(best_bid=99.,best_ask=101.)
    assert model.quote('BUY',q,NOW)['fill_price']==pytest.approx(101.*1.001)
    assert model.quote('SELL',q,NOW)['fill_price']==pytest.approx(99.*.999)
    assert model.quote('BUY',q,NOW)['reference_price']==101.
    assert model.quote('SELL',q,NOW)['reference_price']==99.


def test_fee_gross_net_equity_and_slippage_reconcile():
    h=Harness();p=h.signal();quantity=p.quantity;entry=p.entry_price
    h.tick(102)
    a=h.engine.store.account
    assert p.unrealized_pnl==pytest.approx(quantity*(102-entry)-p.fees_paid)
    assert a.equity==pytest.approx(a.cash+quantity*102)
    assert a.equity-a.initial_cash==pytest.approx(a.realized_pnl+a.unrealized_pnl)
    trade=h.close(105)
    orders=list(h.engine.store.orders)
    assert orders[0]['fee']==pytest.approx(orders[0]['notional']*h.config.PAPER_FEE_RATE)
    assert orders[1]['fee']==pytest.approx(orders[1]['notional']*h.config.PAPER_FEE_RATE)
    assert trade['gross_pnl']==pytest.approx(quantity*(orders[1]['fill_price']-entry))
    assert trade['net_pnl']==pytest.approx(trade['gross_pnl']-sum(o['fee'] for o in orders))
    assert a.realized_pnl==pytest.approx(trade['net_pnl'])
    assert a.equity==pytest.approx(a.initial_cash+trade['net_pnl'])
    assert a.fees_paid==pytest.approx(sum(o['fee'] for o in orders))
    assert a.simulated_slippage_cost==pytest.approx(sum(abs(o['fill_price']-o['reference_price'])*o['quantity'] for o in orders))


def test_max_position_allocation():
    h=Harness(MAX_POSITION_PCT=.05,RISK_PER_TRADE_PCT=.5);p=h.signal()
    a=h.engine.store.account
    assert p.market_value/a.equity<=.05


def test_max_open_positions():
    h=Harness(MAX_OPEN_POSITIONS=1);h.signal();h.signal(market='KRW-BBB')
    assert len(h.engine.store.account.positions)==1
    assert h.engine.store.blocked_counts['MAX_OPEN_POSITIONS']==1


def test_total_exposure_cap():
    h=Harness(MAX_TOTAL_EXPOSURE_PCT=.15,RISK_PER_TRADE_PCT=.5)
    for market in ('KRW-AAA','KRW-BBB','KRW-CCC'):h.signal(market=market)
    a=h.engine.store.account
    assert sum(p.market_value for p in a.positions.values())/a.equity<=.15
    assert h.engine.store.blocked_counts['EXPOSURE_OR_SIZE_LIMIT']>=1


def test_insufficient_cash():
    h=Harness(PAPER_INITIAL_CASH_KRW=1000.);h.signal()
    assert h.engine.store.order_sequence==0 and h.engine.store.blocked_counts['INSUFFICIENT_CASH']==1


def test_risk_based_sizing_and_invalid_stop_fallback():
    h=Harness(RISK_PER_TRADE_PCT=.0001,MAX_POSITION_PCT=.5)
    p=h.signal(stop=90.)
    assert p.quantity==pytest.approx(10_000_000*.0001/(p.entry_price-90.))
    assert h.engine.store.orders[-1]['sizing_basis']=='stop_price_risk'
    h2=Harness(MAX_POSITION_PCT=.5)
    p2=h2.signal(stop=None)
    assert h2.engine.store.orders[-1]['sizing_basis']=='fallback_allocation'
    assert p2.quantity*p2.entry_price+p2.fees_paid<=10_000_000*h2.config.FALLBACK_POSITION_PCT+1e-7


@pytest.mark.parametrize('stop',[0.,-1.,float('nan'),float('inf'),101.])
def test_bad_stop_cannot_divide_by_zero(stop):
    h=Harness();p=h.signal(stop=stop)
    assert p and p.stop_loss is None and math.isfinite(p.quantity)


@pytest.mark.parametrize('key,reason',[('MAX_DAILY_LOSS_PCT','DAILY_LOSS_LIMIT'),('MAX_DRAWDOWN_PCT','DRAWDOWN_LIMIT')])
def test_portfolio_loss_guard_blocks_new_entry_manages_existing(key,reason):
    h=Harness(**{key:.001, 'TRAILING_STOP_ENABLED':False});h.signal(stop=50.)
    h.tick(90)
    assert reason in h.engine.store.account.risk_halt_reasons
    h.signal(market='KRW-BBB')
    assert 'KRW-BBB' not in h.engine.store.account.positions
    assert h.engine.store.blocked_counts[reason]==1
    h.tick(49.)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='STOP_LOSS'


def test_consecutive_loss_guard():
    h=Harness(MAX_CONSECUTIVE_LOSSES=1);h.signal();h.close(99.)
    assert 'CONSECUTIVE_LOSSES_LIMIT' in h.engine.store.account.risk_halt_reasons
    h.signal(market='KRW-BBB')
    assert h.engine.store.account.entries==1


def test_emergency_exit_config():
    h=Harness(MAX_DAILY_LOSS_PCT=.001,EXIT_ON_RISK_HALT=True,TRAILING_STOP_ENABLED=False)
    h.signal(stop=50.);h.tick(90.)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='RISK_LIMIT'


def test_cooldown_blocks_reentry():
    h=Harness(PAPER_COOLDOWN_SECONDS=30.);h.signal();h.close();h.now+=1;h.signal()
    assert h.engine.store.account.entries==1 and h.engine.store.blocked_counts['COOLDOWN']==1
    h.now+=31;h.signal('HOLD');h.signal()
    assert h.engine.store.account.entries==2


@pytest.mark.parametrize('key,reason',[('last_orderbook_at','STALE_ORDERBOOK'),('last_ticker_at','STALE_TICKER'),('last_trade_at','STALE_TRADE')])
def test_stale_market_prevents_entry(key,reason):
    h=Harness()
    original=h.engine.quote_reader
    h.engine.quote_reader=lambda market:{**original(market),key:NOW-100}
    h.signal()
    assert h.engine.store.order_sequence==0 and h.engine.store.blocked_counts[reason]==1


def test_stale_book_defers_stop_fill_then_retries_live_quote():
    h=Harness();h.signal();h.tick(94,last_orderbook_at=NOW-100)
    assert len(h.engine.store.account.positions)==1
    assert h.engine.store.account.positions['KRW-AAA'].pending_exit=='STOP_LOSS'
    h.tick(93)
    assert h.engine.store.closed_trades[-1]['exit_price']==pytest.approx((93-.05)*.9995)


def test_duplicate_event_does_not_create_second_order():
    h=Harness();h.signal()
    for _ in range(30): h.engine.run_once(h.now)
    assert h.engine.store.order_sequence==1


def test_buy_transition_while_position_exists_blocked():
    h=Harness();h.signal();h.signal('HOLD');h.signal()
    assert h.engine.store.order_sequence==1 and h.engine.store.blocked_counts['EXISTING_POSITION']==1


def test_no_reentry_after_stop_without_new_buy_transition():
    h=Harness(PAPER_COOLDOWN_SECONDS=0.);h.signal();h.tick(94.)
    h.now+=1;h.signal()
    assert h.engine.store.account.entries==1


def test_performance_lifetime_aggregates_survive_bounded_history():
    h=Harness(PAPER_HISTORY_LIMIT=2,PAPER_COOLDOWN_SECONDS=0.,MAX_CONSECUTIVE_LOSSES=20)
    net=[];percent=[]
    for i,exit_price in enumerate((105.,99.,103.,98.)):
        h.now+=2;h.signal(market=f'KRW-{i}')
        trade=h.close(exit_price,market=f'KRW-{i}');net.append(trade['net_pnl']);percent.append(trade['net_pnl_pct'])
    p=h.engine.performance()
    pos=[n for n in net if n>0];neg=[n for n in net if n<0]
    assert p['trade_count']==4 and p['wins']==2 and p['losses']==2 and p['win_rate']==.5
    assert p['average_win']==pytest.approx(sum(pos)/2) and p['average_loss']==pytest.approx(sum(neg)/2)
    assert p['profit_factor']==pytest.approx(sum(pos)/-sum(neg))
    assert p['expectancy']==pytest.approx(sum(net)/4) and p['expectancy_pct']==pytest.approx(sum(percent)/4)
    assert len(h.engine.store.orders)==2 and len(h.engine.store.closed_trades)==2
    assert p['net_pnl']==pytest.approx(sum(net))
    assert p['max_drawdown']>0 and p['fees_paid']>0 and p['average_holding_seconds']>0


def test_zero_loss_profit_factor_is_json_null():
    h=Harness();h.signal();h.close(105.)
    assert h.engine.performance()['profit_factor'] is None
    json.dumps(h.engine.status(),allow_nan=False)


def test_peak_equity_drawdown_calculation():
    h=Harness(TAKE_PROFIT_ENABLED=False,TRAILING_STOP_ENABLED=False);h.signal(stop=50.)
    h.tick(110.);peak=h.engine.store.account.equity;h.tick(105.)
    a=h.engine.store.account
    assert a.peak_equity==peak
    assert a.drawdown==pytest.approx((a.equity-peak)/peak)
    assert a.max_drawdown>=-a.drawdown


def test_reset_paper_only_preserves_signals_and_consumes_old_events():
    h=Harness();h.signal();events=h.signals.store.history();signal=h.signals.store.get('KRW-AAA')
    h.engine.reset(h.now)
    assert h.signals.store.history()==events and h.signals.store.get('KRW-AAA')==signal
    assert h.engine.store.account.cash==10_000_000 and not h.engine.store.account.positions
    h.engine.run_once(h.now)
    assert h.engine.store.order_sequence==0


@pytest.mark.parametrize('path',['account','positions','orders','trades','performance','status'])
def test_paper_get_apis(path,monkeypatch):
    h=Harness();h.signal();h.close()
    monkeypatch.setattr(backend,'paper_engine',h.engine)
    with TestClient(backend.app) as client:r=client.get('/api/paper/'+path)
    assert r.status_code==200 and r.json()['mode']=='PAPER' and r.json()['real_order'] is False
    if path=='account': assert r.json()['cash']>10_000_000
    if path=='positions': assert r.json()['positions']==[]
    if path=='orders': assert len(r.json()['orders'])==2
    if path=='trades': assert len(r.json()['trades'])==1
    if path=='performance': assert r.json()['trade_count']==1


def test_reset_api_protected_and_explicit(monkeypatch):
    h=Harness();h.signal();monkeypatch.setattr(backend,'paper_engine',h.engine)
    with TestClient(backend.app) as client:
        assert client.post('/api/paper/reset?confirm=RESET_PAPER').status_code==403
    enabled=Harness(PAPER_RESET_ENABLED=True);enabled.signal();monkeypatch.setattr(backend,'paper_engine',enabled.engine)
    with TestClient(backend.app) as client:
        assert client.post('/api/paper/reset').status_code==400
        r=client.post('/api/paper/reset?confirm=RESET_PAPER')
        assert r.status_code==200 and r.json()['cash']==10_000_000 and r.json()['mode']=='PAPER'
    assert enabled.signals.store.get('KRW-AAA')['signal']=='BUY'


def test_disabled_api_response_identifies_paper():
    with TestClient(backend.app) as client:r=client.get('/api/paper/account')
    assert r.status_code==503 and r.json()['mode']=='PAPER' and r.json()['real_order'] is False


def test_signal_only_does_not_start_paper():
    h=Harness(TRADING_MODE='SIGNAL_ONLY');h.engine.start();h.signal()
    assert h.engine.store.order_sequence==0 and h.engine._thread is None


@pytest.mark.parametrize('config',[{'TRADING_MODE':'LIVE'},{'PAPER_FEE_RATE':-1},{'PAPER_SLIPPAGE_BPS':float('nan')},
                                   {'MAX_POSITION_PCT':1.},{'MAX_OPEN_POSITIONS':0}])
def test_invalid_or_live_mode_rejected(config):
    with pytest.raises(ValueError):PaperConfig(**config)


def test_boolean_config_from_env(monkeypatch):
    monkeypatch.setenv('TAKE_PROFIT_ENABLED','false');monkeypatch.setenv('PAPER_INITIAL_CASH_KRW','12345')
    assert PaperConfig.from_env().TAKE_PROFIT_ENABLED is False
    assert PaperConfig.from_env().PAPER_INITIAL_CASH_KRW==12345


def test_daily_guard_reset_on_new_korean_day():
    h=Harness();a=h.engine.store.account;a.risk_halt_reasons.add('DAILY_LOSS_LIMIT');a.risk_halt_reasons.add('DRAWDOWN_LIMIT')
    h.now+=86400;h.engine.run_once(h.now)
    assert 'DAILY_LOSS_LIMIT' not in a.risk_halt_reasons and 'DRAWDOWN_LIMIT' in a.risk_halt_reasons


def test_tick_queue_overflow_is_visible_halt():
    h=Harness(PAPER_PRICE_QUEUE_LIMIT=1);h.signal()
    h.engine.publish_price('KRW-AAA',101.,NOW+1);h.engine.publish_price('KRW-AAA',102.,NOW+1)
    h.engine.run_once(NOW+1)
    assert h.engine.queue_overflows==1 and 'PRICE_QUEUE_OVERFLOW' in h.engine.store.account.risk_halt_reasons


def test_queue_preserves_transient_stop_touch():
    h=Harness();h.signal()
    h.now+=1;h.quotes['KRW-AAA']=quote(h.now,100.)
    h.engine.publish_price('KRW-AAA',94.,h.now-.5);h.engine.publish_price('KRW-AAA',100.,h.now)
    h.engine.run_once(h.now)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='STOP_LOSS'
    assert h.engine.store.closed_trades[-1]['exit_trigger']['price']==94.


def test_ws_publish_never_waits_for_account_lock():
    h=Harness();h.signal();completed=threading.Event()
    with h.engine.store.lock:
        t=threading.Thread(target=lambda:(h.engine.publish_price('KRW-AAA',101.,NOW+1),completed.set()));t.start()
        assert completed.wait(.5)
    t.join(1)


def test_real_ws_parser_enqueues_without_resetting_scanner(monkeypatch):
    h=Harness();h.signal();scanner=backend.ScannerManager(SimpleNamespace(get_markets=lambda:['KRW-AAA']))
    monkeypatch.setattr(backend,'scanner_manager',scanner);monkeypatch.setattr(backend,'paper_engine',h.engine)
    handler=backend.WebSocketManager.__new__(backend.WebSocketManager);handler.metrics=backend.Metrics()
    handler._on_message(None,json.dumps(dict(type='ticker',code='KRW-AAA',trade_price=102.,timestamp=(NOW+1)*1000)))
    assert h.engine._prices.get_nowait()==('KRW-AAA',102.,NOW+1)
    assert scanner.windows['KRW-AAA'].latest_price==102.


@pytest.mark.parametrize('change,reason',[
    ({'confidence':59.},'SIGNAL_CONFIDENCE'),({'directional_score':39.},'SIGNAL_DIRECTIONAL_SCORE'),
    ({'evaluated_at':NOW-10},'STALE_SIGNAL'),({'blocked_reasons':['stale_ticker']},'SIGNAL_BLOCKED'),
])
def test_entry_rechecks_current_signal(change,reason):
    h=Harness();h.quotes['KRW-AAA']=quote()
    state=evaluation(now=NOW);state.update(signal='BUY',stop_loss=95.,take_profit=110.,**change)
    event=dict(market='KRW-AAA',event_id=1,timestamp=NOW,new_signal='BUY')
    with h.engine.store.lock:h.engine._entry(event,state,h.quotes['KRW-AAA'],NOW)
    assert h.engine.store.order_sequence==0 and h.engine.store.blocked_counts[reason]==1


@pytest.mark.parametrize('changes,reason',[
    ({'best_ask':110.},'WIDE_SPREAD'),({'trade_value_24h':1000.},'LOW_LIQUIDITY'),
    ({'price':float('nan')},'INVALID_PRICE'),({'best_bid':0.},'INVALID_ORDERBOOK'),
    ({'last_orderbook_at':NOW+10},'STALE_ORDERBOOK')])
def test_entry_market_quality_guards(changes,reason):
    h=Harness();original=h.engine.quote_reader
    h.engine.quote_reader=lambda market:{**original(market),**changes}
    h.signal()
    assert h.engine.store.order_sequence==0 and h.engine.store.blocked_counts[reason]==1


def test_delayed_post_entry_stop_touch_is_not_lost():
    h=Harness(TAKE_PROFIT_ENABLED=False);h.signal();h.tick(102.)
    h.now+=1;h.quotes['KRW-AAA']=quote(h.now,102.)
    h.engine.publish_price('KRW-AAA',94.,NOW+.5);h.engine.run_once(h.now)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='STOP_LOSS'


def test_pre_entry_delayed_ticks_cannot_exit_new_position():
    h=Harness();h.signal();h.engine.publish_price('KRW-AAA',1.,NOW-1);h.engine.run_once(NOW+1)
    assert len(h.engine.store.account.positions)==1


def test_position_risk_management_continues_after_leaving_scanner():
    h=Harness();h.signal();h.signals.store.invalidate('KRW-AAA','not_scanner_candidate',NOW+.1,active=False)
    h.tick(94.)
    assert h.engine.store.closed_trades[-1]['exit_reason']=='STOP_LOSS'


def test_unfilled_stale_sell_intent_canceled_when_signal_changes():
    h=Harness();h.signal();h.now+=1
    original=h.engine.quote_reader
    h.engine.quote_reader=lambda market:{**original(market),'last_orderbook_at':NOW-100}
    h.signal('SELL')
    assert h.engine.store.account.positions['KRW-AAA'].pending_exit=='SIGNAL_SELL'
    h.signal('HOLD');h.engine.quote_reader=original;h.now+=1;h.engine.run_once(h.now)
    assert h.engine.store.account.positions['KRW-AAA'].pending_exit is None
    assert h.engine.store.order_sequence==1


def test_exposure_caps_include_post_fee_equity():
    h=Harness(MAX_POSITION_PCT=.1,MAX_TOTAL_EXPOSURE_PCT=.2,RISK_PER_TRADE_PCT=.5,PAPER_FEE_RATE=.05,PAPER_SLIPPAGE_BPS=100.)
    for market in ('KRW-AAA','KRW-BBB','KRW-CCC'):h.signal(market=market)
    a=h.engine.store.account
    assert sum(p.market_value for p in a.positions.values())<=a.equity*.2+1e-7
    assert a.cash>=0


def test_no_loss_and_no_trade_metrics_never_emit_infinity():
    h=Harness();p=h.engine.performance()
    assert p['trade_count']==0 and p['win_rate'] is None and p['profit_factor'] is None and p['expectancy'] is None
    assert p['net_pnl']==0
    json.dumps(p,allow_nan=False)


def test_paper_thread_repeats_and_stops_without_liquidating():
    h=Harness(PAPER_INTERVAL=.01);h.engine.start()
    try:
        deadline=time.monotonic()+1
        while h.engine.run_count<3 and time.monotonic()<deadline:time.sleep(.01)
        assert h.engine.status()['running'] and h.engine.run_count>=3
    finally:h.engine.stop()
    assert h.engine.status()['running'] is False
