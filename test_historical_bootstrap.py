"""Permanent offline regression tests for actual bootstrap/merge/window logic."""
import asyncio
from datetime import datetime, timezone
import json
import threading
from types import SimpleNamespace

import pytest
import requests

import v1_backend_final as backend
from historical_bootstrap import BootstrapConfig, BootstrapManager, GroupRateLimiter, QuotationClient

END = 1_800_000_000.0  # Exact minute boundary, seconds; wire timestamps use ms.
NOW = END + 30
MARKET = 'KRW-BTC'


def candles(market=MARKET):
    return [{'market': market, 'candle_date_time_utc': datetime.fromtimestamp(
        END - 720 + index * 60, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
        'timestamp': (END - 720 + index * 60 + 59) * 1000,
        'trade_price': 100 + index, 'candle_acc_trade_volume': index + 1,
        'candle_acc_trade_price': (100 + index) * (index + 1)} for index in range(12)]


def trade(timestamp, seq=1, price=130, volume=3, side='BID', market=MARKET):
    return dict(market=market, timestamp=timestamp * 1000, sequential_id=seq,
                trade_price=price, trade_volume=volume, ask_bid=side)


def loaded_window():
    window = backend.MarketDataWindow(MARKET)
    window.bootstrap_candles(candles(), END - 720, END)
    return window


@pytest.mark.parametrize('label,length', [('1m', 60), ('5m', 300)])
def test_candle_anchors_unlock_changes_without_synthetic_trades(label, length):
    window = loaded_window()
    features = window.get_features(NOW)
    reference = max((row for row in candles() if row['timestamp'] / 1000 <= NOW - length),
                    key=lambda row: row['timestamp'])['trade_price']
    assert features[f'ready_change_{label}'] is True
    assert features[f'change_{label}'] == pytest.approx((111 - reference) / reference)
    assert window.trade_history == window.volume_history == window.trade_value_history == []
    assert features['trade_frequency_1m'] == 0
    assert features['buy_trade_ratio'] is None


@pytest.mark.parametrize('label,recent,previous', [('1m', 12, 11), ('5m', 50, 25)])
def test_candles_unlock_complete_adjacent_volume_and_value_windows(label, recent, previous):
    features = loaded_window().get_features(NOW)
    assert features[f'ready_ratio_{label}'] is True
    assert features[f'volume_{label}'] == recent
    assert features[f'previous_volume_{label}'] == previous
    assert features[f'volume_ratio_{label}'] == pytest.approx(recent / previous)
    assert features[f'trade_value_ratio_{label}'] == pytest.approx(
        features[f'trade_value_{label}'] / features[f'previous_trade_value_{label}'])
    assert features[f'volume_window_basis_{label}'] == 'closed_minutes'
    assert features[f'volume_window_end_{label}'] == END


def test_current_partial_candle_does_not_contribute_or_create_future_anchor():
    window = loaded_window()
    partial = dict(candles()[-1], candle_date_time_utc=datetime.fromtimestamp(END, timezone.utc).isoformat(),
                   timestamp=NOW * 1000, trade_price=999, candle_acc_trade_volume=1e12)
    window.bootstrap_candles([partial], END - 720, END)
    features = window.get_features(NOW)
    assert features['price'] == 111
    assert features['volume_1m'] == 12


def test_actual_candle_update_timestamp_can_follow_its_closed_minute():
    rows = candles()
    rows[-1]['timestamp'] = (END + 0.042) * 1000  # Actual observed REST boundary case.
    window = backend.MarketDataWindow(MARKET)
    window.bootstrap_candles(rows, END - 720, END)
    features = window.get_features(NOW)
    assert window._candle_prices[END] == 111
    assert features['ready_change_1m'] is True
    assert features['ready_change_5m'] is True
    assert features['ready_ratio_5m'] is True
    assert window.trade_history == []


def test_no_trade_minute_from_successful_candle_query_is_zero_not_a_fake_trade():
    window = backend.MarketDataWindow(MARKET)
    window.bootstrap_candles(candles()[:-1], END - 720, END)
    features = window.get_features(NOW)
    assert features['ready_ratio_1m'] is True
    assert features['volume_ratio_1m'] == 0
    assert features['trade_frequency_1m'] == 0


def test_candle_and_individual_trade_overlap_is_not_double_counted():
    window = loaded_window()
    window.bootstrap_trades([trade(END - 10, 1, volume=4)], END - 30, NOW)
    window.add_trade(130, 4, END - 10, True, 1)
    features = window.get_features(NOW)
    assert features['volume_1m'] == 12  # The complete candle, not 12 + 4 + 4.
    assert features['trade_frequency_1m'] == 1
    assert features['duplicate_trade_count'] == 1


def test_recent_trade_bootstrap_frequency_and_ask_bid_volume_pressure():
    window = loaded_window()
    window.bootstrap_trades([trade(NOW - 5, 1, volume=3, side='BID'),
                             trade(NOW - 10, 2, volume=1, side='ASK')], NOW - 60, NOW)
    features = window.get_features(NOW)
    assert features['trade_frequency_1m'] == 2
    assert features['buy_volume_1m'] == 3
    assert features['sell_volume_1m'] == 1
    assert features['buy_trade_ratio'] == 0.75
    assert features['ready_trade_pressure'] is True


def test_duplicate_historical_trade_ids_are_idempotent():
    window = loaded_window()
    row = trade(NOW - 2)
    window.bootstrap_trades([row, row])
    window.bootstrap_trades([row])
    assert len(window.trade_history) == 1
    assert window.bootstrap_trade_count == 1
    assert window.duplicate_trade_count == 2


@pytest.mark.parametrize('live_first', [True, False])
def test_overlap_keeps_live_copy_and_latest_price_in_either_arrival_order(live_first):
    window = backend.MarketDataWindow(MARKET)
    row = trade(NOW - 5, 123, price=100, volume=2)
    if live_first:
        window.add_trade(130, 3, NOW - 4, True, 123)
    window.bootstrap_trades([row])
    if not live_first:
        window.add_trade(130, 3, NOW - 4, True, 123)
    window.add_ticker(150, NOW)
    window.bootstrap_candles(candles(), END - 720, END)
    assert window.trade_history == [(NOW - 4, 3, True)]
    assert window.latest_price == 150
    assert window.get_features(NOW)['price'] == 150
    assert sum(v for _, v in window.volume_history) == 3


def test_same_timestamp_distinct_trade_ids_are_not_discarded():
    window = loaded_window()
    window.bootstrap_trades([trade(NOW - 2, 1), trade(NOW - 2, 2)])
    assert window.get_features(NOW)['trade_frequency_1m'] == 2


def test_idless_overlap_uses_normalized_timestamp_price_quantity_and_side():
    window = backend.MarketDataWindow(MARKET)
    row = trade(NOW - 2)
    row.pop('sequential_id')
    window.bootstrap_trades([row])
    window.add_trade(130, 3, (NOW - 2) * 1000, True)
    assert window.trade_history == [(NOW - 2, 3, True)]


def test_seconds_and_ms_normalize_on_all_window_inputs():
    window = backend.MarketDataWindow(MARKET)
    window.add_ticker(120, NOW * 1000)
    window.add_trade(130, 3, NOW * 1000, True, 1)
    window.add_orderbook(129, 131, 2, 3, NOW * 1000)
    assert all(ts == NOW for ts, _ in window.price_history)
    assert window._last_orderbook_timestamp == NOW
    assert window.get_features(NOW)['price'] == 130


def test_parser_uses_execution_timestamp_and_sequence_to_merge_rest(monkeypatch):
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [MARKET]))
    monkeypatch.setattr(backend, 'scanner_manager', scanner)
    scanner._ensure_window(MARKET)
    scanner.windows[MARKET].bootstrap_trades([trade(NOW, 88)])
    handler = backend.WebSocketManager.__new__(backend.WebSocketManager)
    handler.metrics = backend.Metrics()
    message = dict(trade(NOW, 88), type='trade', code=MARKET,
                   trade_timestamp=NOW * 1000, timestamp=(NOW + 0.07) * 1000)
    handler._on_message(None, json.dumps(message))
    assert scanner.windows[MARKET].trade_history == [(NOW, 3, True)]
    assert handler.metrics.error_count == 0


def test_startup_flags_and_no_fake_historical_orderbook():
    window = loaded_window()
    window.mark_bootstrap_started(NOW - 2)
    before = window.get_features(NOW)
    assert before['bootstrap_started'] is True
    assert before['bootstrap_completed'] is False
    assert before['bootstrap_failed'] is False
    assert before['bootstrap_age_seconds'] is None
    assert before['ready_orderbook'] is False
    assert before['spread'] is before['orderbook_imbalance'] is None
    assert before['ready_trade_pressure'] is False
    window.mark_bootstrap_completed(NOW)
    after = window.get_features(NOW + 3)
    assert after['bootstrap_completed'] is True
    assert after['bootstrap_age_seconds'] == 3
    window.add_orderbook(100, 102, 3, 1, NOW)
    window.add_orderbook(1, 999, 1, 10, NOW - 5)
    features = window.get_features(NOW)
    assert features['ready_orderbook'] is True
    assert features['spread'] == pytest.approx(2 / 101)
    assert features['orderbook_imbalance'] == 0.5


def test_live_transition_uses_complete_minutes_then_exact_rolling_without_double_counting():
    window = loaded_window()
    window.mark_live_connected(END - 10)
    window.bootstrap_trades([trade(END - 40, 1, volume=7)], END - 60, NOW)
    window.add_trade(130, 3, END + 5, True, 2)
    window.add_trade(130, 5, END + 50, True, 3)
    features = window.get_features(END + 61)
    assert features['volume_window_basis_1m'] == 'rolling_trades'
    assert features['volume_1m'] == 8
    assert features['previous_volume_1m'] == 7
    assert features['volume_ratio_1m'] == pytest.approx(8 / 7)
    assert features['volume_window_basis_5m'] == 'closed_minutes'
    assert features['ready_ratio_5m'] is True
    later = window.get_features(END + 541)
    assert later['volume_window_basis_5m'] == 'rolling_trades'
    assert later['ready_ratio_5m'] is True


def test_partial_handoff_minute_cannot_be_mistaken_for_complete_live_minute():
    window = loaded_window()
    window.mark_live_connected(END + 10)
    window.bootstrap_trades([trade(END + 20)], END + 15, NOW)
    window.add_trade(130, 9, END + 50, True, 2)
    features = window.get_features(END + 61)
    assert features['ready_ratio_1m'] is False
    assert features['ready_ratio_5m'] is False
    assert features['volume_ratio_1m'] is None
    assert features['volume_1m'] is None


def test_disconnect_gap_does_not_extend_historical_coverage():
    window = loaded_window()
    window.mark_live_connected(END)
    window.bootstrap_trades([trade(END - 20)], END - 60, NOW)
    window.mark_live_disconnected()
    window.mark_live_connected(END + 50)  # Gap from REST end=30 to reconnect=50.
    features = window.get_features(END + 61)
    assert features['ready_trade_pressure'] is False
    assert features['ready_ratio_1m'] is False


def test_invalid_historical_batch_does_not_partially_mutate_window():
    window = loaded_window()
    with pytest.raises(ValueError, match='ASK or BID'):
        window.bootstrap_trades([trade(NOW - 2), trade(NOW - 1, 2, side='A')])
    assert window.trade_history == []


def test_failed_partial_bootstrap_discards_history_but_preserves_live_and_duplicates():
    window = loaded_window()
    window.bootstrap_trades([trade(NOW - 50, 1), trade(NOW - 40, 2)], NOW - 60, NOW)
    window.add_trade(135, 7, NOW - 40, True, 2)  # Live copy supersedes history.
    window.add_ticker(150, NOW)
    window.mark_bootstrap_failed('partial load failed', NOW)
    features = window.get_features(NOW)
    assert features['bootstrap_failed'] is True
    assert features['bootstrap_completed'] is False
    assert features['bootstrap_age_seconds'] is None
    assert features['ready_change_1m'] is False
    assert features['ready_ratio_1m'] is False
    assert features['price'] == window.latest_price == 150
    assert window.trade_history == [(NOW - 40, 7, True)]
    assert window.volume_history == [(NOW - 40, 7)]
    assert features['volume_window_basis_1m'] == 'rolling_trades'


def test_trade_api_failure_after_candle_success_falls_back_to_live_only(monkeypatch):
    monkeypatch.setattr('historical_bootstrap.time.time', lambda: NOW)
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [MARKET]))
    client = FakeClient()
    original = client.get

    def get(group, path, params):
        if group == 'trade':
            scanner.update_ticker(MARKET, 140, NOW)
            raise requests.Timeout('trade history failed after candles')
        return original(group, path, params)

    client.get = get
    manager = BootstrapManager(scanner, client=client)
    manager._market(MARKET)
    features = scanner.windows[MARKET].get_features(NOW)
    assert features['bootstrap_failed'] is True
    assert features['price'] == 140
    assert features['ready_change_5m'] is False
    assert features['volume_ratio_5m'] is None


class FakeClient:
    def __init__(self, failed=()):
        self.failed = set(failed)
        self.calls = []

    def get(self, group, path, params):
        self.calls.append((group, params.copy()))
        market = params['market']
        if market in self.failed:
            raise requests.Timeout('offline injected timeout')
        return candles(market) if group == 'candle' else [trade(NOW - 65, market=market), trade(NOW - 5, 2, market=market)]

    def stats(self):
        return {'rest_requests': len(self.calls), 'http_429': 0, 'retries': 0}


def test_partial_market_failure_keeps_scanner_and_live_updates_working(monkeypatch):
    monkeypatch.setattr('historical_bootstrap.time.time', lambda: NOW)
    markets = [MARKET, 'KRW-ETH', 'KRW-XRP']
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: markets))
    manager = BootstrapManager(scanner, client=FakeClient(failed=['KRW-ETH']))
    manager.start(markets)
    manager.thread.join(timeout=3)
    assert not manager.thread.is_alive()
    status = manager.status()
    assert status['successful_markets'] == 2
    assert status['failed_markets'] == 1
    assert status['pending_markets'] == 0
    scanner.update_trade('KRW-ETH', 123, 1, NOW, True, 55)
    failed = scanner.windows['KRW-ETH'].get_features(NOW)
    assert failed['bootstrap_failed'] is True
    assert failed['bootstrap_completed'] is False
    assert failed['price'] == 123
    assert failed['trade_frequency_1m'] == 1
    assert scanner.windows[MARKET].get_features(NOW)['bootstrap_completed'] is True
    monkeypatch.setattr(backend, 'scanner_manager', scanner)
    scanner.bootstrap = manager
    assert asyncio.run(backend.get_system_status())['bootstrap']['failed_markets'] == 1


def test_slow_bootstrap_does_not_hold_window_lock_or_block_live_input(monkeypatch):
    entered, release = threading.Event(), threading.Event()
    client = FakeClient()
    original = client.get

    def waiting_get(*args):
        entered.set()
        assert release.wait(3)
        return original(*args)

    client.get = waiting_get
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [MARKET]))
    manager = BootstrapManager(scanner, client=client)
    manager.start([MARKET])
    try:
        assert entered.wait(1)
        scanner.update_ticker(MARKET, 999, NOW + 1)
        assert scanner.windows[MARKET].get_features(NOW + 1)['price'] == 999
    finally:
        release.set()
        manager.thread.join(timeout=3)


class VirtualClock:
    def __init__(self):
        self.now = 0.0
        self.stopped = False

    def clock(self):
        return self.now

    def wait(self, delay):
        self.now += delay
        return self.stopped

    def is_set(self):
        return self.stopped

    def set(self):
        self.stopped = True


def response(status=200, body=None, headers=None):
    value = requests.Response()
    value.status_code = status
    value.headers.update(headers or {})
    value._content = json.dumps(body if body is not None else []).encode()
    return value


def client_with_clock(replies, retries=3):
    clock, calls = VirtualClock(), []
    replies = iter(replies)

    def request(url, **kwargs):
        calls.append((clock.now, url, kwargs))
        reply = next(replies)
        if isinstance(reply, Exception):
            raise reply
        return reply

    client = QuotationClient(BootstrapConfig(request_retries=retries), stop=clock, request=request)
    client.gates = {g: GroupRateLimiter(8, clock, clock.clock) for g in ['candle', 'trade']}
    return client, clock, calls


def test_shared_group_limiter_and_remaining_req_header_are_honored():
    client, clock, calls = client_with_clock([
        response(headers={'Remaining-Req': 'group=candles; min=600; sec=0'}), response(), response()])
    client.get('candle', 'candles/minutes/1', {})
    client.get('trade', 'trades/ticks', {})
    client.get('candle', 'candles/minutes/1', {})
    assert calls[0][0] == calls[1][0] == 0
    assert calls[2][0] >= 1
    assert client.stats()['rest_requests'] == 3


def test_429_exponential_backoff_jitter_retry_after_and_counts(monkeypatch):
    monkeypatch.setattr('historical_bootstrap.random.uniform', lambda a, b: b)
    client, clock, calls = client_with_clock([response(429, headers={'Retry-After': '2'}),
                                             response(429), response(200, body=[{'ok': True}])])
    result = client.get('trade', 'trades/ticks', {'market': MARKET})
    assert result == [{'ok': True}]
    assert calls[1][0] - calls[0][0] == 2.125
    assert calls[2][0] - calls[1][0] == 1.25
    assert client.stats() == {'rest_requests': 3, 'http_429': 2, 'retries': 2}


@pytest.mark.parametrize('failure', [requests.Timeout('timeout'), response(503)])
def test_transient_failure_is_retried(failure):
    client, clock, calls = client_with_clock([failure, response()])
    assert client.get('candle', 'candles/minutes/1', {}) == []
    assert len(calls) == 2
    assert client.stats()['retries'] == 1


def test_retry_exhaustion_does_not_retry_forever():
    client, clock, calls = client_with_clock([response(429), response(429)], retries=1)
    with pytest.raises(requests.HTTPError):
        client.get('trade', 'trades/ticks', {})
    assert len(calls) == 2
    assert client.stats()['retries'] == 1


def test_ip_block_stops_rest_without_further_requests():
    client, clock, calls = client_with_clock([response(418)])
    with pytest.raises(RuntimeError, match='418'):
        client.get('trade', 'trades/ticks', {})
    with pytest.raises(RuntimeError, match='stopped'):
        client.get('candle', 'candles/minutes/1', {})
    assert len(calls) == 1


@pytest.mark.parametrize('rate', [0, -1, 10.1])
def test_config_rejects_rates_outside_official_limit(rate):
    with pytest.raises(ValueError):
        BootstrapConfig(requests_per_second=rate)


def test_config_requires_whole_minutes_for_candle_history():
    with pytest.raises(ValueError):
        BootstrapConfig(history_seconds=719)


def test_trade_page_cursor_is_actual_response_id_not_an_assumed_sequence_order():
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [MARKET]))
    client = FakeClient()
    first = [trade(NOW - i / 100, 1000 - i) for i in range(500)]
    pages = iter([first, [trade(NOW - 70, 9999)]])

    def get(group, path, params):
        client.calls.append((group, params.copy()))
        return next(pages)

    client.get = get
    manager = BootstrapManager(scanner, client=client)
    rows, start, end = manager._trades(MARKET, NOW)
    assert len(rows) == 501
    assert client.calls[1][1]['cursor'] == str(first[-1]['sequential_id'])
    assert start == NOW - 60
    assert end == NOW


def test_utc_midnight_trade_pagination_fetches_previous_day_when_required():
    midnight = datetime(2027, 1, 15, tzinfo=timezone.utc).timestamp()
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [MARKET]))
    client = FakeClient()
    pages = iter([[trade(midnight + 5)], [trade(midnight - 100, 2)]])

    def get(group, path, params):
        client.calls.append((group, params.copy()))
        return next(pages)

    client.get = get
    manager = BootstrapManager(scanner, client=client)
    _, start, _ = manager._trades(MARKET, midnight + 10)
    assert start == midnight - 50
    assert client.calls[1][1]['days_ago'] == 1
