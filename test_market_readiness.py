"""Offline time-boundary and cross-asset scoring regression tests."""
import asyncio
import math

import pytest

import v1_backend_final as backend
from test_scanner_score import NOW, make_scanner, run_once, valid_features


@pytest.mark.parametrize("label,cutoff", [("1m", 940), ("5m", 700)])
def test_exact_cutoff_anchor_works_with_delivery_delay(label, cutoff):
    window = backend.MarketDataWindow("KRW-ANCHOR")
    window.add_ticker(100.0, cutoff)
    window.add_ticker(110.0, 999.0)
    features = window.get_features(1000.0)
    assert features[f"ready_change_{label}"] is True
    assert features[f"change_{label}"] == pytest.approx(0.1)


@pytest.mark.parametrize("samples,expected", [
    ([(939, 80), (940, 100), (941, 900)], 0.1),
    ([(939, 80), (940.001, 900)], 0.375),
    ([(939.999, 100), (940.001, 900)], 0.1),
])
def test_anchor_uses_latest_timestamp_at_or_before_cutoff_not_arrival_order(samples, expected):
    window = backend.MarketDataWindow("KRW-ANCHOR")
    window.add_ticker(110, 999)
    for timestamp, price in reversed(samples):
        window.add_ticker(price, timestamp)
    features = window.get_features(1000)
    assert features["price"] == 110
    assert features["change_1m"] == pytest.approx(expected)


@pytest.mark.parametrize("label,oldest", [("1m", 940.001), ("5m", 700.001)])
def test_no_anchor_means_not_ready_and_none(label, oldest):
    window = backend.MarketDataWindow("KRW-NOANCHOR")
    window.add_ticker(100, oldest)
    window.add_ticker(110, 999)
    features = window.get_features(1000)
    assert features[f"ready_change_{label}"] is False
    assert features[f"change_{label}"] is None


@pytest.mark.parametrize("price", [0, -1, None, float("nan"), float("inf")])
def test_invalid_reference_is_not_replaced_by_an_older_anchor(price):
    window = backend.MarketDataWindow("KRW-BADANCHOR")
    window.add_ticker(100, 939)
    window.add_ticker(price, 940)
    window.add_ticker(110, 999)
    features = window.get_features(1000)
    assert features["ready_change_1m"] is True  # Anchor exists; its price is invalid.
    assert features["change_1m"] is None


@pytest.mark.parametrize("price", [0, -1, None, float("nan"), float("inf")])
def test_latest_price_uses_most_recent_valid_price(price):
    window = backend.MarketDataWindow("KRW-VALID")
    window.add_ticker(100, 940)
    window.add_ticker(110, 999)
    window.add_ticker(price, 1000)
    window.add_ticker(9999, 1001)  # Future input cannot become the current price.
    features = window.get_features(1000)
    assert features["price"] == 110
    assert features["change_1m"] == pytest.approx(0.1)


@pytest.mark.parametrize("label,coverage,ready", [
    ("1m", 119.999, False), ("1m", 120.0, True), ("1m", 121.0, True),
    ("5m", 599.999, False), ("5m", 600.0, True), ("5m", 601.0, True),
])
def test_ratio_readiness_requires_two_complete_trade_windows(label, coverage, ready):
    window = backend.MarketDataWindow("KRW-RATIO")
    window.add_ticker(100, 0)  # Old price history must not unlock trade ratios.
    first = 1000 - coverage
    window.add_trade(100, 2, first, True)
    # Keep nonzero previous volume even when the first point is just outside it.
    window.add_trade(100, 2, 900 if label == "1m" else 500, False)
    window.add_trade(200, 6, 1000, True)
    features = window.get_features(1000)
    assert features[f"ready_ratio_{label}"] is ready
    assert features["trade_history_coverage_sec"] == pytest.approx(coverage)
    if ready:
        expected_previous = 4 if coverage in [120, 600] else 2
        assert features[f"volume_ratio_{label}"] == pytest.approx(6 / expected_previous)
        assert features[f"trade_value_ratio_{label}"] == pytest.approx(1200 / (100 * expected_previous))
    else:
        assert features[f"volume_ratio_{label}"] is None
        assert features[f"trade_value_ratio_{label}"] is None


def test_ratio_windows_split_exact_cutoff_without_double_counting():
    window = backend.MarketDataWindow("KRW-BOUNDARIES")
    for timestamp, price, volume in [(880, 100, 2), (939, 110, 4), (940, 120, 6), (1000, 130, 12)]:
        window.add_trade(price, volume, timestamp, True)
    features = window.get_features(1000)
    assert features["ready_ratio_1m"] is True
    assert features["previous_volume_1m"] == 6
    assert features["volume_1m"] == 18
    assert features["volume_ratio_1m"] == 3
    assert features["trade_value_ratio_1m"] == pytest.approx(2280 / 640)


def test_message_burst_or_waiting_without_new_history_cannot_warm_ratios():
    window = backend.MarketDataWindow("KRW-BURST")
    for index in range(1000):
        window.add_trade(100, 1, 990 + index / 1000, True)
    window.add_ticker(100, 0)
    for now in [1000, 2000]:
        features = window.get_features(now)
        assert features["ready_ratio_1m"] is False
        assert features["ready_ratio_5m"] is False
        assert features["volume_ratio_1m"] is None
        assert features["trade_value_ratio_1m"] is None


def test_future_trade_cannot_inflate_coverage_or_recent_volume():
    window = backend.MarketDataWindow("KRW-FUTURE")
    window.add_trade(100, 2, 990, True)
    window.add_trade(100, 3, 1000, True)
    window.add_trade(100, 99999, 2000, True)
    features = window.get_features(1000)
    assert features["trade_history_coverage_sec"] == 10
    assert features["ready_ratio_1m"] is False
    assert features["volume_1m"] == 5


def test_ready_ratio_with_zero_previous_volume_stays_none():
    window = backend.MarketDataWindow("KRW-ZERO")
    window.add_trade(100, 0, 400, False)
    window.add_trade(100, 6, 1000, True)
    features = window.get_features(1000)
    for label in ["1m", "5m"]:
        assert features[f"ready_ratio_{label}"] is True
        assert features[f"volume_ratio_{label}"] is None
        assert features[f"trade_value_ratio_{label}"] is None


def constant_market(market, price, quantity):
    window = backend.MarketDataWindow(market)
    for offset in [-600, -90, -30, 0]:
        window.add_trade(price, quantity, NOW + offset, True)
    window.add_orderbook(price * 0.9995, price * 1.0005, 100, 100, NOW)
    return window


def test_equal_krw_activity_has_equal_scores_despite_token_quantity(monkeypatch):
    windows = {"KRW-BTC": constant_market("KRW-BTC", 100_000_000, 0.5),
               "KRW-XRP": constant_market("KRW-XRP", 5_000, 10_000)}
    scanner, components = make_scanner(monkeypatch, windows)
    result = {c["market"]: c for c in run_once(monkeypatch, scanner)}
    assert result["KRW-XRP"]["volume_1m"] > result["KRW-BTC"]["volume_1m"]
    assert result["KRW-XRP"]["trade_value_1m"] == result["KRW-BTC"]["trade_value_1m"]
    assert result["KRW-XRP"]["trade_value_5m"] == result["KRW-BTC"]["trade_value_5m"]
    assert result["KRW-XRP"]["score"] == result["KRW-BTC"]["score"]
    for component in components.values():
        assert "volume_1m" not in component and "volume_5m" not in component
    assert "volume_1m" not in scanner.weights and "volume_5m" not in scanner.weights
    assert sum(scanner.weights.values()) == 100


def test_higher_krw_trade_value_beats_larger_raw_coin_quantity(monkeypatch):
    windows = {"KRW-BTC": constant_market("KRW-BTC", 100_000_000, 0.5),
               "KRW-CHEAP": constant_market("KRW-CHEAP", 500, 10_000)}
    scanner, components = make_scanner(monkeypatch, windows)
    result = {c["market"]: c for c in run_once(monkeypatch, scanner)}
    assert result["KRW-CHEAP"]["volume_1m"] > result["KRW-BTC"]["volume_1m"]
    assert result["KRW-BTC"]["trade_value_1m"] > result["KRW-CHEAP"]["trade_value_1m"]
    assert result["KRW-BTC"]["score"] > result["KRW-CHEAP"]["score"]
    assert components["KRW-BTC"]["trade_value_1m"] == 1
    assert components["KRW-CHEAP"]["trade_value_1m"] == 0
    assert components["KRW-BTC"]["trade_value_5m"] == 1
    assert components["KRW-CHEAP"]["trade_value_5m"] == 0


@pytest.mark.parametrize("ready", [False, None])
def test_not_ready_ratio_has_zero_weight_even_if_numeric(monkeypatch, ready):
    features = valid_features()
    features.update(volume_ratio_1m=1e12, ready_ratio_1m=ready)
    scanner, components = make_scanner(monkeypatch, {"KRW-COLD": features})
    run_once(monkeypatch, scanner)
    assert components["KRW-COLD"]["volume_ratio_1m"] == 0
    assert not any("volume surge" in reason for reason in scanner.get_top_candidates()[0]["reasons"])


def test_cold_real_window_and_scanner_apis_expose_readiness(monkeypatch):
    window = backend.MarketDataWindow("KRW-COLD")
    window.add_trade(100, 1, NOW - 30, True)
    window.add_trade(110, 2, NOW, False)
    scanner, components = make_scanner(monkeypatch, {"KRW-COLD": window})
    monkeypatch.setattr(backend, "scanner_manager", scanner)
    result = run_once(monkeypatch, scanner)
    assert components["KRW-COLD"]["volume_ratio_1m"] == 0
    assert math.isfinite(result[0]["score"])
    list_response = asyncio.run(backend.get_scanner_candidates())
    detail_response = asyncio.run(backend.get_scanner_market("KRW-COLD"))
    for response in [list_response[0], detail_response]:
        for key in ["ready_change_1m", "ready_change_5m", "ready_ratio_1m", "ready_ratio_5m"]:
            assert response[key] is False
        assert response["volume_ratio_1m"] is None
