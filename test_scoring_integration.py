"""Offline integration of public Scanner updates, real windows and ranking."""
from types import SimpleNamespace

import pytest

import v1_backend_final as backend


def test_scoring_integration(monkeypatch):
    now = 1_800_000_000.0
    markets = ["KRW-BTC", "KRW-ETH", "KRW-LOW", "KRW-WIDE"]
    market_manager = SimpleNamespace(get_markets=lambda: markets.copy())
    scanner = backend.ScannerManager(market_manager)
    store = backend.LatestTickerStore()
    monkeypatch.setattr(backend, "latest_ticker_store", store)

    for market, activity, liquidity, spread in [
        ("KRW-BTC", 3, 100e9, 0.001),
        ("KRW-ETH", 2, 20e9, 0.002),
        ("KRW-LOW", 1, 1e9 - 1, 0.001),
        ("KRW-WIDE", 1, 20e9, 0.03),
    ]:
        for index, offset in enumerate([-300, -120, -60, -30, 0]):
            price = 1000 + activity * index
            timestamp_ms = (now + offset) * 1000
            scanner.update_ticker(market, price, timestamp_ms)
            scanner.update_trade(market, price, activity * 10, timestamp_ms, is_buy=True)
        scanner.update_orderbook(market, price * (1 - spread / 2),
                                 price * (1 + spread / 2), 100, 100, now * 1000)
        store.update(market, {"trade_value": liquidity})

    def finish_iteration(seconds):
        scanner._running = False

    # Control only the clock and market inputs; execute the production pipeline.
    monkeypatch.setattr(backend, "time", SimpleNamespace(
        time=lambda: now, perf_counter=lambda: 10.0, sleep=finish_iteration))
    scanner._running = True
    scanner._scanner_loop()
    result = scanner.get_top_candidates()

    assert scanner.market_manager is market_manager
    assert [candidate["market"] for candidate in result] == ["KRW-BTC", "KRW-ETH"]
    assert result[0]["score"] > result[1]["score"]
    assert all(0 <= candidate["score"] <= 100 for candidate in result)
    assert [candidate["rank"] for candidate in result] == [1, 2]
    assert scanner.windows["KRW-BTC"].price_history[-1][0] == now
    assert sum(scanner.weights.values()) == 100
    normalize = scanner._normalize_feature_percentile
    assert normalize([0.5, -0.3, 0.1, None], None) == 0
    assert normalize([1.2, -0.1, 0.2, 0.8], 0.8) == pytest.approx(2 / 3)
    assert normalize([0.03] * 4, 0.03) == 0.5
