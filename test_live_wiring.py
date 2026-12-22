"""Offline regressions replaying actual captured wire messages, never live results."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import v1_backend_final as backend


CAPTURE = json.loads(Path(__file__).with_name("live_capture_inputs.json").read_text())


def message_handler():
    # Parser unit only: construction/startup is verified by the real main() live run.
    handler = backend.WebSocketManager.__new__(backend.WebSocketManager)
    handler.metrics = backend.Metrics()
    return handler


def test_ticker_preserves_actual_rolling_24h_liquidity():
    raw = CAPTURE["ticker"]
    message_handler()._on_message(None, json.dumps(raw))
    stored = backend.latest_ticker_store.get(raw["code"])
    assert stored["trade_value"] == raw["acc_trade_price_24h"]
    assert stored["acc_trade_price_24h"] == raw["acc_trade_price_24h"]
    assert stored["trade_price"] == raw["trade_price"]


@pytest.mark.parametrize("side,expected_buy", [("BID", True), ("ASK", False)])
def test_real_wire_trade_side_reaches_window(side, expected_buy, monkeypatch):
    raw = CAPTURE[side]
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [raw["code"]]))
    monkeypatch.setattr(backend, "scanner_manager", scanner)
    message_handler()._on_message(None, json.dumps(raw))
    actual = scanner.windows[raw["code"]].trade_history[-1]
    # REST timestamp and WS trade_timestamp identify the same execution time.
    assert actual == (raw["trade_timestamp"] / 1000, raw["trade_volume"], expected_buy)


def captured_scanner(monkeypatch):
    """Replay captured inputs through the actual parser, window and scoring loop."""
    market = CAPTURE["ticker"]["code"]
    markets = [market]
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: markets.copy()))
    monkeypatch.setattr(backend, "scanner_manager", scanner)
    handler = message_handler()
    messages = sorted([CAPTURE[key] for key in ["ticker", "btc_trade", "orderbook"]],
                      key=lambda raw: raw["timestamp"])
    for raw in messages:
        handler._on_message(None, json.dumps(raw))
    captured_at = max(raw["timestamp"] for raw in messages) / 1000

    def finish(seconds):
        scanner._running = False

    monkeypatch.setattr(backend, "time", SimpleNamespace(
        time=lambda: captured_at, perf_counter=lambda: 10.0, sleep=finish))
    scanner._running = True
    scanner._scanner_loop()
    return scanner, markets


def test_candidates_api_preserves_missing_warmup_values_and_real_reasons(monkeypatch):
    scanner, _ = captured_scanner(monkeypatch)
    candidate = scanner.get_top_candidates()[0]
    response = asyncio.run(backend.get_scanner_candidates())
    assert len(response) == 1
    assert response[0]["volume_ratio_1m"] is None
    assert response[0]["change_5m"] is None
    assert response[0]["scanner_score"] == round(candidate["score"], 2)
    assert response[0]["reasons"] == candidate["reasons"]


def test_detail_api_uses_pipeline_score_and_correct_feature_fields(monkeypatch):
    scanner, markets = captured_scanner(monkeypatch)
    candidate = scanner.get_top_candidates()[0]
    features = candidate["features"]
    response = asyncio.run(backend.get_scanner_market(markets[0]))
    assert candidate["score"] > 0
    assert response["scanner_score"] == candidate["score"]
    assert response["volatility"] == features["realized_volatility"]
    assert response["trade_frequency"] == features["trade_frequency_1m"]
    assert response["buy_sell_ratio"] == features["buy_trade_ratio"]
    assert response["change_1m"] is None
    market = markets.pop()
    scanner._running = True
    scanner._scanner_loop()
    assert scanner.get_top_candidates() == []
    assert scanner.get_market_features(market)["score"] is None
