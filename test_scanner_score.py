"""Permanent, offline behavioral tests of the production ScannerManager loop.

No server, websocket, scanner thread, real API, orders, or wall-clock sleep is used.
Only input data, the market list, ticker store and clock are controlled by tests.
"""
import itertools
import math
from types import SimpleNamespace
from unittest.mock import patch

import pytest

with (patch("redis.Redis.ping", side_effect=ConnectionError("offline scanner test")),
      patch("sqlalchemy.create_engine", side_effect=ConnectionError("offline scanner test")),
      patch("signal.signal")):
    import v1_backend_final as backend

NOW = 1_800_000_000.0
MIN_LIQUIDITY = 1_000_000_000
MAX_SPREAD = 0.02
TOP_N = 20  # The production loop's TOP_CANDIDATES limit; exercise 25 markets below.
SCANNER_WEIGHTS = backend.ScannerManager(SimpleNamespace(get_markets=lambda: [])).weights
MISSING = object()
INVALIDS = [None, float("nan"), float("inf"), float("-inf"), MISSING]
INVALID_IDS = ["none", "nan", "inf", "negative-inf", "absent-key"]


def valid_features():
    return {
        "price": 1000.0, "change_1m": 0.005, "change_5m": 0.01,
        "volume_1m": 100.0, "volume_5m": 500.0,
        "volume_ratio_1m": 1.0, "volume_ratio_5m": 1.0,
        "trade_value_1m": 100_000.0, "trade_value_5m": 500_000.0,
        "trade_value_ratio_1m": 1.0, "trade_value_ratio_5m": 1.0,
        "trade_frequency_1m": 30, "trade_frequency_5m": 100,
        "momentum": 0.01, "realized_volatility": 0.01,
        "spread": 0.001, "orderbook_imbalance": 0.05,
        "buy_trade_ratio": 0.5, "updated_at": NOW,
        "ready_ratio_1m": True, "ready_ratio_5m": True,
    }


def make_scanner(monkeypatch, snapshots, liquidity=None, order=None):
    order = list(snapshots) if order is None else order
    scanner = backend.ScannerManager(SimpleNamespace(get_markets=lambda: list(order)))
    for market, snapshot in snapshots.items():
        # The three-market test passes actual MarketDataWindow instances.
        scanner.windows[market] = (snapshot if isinstance(snapshot, backend.MarketDataWindow)
                                  else SimpleNamespace(get_features=lambda now, s=snapshot: s.copy()))
    store = backend.LatestTickerStore()
    for market in snapshots:
        value = liquidity[market] if liquidity is not None else 2 * MIN_LIQUIDITY
        store.update(market, {} if value is MISSING else {"trade_value": value})
    monkeypatch.setattr(backend, "latest_ticker_store", store)
    components = {}
    generate_reasons = scanner._generate_reasons

    def capture_components(features, normalized_features, market):
        components[market] = normalized_features.copy()
        return generate_reasons(features, normalized_features, market)

    monkeypatch.setattr(scanner, "_generate_reasons", capture_components)
    return scanner, components


def run_once(monkeypatch, scanner):
    def finish_iteration(seconds):
        scanner._running = False

    # Replace only this backend's clock binding, not Python's global time module.
    monkeypatch.setattr(backend, "time", SimpleNamespace(
        time=lambda: NOW, perf_counter=lambda: 10.0, sleep=finish_iteration))
    scanner._running = True
    scanner._scanner_loop()
    assert scanner._running is False
    return scanner.get_top_candidates()


def test_weights_total_100():
    assert sum(SCANNER_WEIGHTS.values()) == 100


@pytest.mark.parametrize("value", [-50.0, 0.0, 2.0, 5.0, 50.0])
def test_valid_percentiles_are_bounded(value):
    normalized = backend.ScannerManager._normalize_feature_percentile([-50.0, 0.0, 2.0, 5.0, 50.0], value)
    assert 0.0 <= normalized <= 1.0


@pytest.mark.parametrize("invalid", INVALIDS[:-1], ids=INVALID_IDS[:-1])
def test_invalid_normalization_and_weighted_contribution_are_zero(invalid):
    normalized = backend.ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], invalid)
    assert normalized == 0.0
    assert normalized * SCANNER_WEIGHTS["volume_ratio_1m"] == 0


@pytest.mark.parametrize("value", [0.0, 5.0, -3.0])
def test_identical_valid_values_are_neutral(value):
    assert backend.ScannerManager._normalize_feature_percentile([value] * 3, value) == 0.5
    assert backend.ScannerManager._normalize_feature_percentile([None, value, float("nan")], value) == 0.5
    assert backend.ScannerManager._normalize_feature_percentile([None, float("inf")], value) == 0.0


@pytest.mark.parametrize("feature", [key for key in SCANNER_WEIGHTS if key != "trade_value_24h"])
@pytest.mark.parametrize("invalid", INVALIDS, ids=INVALID_IDS)
def test_invalid_components_stay_zero_through_actual_scoring(monkeypatch, feature, invalid):
    snapshots = {name: valid_features() for name in ["KRW-MISSING", "KRW-LOW", "KRW-HIGH"]}
    if invalid is MISSING:
        snapshots["KRW-MISSING"].pop(feature)
    else:
        snapshots["KRW-MISSING"][feature] = invalid
    low, high = (0.0001, 0.002) if feature == "spread" else (1.0, 3.0)
    snapshots["KRW-LOW"][feature], snapshots["KRW-HIGH"][feature] = low, high
    scanner, components = make_scanner(monkeypatch, snapshots)
    result = run_once(monkeypatch, scanner)
    assert len(result) == 3
    normalized_contribution = components["KRW-MISSING"][feature] * scanner.weights[feature]
    assert normalized_contribution == 0
    assert all(math.isfinite(c["score"]) and 0 <= c["score"] <= 100 for c in result)


@pytest.mark.parametrize("invalid", INVALIDS, ids=INVALID_IDS)
def test_missing_liquidity_fails_minimum_filter(monkeypatch, invalid):
    snapshots = {name: valid_features() for name in ["KRW-BAD", "KRW-GOOD"]}
    scanner, _ = make_scanner(monkeypatch, snapshots, {"KRW-BAD": invalid, "KRW-GOOD": MIN_LIQUIDITY})
    assert [c["market"] for c in run_once(monkeypatch, scanner)] == ["KRW-GOOD"]


def test_ticker_liquidity_is_actually_a_weighted_component(monkeypatch):
    snapshots = {name: valid_features() for name in ["KRW-LOW", "KRW-MID", "KRW-HIGH"]}
    liquidity = {"KRW-LOW": 2e9, "KRW-MID": 20e9, "KRW-HIGH": 100e9}
    scanner, components = make_scanner(monkeypatch, snapshots, liquidity)
    candidates = {c["market"]: c for c in run_once(monkeypatch, scanner)}
    scores = {market: candidate["score"] for market, candidate in candidates.items()}
    assert components["KRW-LOW"]["trade_value_24h"] == 0
    assert components["KRW-MID"]["trade_value_24h"] == 0.5
    assert components["KRW-HIGH"]["trade_value_24h"] == 1
    assert scores["KRW-HIGH"] - scores["KRW-LOW"] == SCANNER_WEIGHTS["trade_value_24h"]
    assert any("high 24h liquidity" in r for r in candidates["KRW-HIGH"]["reasons"])
    assert not any("high 24h liquidity" in r for r in candidates["KRW-LOW"]["reasons"])


def test_tighter_spread_scores_higher_and_reasons_use_reversed_rank(monkeypatch):
    tight, wide = valid_features(), valid_features()
    tight["spread"], wide["spread"] = 0.0001, 0.01
    scanner, components = make_scanner(monkeypatch, {"KRW-TIGHT": tight, "KRW-WIDE": wide})
    candidates = {c["market"]: c for c in run_once(monkeypatch, scanner)}
    assert candidates["KRW-TIGHT"]["score"] > candidates["KRW-WIDE"]["score"]
    assert components["KRW-TIGHT"]["spread"] == 1
    assert components["KRW-WIDE"]["spread"] == 0
    assert any("tight spread" in r for r in candidates["KRW-TIGHT"]["reasons"])
    assert not any("tight spread" in r for r in candidates["KRW-WIDE"]["reasons"])


def test_minimum_liquidity_and_maximum_spread_boundaries(monkeypatch):
    snapshots = {name: valid_features() for name in ["KRW-LOW", "KRW-WIDE", "KRW-BOUNDARY"]}
    snapshots["KRW-WIDE"]["spread"] = MAX_SPREAD + 0.000001
    snapshots["KRW-BOUNDARY"]["spread"] = MAX_SPREAD
    liquidity = {"KRW-LOW": MIN_LIQUIDITY - 1, "KRW-WIDE": 100e9, "KRW-BOUNDARY": MIN_LIQUIDITY}
    scanner, _ = make_scanner(monkeypatch, snapshots, liquidity)
    assert [c["market"] for c in run_once(monkeypatch, scanner)] == ["KRW-BOUNDARY"]
    # Filtering must also remove candidates cached in the previous iteration.
    backend.latest_ticker_store.update("KRW-BOUNDARY", {"trade_value": 0})
    assert run_once(monkeypatch, scanner) == []


def synthetic_windows():
    windows, liquidity = {}, {}
    for market, activity, movement, spread, value, imbalance in [
        ("KRW-AAA", 3, 0.08, 0.0002, 100e9, 0.6),
        ("KRW-BBB", 2, 0.03, 0.002, 20e9, 0.3),
        ("KRW-CCC", 1, 0.003, 0.01, 2e9, 0.05),
    ]:
        window = backend.MarketDataWindow(market)
        events = [(offset, "ticker") for offset in [-600, -300, -180, -120, -60, -30, 0]]
        events += [(-59 + i * 59 / (activity * 20 - 1), "trade") for i in range(activity * 20)]
        events += [(-450, "trade"), (-90, "trade")]
        for offset, kind in sorted(events):
            price = 1000 * (1 + movement * ((offset + 600) / 600) ** 2)
            if kind == "ticker":
                window.add_ticker(price, NOW + offset)
            else:
                window.add_trade(price, 10.0 * activity, NOW + offset, is_buy=True)
        price = window.latest_price
        window.add_orderbook(price * (1 - spread / 2), price * (1 + spread / 2),
                             100 * (1 + imbalance), 100 * (1 - imbalance), NOW)
        windows[market], liquidity[market] = window, value
    return windows, liquidity


def test_synthetic_markets_use_real_windows_and_real_scanner_scores(monkeypatch, capsys):
    windows, liquidity = synthetic_windows()
    scanner, _ = make_scanner(monkeypatch, windows, liquidity)
    result = run_once(monkeypatch, scanner)
    scores = {c["market"]: c["score"] for c in result}
    AAA_score, BBB_score, CCC_score = [scores[m] for m in ["KRW-AAA", "KRW-BBB", "KRW-CCC"]]
    assert AAA_score > BBB_score > CCC_score
    assert len(set(scores.values())) == 3
    assert all(0 <= score <= 100 for score in scores.values())
    assert [c["market"] for c in result] == ["KRW-AAA", "KRW-BBB", "KRW-CCC"]
    assert liquidity["KRW-CCC"] >= MIN_LIQUIDITY
    for feature in ["volume_1m", "volume_5m", "trade_value_1m", "change_1m", "change_5m", "trade_frequency_1m"]:
        values = [windows[m].get_features(NOW)[feature] for m in ["KRW-AAA", "KRW-BBB", "KRW-CCC"]]
        assert values[0] > values[1] > values[2], feature
    with capsys.disabled():
        print(f"\nAAA = {AAA_score:.2f}\nBBB = {BBB_score:.2f}\nCCC = {CCC_score:.2f}")
        print("ranking = " + " > ".join(c["market"] for c in result), flush=True)


def test_ranking_is_deterministic_even_when_scores_tie(monkeypatch):
    snapshots = {m: valid_features() for m in ["KRW-CCC", "KRW-AAA", "KRW-BBB"]}
    for order in itertools.permutations(snapshots):
        scanner, _ = make_scanner(monkeypatch, snapshots, order=order)
        result = run_once(monkeypatch, scanner)
        assert [c["market"] for c in result] == ["KRW-AAA", "KRW-BBB", "KRW-CCC"]
        assert [c["rank"] for c in result] == [1, 2, 3]
        assert [c["score"] for c in result] == [50.0] * 3


def test_top_n_selects_exactly_the_highest_scoring_markets(monkeypatch):
    snapshots = {}
    for i in range(TOP_N + 5):
        features = valid_features()
        features["trade_value_5m"] = i + 1.0
        snapshots[f"KRW-{i:03d}"] = features
    scanner, _ = make_scanner(monkeypatch, snapshots)
    result = run_once(monkeypatch, scanner)
    assert len(result) == TOP_N
    scores = [c["score"] for c in result]
    assert scores == sorted(scores, reverse=True)
    assert len(set(scores)) == TOP_N
    assert [c["rank"] for c in result] == list(range(1, TOP_N + 1))
    assert [c["market"] for c in result] == [f"KRW-{i:03d}" for i in range(TOP_N + 4, 4, -1)]


def test_candidate_required_fields(monkeypatch):
    windows, liquidity = synthetic_windows()
    scanner, _ = make_scanner(monkeypatch, windows, liquidity)
    required = {"market", "rank", "score", "features", "trade_value_24h", "reasons",
                "price", "change_1m", "change_5m", "volume_ratio_1m", "volume_ratio_5m",
                "trade_value_ratio_1m", "trade_value_ratio_5m", "momentum", "realized_volatility",
                "spread", "orderbook_imbalance", "updated_at",
                "ready_change_1m", "ready_change_5m", "ready_ratio_1m", "ready_ratio_5m"}
    for candidate in run_once(monkeypatch, scanner):
        assert required <= candidate.keys()
        assert candidate["trade_value_24h"] == liquidity[candidate["market"]]
        assert isinstance(candidate["reasons"], list)
        assert len(candidate["reasons"]) <= 5


def test_reasons_follow_feature_conditions_instead_of_static_text(monkeypatch):
    strong, quiet = valid_features(), valid_features()
    strong.update(change_5m=0.04, change_1m=0.015, orderbook_imbalance=0.3)
    scanner, _ = make_scanner(monkeypatch, {"KRW-STRONG": strong, "KRW-QUIET": quiet})
    candidates = {c["market"]: c for c in run_once(monkeypatch, scanner)}
    reasons = candidates["KRW-STRONG"]["reasons"]
    assert any("strong 5m price movement up (4.0%)" in r for r in reasons)
    assert any("noticeable 1m price movement up (1.5%)" in r for r in reasons)
    assert any("buy-side orderbook imbalance" in r for r in reasons)
    assert candidates["KRW-QUIET"]["reasons"] == []
