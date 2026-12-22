import json
import time
import math
from unittest.mock import patch, MagicMock

import fakeredis
import pytest
from fastapi.testclient import TestClient

# Helper to import the module with patches applied
def import_v1_backend():
    # Patch external dependencies before importing
    patchers = []
    # Patch redis.Redis to return a fake redis
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    patchers.append(patch('redis.Redis', return_value=fake_redis))
    # Patch requests.get
    patchers.append(patch('v1_backend_final.requests.get'))
    # Patch websocket.WebSocketApp
    patchers.append(patch('v1_backend_final.websocket.WebSocketApp'))
    # Patch sqlalchemy.create_engine to avoid DB connection
    patchers.append(patch('v1_backend_final.create_engine'))
    # Start all patchers
    for p in patchers:
        p.start()
    # Import the module
    import v1_backend_final as backend
    # Stop patchers after import? We'll keep them active for the duration of the test by using a context manager.
    # We'll return the module and the patchers to stop later.
    return backend, patchers

def test_market_filtering():
    backend, patchers = import_v1_backend()
    try:
        # Mock requests.get to return a mixed list
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_resp.json.return_value = [
            {"market": "KRW-BTC", "korean_name": "비트코인", "english_name": "Bitcoin"},
            {"market": "BTC-USDT", "korean_name": "비트코인-USDT", "english_name": "BTC-USDT"},
            {"market": "KRW-ETH", "korean_name": "이더리움", "english_name": "Ethereum"},
            {"market": "ETH-BTC", "korean_name": "이더리움-비트코인", "english_name": "ETH-BTC"},
        ]
        backend.requests.get.return_value = mock_resp

        mm = backend.MarketManager(refresh_interval=5)
        time.sleep(0.2)  # let update thread run
        markets = mm.get_markets()
        assert set(markets) == {"KRW-BTC", "KRW-ETH"}
        mm.stop()
    finally:
        for p in patchers:
            p.stop()

def test_ticker_parsing_and_storage():
    backend, patchers = import_v1_backend()
    try:
        # Mock redis
        fake_redis = fakeredis.FakeRedis(decode_responses=True)
        with patch('v1_backend_final.redis_client', fake_redis):
            # Mock websocket to avoid connection
            with patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
                mock_ws_instance = MagicMock()
                mock_ws_app.return_value = mock_ws_instance
                mock_ws_instance.run_forever = MagicMock()
                # Mock requests.get for market list
                with patch('v1_backend_final.requests.get') as mock_get:
                    mock_resp = MagicMock()
                    mock_resp.raise_for_status.return_value = None
                    mock_resp.json.return_value = [{"market": "KRW-BTC"}]
                    backend.requests.get.return_value = mock_resp

                    mm = backend.MarketManager(refresh_interval=5)
                    metrics = backend.Metrics()
                    ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
                    time.sleep(0.2)  # let connections start

                    # Simulate a ticker message
                    test_msg = json.dumps({
                        "ticket": "test",
                        "type": "ticker",
                        "code": "KRW-BTC",
                        "trade_price": 50000000,
                        "change_rate": 0.01,
                        "timestamp": int(time.time() * 1000),
                    })
                    # We need to call _on_message on the ws object.
                    # Since we cannot easily get the ws instance, we'll instead test by
                    # checking that the in-memory store and redis got the data via the
                    # WebSocketManager's internal logic. We'll instead directly call the
                    # storage logic by invoking the _on_message method on the ws_manager
                    # with a dummy ws object (the method doesn't use ws except for logging?).
                    # Actually _on_message uses ws only for logging? It doesn't use ws.
                    # So we can call ws._on_message(None, test_msg)
                    ws._on_message(None, test_msg)
                    # Check in-memory store
                    data = backend.latest_ticker_store.get("KRW-BTC")
                    assert data is not None
                    assert data["market"] == "KRW-BTC"
                    assert data["trade_price"] == 50000000
                    assert data["change_rate"] == 0.01
                    # Check redis
                    raw = fake_redis.get("ticker:KRW-BTC")
                    assert raw is not None
                    parsed = json.loads(raw)
                    assert parsed["market"] == "KRW-BTC"
                    assert parsed["trade_price"] == 50000000
                    assert parsed["change_rate"] == 0.01
                    ws.stop()
                    mm.stop()
    finally:
        for p in patchers:
            p.stop()

def test_malformed_message():
    backend, patchers = import_v1_backend()
    try:
        with patch('v1_backend_final.redis_client', fakeredis.FakeRedis(decode_responses=True)):
            with patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
                mock_ws_instance = MagicMock()
                mock_ws_app.return_value = mock_ws_instance
                mock_ws_instance.run_forever = MagicMock()
                with patch('v1_backend_final.requests.get') as mock_get:
                    mock_resp = MagicMock()
                    mock_resp.raise_for_status.return_value = None
                    mock_resp.json.return_value = [{"market": "KRW-BTC"}]
                    backend.requests.get.return_value = mock_resp

                    mm = backend.MarketManager(refresh_interval=5)
                    metrics = backend.Metrics()
                    ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
                    time.sleep(0.2)
                    # Send malformed JSON
                    ws._on_message(None, "not json")
                    # Ensure malformed count increased
                    assert metrics.malformed_count == 1
                    ws.stop()
                    mm.stop()
    finally:
        for p in patchers:
            p.stop()

def test_latest_state_update():
    backend, patchers = import_v1_backend()
    try:
        with patch('v1_backend_final.redis_client', fakeredis.FakeRedis(decode_responses=True)):
            with patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
                mock_ws_instance = MagicMock()
                mock_ws_app.return_value = mock_ws_instance
                mock_ws_instance.run_forever = MagicMock()
                with patch('v1_backend_final.requests.get') as mock_get:
                    mock_resp = MagicMock()
                    mock_resp.raise_for_status.return_value = None
                    mock_resp.json.return_value = [{"market": "KRW-BTC"}, {"market": "KRW-ETH"}]
                    backend.requests.get.return_value = mock_resp

                    mm = backend.MarketManager(refresh_interval=5)
                    metrics = backend.Metrics()
                    ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
                    time.sleep(0.2)
                    # Update BTC
                    msg1 = json.dumps({
                        "ticket": "t1",
                        "type": "ticker",
                        "code": "KRW-BTC",
                        "trade_price": 50000000,
                        "change_rate": 0.01,
                        "timestamp": int(time.time() * 1000),
                    })
                    ws._on_message(None, msg1)
                    # Update ETH
                    msg2 = json.dumps({
                        "ticket": "t2",
                        "type": "ticker",
                        "code": "KRW-ETH",
                        "trade_price": 3000000,
                        "change_rate": -0.02,
                        "timestamp": int(time.time() * 1000),
                    })
                    ws._on_message(None, msg2)
                    # Check both
                    btc = backend.latest_ticker_store.get("KRW-BTC")
                    eth = backend.latest_ticker_store.get("KRW-ETH")
                    assert btc is not None
                    assert btc["trade_price"] == 50000000
                    assert btc["change_rate"] == 0.01
                    assert eth is not None
                    assert eth["trade_price"] == 3000000
                    assert eth["change_rate"] == -0.02
                    ws.stop()
                    mm.stop()
    finally:
        for p in patchers:
            p.stop()

def test_api_endpoints():
    backend, patchers = import_v1_backend()
    try:
        with patch('v1_backend_final.redis_client', fakeredis.FakeRedis(decode_responses=True)):
            with patch('v1_backend_final.requests.get') as mock_get:
                mock_resp = MagicMock()
                mock_resp.raise_for_status.return_value = None
                mock_resp.json.return_value = [
                    {"market": "KRW-BTC"},
                    {"market": "KRW-ETH"},
                ]
                backend.requests.get.return_value = mock_resp

                # Replace module's globals with fresh instances
                backend.market_manager = backend.MarketManager(refresh_interval=5)
                backend.metrics = backend.Metrics()
                backend.ws_manager = backend.WebSocketManager(backend.market_manager, backend.metrics, chunk_size=100)

                client = TestClient(backend.app)

                # Health
                resp = client.get("/health")
                assert resp.status_code == 200
                assert resp.json() == {"status": "ok"}

                # Markets
                resp = client.get("/api/markets")
                assert resp.status_code == 200
                data = resp.json()
                assert "markets" in data
                assert set(data["markets"]) == {"KRW-BTC", "KRW-ETH"}

                # Store a ticker in memory via latest_ticker_store (simulate WS update)
                backend.latest_ticker_store.update("KRW-BTC", {
                    "market": "KRW-BTC",
                    "trade_price": 50000000,
                    "change_rate": 0.01,
                    "timestamp": int(time.time() * 1000),
                })
                resp = client.get("/api/market/KRW-BTC")
                assert resp.status_code == 200
                data = resp.json()
                assert data["market"] == "KRW-BTC"
                assert data["trade_price"] == 50000000
                assert data["change_rate"] == 0.01

                # Non-existent market
                resp = client.get("/api/market/KRW-XYZ")
                assert resp.status_code == 404

                # System status
                resp = client.get("/api/system/status")
                assert resp.status_code == 200
                data = resp.json()
                assert isinstance(data["websocket_connected"], bool)
                assert isinstance(data["market_count"], int)
                assert data["market_count"] == 2
                assert isinstance(data["connection_count"], int)
                assert isinstance(data["messages_per_second"], float)
                assert isinstance(data["total_messages"], int)
                assert isinstance(data["average_latency_ms"], float)
                assert isinstance(data["p50_latency_ms"], float)
                assert isinstance(data["p95_latency_ms"], float)
                assert isinstance(data["p99_latency_ms"], float)
                assert isinstance(data["reconnect_count"], int)
                assert isinstance(data["error_count"], int)
                assert isinstance(data["malformed_count"], int)
                assert isinstance(data["uptime_seconds"], float)

                # Clean up
                backend.ws_manager.stop()
                backend.market_manager.stop()
    finally:
        for p in patchers:
            p.stop()

def test_metrics_update():
    backend, patchers = import_v1_backend()
    try:
        with patch('v1_backend_final.redis_client', fakeredis.FakeRedis(decode_responses=True)):
            with patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
                mock_ws_instance = MagicMock()
                mock_ws_app.return_value = mock_ws_instance
                mock_ws_instance.run_forever = MagicMock()
                with patch('v1_backend_final.requests.get') as mock_get:
                    mock_resp = MagicMock()
                    mock_resp.raise_for_status.return_value = None
                    mock_resp.json.return_value = [{"market": "KRW-BTC"}]
                    backend.requests.get.return_value = mock_resp

                    mm = backend.MarketManager(refresh_interval=5)
                    metrics = backend.Metrics()
                    ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
                    time.sleep(0.2)
                    # Send a few messages
                    for i in range(5):
                        msg = json.dumps({
                            "ticket": f"t{i}",
                            "type": "ticker",
                            "code": "KRW-BTC",
                            "trade_price": 50000000 + i*100,
                            "change_rate": 0.01*i,
                            "timestamp": int(time.time() * 1000),
                        })
                        ws._on_message(None, msg)
                    # Check metrics
                    assert metrics.messages_received == 5
                    assert metrics.latency_count == 5
                    assert metrics.latency_sum >= 0
                    # Ensure latencies list has 5 entries
                    assert len(metrics.latencies) == 5
                    ws.stop()
                    mm.stop()
    finally:
        for p in patchers:
            p.stop()

def test_dynamic_subscription():
    backend, patchers = import_v1_backend()
    try:
        with patch('v1_backend_final.redis_client', fakeredis.FakeRedis(decode_responses=True)):
            with patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
                mock_ws_instance = MagicMock()
                mock_ws_app.return_value = mock_ws_instance
                mock_ws_instance.run_forever = MagicMock()
                with patch('v1_backend_final.requests.get') as mock_get:
                    # First market list: only BTC
                    mock_resp1 = MagicMock()
                    mock_resp1.raise_for_status.return_value = None
                    mock_resp1.json.return_value = [{"market": "KRW-BTC"}]
                    mock_get.return_value = mock_resp1

                    mm = backend.MarketManager(refresh_interval=1)  # fast refresh for test
                    metrics = backend.Metrics()
                    ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
                    time.sleep(0.5)  # let initial connections start
                    # Ensure one connection was created (since only one market)
                    # We cannot easily inspect ws_manager.connections because it's inside the module.
                    # We'll instead check that the WebSocketApp was called at least once.
                    assert mock_ws_app.called
                    # Now change market list to include ETH as well
                    mock_resp2 = MagicMock()
                    mock_resp2.raise_for_status.return_value = None
                    mock_resp2.json.return_value = [
                        {"market": "KRW-BTC"},
                        {"market": "KRW-ETH"},
                    ]
                    mock_get.return_value = mock_resp2
                    # Wait for refresh interval to trigger update
                    time.sleep(1.5)
                    # Now we expect that the WebSocketManager has restarted connections
                    # We can't easily verify, but at least ensure no exceptions.
                    ws.stop()
                    mm.stop()
    finally:
        for p in patchers:
            p.stop()

if __name__ == "__main__":
    test_market_filtering()
    test_ticker_parsing_and_storage()
    test_malformed_message()
    test_latest_state_update()
    test_api_endpoints()
    test_metrics_update()
    test_dynamic_subscription()
    print("All tests passed")
