import json
import time
from unittest.mock import patch, MagicMock

import fakeredis

# We'll import the module and replace its dependencies with mocks

import v1_backend_final as backend


def test_market_manager_update_mocked():
    # Patch requests.get to return a fake response
    with patch('v1_backend_final.requests.get') as mock_get:
        # Prepare a fake response
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_resp.json.return_value = [
            {"market": "KRW-BTC", "korean_name": "비트코인", "english_name": "Bitcoin"},
            {"market": "KRW-ETH", "korean_name": "이더리움", "english_name": "Ethereum"},
        ]
        mock_get.return_value = mock_resp

        mm = backend.MarketManager(refresh_interval=5)
        # Wait a bit for the update thread to run
        time.sleep(0.2)
        markets = mm.get_markets()
        assert isinstance(markets, list)
        assert len(markets) == 2
        assert markets[0] == "KRW-BTC"
        assert markets[1] == "KRW-ETH"
        # Check that the redis client was called to set the list
        if backend.redis_client:
            backend.redis_client.set.assert_called_once_with(
                "markets:list",
                json.dumps(["KRW-BTC", "KRW-ETH"]),
            )
        mm.stop()


def test_websocket_manager_redis_storage_mocked():
    """Exercise final backend parsing/storage with explicit external inputs."""
    import v1_backend_final as backend

    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    response = MagicMock()
    response.json.return_value = [{"market": "KRW-BTC"}]
    with patch('v1_backend_final.redis_client', fake_redis), \
         patch('v1_backend_final.requests.get', return_value=response) as mock_get, \
         patch('v1_backend_final.websocket.WebSocketApp') as mock_ws_app:
        mm = backend.MarketManager(refresh_interval=5)
        metrics = backend.Metrics()
        ws = backend.WebSocketManager(mm, metrics, chunk_size=100)
        try:
            assert mm.get_markets() == ["KRW-BTC"]
            mock_get.assert_called_once()
            mock_ws_app.assert_called_once()
            message = {
                "type": "ticker", "code": "KRW-BTC", "trade_price": 50000000,
                "change_rate": 0.01, "timestamp": int(time.time() * 1000),
            }
            ws._on_message(None, json.dumps(message))
            stored = fake_redis.get("ticker:KRW-BTC")
            assert stored is not None
            data = json.loads(stored)
            assert data["market"] == "KRW-BTC"
            assert data["trade_price"] == message["trade_price"]
            assert data["change_rate"] == message["change_rate"]
            assert backend.latest_ticker_store.get("KRW-BTC") == data
            assert metrics.messages_received == 1
            assert metrics.error_count == 0
        finally:
            ws.stop()
            mm.stop()


def test_api_endpoints_with_mocked_redis_and_market():
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    with patch('v1_backend_final.redis_client', fake_redis), \
         patch('v1_backend_final.websocket.WebSocketApp'), \
         patch('v1_backend_final.requests.get') as mock_get:
        # Mock the market list request
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_resp.json.return_value = [
            {"market": "KRW-BTC"},
            {"market": "KRW-ETH"},
        ]
        mock_get.return_value = mock_resp

        # Supply fresh managers for the in-process API checks.
        backend.market_manager = backend.MarketManager(refresh_interval=5)
        backend.metrics = backend.Metrics()
        backend.ws_manager = backend.WebSocketManager(backend.market_manager, backend.metrics, chunk_size=100)

        from fastapi.testclient import TestClient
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

        # Seed the final backend's in-memory ticker source
        backend.latest_ticker_store.update("KRW-BTC", {
            "market": "KRW-BTC", "trade_price": 50000000,
            "change_rate": 0.01, "timestamp": int(time.time() * 1000),
        })
        resp = client.get("/api/market/KRW-BTC")
        assert resp.status_code == 200
        data = resp.json()
        assert data["market"] == "KRW-BTC"
        assert data["trade_price"] == 50000000
        assert data["change_rate"] == 0.01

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
        assert isinstance(data["reconnect_count"], int)
        assert isinstance(data["error_count"], int)
        assert isinstance(data["malformed_count"], int)
        assert isinstance(data["uptime_seconds"], float)

        # Clean up
        backend.ws_manager.stop()
        backend.market_manager.stop()


if __name__ == "__main__":
    test_market_manager_update_mocked()
    test_websocket_manager_redis_storage_mocked()
    test_api_endpoints_with_mocked_redis_and_market()
    print("All mocked tests passed")
