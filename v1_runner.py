import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
import math
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional, List

import redis
import requests
import websocket
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    String,
    Text,
    create_engine,
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

# ----------------------------
# Configuration
# ----------------------------
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_DB = int(os.getenv("REDIS_DB", 0))

POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_DB = os.getenv("POSTGRES_DB", "trading")

WS_CHUNK_SIZE = int(os.getenv("WS_CHUNK_SIZE", 100))
MARKET_REFRESH_INTERVAL = int(os.getenv("MARKET_REFRESH_INTERVAL", 300))  # 5 minutes
METRICS_REPORT_INTERVAL = int(os.getenv("METRICS_REPORT_INTERVAL", 10))  # seconds

# ----------------------------
# Logging
# ----------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("v1_runner")

# ----------------------------
# Redis client (optional)
# ----------------------------
try:
    redis_client = redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
    )
    redis_client.ping()
    logger.info(f"Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
except Exception as e:
    logger.warning(f"Failed to connect to Redis: {e}")
    redis_client = None

# ----------------------------
# PostgreSQL setup (SQLAlchemy)
# ----------------------------
DATABASE_URL = (
    f"postgresql+asyncpg://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)
try:
    engine = create_engine(DATABASE_URL, echo=False, future=True)
    # Test connection
    with engine.connect() as conn:
        conn.execute("SELECT 1")
    logger.info(f"Connected to PostgreSQL at {POSTGRES_HOST}:{POSTGRES_PORT}")
    SessionLocal = sessionmaker(
        autocommit=False, autoflush=False, bind=engine, future=True
    )
    Base = declarative_base()
except Exception as e:
    logger.warning(f"Failed to connect to PostgreSQL: {e}")
    engine = None
    SessionLocal = None
    Base = declarative_base()

# ----------------------------
# In-memory latest ticker state (thread-safe)
# ----------------------------
class LatestTickerStore:
    def __init__(self):
        self._data = {}
        self._lock = threading.Lock()

    def update(self, market: str, data: dict):
        with self._lock:
            self._data[market] = data

    def get(self, market: str) -> Optional[dict]:
        with self._lock:
            return self._data.get(market)

    def all(self) -> dict:
        with self._lock:
            return dict(self._data)

latest_ticker_store = LatestTickerStore()

# ----------------------------
# Market Manager
# ----------------------------
class MarketManager:
    def __init__(self, refresh_interval: int = MARKET_REFRESH_INTERVAL):
        self.refresh_interval = refresh_interval
        self._markets = []
        self._lock = threading.Lock()
        self._running = True
        self.update_markets()
        self._refresh_thread = threading.Thread(
            target=self._refresh_loop, daemon=True
        )
        self._refresh_thread.start()

    def update_markets(self):
        try:
            resp = requests.get(
                "https://api.upbit.com/v1/market/all?isDetails=false",
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json()
            krw = [item["market"] for item in data if item["market"].startswith("KRW-")]
            with self._lock:
                self._markets = krw
            logger.info(f"MarketManager: Updated market list: {len(self._markets)} KRW markets")
            # Store in Redis if available
            if redis_client:
                redis_client.set("markets:list", json.dumps(krw))
        except Exception as e:
            logger.error(f"MarketManager: Error updating markets: {e}", exc_info=True)

    def _refresh_loop(self):
        while self._running:
            time.sleep(self.refresh_interval)
            self.update_markets()

    def get_markets(self):
        with self._lock:
            return self._markets.copy()

    def stop(self):
        self._running = False
        if self._refresh_thread.is_alive():
            self._refresh_thread.join(timeout=5)

# ----------------------------
# Metrics with processing latency
# ----------------------------
@dataclass
class Metrics:
    messages_received: int = 0
    messages_per_sec: float = 0.0
    latency_sum: float = 0.0
    latency_count: int = 0
    latencies: List[float] = field(default_factory=list)
    reconnect_count: int = 0
    error_count: int = 0
    malformed_count: int = 0
    start_time: float = field(default_factory=time.time)
    last_report_time: float = field(default_factory=time.time)
    last_report_count: int = 0

    def update(self, latency: float):
        self.messages_received += 1
        self.latency_sum += latency
        self.latency_count += 1
        self.latencies.append(latency)

    def report(self):
        now = time.time()
        elapsed = now - self.last_report_time
        if elapsed <= 0:
            return
        msgs = self.messages_received - self.last_report_count
        self.messages_per_sec = msgs / elapsed
        avg_latency = (
            self.latency_sum / self.latency_count if self.latency_count > 0 else 0.0
        )
        # Compute percentiles
        sorted_lat = sorted(self.latencies) if self.latencies else []
        n = len(sorted_lat)
        p50 = sorted_lat[math.floor(0.5 * (n - 1))] if n > 0 else 0.0
        p95 = sorted_lat[math.floor(0.95 * (n - 1))] if n > 0 else 0.0
        p99 = sorted_lat[math.floor(0.99 * (n - 1))] if n > 0 else 0.0
        logger.info(
            f"Metrics: msg/sec={self.messages_per_sec:.2f}, "
            f"total msg={self.messages_received}, "
            f"avg latency={avg_latency*1000:.2f}ms, "
            f"p50={p50*1000:.2f}ms, p95={p95*1000:.2f}ms, p99={p99*1000:.2f}ms, "
            f"reconnects={self.reconnect_count}, "
            f"errors={self.error_count}, "
            f"malformed={self.malformed_count}"
        )
        # reset for next interval
        self.last_report_time = now
        self.last_report_count = self.messages_received

# ----------------------------
# WebSocket Listener
# ----------------------------
class WebSocketManager:
    def __init__(
        self,
        market_manager: MarketManager,
        metrics: Metrics,
        chunk_size: int = WS_CHUNK_SIZE,
        reconnect_delay: float = 1.0,
        max_reconnect_delay: float = 30.0,
    ):
        self.market_manager = market_manager
        self.metrics = metrics
        self.chunk_size = chunk_size
        self.reconnect_delay = reconnect_delay
        self.max_reconnect_delay = max_reconnect_delay
        self.connections = []  # list of dict with ws, thread, stop_event
        self._lock = threading.Lock()
        self._running = False
        self.start()

    def _on_message(self, ws, msg):
        start_perf = time.perf_counter()
        try:
            data = json.loads(msg)
            # Compute latency
            latency = time.perf_counter() - start_perf
            self.metrics.update(latency)
            # Store latest ticker in Redis (if available) and in-memory store
            if isinstance(data, dict) and "code" in data:
                market = data["code"]
                payload = {
                    "market": market,
                    "trade_price": data.get("trade_price"),
                    "change_rate": data.get("change_rate"),
                    "timestamp": data.get("timestamp")
                    or data.get("trade_timestamp")
                    or int(time.time() * 1000),
                }
                # Update in-memory store
                latest_ticker_store.update(market, payload)
                # Update Redis if available
                if redis_client:
                    try:
                        redis_client.set(f"ticker:{market}", json.dumps(payload))
                    except Exception as e:
                        logger.error(f"Failed to write to Redis for {market}: {e}")
                        self.metrics.error_count += 1
        except json.JSONDecodeError:
            self.metrics.malformed_count += 1
            logger.warning("WebSocketManager: Received malformed JSON")
            self.metrics.update(time.perf_counter() - start_perf)  # still count as processed
        except Exception as e:
            self.metrics.error_count += 1
            logger.error(f"WebSocketManager: Error processing message: {e}", exc_info=True)
            self.metrics.update(time.perf_counter() - start_perf)  # still count as processed

    def _on_error(self, ws, error):
        self.metrics.error_count += 1
        logger.error(f"WebSocketManager: WebSocket error: {error}")

    def _on_close(self, ws, close_status_code, close_msg):
        logger.info(
            f"WebSocketManager: WebSocket closed (code={close_status_code}, msg={close_msg})"
        )
        # Reconnection handled by worker loop

    def _on_open(self, ws):
        logger.info("WebSocketManager: WebSocket opened")
        # Send subscription for the chunk attached to ws
        try:
            chunk = getattr(ws, "_chunk", [])
            if chunk:
                sub = [
                    {"ticket": f"ticket_{id(ws)}"},
                    {"type": "ticker", "codes": chunk},
                ]
                ws.send(json.dumps(sub))
                logger.info(
                    f"WebSocketManager: Sent subscription for {len(chunk)} markets"
                )
            else:
                logger.warning("WebSocketManager: No chunk attached to ws")
        except Exception as e:
            self.metrics.error_count += 1
            logger.error(f"WebSocketManager: Failed to send subscription: {e}", exc_info=True)

    def _start_connections(self):
        markets = self.market_manager.get_markets()
        chunks = [
            markets[i : i + self.chunk_size]
            for i in range(0, len(markets), self.chunk_size)
        ]
        logger.info(
            f"WebSocketManager: Starting {len(chunks)} connections for {len(markets)} markets"
        )
        with self._lock:
            # Stop existing connections
            for ws in self.connections:
                ws["stop_event"].set()
            # Wait for threads to finish
            for ws in self.connections:
                ws["thread"].join(timeout=2)
            self.connections.clear()
            # Start new connections
            for idx, chunk in enumerate(chunks):
                stop_event = threading.Event()
                ws = websocket.WebSocketApp(
                    "wss://api.upbit.com/websocket/v1",
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_open=self._on_open,
                )
                ws._chunk = chunk
                ws._stop_event = stop_event
                ws._reconnect_delay = self.reconnect_delay
                thread = threading.Thread(
                    target=self._ws_run_forever,
                    args=(ws, stop_event),
                    daemon=True,
                )
                thread.start()
                self.connections.append(
                    {"ws": ws, "thread": thread, "stop_event": stop_event}
                )
                time.sleep(0.05)  # avoid rate limit

    def _ws_run_forever(
        self, ws: websocket.WebSocketApp, stop_event: threading.Event
    ):
        while not stop_event.is_set() and self._running:
            try:
                ws.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as e:
                self.metrics.error_count += 1
                logger.error(f"WebSocketManager: ws.run_forever exception: {e}", exc_info=True)
            if not stop_event.is_set() and self._running:
                delay = min(ws._reconnect_delay, self.max_reconnect_delay)
                logger.info(
                    f"WebSocketManager: Reconnecting in {delay:.1f}s..."
                )
                time.sleep(delay)
                ws._reconnect_delay = min(
                    ws._reconnect_delay * 2, self.max_reconnect_delay
                )
            else:
                break
        logger.info("WebSocketManager: Worker thread exiting.")

    def start(self):
        if self._running:
            return
        self._running = True
        self._start_connections()
        # Start metrics reporting thread
        self._metrics_thread = threading.Thread(
            target=self._metrics_loop, daemon=True
        )
        self._metrics_thread.start()

    def _metrics_loop(self):
        while self._running:
            time.sleep(METRICS_REPORT_INTERVAL)
            self.metrics.report()

    def stop(self):
        logger.info("WebSocketManager: Stopping...")
        self._running = False
        if hasattr(self, "_metrics_thread") and self._metrics_thread.is_alive():
            self._metrics_thread.join(timeout=2)
        with self._lock:
            for conn in self.connections:
                conn["stop_event"].set()
            for conn in self.connections:
                conn["thread"].join(timeout=2)
            self.connections.clear()
        self.metrics.report()
        logger.info("WebSocketManager: Stopped.")

# ----------------------------
# Main entry point: run for 300 seconds
# ----------------------------
def main():
    logger.info("=== Upbit Real-time Market Data Layer (V1 Runner) ===")
    logger.info("Starting services...")
    global market_manager, metrics, ws_manager
    market_manager = MarketManager()
    metrics = Metrics()
    ws_manager = WebSocketManager(market_manager, metrics)
    try:
        logger.info("Running for 300 seconds...")
        time.sleep(300)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        logger.info("Shutting down...")
        if ws_manager:
            ws_manager.stop()
        if market_manager:
            market_manager.stop()
        logger.info("Final metrics:")
        metrics.report()

if __name__ == "__main__":
    main()
