import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional

import redis
import requests
import websocket
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
import uvicorn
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
logger = logging.getLogger("v1_backend")

# ----------------------------
# Redis client
# ----------------------------
try:
    redis_client = redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
    )
    redis_client.ping()
    logger.info(f"Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
except Exception as e:
    logger.error(f"Failed to connect to Redis: {e}")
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
    logger.error(f"Failed to connect to PostgreSQL: {e}")
    engine = None
    SessionLocal = None
    Base = declarative_base()

# ----------------------------
# Market Manager
# ----------------------------
# ----------------------------
# In-memory latest ticker store (thread-safe)
# ----------------------------
latest_ticker_store = {}
latest_ticker_lock = threading.Lock()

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
# Metrics
# ----------------------------
@dataclass
class Metrics:
    messages_received: int = 0
    messages_per_sec: float = 0.0
    latency_sum: float = 0.0
    latency_count: int = 0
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
        logger.info(
            f"Metrics: msg/sec={self.messages_per_sec:.2f}, "
            f"total msg={self.messages_received}, "
            f"avg latency={avg_latency*1000:.2f}ms, "
            f"reconnects={self.reconnect_count}, "
            f"errors={self.error_count}, "
            f"malformed={self.malformed_count}"
        )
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
        try:
            data = json.loads(msg)
            # Compute latency if timestamp present
            latency = None
            if isinstance(data, dict):
                if "timestamp" in data and isinstance(data["timestamp"], (int, float)):
                    latency = time.time() - data["timestamp"] / 1000.0
                elif "trade_timestamp" in data:
                    latency = time.time() - data["trade_timestamp"] / 1000.0
            if latency is not None and latency >= 0:
                self.metrics.update(latency)
            else:
                self.metrics.update(0.0)
            with latest_ticker_lock:
                latest_ticker_store[market] = payload
            # Store latest ticker in Redis
            if redis_client and isinstance(data, dict) and "code" in data:
                market = data["code"]
                payload = {
                    "market": market,
                    "trade_price": data.get("trade_price"),
                    "change_rate": data.get("change_rate"),
                    "timestamp": data.get("timestamp")
                    or data.get("trade_timestamp")
                    or int(time.time() * 1000),
                }
                try:
                    redis_client.set(f"ticker:{market}", json.dumps(payload))
                except Exception as e:
                    logger.error(f"Failed to write to Redis for {market}: {e}")
                    self.metrics.error_count += 1
        except json.JSONDecodeError:
            self.metrics.malformed_count += 1
            logger.warning("WebSocketManager: Received malformed JSON")
        except Exception as e:
            self.metrics.error_count += 1
            logger.error(f"WebSocketManager: Error processing message: {e}", exc_info=True)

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
            for conn in self.connections:
                conn["stop_event"].set()
            # Wait for threads to finish
            for conn in self.connections:
                conn["thread"].join(timeout=2)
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
# FastAPI App
# ----------------------------
app = FastAPI(title="Upbit Real-time Market Data V1")

# Placeholder for managers; will be initialized in main
market_manager: Optional[MarketManager] = None
metrics: Optional[Metrics] = None
ws_manager: Optional[WebSocketManager] = None

def get_market_list():
    if redis_client:
        cached = redis_client.get("markets:list")
        if cached:
            try:
                return json.loads(cached)
            except Exception:
                pass
    if market_manager:
        return market_manager.get_markets()
    return []

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/api/markets")
async def get_markets():
    markets = get_market_list()
    return {"markets": markets}

@app.get("/api/market/{market}")
async def get_market(market: str):
    # Try in-memory store first
    with latest_ticker_lock:
        if market in latest_ticker_store:
            return latest_ticker_store[market]
    # Fallback to Redis
    if redis_client:
        data = redis_client.get(f"ticker:{market}")
        if data is not None:
            try:
                return json.loads(data)
            except Exception:
                pass
    # If not found, return 404
    raise HTTPException(status_code=404, detail="Market data not found")

@app.get("/api/system/status")
async def get_system_status():
    market_count = len(get_market_list())
    # Count active WebSocket connections
    with ws_manager._lock if ws_manager else threading.Lock():
        connection_count = sum(
            1
            for c in (ws_manager.connections if ws_manager else [])
            if not c["stop_event"].is_set()
        )
    ws_healthy = connection_count > 0
    uptime = time.time() - (metrics.start_time if metrics else time.time())
    last_message_at = None  # placeholder
    avg_latency = 0.0
    if metrics and metrics.latency_count > 0:
        avg_latency = round(
            (metrics.latency_sum / metrics.latency_count) * 1000, 2
        )
    return {
        "websocket_connected": ws_healthy,
        "market_count": market_count,
        "connection_count": connection_count,
        "messages_per_second": round(metrics.messages_per_sec, 2) if metrics else 0.0,
        "total_messages": metrics.messages_received if metrics else 0,
        "last_message_at": last_message_at,
        "average_latency_ms": avg_latency,
        "p95_latency_ms": 0.0,
        "p99_latency_ms": 0.0,
        "reconnect_count": metrics.reconnect_count if metrics else 0,
        "error_count": metrics.error_count if metrics else 0,
        "malformed_count": metrics.malformed_count if metrics else 0,
        "uptime_seconds": round(uptime, 2),
    }

# ----------------------------
# Graceful shutdown
# ----------------------------
def signal_handler(sig, frame):
    logger.info(f"Received signal {sig}, shutting down...")
    if ws_manager:
        ws_manager.stop()
    if market_manager:
        market_manager.stop()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# ----------------------------
# Main entry point with timed run
# ----------------------------
def main():
    logger.info("=== Upbit Real-time Market Data Layer (V1 Backend) ===")
    logger.info("Starting services...")
    global market_manager, metrics, ws_manager
    market_manager = MarketManager()
    metrics = Metrics()
    ws_manager = WebSocketManager(market_manager, metrics)
    # Setup uvicorn server
    config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="info")
    server = uvicorn.Server(config)
    # Run server in a task
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        logger.info("Starting FastAPI server on http://0.0.0.0:8000")
        loop.create_task(server.serve())
        # Run for 30 seconds
        loop.run_until_complete(asyncio.sleep(30))
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        logger.info("Shutting down...")
        if ws_manager:
            ws_manager.stop()
        if market_manager:
            market_manager.stop()
        loop.close()

if __name__ == "__main__":
    main()
