import requests
import websocket
import json
import threading
import time
import logging
import sys
from collections import defaultdict
import signal
from dataclasses import dataclass, field

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("upbit_realtime")

@dataclass
class Metrics:
    messages_received: int = 0
    messages_per_sec: float = 0.0
    latency_sum: float = 0.0
    latency_count: int = 0
    reconnect_count: int = 0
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
        avg_latency = self.latency_sum / self.latency_count if self.latency_count > 0 else 0.0
        logger.info(
            f"Metrics: msg/sec={self.messages_per_sec:.2f}, "
            f"total msg={self.messages_received}, "
            f"avg latency={avg_latency*1000:.2f}ms, "
            f"reconnects={self.reconnect_count}"
        )
        # reset for next interval
        self.last_report_time = now
        self.last_report_count = self.messages_received

from dataclasses import dataclass, field

class MarketManager:
    def __init__(self, refresh_interval: int = 300):
        self.refresh_interval = refresh_interval
        self._markets = []
        self._lock = threading.Lock()
        self._running = True
        self.update_markets()
        self._refresh_thread = threading.Thread(target=self._refresh_loop, daemon=True)
        self._refresh_thread.start()
    
    def update_markets(self):
        try:
            resp = requests.get(
                "https://api.upbit.com/v1/market/all?isDetails=false",
                timeout=10
            )
            resp.raise_for_status()
            data = resp.json()
            krw = [item['market'] for item in data if item['market'].startswith('KRW-')]
            with self._lock:
                self._markets = krw
            logger.info(f"MarketManager: Updated market list: {len(self._markets)} KRW markets")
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


class WebSocketManager:
    def __init__(
        self,
        market_manager: MarketManager,
        chunk_size: int = 100,
        reconnect_delay: float = 1.0,
        max_reconnect_delay: float = 30.0,
    ):
        self.market_manager = market_manager
        self.chunk_size = chunk_size
        self.reconnect_delay = reconnect_delay
        self.max_reconnect_delay = max_reconnect_delay
        self.connections = []  # list of dict with ws, thread, stop_event
        self.handler: Optional[Callable] = None
        self._lock = threading.Lock()
        self._running = False
        self.metrics = Metrics()
        self.start()
    
    def set_handler(self, handler: Callable):
        self.handler = handler
    
    def _on_message(self, ws, msg):
        try:
            data = json.loads(msg)
            # Compute latency if possible
            latency = None
            if isinstance(data, dict):
                if 'timestamp' in data and isinstance(data['timestamp'], (int, float)):
                    latency = time.time() - data['timestamp'] / 1000.0
                elif 'trade_timestamp' in data:
                    latency = time.time() - data['trade_timestamp'] / 1000.0
            if latency is not None and latency >= 0:
                self.metrics.update(latency)
            else:
                self.metrics.update(0.0)
            if self.handler:
                self.handler(data)
            logger.debug(f"Received message: {data.get('code')} price={data.get('trade_price')}")
        except json.JSONDecodeError:
            logger.warning("WebSocketManager: Received malformed JSON", exc_info=True)
        except Exception as e:
            logger.error(f"WebSocketManager: Error processing message: {e}", exc_info=True)
    
    def _on_error(self, ws, error):
        logger.error(f"WebSocketManager: WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        logger.info(f"WebSocketManager: WebSocket closed (code={close_status_code}, msg={close_msg})")
        if self._running:
            # Reconnection will be handled by the worker loop
            pass
    
    def _on_open(self, ws):
        logger.info("WebSocketManager: WebSocket opened")
        # Send subscription
        try:
            chunk = getattr(ws, '_chunk', [])
            if chunk:
                sub = [
                    {"ticket": f"ticket_{id(ws)}"},
                    {"type": "ticker", "codes": chunk}
                ]
                ws.send(json.dumps(sub))
                logger.info(f"WebSocketManager: Sent subscription for {len(chunk)} markets")
            else:
                logger.warning("WebSocketManager: No chunk attached to ws")
        except Exception as e:
            logger.error(f"WebSocketManager: Failed to send subscription: {e}", exc_info=True)
    
    def _start_connections(self):
        markets = self.market_manager.get_markets()
        chunks = [markets[i:i+self.chunk_size] for i in range(0, len(markets), self.chunk_size)]
        logger.info(f"WebSocketManager: Starting {len(chunks)} connections for {len(markets)} markets")
        with self._lock:
            # Stop existing connections
            for conn in self.connections:
                conn['stop_event'].set()
            # Wait for threads to finish (timeout)
            for conn in self.connections:
                conn['thread'].join(timeout=2)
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
                # Attach custom attributes for reconnection logic
                ws._chunk = chunk
                ws._stop_event = stop_event
                ws._reconnect_delay = self.reconnect_delay
                thread = threading.Thread(
                    target=self._ws_run_forever,
                    args=(ws, stop_event),
                    daemon=True,
                )
                thread.start()
                self.connections.append({
                    'ws': ws,
                    'thread': thread,
                    'stop_event': stop_event,
                })
                time.sleep(0.05)  # avoid rate limit
    
    def _ws_run_forever(self, ws: websocket.WebSocketApp, stop_event: threading.Event):
        """Run websocket with reconnection logic."""
        while not stop_event.is_set() and self._running:
            try:
                ws.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as e:
                logger.error(f"WebSocketManager: ws.run_forever exception: {e}", exc_info=True)
            # If we exit run_forever and not stopping, attempt reconnect
            if not stop_event.is_set() and self._running:
                delay = min(ws._reconnect_delay, self.max_reconnect_delay)
                logger.info(f"WebSocketManager: Reconnecting in {delay:.1f}s...")
                time.sleep(delay)
                ws._reconnect_delay = min(ws._reconnect_delay * 2, self.max_reconnect_delay)
            else:
                break
        logger.info("WebSocketManager: Worker thread exiting.")
    
    def start(self):
        if self._running:
            return
        self._running = True
        self._start_connections()
        # Start metrics reporting thread
        self._metrics_thread = threading.Thread(target=self._metrics_loop, daemon=True)
        self._metrics_thread.start()
    
    def _metrics_loop(self):
        while self._running:
            time.sleep(10)  # report every 10 seconds
            self.metrics.report()
    
    def stop(self):
        logger.info("WebSocketManager: Stopping...")
        self._running = False
        # Stop metrics thread
        if hasattr(self, '_metrics_thread') and self._metrics_thread.is_alive():
            self._metrics_thread.join(timeout=2)
        # Stop all connections
        with self._lock:
            for conn in self.connections:
                conn['stop_event'].set()
            # Wait for threads to finish
            for conn in self.connections:
                conn['thread'].join(timeout=2)
            self.connections.clear()
        # Final metrics report
        self.metrics.report()
        logger.info("WebSocketManager: Stopped.")


def make_handler():
    counts = defaultdict(int)
    last_print = time.time()
    def handler(data):
        nonlocal last_print
        code = data.get('code')
        if code:
            counts[code] += 1
        now = time.time()
        if now - last_print >= 10:
            total = sum(counts.values())
            logger.info(f"Handler: Total ticks received: {total}. Markets with ticks: {len(counts)}")
            # Show top 5 by count
            top = sorted(counts.items(), key=lambda x: x[1], reverse=True)[:5]
            for market, cnt in top:
                logger.info(f"  {market}: {cnt} ticks")
            # Reset counts to avoid unbounded memory growth
            counts.clear()
            last_print = now
    return handler


def main():
    logger.info("=== Upbit Real-time Market Data Layer (V1 Backend) ===")
    market_manager = MarketManager(refresh_interval=300)
    ws_manager = WebSocketManager(market_manager, chunk_size=100)
    handler = make_handler()
    ws_manager.set_handler(handler)
    
    # Setup signal handling for graceful shutdown
    def signal_handler(sig, frame):
        logger.info(f"Received signal {sig}, shutting down...")
        ws_manager.stop()
        market_manager.stop()
        sys.exit(0)
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # Run for 5 minutes (300 seconds) as requested
        logger.info("Running for 5 minutes...")
        time.sleep(300)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        logger.info("Shutting down...")
        ws_manager.stop()
        market_manager.stop()
        logger.info("Done.")


if __name__ == "__main__":
    main()
