import requests
import websocket
import json
import threading
import time
from collections import defaultdict

class MarketManager:
    def __init__(self, refresh_interval=300):
        self.refresh_interval = refresh_interval
        self._markets = []
        self._lock = threading.Lock()
        self.update_markets()
        self._refresh_thread = threading.Thread(target=self._refresh_loop, daemon=True)
        self._refresh_thread.start()
    
    def update_markets(self):
        try:
            resp = requests.get("https://api.upbit.com/v1/market/all?isDetails=false", timeout=10)
            resp.raise_for_status()
            data = resp.json()
            krw = [item['market'] for item in data if item['market'].startswith('KRW-')]
            with self._lock:
                self._markets = krw
            print(f"[MarketManager] Updated market list: {len(self._markets)} KRW markets")
        except Exception as e:
            print(f"[MarketManager] Error updating markets: {e}")
    
    def _refresh_loop(self):
        while True:
            time.sleep(self.refresh_interval)
            self.update_markets()
    
    def get_markets(self):
        with self._lock:
            return self._markets.copy()

class WebSocketManager:
    def __init__(self, market_manager, chunk_size=100):
        self.market_manager = market_manager
        self.chunk_size = chunk_size
        self.connections = []
        self.handler = None
        self._lock = threading.Lock()
        self._running = False
        self.start()
    
    def set_handler(self, handler):
        self.handler = handler
    
    def _on_message(self, ws, msg):
        if self.handler:
            try:
                data = json.loads(msg)
                self.handler(data)
            except Exception as e:
                print(f"[WebSocketManager] Message error: {e}")
    
    def _on_error(self, ws, error):
        print(f"[WebSocketManager] WebSocket error: {error}")
    
    def _on_close(self, ws, status, msg):
        print("[WebSocketManager] WebSocket closed")
    
    def _on_open(self, ws):
        print("[WebSocketManager] WebSocket opened")
    
    def _start_connections(self):
        markets = self.market_manager.get_markets()
        chunks = [markets[i:i+self.chunk_size] for i in range(0, len(markets), self.chunk_size)]
        print(f"[WebSocketManager] Starting {len(chunks)} connections for {len(markets)} markets")
        with self._lock:
            for ws in self.connections:
                try:
                    ws.close()
                except:
                    pass
            self.connections.clear()
            for idx, chunk in enumerate(chunks):
                ws = websocket.WebSocketApp(
                    "wss://api.upbit.com/websocket/v1",
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_open=lambda ws, idx=idx, chunk=chunk: self._on_open_with_subscribe(ws, chunk)
                )
                wst = threading.Thread(target=ws.run_forever, daemon=True)
                wst.start()
                self.connections.append(ws)
                time.sleep(0.05)
    
    def _on_open_with_subscribe(self, ws, chunk):
        print(f"[WebSocketManager] Connection {id(ws)} opened, subscribing to {len(chunk)} markets")
        sub = [
            {"ticket": f"ticket_{id(ws)}"},
            {"type": "ticker", "codes": chunk}
        ]
        ws.send(json.dumps(sub))
    
    def start(self):
        if self._running:
            return
        self._running = True
        self._start_connections()
        self._refresh_thread = threading.Thread(target=self._refresh_loop, daemon=True)
        self._refresh_thread.start()
    
    def _refresh_loop(self):
        while self._running:
            time.sleep(30)
            old = set(self.market_manager.get_markets())
            time.sleep(self.market_manager.refresh_interval - 30)
            new = set(self.market_manager.get_markets())
            if old != new:
                print("[WebSocketManager] Market list changed, refreshing connections")
                self._start_connections()
    
    def stop(self):
        self._running = False
        with self._lock:
            for ws in self.connections:
                try:
                    ws.close()
                except:
                    pass
            self.connections.clear()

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
            print(f"[Handler] Total ticks received: {total}. Markets with ticks: {len(counts)}")
            top = sorted(counts.items(), key=lambda x: x[1], reverse=True)[:5]
            for market, cnt in top:
                print(f"  {market}: {cnt} ticks")
            last_print = now
    return handler

def main():
    print("=== Upbit Real-time Market Data Layer (V1 Backend) ===")
    market_manager = MarketManager(refresh_interval=300)
    ws_manager = WebSocketManager(market_manager, chunk_size=100)
    handler = make_handler()
    ws_manager.set_handler(handler)
    
    try:
        print("Running for 15 seconds...")
        time.sleep(15)
    except KeyboardInterrupt:
        print("\nInterrupted by user")
    finally:
        print("Shutting down...")
        ws_manager.stop()
        print("Done.")

if __name__ == "__main__":
    main()
