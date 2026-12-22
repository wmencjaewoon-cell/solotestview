import requests
import websocket
import json
import threading
import time
from collections import defaultdict

class MarketManager:
    def __init__(self, refresh_interval=300):
        self.refresh_interval = refresh_interval
        self.markets = []  # list of KRW market strings
        self.lock = threading.Lock()
        self.update_markets()  # initial fetch
        # start refresh thread
        self.refresh_thread = threading.Thread(target=self._refresh_loop, daemon=True)
        self.refresh_thread.start()
    
    def update_markets(self):
        try:
            response = requests.get("https://api.upbit.com/v1/market/all?isDetails=false", timeout=10)
            response.raise_for_status()
            data = response.json()
            krw_markets = [item['market'] for item in data if item['market'].startswith('KRW-')]
            with self.lock:
                self.markets = krw_markets
            print(f"[MarketManager] Updated market list: {len(self.markets)} KRW markets")
        except Exception as e:
            print(f"[MarketManager] Error updating markets: {e}")
    
    def _refresh_loop(self):
        while True:
            time.sleep(self.refresh_interval)
            self.update_markets()
    
    def get_markets(self):
        with self.lock:
            return self.markets.copy()

class WebSocketManager:
    def __init__(self, market_manager, chunk_size=100):
        self.market_manager = market_manager
        self.chunk_size = chunk_size
        self.ws_connections = []  # list of websocket.WebSocketApp
        self.ticker_callback = None
        self.lock = threading.Lock()
        self.running = False
        self.start()
    
    def set_ticker_callback(self, callback):
        self.ticker_callback = callback
    
    def _on_message(self, ws, message):
        if self.ticker_callback:
            try:
                data = json.loads(message)
                self.ticker_callback(data)
            except Exception as e:
                print(f"[WebSocketManager] Error processing message: {e}")
    
    def _on_error(self, ws, error):
        print(f"[WebSocketManager] WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        print("[WebSocketManager] WebSocket closed")
    
    def _on_open(self, ws):
        print("[WebSocketManager] WebSocket opened")
        # Determine which chunk this ws belongs to (we could store metadata, but for simplicity we'll resubscribe all chunks on open?)
        # We'll instead resubscribe when we (re)start connections.
        pass
    
    def _subscribe_chunk(self, ws, markets):
        subscription = [
            {"ticket": f"unique_ticket_{id(ws)}"},
            {"type": "ticker", "codes": markets}
        ]
        ws.send(json.dumps(subscription))
        print(f"[WebSocketManager] Subscribed to {len(markets)} markets")
    
    def _start_connections(self):
        markets = self.market_manager.get_markets()
        # chunk markets
        chunks = [markets[i:i+self.chunk_size] for i in range(0, len(markets), self.chunk_size)]
        print(f"[WebSocketManager] Starting {len(chunks)} WebSocket connections for {len(markets)} markets")
        with self.lock:
            # close existing connections
            for ws in self.ws_connections:
                try:
                    ws.close()
                except:
                    pass
            self.ws_connections.clear()
            # create new connections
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
                self.ws_connections.append(ws)
                # small delay to avoid rate limit?
                time.sleep(0.1)
    
    def _on_open_with_subscribe(self, ws, markets):
        print(f"[WebSocketManager] Connection {id(ws)} opened")
        self._subscribe_chunk(ws, markets)
    
    def start(self):
        if self.running:
            return
        self.running = True
        self._start_connections()
        # start a thread to periodically check for market updates and refresh connections
        self.refresh_thread = threading.Thread(target=self._refresh_loop, daemon=True)
        self.refresh_thread.start()
    
    def _refresh_loop(self):
        while self.running:
            time.sleep(30)  # check every 30 seconds for market changes
            old_markets = set(self.market_manager.get_markets())
            time.sleep(self.market_manager.refresh_interval - 30)  # align with market manager refresh
            new_markets = set(self.market_manager.get_markets())
            if old_markets != new_markets:
                print(f"[WebSocketManager] Market list changed, refreshing connections")
                self._start_connections()
    
    def stop(self):
        self.running = False
        with self.lock:
            for ws in self.ws_connections:
                try:
                    ws.close()
                except:
                    pass
            self.ws_connections.clear()

def ticker_handler(data):
    # For V1, we just print a summary every 50 ticks to avoid spam
    if not hasattr(ticker_handler, "count"):
        ticker_handler.count = 0
    ticker_handler.count += 1
    if ticker_handler.count % 50 == 0:
        print(f"[TickerHandler] Received {ticker_handler.count} tickers. Latest: {data.get('code')} price {data.get('trade_price')}")

def main():
    print("Starting Upbit Real-time Market Data Layer...")
    market_manager = MarketManager(refresh_interval=300)  # refresh every 5 minutes
    ws_manager = WebSocketManager(market_manager, chunk_size=100)
    ws_manager.set_ticker_callback(ticker_handler)
    
    try:
        # Run for 30 seconds to verify
        print("Running for 30 seconds...")
        time.sleep(30)
    except KeyboardInterrupt:
        print("Interrupted...")
    finally:
        print("Shutting down...")
        ws_manager.stop()
        print("Done.")

if __name__ == "__main__":
    main()
