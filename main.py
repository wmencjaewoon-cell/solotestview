import requests
import websocket
import json
import threading
import time
import signal
import sys

class UpbitMarketData:
    def __init__(self):
        self.markets = []  # list of KRW markets like "KRW-BTC"
        self.ws = None
        # Fetch initial markets
        self.update_markets()
        # Start WebSocket connection
        self.start_websocket()
    
    def update_markets(self):
        """Fetch KRW markets from Upbit REST API."""
        try:
            response = requests.get("https://api.upbit.com/v1/market/all?isDetails=false")
            response.raise_for_status()
            data = response.json()
            krw_markets = [item['market'] for item in data if item['market'].startswith('KRW-')]
            self.markets = krw_markets
            print(f"Updated market list: {len(self.markets)} KRW markets")
        except Exception as e:
            print(f"Error updating markets: {e}")
    
    def on_message(self, ws, message):
        """Handle incoming WebSocket messages."""
        try:
            data = json.loads(message)
            # For simplicity, just print the ticker data
            print(f"Ticker: {data.get('code')} - price: {data.get('trade_price')}")
        except Exception as e:
            print(f"Error processing message: {e}")
    
    def on_error(self, ws, error):
        print(f"WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        print("WebSocket closed")
    
    def on_open(self, ws):
        print("WebSocket opened")
        # Subscribe to ticker for all markets
        subscription = [
            {"ticket": "unique_ticket"},
            {"type": "ticker", "codes": self.markets}
        ]
        ws.send(json.dumps(subscription))
    
    def start_websocket(self):
        """Start WebSocket connection in a separate thread."""
        ws_url = "wss://api.upbit.com/websocket/v1"
        self.ws = websocket.WebSocketApp(ws_url,
                                         on_message=self.on_message,
                                         on_error=self.on_error,
                                         on_close=self.on_close)
        self.ws.on_open = self.on_open
        wst = threading.Thread(target=self.ws.run_forever)
        wst.daemon = True
        wst.start()
    
    def refresh_markets_periodically(self, interval=300):
        """Periodically update market list and adjust subscription."""
        while True:
            time.sleep(interval)
            old_markets = set(self.markets)
            self.update_markets()
            new_markets = set(self.markets)
            added = new_markets - old_markets
            removed = old_markets - new_markets
            if added or removed:
                print(f"Market changes: added {added}, removed {removed}")
                # For simplicity, we restart WebSocket with new list
                self.ws.close()
                time.sleep(1)
                self.start_websocket()

def signal_handler(sig, frame):
    print('\nShutting down...')
    sys.exit(0)

if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    market_data = UpbitMarketData()
    # Start a thread to periodically refresh markets (every 5 minutes)
    refresh_thread = threading.Thread(target=market_data.refresh_markets_periodically, args=(300,))
    refresh_thread.daemon = True
    refresh_thread.start()
    # Run for 20 seconds then exit
    time.sleep(20)
    print("Time's up, exiting.")
    if market_data.ws:
        market_data.ws.close()
