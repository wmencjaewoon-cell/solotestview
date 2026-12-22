import requests
import websocket
import json
import threading
import time
import signal
import sys

print("Starting script...")
class UpbitMarketData:
    def __init__(self):
        self.markets = []
        self.ws = None
        print("Fetching initial markets...")
        self.update_markets()
        print(f"Markets fetched: {len(self.markets)}")
        print("Starting WebSocket...")
        self.start_websocket()
    
    def update_markets(self):
        try:
            print("Calling Upbit REST API...")
            response = requests.get("https://api.upbit.com/v1/market/all?isDetails=false", timeout=10)
            print(f"REST response status: {response.status_code}")
            response.raise_for_status()
            data = response.json()
            krw_markets = [item['market'] for item in data if item['market'].startswith('KRW-')]
            self.markets = krw_markets
            print(f"Updated market list: {len(self.markets)} KRW markets")
        except Exception as e:
            print(f"Error updating markets: {e}")
            import traceback
            traceback.print_exc()
    
    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            print(f"Ticker: {data.get('code')} - price: {data.get('trade_price')}")
        except Exception as e:
            print(f"Error processing message: {e}")
    
    def on_error(self, ws, error):
        print(f"WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        print("WebSocket closed")
    
    def on_open(self, ws):
        print("WebSocket opened")
        subscription = [
            {"ticket": "unique_ticket"},
            {"type": "ticker", "codes": self.markets}
        ]
        ws.send(json.dumps(subscription))
        print(f"Subscribed to {len(self.markets)} markets")
    
    def start_websocket(self):
        ws_url = "wss://api.upbit.com/websocket/v1"
        print(f"Connecting to {ws_url}")
        self.ws = websocket.WebSocketApp(ws_url,
                                         on_message=self.on_message,
                                         on_error=self.on_error,
                                         on_close=self.on_close)
        self.ws.on_open = self.on_open
        wst = threading.Thread(target=self.ws.run_forever)
        wst.daemon = True
        wst.start()
    
    def refresh_markets_periodically(self, interval=300):
        while True:
            time.sleep(interval)
            old_markets = set(self.markets)
            self.update_markets()
            new_markets = set(self.markets)
            added = new_markets - old_markets
            removed = old_markets - new_markets
            if added or removed:
                print(f"Market changes: added {added}, removed {removed}")
                self.ws.close()
                time.sleep(1)
                self.start_websocket()

def signal_handler(sig, frame):
    print('\nShutting down...')
    sys.exit(0)

if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    print("Creating UpbitMarketData instance...")
    market_data = UpbitMarketData()
    print("Starting refresh thread...")
    refresh_thread = threading.Thread(target=market_data.refresh_markets_periodically, args=(300,))
    refresh_thread.daemon = True
    refresh_thread.start()
    print("Main loop sleeping for 20 seconds...")
    time.sleep(20)
    print("Time's up, exiting.")
    if market_data.ws:
        market_data.ws.close()
