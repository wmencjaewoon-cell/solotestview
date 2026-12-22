"""Live Upbit integration probe; excluded from the offline suite."""
import pytest
import requests
import websocket
import json
import threading
import time


@pytest.mark.live
def test_upbit_websocket_live():
    print('Start')
    markets = [m['market'] for m in requests.get('https://api.upbit.com/v1/market/all?isDetails=false').json() if m['market'].startswith('KRW-')]
    print(f'Markets: {len(markets)}')
    def on_open(ws):
        print('WS open')
        ws.send(json.dumps([{'ticket':'t'},{'type':'ticker','codes':markets[:5]}]))
    def on_msg(ws, msg):
        print('Msg:', msg[:100])
    def on_err(ws, err):
        print('Err:', err)
    def on_close(ws):
        print('Close')
    ws = websocket.WebSocketApp('wss://api.upbit.com/websocket/v1', on_open=on_open, on_message=on_msg, on_error=on_err, on_close=on_close)
    wst = threading.Thread(target=ws.run_forever, daemon=True)
    wst.start()
    wst.join(timeout=5)
    print('End')
