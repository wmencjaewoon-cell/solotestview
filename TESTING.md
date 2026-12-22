# Backend regression tests

The supported backend is `v1_backend_final.py`. `v1_backend_timed.py` is the
historical runner that shuts down after 30 seconds; regression tests use the
final backend. The legacy runner itself is retained unchanged.

With the project virtual environment active, run:

```sh
python -m py_compile v1_backend_final.py
python -m pytest -q
python -m pytest -q test_scanner_score.py
```

The default suite blocks external HTTP and socket connections. Optional Redis
and database probes are disabled only while importing the backend. Tests supply
market-list responses, fake websocket transports and in-memory Redis explicitly.
The backend's constructors, message parsing, data windows, percentile scoring,
filters, reasons and ranking run as implemented in production. The autouse
fixture clears backend globals between tests; it does not replace these methods.

Local `TestClient` API checks run in process, without a server or live requests.
Only `test_ws.py::test_upbit_websocket_live` is marked `live` and skipped by
default. Its network actions are inside the test function, never at import time.
Live probes require an explicit `--run-live` opt-in and are outside this offline
verification. The `upbit_realtime_test*.py` scripts are manual live runners,
not regression tests; pytest discovers `test_*.py` files only.

`test_scanner_score.py` is the permanent set of 71 Scanner tests. Controlled
clocks stop the real scanner loop after one iteration; synthetic windows and
market inputs are deterministic. Its reason-generation spy calls the original
method and observes normalized components. No computed score, ranking, filter
result or candidate is replaced by a mock.

`scanner_verification/staged` and `scanner_verification/before` under the separate
work folder are verification copies/archives, not the regression suite. The
previous `offline_guard.py` is a one-off reproduction helper; the normal suite
uses this project's `conftest.py` and needs no external plugin environment.
