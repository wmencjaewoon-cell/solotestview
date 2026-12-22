"""Default pytest runs offline; scoring and application logic are never mocked."""
from contextlib import ExitStack
from unittest.mock import patch

import pytest


def pytest_addoption(parser):
    parser.addoption("--run-live", action="store_true", default=False,
                     help="Explicitly enable live integration tests and external I/O")


def _forbid_external_io(*args, **kwargs):
    raise RuntimeError("External I/O blocked by offline pytest; mock the external input explicitly")


def pytest_configure(config):
    if config.getoption("--run-live"):
        return
    boundary = ExitStack()
    config.add_cleanup(boundary.close)
    for target in ["socket.socket.connect", "socket.socket.connect_ex", "socket.create_connection",
                   "requests.sessions.Session.request"]:
        boundary.enter_context(patch(target, side_effect=_forbid_external_io))
    # Import-time optional service probes and process signal registration only.
    # These patches end immediately after import; tests supply their own fakes.
    with (patch("redis.Redis.ping", side_effect=ConnectionError("offline pytest")),
          patch("sqlalchemy.create_engine", side_effect=ConnectionError("offline pytest")),
          patch("signal.signal")):
        import v1_backend_final  # noqa: F401


def pytest_collection_modifyitems(config, items):
    if config.getoption("--run-live"):
        return
    for item in items:
        if item.get_closest_marker("live"):
            item.add_marker(pytest.mark.skip(reason="Live Upbit integration requires explicit --run-live"))


@pytest.fixture(autouse=True)
def isolated_backend_state(monkeypatch, request):
    if request.node.get_closest_marker("live"):
        yield
        return
    import v1_backend_final as backend

    # Tests must not inherit ticker data/managers left by a previous test.
    monkeypatch.setattr(backend, "latest_ticker_store", backend.LatestTickerStore())
    for name in ["market_manager", "ws_manager", "scanner_manager", "metrics", "redis_client", "signal_engine", "paper_engine"]:
        monkeypatch.setattr(backend, name, None)
    yield


def pytest_terminal_summary(terminalreporter, config):
    if not config.getoption("--run-live"):
        terminalreporter.write_line("Offline suite: external I/O blocked; only explicitly marked live tests skipped.")
