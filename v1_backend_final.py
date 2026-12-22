import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
import math
import statistics
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional, List

import redis
import requests
import websocket
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
import uvicorn
from historical_bootstrap import BootstrapManager, seconds
from historical_window import HistoricalWindowMixin
from signal_engine import SignalEngine, SignalConfig
from paper_trading import PaperConfig, envelope
from paper_sessions import register_session_routes
from evaluation_runtime import EvaluationPaperEngine as PaperEngine
from evaluation_api import register_evaluation_routes
from dashboard_api import dashboard_system, register_dashboard_routes
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    String,
    Text,
    create_engine,
    text,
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
    f"postgresql+psycopg://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)
try:
    engine = create_engine(DATABASE_URL, echo=False, future=True)
    # Test connection
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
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
# Market Data Window for Scanner
# ----------------------------
class MarketDataWindow(HistoricalWindowMixin):
    def __init__(self, market: str):
        self.market = market
        self._lock = threading.Lock()
        # Price history: list of (timestamp, price) - kept for 600 seconds (max needed)
        self.price_history = []
        # Volume history from trades: list of (timestamp, volume) - kept for 600 seconds
        self.volume_history = []
        # Trade value history from trades: list of (timestamp, trade_value) - kept for 600 seconds
        self.trade_value_history = []
        # Trade history for frequency and buy/sell pressure: list of (timestamp, volume, is_buy) - kept for 600 seconds
        self.trade_history = []
        # Latest best bid and ask (and sizes) from orderbook
        self.best_bid = 0.0
        self.best_ask = 0.0
        self.best_bid_size = 0.0
        self.best_ask_size = 0.0
        # Latest price (from ticker or trade) for immediate use
        self.latest_price = 0.0
        self._init_bootstrap_state()

    def add_ticker(self, price: float, timestamp: float):
        timestamp = seconds(timestamp)
        with self._lock:
            self.last_ticker_at = max(self.last_ticker_at or timestamp, timestamp)
            self._set_latest_price(price, timestamp)
            self.price_history.append((timestamp, price))

    def add_trade(self, price: float, volume: float, timestamp: float, is_buy: bool, sequential_id=None):
        timestamp = seconds(timestamp)
        with self._lock:
            self.last_trade_at = max(self.last_trade_at or timestamp, timestamp)
            self._record_trade(price, volume, timestamp, is_buy, sequential_id, live=True)

    def add_orderbook(self, bid_price: float, ask_price: float, bid_size: float, ask_size: float, timestamp: float):
        timestamp = seconds(timestamp)
        with self._lock:
            if self._last_orderbook_timestamp is not None and timestamp < self._last_orderbook_timestamp:
                return
            self._last_orderbook_timestamp = timestamp
            self.best_bid = bid_price if bid_price is not None else 0.0
            self.best_ask = ask_price if ask_price is not None else 0.0
            self.best_bid_size = bid_size if bid_size is not None else 0.0
            self.best_ask_size = ask_size if ask_size is not None else 0.0

    def get_features(self, current_timestamp: float):
        with self._lock:
            # Define time windows in seconds
            now = current_timestamp
            recent_1m_start = now - 60.0
            previous_1m_start = now - 120.0
            previous_1m_end = now - 60.0
            recent_5m_start = now - 300.0
            previous_5m_start = now - 600.0
            previous_5m_end = now - 300.0

            # Previous windows are [start, end); current windows are [start, now].
            def get_window_data(history, start, end=None):
                if end is None:
                    return [x for x in history if start <= x[0] <= now]
                else:
                    return [x for x in history if start <= x[0] < end]

            # Get data for each window
            # Arrival order can differ from event time; never use future samples.
            actual_timestamps = {ts for ts, _ in self.price_history}
            combined_prices = self.price_history + [
                (ts, price) for ts, price in self._candle_prices.items() if ts not in actual_timestamps]
            price_history = sorted(
                ((ts, price) for ts, price in combined_prices
                 if isinstance(ts, (int, float)) and math.isfinite(ts) and ts <= now),
                key=lambda sample: sample[0],
            )

            def valid_price(price):
                return isinstance(price, (int, float)) and math.isfinite(price) and price > 0

            price_5m = [(ts, price) for ts, price in get_window_data(price_history, recent_5m_start)
                        if valid_price(price)]
            volume_1m_recent = get_window_data(self.volume_history, recent_1m_start)
            volume_1m_previous = get_window_data(self.volume_history, previous_1m_start, previous_1m_end)
            volume_5m_recent = get_window_data(self.volume_history, recent_5m_start)
            volume_5m_previous = get_window_data(self.volume_history, previous_5m_start, previous_5m_end)
            trade_value_1m_recent = get_window_data(self.trade_value_history, recent_1m_start)
            trade_value_1m_previous = get_window_data(self.trade_value_history, previous_1m_start, previous_1m_end)
            trade_value_5m_recent = get_window_data(self.trade_value_history, recent_5m_start)
            trade_value_5m_previous = get_window_data(self.trade_value_history, previous_5m_start, previous_5m_end)
            trade_history_1m = get_window_data(self.trade_history, recent_1m_start)
            trade_history_5m = get_window_data(self.trade_history, recent_5m_start)

            # Calculate features
            features = {}

            # Use the latest valid event-time price, including delayed arrivals.
            latest = next((price for _, price in reversed(price_history) if valid_price(price)), None)
            features["price"] = latest

            # Anchor at or before the cutoff in the full retained history.
            # Readiness flags mean anchor availability; invalid anchor prices
            # still yield None and are never silently replaced by older prices.
            for label, cutoff in [("1m", recent_1m_start), ("5m", recent_5m_start)]:
                reference = next((sample for sample in reversed(price_history)
                                  if sample[0] <= cutoff), None)
                features[f"ready_change_{label}"] = reference is not None
                features[f"change_{label}"] = (
                    (latest - reference[1]) / reference[1]
                    if reference is not None and valid_price(reference[1]) and latest is not None
                    else None
                )

            # Price snapshots alone cannot warm up trade-based ratios. Require
            # trade history spanning both adjacent windows, not message counts
            # or merely wall-clock time passing after one isolated old sample.
            trade_timestamps = [ts for ts, _, _ in self.trade_history
                                if isinstance(ts, (int, float)) and math.isfinite(ts) and ts <= now]
            coverage = max(trade_timestamps) - min(trade_timestamps) if trade_timestamps else 0.0
            features["trade_history_coverage_sec"] = coverage
            features["ready_ratio_1m"] = coverage >= 120.0
            features["ready_ratio_5m"] = coverage >= 600.0

            # Volume
            vol_1m_recent = sum(v for _, v in volume_1m_recent)
            vol_1m_previous = sum(v for _, v in volume_1m_previous)
            vol_5m_recent = sum(v for _, v in volume_5m_recent)
            vol_5m_previous = sum(v for _, v in volume_5m_previous)

            features["volume_1m"] = vol_1m_recent
            features["volume_5m"] = vol_5m_recent
            features["previous_volume_1m"] = vol_1m_previous
            features["previous_volume_5m"] = vol_5m_previous

            # Volume ratios
            if features["ready_ratio_1m"] and vol_1m_previous > 0:
                features["volume_ratio_1m"] = vol_1m_recent / vol_1m_previous
            else:
                features["volume_ratio_1m"] = None

            if features["ready_ratio_5m"] and vol_5m_previous > 0:
                features["volume_ratio_5m"] = vol_5m_recent / vol_5m_previous
            else:
                features["volume_ratio_5m"] = None

            # Trade value
            tv_1m_recent = sum(v for _, v in trade_value_1m_recent)
            tv_1m_previous = sum(v for _, v in trade_value_1m_previous)
            tv_5m_recent = sum(v for _, v in trade_value_5m_recent)
            tv_5m_previous = sum(v for _, v in trade_value_5m_previous)

            features["trade_value_1m"] = tv_1m_recent
            features["trade_value_5m"] = tv_5m_recent
            features["previous_trade_value_1m"] = tv_1m_previous
            features["previous_trade_value_5m"] = tv_5m_previous

            # Trade value ratios
            if features["ready_ratio_1m"] and tv_1m_previous > 0:
                features["trade_value_ratio_1m"] = tv_1m_recent / tv_1m_previous
            else:
                features["trade_value_ratio_1m"] = None

            if features["ready_ratio_5m"] and tv_5m_previous > 0:
                features["trade_value_ratio_5m"] = tv_5m_recent / tv_5m_previous
            else:
                features["trade_value_ratio_5m"] = None

            # Trade frequency
            features["trade_frequency_1m"] = len(trade_history_1m)
            features["trade_frequency_5m"] = len(trade_history_5m)

            # Momentum
            if features["change_5m"] is not None:
                features["momentum"] = features["change_5m"]
            elif features["change_1m"] is not None:
                features["momentum"] = features["change_1m"]
            else:
                features["momentum"] = None

            # Realized volatility (5m)
            if len(price_5m) >= 2:
                prices = [p for _, p in price_5m]
                returns = []
                for i in range(1, len(prices)):
                    if prices[i-1] > 0:
                        returns.append(math.log(prices[i] / prices[i-1]))
                if len(returns) >= 2:
                    features["realized_volatility"] = statistics.stdev(returns)
                else:
                    features["realized_volatility"] = None
            else:
                features["realized_volatility"] = None

            # Spread
            if self.best_bid > 0 and self.best_ask > 0:
                mid_price = (self.best_ask + self.best_bid) / 2.0
                if mid_price > 0:
                    features["spread"] = (self.best_ask - self.best_bid) / mid_price
                else:
                    features["spread"] = None
            else:
                features["spread"] = None

            # Orderbook imbalance
            denominator = self.best_bid_size + self.best_ask_size
            if denominator > 0:
                features["orderbook_imbalance"] = (self.best_bid_size - self.best_ask_size) / denominator
            else:
                features["orderbook_imbalance"] = None

            # Buy/sell volume and ratio (1m)
            buy_volume_1m = sum(vol for _, vol, is_buy in trade_history_1m if is_buy)
            sell_volume_1m = sum(vol for _, vol, is_buy in trade_history_1m if not is_buy)
            total_volume_1m = buy_volume_1m + sell_volume_1m

            features["buy_volume_1m"] = buy_volume_1m
            features["sell_volume_1m"] = sell_volume_1m
            if total_volume_1m > 0:
                features["buy_trade_ratio"] = buy_volume_1m / total_volume_1m
            else:
                features["buy_trade_ratio"] = None

            # Updated at
            features["updated_at"] = current_timestamp
            self._bootstrap_features(features, now)

            return features

# ----------------------------
# Scanner Manager
# ----------------------------
class ScannerManager:
    def __init__(self, market_manager: MarketManager, scanner_interval: float = 2.0):
        self.market_manager = market_manager
        self.scanner_interval = scanner_interval
        self._lock = threading.Lock()
        self._running = False
        self._thread = None
        # Market data windows: market -> MarketDataWindow
        self.windows = {}
        # Top candidates list: list of dicts, each dict represents a candidate
        self.top_candidates = []
        self.scored_by_market = {}  # Publish existing pipeline scores to detail API.
        self.bootstrap = None
        self._runtimes = deque(maxlen=2000)
        self._runtime_sum = 0.0
        self._run_count = 0
        # Weights for scoring (must total 100.0)
        self.weights = {
            "trade_value_24h": 15.0,      # 24h liquidity
            "volume_ratio_1m": 15.0,      # Comparable relative activity, once ready
            "trade_value_5m": 10.0,       # Comparable 5m activity in KRW
            "trade_value_1m": 10.0,       # 1m trade value activity
            "change_5m": 15.0,            # 5m momentum (using absolute change)
            "change_1m": 10.0,            # 1m momentum (using absolute change)
            "trade_frequency_1m": 5.0,    # trade frequency
            "realized_volatility": 5.0,   # volatility
            "spread": 5.0,                # spread quality (lower is better, will be reversed)
            "orderbook_imbalance": 10.0,  # orderbook activity (absolute value)
        }

        # Validate weights sum to 100
        weight_sum = sum(self.weights.values())
        if abs(weight_sum - 100.0) > 0.001:
            raise ValueError(f"Weights must sum to 100.0, but got {weight_sum}")
        # We'll need to compute 24h trade value from the ticker's accumulated trade value?
        # But we don't store that. We can get it from the latest ticker?
        # However, the latest ticker store has the accumulated 24h trade value?
        # Actually, the ticker message from Upbit includes the accumulated 24h trade value and trade volume.
        # We are not storing that in the LatestTickerStore. We only store trade_price, change_rate, timestamp.
        # We need to store the accumulated 24h trade value from the ticker.
        # Let's update the LatestTickerStore to store more fields from the ticker.
        # But note: the LatestTickerStore is used by the API to return the latest ticker.
        # We'll update it to store the entire ticker payload (or at least the trade_value and volume fields).
        # We'll do that in the WebSocketManager's _on_message when we see a ticker.
        # For now, we'll assume that the LatestTickerStore already stores the necessary fields?
        # Looking back at the _on_message in WebSocketManager, we store:
        #   payload = {
        #       "market": market,
        #       "trade_price": data.get("trade_price"),
        #       "change_rate": data.get("change_rate"),
        #       "timestamp": data.get("timestamp")
        #       or data.get("trade_timestamp")
        #       or int(time.time() * 1000),
        #   }
        # We are missing the accumulated 24h trade value and volume.
        # Let's change that to store more fields.
        # We'll do that later.
        # For now, we'll set 24h trade value to 0 and then update it when we have the data.

    @staticmethod
    def _normalize_timestamp(timestamp: float) -> float:
        ts = float(timestamp)
        if ts > 10_000_000_000:
            return ts / 1000.0
        return ts

    @staticmethod
    def _normalize_feature_percentile(values: list, value: float) -> float:
        """
        Normalize a feature value using percentile rank approach.
        Returns a value between 0.0 and 1.0.
        Missing/invalid data (None, NaN, inf) returns 0.0.
        Identical valid data returns 0.5 as neutral rank.
        """
        # Handle invalid input value
        if value is None or not isinstance(value, (int, float)) or \
           math.isnan(value) or math.isinf(value):
            return 0.0  # Missing/invalid data gets 0.0 score

        # Filter out invalid values from the list
        valid_values = [v for v in values if v is not None and
                       isinstance(v, (int, float)) and
                       not math.isnan(v) and not math.isinf(v)]

        # If no valid data, return 0.0
        if len(valid_values) == 0:
            return 0.0

        # Check if all valid values are identical
        if len(valid_values) > 0:
            first_valid = valid_values[0]
            all_identical = all(v == first_valid for v in valid_values)

            # If all valid values are identical and our value matches them
            if all_identical and value == first_valid:
                return 0.5  # Neutral rank for identical valid data

            # If all valid values are identical but our value is different
            if all_identical and value != first_valid:
                return 0.0  # Our value differs from the identical valid data

        # Sort the valid values for percentile calculation
        sorted_values = sorted(valid_values)
        n = len(sorted_values)

        # Find the position of the value in the sorted list
        # Using bisect to find insertion point
        import bisect
        pos = bisect.bisect_left(sorted_values, value)

        # Calculate percentile rank: (number of values less than value) / (total - 1)
        # This gives us a value in [0, 1] where 0 is minimum and 1 is maximum
        if n <= 1:
            # With only one valid value, if we get here, our value matches it
            # (otherwise we would have returned 0.0 above for all_identical case)
            return 0.5
        else:
            # Adjust for 0-based indexing: pos values are less than value
            # So percentile = pos / (n - 1)
            percentile = pos / (n - 1)
            return max(0.0, min(1.0, percentile))  # Clamp to [0, 1]

    @staticmethod
    def _safe_divide(numerator: float, denominator: float, default: float = 0.0) -> float:
        """Safely divide two numbers, returning default if denominator is zero."""
        if denominator == 0.0:
            return default
        return numerator / denominator

    def _ensure_window(self, market: str):
        with self._lock:
            if market not in self.windows:
                self.windows[market] = MarketDataWindow(market)

    def update_ticker(
        self,
        market: str,
        price: float,
        timestamp: float
    ):
        self._ensure_window(market)
        ts = self._normalize_timestamp(timestamp)
        self.windows[market].add_ticker(price, ts)

    def update_trade(
        self,
        market: str,
        price: float,
        volume: float,
        timestamp: float,
        is_buy: bool,
        sequential_id=None
    ):
        self._ensure_window(market)
        ts = self._normalize_timestamp(timestamp)
        self.windows[market].add_trade(price, volume, ts, is_buy, sequential_id)

    def update_orderbook(
        self,
        market: str,
        bid_price: float,
        ask_price: float,
        bid_size: float,
        ask_size: float,
        timestamp: float
    ):
        self._ensure_window(market)
        ts = self._normalize_timestamp(timestamp)
        self.windows[market].add_orderbook(bid_price, ask_price, bid_size, ask_size, ts)

    def _generate_reasons(self, features: dict, normalized_features: dict,
                         market: str) -> list:
        """
        Generate human-readable reasons for why a market scored highly.
        Returns a list of reason strings.
        """
        if features is None:
            return []

        reasons = []

        # Define thresholds for interesting features
        # These are somewhat arbitrary but should capture meaningful signals

        # 24h liquidity
        trade_value_24h = features.get("trade_value_24h")
        if trade_value_24h is not None and trade_value_24h > 0:
            # Format as billions or millions
            if trade_value_24h >= 1_000_000_000:
                tv_str = f"{trade_value_24h / 1_000_000_000:.1f}B"
            else:
                tv_str = f"{trade_value_24h / 1_000_000:.1f}M"
            if normalized_features.get("trade_value_24h", 0) > 0.8:
                reasons.append(f"high 24h liquidity ({tv_str})")

        # Ratios compare each market with itself; raw token quantities are
        # displayed in candidates but never ranked against other assets.
        for label in ["1m", "5m"]:
            ratio = features.get(f"volume_ratio_{label}")
            if features.get(f"ready_ratio_{label}", False) and ratio is not None and ratio > 2.0:
                reasons.append(f"{ratio:.1f}x {label} volume surge")

        trade_value_5m = features.get("trade_value_5m")
        if trade_value_5m is not None and trade_value_5m > 0:
            if normalized_features.get("trade_value_5m", 0) > 0.7:
                reasons.append(f"high 5m trade value ({trade_value_5m / 1_000_000:.1f}M)")

        # 1m trade value activity
        trade_value_1m = features.get("trade_value_1m")
        trade_value_ratio_1m = features.get("trade_value_ratio_1m")
        if trade_value_1m is not None and trade_value_1m > 0:
            if normalized_features.get("trade_value_1m", 0) > 0.7:
                # Format trade value
                if trade_value_1m >= 1_000_000_000:
                    tv_str = f"{trade_value_1m / 1_000_000_000:.1f}B"
                else:
                    tv_str = f"{trade_value_1m / 1_000_000:.1f}M"
                reasons.append(f"high 1m trade value ({tv_str})")
            if trade_value_ratio_1m is not None and trade_value_ratio_1m > 2.0:
                reasons.append(f"{trade_value_ratio_1m:.1f}x 1m trade value surge")

        # 5m momentum (price change)
        change_5m = features.get("change_5m")
        if change_5m is not None:
            abs_change_5m = abs(change_5m)
            if abs_change_5m > 0.02:  # 2% change
                direction = "up" if change_5m > 0 else "down"
                reasons.append(f"strong 5m price movement {direction} ({abs_change_5m*100:.1f}%)")

        # 1m momentum (price change)
        change_1m = features.get("change_1m")
        if change_1m is not None:
            abs_change_1m = abs(change_1m)
            if abs_change_1m > 0.01:  # 1% change
                direction = "up" if change_1m > 0 else "down"
                reasons.append(f"noticeable 1m price movement {direction} ({abs_change_1m*100:.1f}%)")

        # Trade frequency
        trade_freq_1m = features.get("trade_frequency_1m")
        if trade_freq_1m is not None and trade_freq_1m > 0:
            if normalized_features.get("trade_frequency_1m", 0) > 0.7:
                reasons.append(f"high trade frequency ({trade_freq_1m:.0f} trades/min)")

        # Volatility
        volatility = features.get("realized_volatility")
        if volatility is not None and volatility > 0:
            if normalized_features.get("realized_volatility", 0) > 0.7:
                reasons.append(f"high volatility ({volatility:.3f})")

        # Spread (lower is better, so we check for low spread)
        spread = features.get("spread")
        if spread is not None and spread >= 0:
            if normalized_features.get("spread", 0) > 0.7:  # Remember: normalized spread is reversed
                reasons.append(f"tight spread ({spread*100:.2f}%)")

        # Orderbook imbalance
        imbalance = features.get("orderbook_imbalance")
        if imbalance is not None:
            abs_imbalance = abs(imbalance)
            if abs_imbalance > 0.1:  # More than 10% imbalance
                side = "buy-side" if imbalance > 0 else "sell-side"
                reasons.append(f"{side} orderbook imbalance ({imbalance:+.2f})")

        # Buy/sell ratio
        buy_ratio = features.get("buy_trade_ratio")
        if buy_ratio is not None:
            if buy_ratio > 0.7:
                reasons.append(f"strong buying pressure ({buy_ratio*100:.0f}% buys)")
            elif buy_ratio < 0.3:
                reasons.append(f"strong selling pressure ({buy_ratio*100:.0f}% buys)")

        # Limit to top 3-5 reasons
        return reasons[:5]

    def _scanner_loop(self):
        while self._running:
            start_time = time.perf_counter()
            markets = self.market_manager.get_markets()

            # Configuration constants
            MIN_24H_TRADE_VALUE = 1_000_000_000  # 1 billion KRW minimum 24h trade value
            MAX_SPREAD = 0.02  # 2% maximum spread
            TOP_CANDIDATES = 20  # Top N candidates to keep

            # Collect features from all markets
            all_features = []
            for market in markets:
                window = self.windows.get(market)
                if window is None:
                    continue
                features = window.get_features(time.time())
                if features is not None:
                    # Extract 24h trade value from latest ticker store
                    ticker_data = latest_ticker_store.get(market)
                    trade_value_24h = 0.0
                    if ticker_data and "trade_value" in ticker_data:
                        trade_value_24h = ticker_data["trade_value"]

                    # Apply filters
                    # 1. Minimum 24h trade value
                    if (not isinstance(trade_value_24h, (int, float)) or
                            not math.isfinite(trade_value_24h) or
                            trade_value_24h < MIN_24H_TRADE_VALUE):
                        continue

                    # 2. Maximum spread (if spread exists and is too high)
                    spread = features.get("spread")
                    if (isinstance(spread, (int, float)) and math.isfinite(spread)
                            and spread > MAX_SPREAD):
                        continue

                    # 3. Price must be positive
                    price = features.get("price")
                    if price is None or price <= 0:
                        continue

                    features = {**features, "trade_value_24h": trade_value_24h}
                    all_features.append((market, features, trade_value_24h))

            # If we have no features after filtering, sleep and continue
            if not all_features:
                with self._lock:
                    self.top_candidates = []
                    self.scored_by_market = {}
                time.sleep(self.scanner_interval)
                continue

            # Define the features we want to use in the score
            # Note: We use absolute values for momentum features since we want strength, not direction
            feature_specs = [
                ("trade_value_24h", False),  # (feature_name, is_absolute_for_momentum)
                ("volume_ratio_1m", False),
                ("trade_value_5m", False),
                ("trade_value_1m", False),
                ("change_5m", True),   # Use absolute value for momentum
                ("change_1m", True),   # Use absolute value for momentum
                ("trade_frequency_1m", False),
                ("realized_volatility", False),
                ("spread", False),     # Will be reversed during scoring (lower spread = better)
                ("orderbook_imbalance", True),  # Use absolute value for activity
            ]

            # Extract feature values for normalization
            feature_names = [spec[0] for spec in feature_specs]
            feature_values = {name: [] for name in feature_names}

            # We'll also keep a list of (market, features, trade_value_24h) for later scoring
            market_data_list = []

            for market, features, trade_value_24h in all_features:
                # Store the data for this market
                market_data_list.append((market, features, trade_value_24h))

                # Extract values for each feature
                for feature_name, is_absolute in feature_specs:
                    value = features.get(feature_name)
                    if feature_name == "volume_ratio_1m" and not features.get("ready_ratio_1m", False):
                        value = None
                    if value is not None:
                        # For momentum features, use absolute value
                        if is_absolute and isinstance(value, (int, float)):
                            value = abs(value)
                        feature_values[feature_name].append(value)
                    else:
                        # For missing values, we'll use None and handle in normalization
                        feature_values[feature_name].append(None)

            # Normalize each feature using percentile rank
            normalized_features = {}
            for feature_name in feature_names:
                values = feature_values[feature_name]
                normalized_values = []
                for value in values:
                    normalized = self._normalize_feature_percentile(values, value)
                    normalized_values.append(normalized)
                normalized_features[feature_name] = normalized_values

            # Now compute scores for each market
            scored_candidates = []
            for idx, (market, features, trade_value_24h) in enumerate(market_data_list):
                score = 0.0

                # Apply weights to each feature
                for (feature_name, is_absolute), weight in zip(feature_specs, self.weights.values()):
                    # Get the normalized value for this market and feature
                    norm_val = normalized_features[feature_name][idx]

                    # Special handling for spread (lower is better)
                    if feature_name == "spread":
                        # Reverse the spread score: lower spread = higher score
                        spread = feature_values[feature_name][idx]
                        if isinstance(spread, (int, float)) and math.isfinite(spread):
                            norm_val = 1.0 - norm_val
                        else:
                            norm_val = 0.0  # Invalid spread must not receive reversed full credit.
                        normalized_features[feature_name][idx] = norm_val

                    score += weight * norm_val

                # Ensure score is in [0, 100] range
                score = max(0.0, min(100.0, score))

                # Generate reasons for this candidate
                reasons = self._generate_reasons(features,
                                               {name: normalized_features[name][idx]
                                                for name in feature_names},
                                               market)

                # Build candidate object
                candidate = {
                    "market": market,
                    "score": score,
                    "features": features,
                    "trade_value_24h": trade_value_24h,
                    "reasons": reasons,
                }

                # Add all the required features to the candidate (for API output)
                # We'll copy all features from the MarketDataWindow output
                for key, value in features.items():
                    if key not in candidate:
                        candidate[key] = value

                scored_candidates.append(candidate)

            # Sort by score descending, then by trade_value_24h descending, then by market ascending (for deterministic tie-breaking)
            scored_candidates.sort(key=lambda x: (
                -x["score"],  # Primary: score descending
                -x.get("trade_value_24h", 0),  # Secondary: 24h trade value descending
                x["market"]   # Tertiary: market name ascending
            ))

            # Add rank and take top N
            ranked_candidates = []
            for i, candidate in enumerate(scored_candidates[:TOP_CANDIDATES]):
                candidate_with_rank = candidate.copy()
                candidate_with_rank["rank"] = i + 1  # Rank starts at 1
                ranked_candidates.append(candidate_with_rank)

            # Update top_candidates with thread safety
            with self._lock:
                self.top_candidates = ranked_candidates
                self.scored_by_market = {candidate["market"]: candidate for candidate in scored_candidates}

            # Calculate scanner runtime and sleep for the remaining interval
            end_time = time.perf_counter()
            elapsed_ms = (end_time - start_time) * 1000.0
            with self._lock:
                self._run_count += 1
                self._runtime_sum += elapsed_ms
                self._runtimes.append(elapsed_ms)
            time.sleep(max(0, self.scanner_interval - (end_time - start_time)))

    @property
    def avg_runtime_ms(self) -> float:
        with self._lock:
            return self._runtime_sum / self._run_count if self._run_count else 0.0

    @property
    def p95_runtime_ms(self) -> float:
        with self._lock:
            if not self._runtimes:
                return 0.0
            s = sorted(self._runtimes)
            return s[math.floor(0.95 * (len(s) - 1))]

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._scanner_loop, daemon=True)
        self._thread.start()

    def start_bootstrap(self):
        self.bootstrap = BootstrapManager(self)
        self.bootstrap.start(self.market_manager.get_markets())

    def stop(self):
        if self.bootstrap:
            self.bootstrap.stop()
        self._running = False
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)

    def get_top_candidates(self):
        with self._lock:
            return self.top_candidates.copy()

    def get_market_features(self, market: str):
        with self._lock:
            window = self.windows.get(market)
            scored = self.scored_by_market.get(market, {})
        if window is None:
            return None
        # Do not hold the Scanner registry lock while calculating window features.
        features = window.get_features(time.time())
        ticker_data = latest_ticker_store.get(market) or {}
        return {
            "market": market,
            "features": features,
            "trade_value_24h": ticker_data.get("trade_value", 0.0),
            "score": scored.get("score"),
            "reasons": scored.get("reasons", []),
        }

# Global scanner instance
scanner_manager: Optional[ScannerManager] = None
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
    ticker_count: int = 0
    trade_count: int = 0
    orderbook_count: int = 0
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
        global scanner_manager
        start_perf = time.perf_counter()
        try:
            data = json.loads(msg)
            # Compute processing latency
            latency = time.perf_counter() - start_perf
            self.metrics.update(latency)
            msg_type = data.get("type")
            if msg_type in ("ticker", "trade", "orderbook"):
                event_timestamp = data.get("trade_timestamp") if msg_type == "trade" else data.get("timestamp")
                event_timestamp = event_timestamp or data.get("timestamp") or data.get("trade_timestamp")
                if event_timestamp is None:
                    self.metrics.malformed_count += 1
                    return  # An absent event time must never become fresh via the receive clock.
            if msg_type == "ticker":
                self.metrics.ticker_count += 1
                market = data.get("code")
                if market is None:
                    return
                payload = {
                    "market": market,
                    "trade_price": data.get("trade_price"),
                    "change_rate": data.get("change_rate"),
                    "timestamp": event_timestamp,
                    "acc_trade_price": data.get("acc_trade_price"),
                    "acc_trade_price_24h": data.get("acc_trade_price_24h"),
                    "trade_value": data.get("acc_trade_price_24h"),
                    "acc_trade_volume": data.get("acc_trade_volume"),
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
                # Update scanner manager
                if scanner_manager is not None:
                    price = data.get("trade_price")
                    if price is not None:
                        scanner_manager.update_ticker(market, price, payload["timestamp"])
                        if paper_engine:
                            paper_engine.publish_price(market, price, seconds(event_timestamp))
            elif msg_type == "trade":
                self.metrics.trade_count += 1
                market = data.get("code")
                if market is None:
                    return
                price = data.get("trade_price")
                volume = data.get("trade_volume")
                # Upbit DEFAULT messages use BID for buys and ASK for sells.
                ask_bid = data.get("ask_bid")
                is_buy = (ask_bid == "BID")
                timestamp = event_timestamp
                # Update scanner manager
                if scanner_manager is not None and price is not None and volume is not None:
                    scanner_manager.update_trade(market, price, volume, timestamp, is_buy,
                                                 data.get("sequential_id"))
                    if paper_engine:
                        paper_engine.publish_price(market, price, seconds(timestamp))
            elif msg_type == "orderbook":
                self.metrics.orderbook_count += 1
                market = data.get("code")
                if market is None:
                    return
                # The orderbook message contains the orderbook units.
                # We'll take the best bid and ask from the first element of the orderbook units.
                # The structure of the orderbook message is:
                #   { "type": "orderbook", "code": "KRW-BTC", "timestamp": 1234567890, "total_ask_size": ..., "total_bid_size": ..., "orderbook_units": [ { "ask_price": ..., "ask_size": ..., "bid_price": ..., "bid_size": ... }, ... ] }
                # We'll take the first orderbook unit as the best bid and ask.
                orderbook_units = data.get("orderbook_units")
                if not orderbook_units or len(orderbook_units) == 0:
                    return
                unit = orderbook_units[0]
                bid_price = unit.get("bid_price")
                ask_price = unit.get("ask_price")
                bid_size = unit.get("bid_size")
                ask_size = unit.get("ask_size")
                timestamp = event_timestamp
                # Update scanner manager
                if scanner_manager is not None and bid_price is not None and ask_price is not None:
                    scanner_manager.update_orderbook(market, bid_price, ask_price, bid_size, ask_size, timestamp)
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
        if scanner_manager is not None:
            for market in getattr(ws, "_chunk", []):
                window = scanner_manager.windows.get(market)
                if window:
                    window.mark_live_disconnected()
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
                    {"type": "trade", "codes": chunk},
                    {"type": "orderbook", "codes": chunk},
                ]
                ws.send(json.dumps(sub))
                if scanner_manager is not None:
                    connected_at = time.time()
                    for market in chunk:
                        scanner_manager._ensure_window(market)
                        scanner_manager.windows[market].mark_live_connected(connected_at)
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
        attempted = False
        while not stop_event.is_set() and self._running:
            if attempted:
                self.metrics.reconnect_count += 1  # Telemetry only: actual retry attempt.
            attempted = True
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
app = FastAPI(title="Upbit Market Data and Signals")
signal_engine: Optional[SignalEngine] = None
paper_engine: Optional[PaperEngine] = None

# Placeholder for managers; will be initialized in main
market_manager: Optional[MarketManager] = None
metrics: Optional[Metrics] = None
ws_manager: Optional[WebSocketManager] = None
scanner_manager: Optional[ScannerManager] = None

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
    data = latest_ticker_store.get(market)
    if data is not None:
        return data
    # Fallback to Redis if available
    if redis_client:
        raw = redis_client.get(f"ticker:{market}")
        if raw is not None:
            try:
                return json.loads(raw)
            except Exception:
                pass
    # If not found, return 404 (not 503)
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
    # Compute metrics
    msg_per_sec = 0.0
    total_msgs = 0
    avg_latency_ms = 0.0
    p50_ms = 0.0
    p95_ms = 0.0
    p99_ms = 0.0
    reconnects = 0
    errors = 0
    malformed = 0
    if metrics:
        msg_per_sec = metrics.messages_per_sec
        total_msgs = metrics.messages_received
        if metrics.latency_count > 0:
            avg_latency = metrics.latency_sum / metrics.latency_count
            avg_latency_ms = avg_latency * 1000.0
            # Compute percentiles from stored latencies
            sorted_lat = sorted(metrics.latencies) if metrics.latencies else []
            n = len(sorted_lat)
            if n > 0:
                p50_ms = sorted_lat[math.floor(0.5 * (n - 1))] * 1000.0
                p95_ms = sorted_lat[math.floor(0.95 * (n - 1))] * 1000.0
                p99_ms = sorted_lat[math.floor(0.99 * (n - 1))] * 1000.0
        reconnects = metrics.reconnect_count
        errors = metrics.error_count
        malformed = metrics.malformed_count
    if signal_engine:
        signal_engine.guard_freshness()
    return {
        **(signal_engine.status() if signal_engine else {
            "signal_engine_running": False, "signal_run_count": 0,
            "signal_avg_runtime_ms": 0.0, "signal_p95_runtime_ms": 0.0,
            "buy_count": 0, "hold_count": 0, "sell_count": 0,
            "signal_event_count": 0, "signal_error_count": 0, "last_signal_run_at": None}),
        **dashboard_system(scanner_manager, paper_engine),
        "websocket_connected": ws_healthy,
        "market_count": market_count,
        "connection_count": connection_count,
        "messages_per_second": round(msg_per_sec, 2),
        "total_messages": total_msgs,
        "average_latency_ms": round(avg_latency_ms, 2),
        "p50_latency_ms": round(p50_ms, 2),
        "p95_latency_ms": round(p95_ms, 2),
        "p99_latency_ms": round(p99_ms, 2),
        "reconnect_count": reconnects,
        "error_count": errors,
        "malformed_count": malformed,
        "ticker_count": metrics.ticker_count if metrics else 0,
        "trade_count": metrics.trade_count if metrics else 0,
        "orderbook_count": metrics.orderbook_count if metrics else 0,
        "scanner_run_count": scanner_manager._run_count if scanner_manager else 0,
        "scanner_avg_runtime_ms": scanner_manager.avg_runtime_ms if scanner_manager else 0.0,
        "scanner_p95_runtime_ms": scanner_manager.p95_runtime_ms if scanner_manager else 0.0,
        "uptime_seconds": round(uptime, 2),
        "bootstrap": (scanner_manager.bootstrap.status()
                      if scanner_manager and getattr(scanner_manager, "bootstrap", None) else {"started": False}),
    }


# ----------------------------
# Scanner API Endpoints
# ----------------------------
@app.get("/api/scanner/candidates")
async def get_scanner_candidates():
    global scanner_manager
    if scanner_manager is None:
        raise HTTPException(status_code=503, detail="Scanner not initialized")
    candidates = scanner_manager.get_top_candidates()
    # Format the response as required
    result = []
    for idx, candidate in enumerate(candidates, start=1):
        features = candidate.get("features", {})
        result.append({
            "rank": idx,
            "market": candidate.get("market"),
            "price": features.get("price", 0.0),
            "change_1m": features.get("change_1m", 0.0),
            "change_5m": features.get("change_5m", 0.0),
            "volume_ratio_1m": features.get("volume_ratio_1m", 0.0),
            "volume_ratio_5m": features.get("volume_ratio_5m", 0.0),
            "trade_value_ratio_1m": features.get("trade_value_ratio_1m", 0.0),
            "trade_value_ratio_5m": features.get("trade_value_ratio_5m", 0.0),
            "momentum": features.get("momentum", 0.0),
            "volatility": features.get("realized_volatility"),
            "spread": features.get("spread", 0.0),
            "orderbook_imbalance": features.get("orderbook_imbalance", 0.0),
            "scanner_score": round(candidate.get("score", 0.0), 2),
            "reasons": candidate.get("reasons", []),
            **{key: features.get(key, False) for key in
               ["ready_change_1m", "ready_change_5m", "ready_ratio_1m", "ready_ratio_5m",
                "ready_trade_pressure", "ready_orderbook", "bootstrap_started", "bootstrap_completed", "bootstrap_failed"]},
            **{key: features.get(key) for key in
               ["bootstrap_age_seconds", "bootstrap_error", "volume_window_basis_1m", "volume_window_basis_5m",
                "volume_window_end_1m", "volume_window_end_5m"]},
            "updated_at": features.get("updated_at", 0),
        })
    # Remove empty reasons
    for r in result:
        r["reasons"] = [reason for reason in r["reasons"] if reason]
    return result

@app.get("/api/scanner/{market}")
async def get_scanner_market(market: str):
    global scanner_manager
    if scanner_manager is None:
        raise HTTPException(status_code=503, detail="Scanner not initialized")
    data = scanner_manager.get_market_features(market)
    if data is None:
        raise HTTPException(status_code=404, detail="Market data not available")
    features = data.get("features", {})
    trade_value_24h = data.get("trade_value_24h", 0.0)
    return {
        "market": market,
        "price": features.get("price", 0.0),
        "change_1m": features.get("change_1m", 0.0),
        "change_5m": features.get("change_5m", 0.0),
        "volume_ratio_1m": features.get("volume_ratio_1m", 0.0),
        "volume_ratio_5m": features.get("volume_ratio_5m", 0.0),
        "trade_value_ratio_1m": features.get("trade_value_ratio_1m", 0.0),
        "trade_value_ratio_5m": features.get("trade_value_ratio_5m", 0.0),
        "momentum": features.get("momentum", 0.0),
        "volatility": features.get("realized_volatility"),
        "trade_frequency": features.get("trade_frequency_1m"),
        "spread": features.get("spread", 0.0),
        "orderbook_imbalance": features.get("orderbook_imbalance", 0.0),
        "buy_sell_ratio": features.get("buy_trade_ratio"),
        "scanner_score": data.get("score"),
        **{key: features.get(key, False) for key in
           ["ready_change_1m", "ready_change_5m", "ready_ratio_1m", "ready_ratio_5m",
            "ready_trade_pressure", "ready_orderbook", "bootstrap_started", "bootstrap_completed", "bootstrap_failed"]},
        **{key: features.get(key) for key in
           ["bootstrap_age_seconds", "bootstrap_error", "volume_window_basis_1m", "volume_window_basis_5m",
            "volume_window_end_1m", "volume_window_end_5m", "bootstrap_trade_count", "duplicate_trade_count",
            "buy_volume_1m", "sell_volume_1m", "buy_trade_ratio"]},
        "updated_at": features.get("updated_at", 0),
            }

# History is registered before the dynamic market route.
def require_signal_engine():
    if signal_engine is None:
        raise HTTPException(status_code=503, detail="Signal Engine not initialized")
    signal_engine.guard_freshness()
    return signal_engine


@app.get("/api/signals")
async def get_signals(signal: Optional[str] = None):
    if signal is not None and signal not in ("BUY", "HOLD", "SELL"):
        raise HTTPException(status_code=422, detail="signal must be BUY, HOLD or SELL")
    return require_signal_engine().store.current(signal=signal)


@app.get("/api/signals/history")
async def get_signal_history():
    return require_signal_engine().store.history()


@app.get("/api/signals/{market}")
async def get_signal_market(market: str):
    state = require_signal_engine().store.get(market)
    if state is None:
        raise HTTPException(status_code=404, detail="Signal not available for this market")
    return state


def get_paper_quote(market):
    """O(1) live quote snapshot, including positions outside Scanner Top 20."""
    if scanner_manager is None:
        return None
    with scanner_manager._lock:
        window = scanner_manager.windows.get(market)
    if window is None:
        return None
    with window._lock:
        quote = dict(price=window.latest_price, last_price_at=window._latest_price_timestamp,
                     best_bid=window.best_bid, best_ask=window.best_ask,
                     last_ticker_at=window.last_ticker_at, last_trade_at=window.last_trade_at,
                     last_orderbook_at=window._last_orderbook_timestamp)
    quote['trade_value_24h'] = (latest_ticker_store.get(market) or {}).get('trade_value')
    return quote


def paper_response(kind):
    if paper_engine is None or paper_engine.config.TRADING_MODE != 'PAPER':
        return JSONResponse(envelope(detail="Paper engine is not enabled"), status_code=503)
    if kind == 'account':
        return paper_engine.account_snapshot()
    if kind == 'positions':
        return paper_engine.positions_snapshot()
    if kind in ('orders', 'trades'):
        return paper_engine.history_snapshot(kind)
    if kind == 'performance':
        return paper_engine.performance()
    return paper_engine.status()


@app.get('/api/paper/account')
async def get_paper_account():
    return paper_response('account')


@app.get('/api/paper/positions')
async def get_paper_positions():
    return paper_response('positions')


@app.get('/api/paper/orders')
async def get_paper_orders():
    return paper_response('orders')


@app.get('/api/paper/trades')
async def get_paper_trades():
    return paper_response('trades')


@app.get('/api/paper/performance')
async def get_paper_performance():
    return paper_response('performance')


@app.get('/api/paper/status')
async def get_paper_status():
    return paper_response('status')


@app.post('/api/paper/reset')
async def reset_paper(confirm: Optional[str] = None):
    if paper_engine is None or paper_engine.config.TRADING_MODE != 'PAPER':
        return JSONResponse(envelope(detail="Paper engine is not enabled"), status_code=503)
    if not paper_engine.config.PAPER_RESET_ENABLED:
        return JSONResponse(envelope(detail="Paper reset is disabled"), status_code=403)
    if confirm != 'RESET_PAPER':
        return JSONResponse(envelope(detail="Explicit confirm=RESET_PAPER required"), status_code=400)
    return paper_engine.reset()


# ----------------------------
# Graceful shutdown
# ----------------------------
register_dashboard_routes(app, lambda: scanner_manager, lambda: paper_engine)
register_session_routes(app, lambda: paper_engine)
register_evaluation_routes(app, lambda: paper_engine)

def signal_handler(sig, frame):
    logger.info(f"Received signal {sig}, shutting down...")
    if signal_engine:
        signal_engine.stop()
    if paper_engine:
        paper_engine.stop()
    if scanner_manager:
        scanner_manager.stop()
    if ws_manager:
        ws_manager.stop()
    if market_manager:
        market_manager.stop()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# ----------------------------
# Main entry point with timed run (for testing) or indefinite run
# ----------------------------
def main():
    logger.info("=== Upbit Real-time Market Data Layer (V1 Backend) ===")
    logger.info("Starting services...")
    global market_manager, metrics, ws_manager, scanner_manager, signal_engine, paper_engine
    signal_config = SignalConfig.from_env()
    paper_config = PaperConfig.from_env()
    market_manager = MarketManager()
    metrics = Metrics()
    scanner_manager = ScannerManager(market_manager)
    scanner_manager.start()
    ws_manager = WebSocketManager(market_manager, metrics)
    scanner_manager.start_bootstrap()
    signal_engine = SignalEngine(scanner_manager, signal_config)
    paper_engine = PaperEngine(signal_engine, get_paper_quote, paper_config,
        session_path=os.environ.get('PAPER_SESSIONS_PATH', os.path.join(os.path.dirname(__file__), 'data', 'paper_sessions.json')),
        import_path=os.environ.get('PAPER_SESSION_IMPORT'))
    signal_engine.start()
    paper_engine.start()
    # Setup uvicorn server
    config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="info")
    server = uvicorn.Server(config)
    # Run server in a task
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        logger.info("Starting FastAPI server on http://0.0.0.0:8000")
        loop.create_task(server.serve())
        # Run indefinitely until interrupted
        loop.run_forever()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        logger.info("Shutting down...")
        if signal_engine:
            signal_engine.stop()
        if paper_engine:
            paper_engine.stop()
        if scanner_manager:
            scanner_manager.stop()
        if ws_manager:
            ws_manager.stop()
        if market_manager:
            market_manager.stop()
        loop.close()

if __name__ == "__main__":
    main()
