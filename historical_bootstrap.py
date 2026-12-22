"""Public quotation bootstrap; candles are aggregates, never synthetic trades.

Official limits checked 2026-09-21:
https://docs.upbit.com/kr/reference/list-candles-minutes
https://docs.upbit.com/kr/reference/list-pair-trades
https://docs.upbit.com/kr/kr/reference/rate-limits
Candle/trade: separate IP-wide groups, at most 10 requests/second each.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import logging
import math
import os
import random
import threading
import time

import requests

logger = logging.getLogger('bootstrap')


def seconds(timestamp):
    value = float(timestamp)
    if not math.isfinite(value):
        raise ValueError('Timestamp must be finite')
    return value / 1000.0 if value > 10_000_000_000 else value


def utc_timestamp(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def finite_number(value, positive=False):
    number = float(value)
    if not math.isfinite(number) or number < 0 or (positive and number == 0):
        raise ValueError('Invalid quotation number')
    return number


@dataclass(frozen=True)
class BootstrapConfig:
    workers: int = 8
    requests_per_second: float = 8.0
    request_retries: int = 3
    timeout: float = 10.0
    trade_pages: int = 8
    history_seconds: int = 720
    backoff_seconds: float = 0.5

    def __post_init__(self):
        if not 1 <= self.workers <= 32:
            raise ValueError('BOOTSTRAP_WORKERS must be 1..32')
        if not 0 < self.requests_per_second <= 10:
            raise ValueError('BOOTSTRAP_REQUESTS_PER_SECOND must be >0 and <= official limit 10')
        if not 0 <= self.request_retries <= 8 or not 1 <= self.trade_pages <= 100:
            raise ValueError('Invalid bootstrap retry/page bound')
        if (not 660 <= self.history_seconds <= 3600 or self.history_seconds % 60 or
                self.timeout <= 0 or self.backoff_seconds <= 0):
            raise ValueError('Invalid bootstrap history/timeout/backoff')

    @classmethod
    def from_env(cls):
        return cls(workers=int(os.getenv('BOOTSTRAP_WORKERS', '8')),
                   requests_per_second=float(os.getenv('BOOTSTRAP_REQUESTS_PER_SECOND', '8')),
                   request_retries=int(os.getenv('BOOTSTRAP_REQUEST_RETRIES', '3')),
                   timeout=float(os.getenv('BOOTSTRAP_TIMEOUT', '10')),
                   trade_pages=int(os.getenv('BOOTSTRAP_TRADE_PAGES', '8')),
                   history_seconds=int(os.getenv('BOOTSTRAP_HISTORY_SECONDS', '720')))


class GroupRateLimiter:
    """One shared gate per API group across all bootstrap workers."""
    def __init__(self, rate, stop, clock=time.monotonic):
        self.interval = 1.0 / rate
        self.stop = stop
        self.clock = clock
        self.lock = threading.Lock()
        self.next_allowed = 0.0

    def acquire(self):
        while not self.stop.is_set():
            with self.lock:
                now = self.clock()
                delay = self.next_allowed - now
                if delay <= 0:
                    self.next_allowed = now + self.interval
                    return
            self.stop.wait(delay)
        raise RuntimeError('Bootstrap stopped')

    def defer(self, delay):
        with self.lock:
            self.next_allowed = max(self.next_allowed, self.clock() + delay)


class QuotationClient:
    def __init__(self, config=None, stop=None, request=None):
        self.config = config or BootstrapConfig.from_env()
        self.stop = stop or threading.Event()
        self.request = request or requests.get
        self.gates = {group: GroupRateLimiter(self.config.requests_per_second, self.stop)
                      for group in ['candle', 'trade']}
        self.lock = threading.Lock()
        self.counts = {'rest_requests': 0, 'http_429': 0, 'retries': 0}

    def _count(self, key):
        with self.lock:
            self.counts[key] += 1

    def stats(self):
        with self.lock:
            return dict(self.counts)

    @staticmethod
    def retry_after(headers):
        raw = headers.get('Retry-After')
        if raw is None:
            return 0.0
        try:
            return max(0.0, float(raw))
        except ValueError:
            try:
                return max(0.0, parsedate_to_datetime(raw).timestamp() - time.time())
            except (ValueError, TypeError):
                return 0.0

    def get(self, group, path, params):
        gate = self.gates[group]
        for attempt in range(self.config.request_retries + 1):
            gate.acquire()
            self._count('rest_requests')
            retry_delay = 0.0
            try:
                response = self.request('https://api.upbit.com/v1/' + path,
                                        params=params, timeout=self.config.timeout)
                remaining = response.headers.get('Remaining-Req', '')
                fields = dict(part.strip().split('=', 1) for part in remaining.split(';') if '=' in part)
                if fields.get('sec') == '0':
                    gate.defer(1.0)
                if response.status_code == 418:
                    # Stop this bootstrap's REST work rather than aggravate an IP ban.
                    self.stop.set()
                    raise RuntimeError('Upbit IP temporarily blocked (418); bootstrap REST stopped')
                if response.status_code == 429:
                    self._count('http_429')
                    retry_delay = max(1.0, self.retry_after(response.headers))
                elif response.status_code < 500:
                    response.raise_for_status()
                    body = response.json()
                    if not isinstance(body, list):
                        raise ValueError('Expected a quotation list')
                    return body
                if attempt == self.config.request_retries:
                    response.raise_for_status()
            except (requests.ConnectionError, requests.Timeout):
                if attempt == self.config.request_retries:
                    raise
            if attempt == self.config.request_retries:
                raise RuntimeError('Bootstrap retries exhausted')
            self._count('retries')
            exponential = self.config.backoff_seconds * (2 ** attempt)
            gate.defer(max(retry_delay, exponential) + random.uniform(0, exponential * 0.25))
        raise RuntimeError('Bootstrap request did not return')


class BootstrapManager:
    """A background bounded worker pool; WebSocket service never waits on REST."""
    def __init__(self, scanner, config=None, client=None):
        self.scanner = scanner
        self.config = config or BootstrapConfig.from_env()
        self.stop_event = threading.Event()
        self.client = client or QuotationClient(self.config, self.stop_event)
        self.lock = threading.Lock()
        self.thread = None
        self.started_at = None
        self.finished_at = None
        self.markets = []
        self.successful = set()
        self.failed = {}
        self.completion_snapshots = {}

    def start(self, markets):
        if self.thread and self.thread.is_alive():
            return
        priority = ['KRW-BTC', 'KRW-ETH', 'KRW-XRP']
        self.markets = sorted(set(markets), key=lambda m: (priority.index(m) if m in priority else 3, m))
        self.started_at = time.time()
        self.thread = threading.Thread(target=self._run, name='historical-bootstrap', daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=self.config.timeout + 2)

    def status(self):
        with self.lock:
            return {'started': self.started_at is not None, 'completed': self.finished_at is not None,
                    'total_markets': len(self.markets), 'successful_markets': len(self.successful),
                    'failed_markets': len(self.failed), 'failures': dict(self.failed),
                    'pending_markets': len(self.markets) - len(self.successful) - len(self.failed),
                    'runtime_seconds': ((self.finished_at or time.time()) - self.started_at
                                        if self.started_at is not None else 0.0),
                    **self.client.stats()}

    def _run(self):
        try:
            with ThreadPoolExecutor(max_workers=self.config.workers, thread_name_prefix='bootstrap') as pool:
                futures = [pool.submit(self._market, market) for market in self.markets]
                for future in as_completed(futures):
                    future.result()  # _market isolates errors and always records a terminal state.
        finally:
            with self.lock:
                self.finished_at = time.time()

    def _candles(self, market, cutoff):
        end = math.floor(cutoff / 60) * 60
        # One extra anchor minute, plus enough complete minute buckets for 10m.
        count = math.ceil(self.config.history_seconds / 60) + 1
        rows = self.client.get('candle', 'candles/minutes/1', {
            'market': market, 'count': count,
            'to': datetime.fromtimestamp(end, timezone.utc).isoformat()})
        start = end - self.config.history_seconds
        return rows, start, end

    def _trades(self, market, cutoff):
        # Recover at least 1m pressure and the partial live handoff minute.
        target = min(cutoff - 60, math.floor(cutoff / 60) * 60)
        rows, cursor = [], None
        coverage_start = cutoff
        day = datetime.fromtimestamp(cutoff, timezone.utc).date()
        midnight = datetime.combine(day, datetime.min.time(), timezone.utc).timestamp()
        days_ago = 0
        for _ in range(self.config.trade_pages):
            params = {'market': market, 'count': 500}
            if cursor is not None:
                params['cursor'] = str(cursor)
            if days_ago:
                params['days_ago'] = days_ago
            page = self.client.get('trade', 'trades/ticks', params)
            rows.extend(page)
            if page:
                oldest = min(seconds(row['timestamp']) for row in page)
                coverage_start = min(coverage_start, oldest)
                if oldest <= target:
                    return rows, target, cutoff
            if len(page) < 500:
                day_start = midnight - days_ago * 86400
                coverage_start = min(coverage_start, day_start)
                if day_start <= target:
                    return rows, target, cutoff
                days_ago += 1
                cursor = None
                continue
            next_cursor = page[-1]['sequential_id']
            if next_cursor == cursor:
                break
            cursor = next_cursor
        return rows, coverage_start, cutoff

    def _market(self, market):
        self.scanner._ensure_window(market)
        window = self.scanner.windows[market]
        window.mark_bootstrap_started(time.time())
        try:
            if self.stop_event.is_set():
                raise RuntimeError('Bootstrap stopped')
            cutoff = time.time()
            candles, start, end = self._candles(market, cutoff)
            window.bootstrap_candles(candles, start, end)
            # Use a fresh cutoff because a busy group's limiter can delay requests.
            trades, coverage_start, coverage_end = self._trades(market, time.time())
            window.bootstrap_trades(trades, coverage_start, coverage_end)
            window.mark_bootstrap_completed(time.time())
            snapshot = window.get_features(time.time())
            with self.lock:
                self.successful.add(market)
                self.completion_snapshots[market] = snapshot
        except Exception as error:
            window.mark_bootstrap_failed(str(error), time.time())
            with self.lock:
                self.failed[market] = str(error)
            logger.warning('Bootstrap failed for %s; live warm-up continues: %s', market, error)
