"""Massive 历史客户端：唯一 HTTP 上游出口之一。

提供常规盘 1 分钟线与日线聚合；只负责鉴权、出站代理、限流重试、解析响应与口径归一，策略与缓存由 service 负责。
密钥只从 Settings 读取，不得出现在日志或异常文本中。
"""
from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import deque
from datetime import date
from typing import Awaitable, Callable
from urllib.parse import quote

import httpx

from .config import Settings
from .errors import INVALID_RESPONSE, INSTRUMENT_NOT_FOUND, MarketDataError, TIMEOUT, UPSTREAM_UNAVAILABLE
from .market import is_regular_bar_timestamp, local_date, to_utc_ms
from .network import NetworkManager

logger = logging.getLogger(__name__)
DAILY_SHIFT_MS = 3 * 60 * 60 * 1000


def normalize_daily_timestamp(ms: int) -> int:
    """把 Massive 日线原始时间戳归一为交易日的纽约零点 UTC 毫秒。

    实测 Massive 日线有两种时间戳：较早样本是交易日 00:00 ET，近期样本是前一自然日 21:00 ET。
    统一加 3 小时后取纽约自然日，即可把两种写法归一到同一个交易日，并消除跨夏令时差异。
    """
    trading_day = local_date(int(ms) + DAILY_SHIFT_MS)
    return to_utc_ms(trading_day, 0)


class RateLimiter:
    """滑动窗口限流器：任意 window_s 秒内最多 limit 次请求。"""

    def __init__(
        self,
        limit: int,
        window_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.limit = max(1, limit)
        self.window_s = window_s
        self._clock = clock
        self._sleep = sleep
        self._times: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """等待到有额度后占用一个请求名额。"""
        async with self._lock:
            while True:
                now = self._clock()
                while self._times and now - self._times[0] >= self.window_s:
                    self._times.popleft()
                if len(self._times) < self.limit:
                    self._times.append(now)
                    return
                wait = self.window_s - (now - self._times[0])
                await self._sleep(max(wait, 0.01))


class MassiveClient:
    """Massive REST 客户端：拉取单段日期范围的 1 分钟聚合并转换为标准 Bar。"""

    def __init__(
        self,
        settings: Settings,
        network: NetworkManager,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._settings = settings
        self._network = network
        self._transport = transport
        self._limiter = RateLimiter(settings.massive_requests_per_minute)

    def _sanitize(self, message: str) -> str:
        """移除错误文本中可能混入的 API Key。"""
        key = self._settings.massive_api_key or ""
        return message.replace(key, "***") if key else message

    async def fetch_minutes(self, symbol: str, start_date: str, end_date: str) -> list[dict]:
        """拉取 [start_date, end_date] 的 1 分钟线并只返回美东常规盘分钟。"""
        if not self._settings.massive_api_key:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, "未配置 MASSIVE_API_KEY")
        path = (
            f"/v2/aggs/ticker/{quote(symbol, safe='')}/range/1/minute/"
            f"{start_date}/{end_date}"
        )
        target = f"{self._settings.massive_base_url}{path}"
        params = {
            "adjusted": "false",
            "sort": "asc",
            "limit": "50000",
            "apiKey": self._settings.massive_api_key,
        }
        attempts = self._settings.massive_max_retries + 1
        last_error: MarketDataError | None = None
        for attempt in range(attempts):
            await self._limiter.acquire()
            try:
                return await self._request_once(target, params, symbol, start_date, end_date)
            except MarketDataError as exc:
                last_error = exc
                if not exc.retryable or attempt == attempts - 1:
                    raise
                delay = min(2.0 ** attempt, 10.0)
                logger.warning("Massive 请求可重试错误（第 %s 次）：%s；%.1fs 后重试", attempt + 1, exc.message, delay)
                await asyncio.sleep(delay)
        raise last_error if last_error else MarketDataError(UPSTREAM_UNAVAILABLE, "Massive 请求失败")

    async def fetch_daily(self, symbol: str, start_date: str, end_date: str) -> list[dict]:
        """拉取 [start_date, end_date] 的 Massive 日线并归一为纽约零点时间戳。"""
        if not self._settings.massive_api_key:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, "未配置 MASSIVE_API_KEY")
        path = f"/v2/aggs/ticker/{quote(symbol, safe='')}/range/1/day/{start_date}/{end_date}"
        target = f"{self._settings.massive_base_url}{path}"
        params = {
            "adjusted": "false",
            "sort": "asc",
            "limit": "50000",
            "apiKey": self._settings.massive_api_key,
        }
        attempts = self._settings.massive_max_retries + 1
        last_error: MarketDataError | None = None
        for attempt in range(attempts):
            await self._limiter.acquire()
            try:
                body = await self._request_json(target, params, symbol)
                bars = _parse_daily_results(body, symbol, start_date, end_date)
                logger.info("Massive %s %s..%s 返回 %s 根日线", symbol, start_date, end_date, len(bars))
                return bars
            except MarketDataError as exc:
                last_error = exc
                if not exc.retryable or attempt == attempts - 1:
                    raise
                delay = min(2.0 ** attempt, 10.0)
                logger.warning("Massive 请求可重试错误（第 %s 次）：%s；%.1fs 后重试", attempt + 1, exc.message, delay)
                await asyncio.sleep(delay)
        raise last_error if last_error else MarketDataError(UPSTREAM_UNAVAILABLE, "Massive 请求失败")

    async def _request_once(
        self,
        target: str,
        params: dict[str, str],
        symbol: str,
        start_date: str,
        end_date: str,
    ) -> list[dict]:
        """发一次分钟请求并解析为常规盘标准 Bar。"""
        body = await self._request_json(target, params, symbol)
        raw_results = _raw_results(body)
        bars: list[dict] = []
        for raw in raw_results:
            if not isinstance(raw, dict):
                continue
            timestamp = raw.get("t")
            open_p = raw.get("o")
            high_p = raw.get("h")
            low_p = raw.get("l")
            close_p = raw.get("c")
            volume = raw.get("v", 0.0)
            if not all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in (timestamp, open_p, high_p, low_p, close_p, volume)):
                raise MarketDataError(INVALID_RESPONSE, "Massive K 线记录字段缺失或类型非法")
            ts = int(timestamp)
            if not is_regular_bar_timestamp(ts):
                continue
            values = (float(open_p), float(high_p), float(low_p), float(close_p), float(volume))
            if not all(math.isfinite(value) for value in values):
                raise MarketDataError(INVALID_RESPONSE, "Massive K 线记录含非有限数值")
            bars.append(
                {
                    "timestamp": ts,
                    "open": values[0],
                    "high": values[1],
                    "low": values[2],
                    "close": values[3],
                    "volume": values[4],
                }
            )
        bars.sort(key=lambda item: item["timestamp"])
        logger.info("Massive %s %s..%s 返回 %s 根常规盘分钟线", symbol, start_date, end_date, len(bars))
        return bars

    async def _request_json(self, target: str, params: dict[str, str], symbol: str) -> dict:
        """发一次 GET：解析代理、发送、分类 HTTP 错误并返回合法 JSON 对象。"""
        try:
            proxy = self._network.resolve(target)
        except ValueError as exc:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, f"网络配置无效：{exc}") from exc
        try:
            async with httpx.AsyncClient(
                trust_env=False,
                proxy=proxy,
                timeout=self._settings.timeout_s,
                follow_redirects=False,
                transport=self._transport,
            ) as client:
                response = await client.get(target, params=params)
        except httpx.TimeoutException as exc:
            raise MarketDataError(TIMEOUT, "Massive 请求超时", retryable=True) from exc
        except httpx.HTTPError as exc:
            raise MarketDataError(
                UPSTREAM_UNAVAILABLE, self._sanitize(f"Massive 连接失败：{exc}"), retryable=True
            ) from exc
        status = response.status_code
        if status == 429:
            retry_after = response.headers.get("Retry-After")
            delay = 12.0
            if retry_after and retry_after.isdigit():
                delay = max(float(retry_after), 1.0)
            raise MarketDataError(UPSTREAM_UNAVAILABLE, f"Massive 限流（HTTP 429），建议等待 {delay:.0f}s", retryable=True)
        if status in (401, 403):
            raise MarketDataError(UPSTREAM_UNAVAILABLE, f"Massive 鉴权失败或当前套餐无权访问（HTTP {status}）")
        if status == 404:
            raise MarketDataError(INSTRUMENT_NOT_FOUND, f"Massive 找不到品种或端点（HTTP 404）：{symbol}")
        if status >= 500:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, f"Massive 上游错误（HTTP {status}）", retryable=True)
        if status >= 400:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, f"Massive 请求被拒绝（HTTP {status}）")
        try:
            body = response.json()
        except ValueError as exc:
            raise MarketDataError(INVALID_RESPONSE, "Massive 响应不是合法 JSON") from exc
        if not isinstance(body, dict):
            raise MarketDataError(INVALID_RESPONSE, "Massive 响应结构非法")
        return body


def _raw_results(body: dict) -> list:
    """从 Massive 响应中取 results；空结果仅在 status=OK 时视为合法空集。"""
    raw_results = body.get("results")
    if raw_results is None:
        if str(body.get("status", "")).upper() == "OK":
            return []
        raise MarketDataError(INVALID_RESPONSE, "Massive 响应缺少 results")
    if not isinstance(raw_results, list):
        raise MarketDataError(INVALID_RESPONSE, "Massive results 不是数组")
    return raw_results


def _parse_daily_results(body: dict, symbol: str, start_date: str, end_date: str) -> list[dict]:
    """把 Massive 日线响应归一为按交易日排序的标准日线。"""
    start_day = date.fromisoformat(start_date)
    end_day = date.fromisoformat(end_date)
    by_day: dict[date, dict] = {}
    for raw in _raw_results(body):
        if not isinstance(raw, dict):
            continue
        timestamp = raw.get("t")
        open_p = raw.get("o")
        high_p = raw.get("h")
        low_p = raw.get("l")
        close_p = raw.get("c")
        volume = raw.get("v", 0.0)
        if not all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in (timestamp, open_p, high_p, low_p, close_p, volume)):
            raise MarketDataError(INVALID_RESPONSE, "Massive 日线记录字段缺失或类型非法")
        normalized_ms = normalize_daily_timestamp(int(timestamp))
        trading_day = local_date(normalized_ms)
        if trading_day < start_day or trading_day > end_day:
            continue
        values = (float(open_p), float(high_p), float(low_p), float(close_p), float(volume))
        if not all(math.isfinite(value) for value in values):
            raise MarketDataError(INVALID_RESPONSE, "Massive 日线记录含非有限数值")
        by_day[trading_day] = {
            "timestamp": normalized_ms,
            "open": values[0],
            "high": values[1],
            "low": values[2],
            "close": values[3],
            "volume": values[4],
        }
    if not by_day:
        return []
    return [by_day[day] for day in sorted(by_day)]
