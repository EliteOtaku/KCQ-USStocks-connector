"""Massive REST 客户端解析、常规盘过滤、错误映射与限流单测。"""
from datetime import date

import httpx
import pytest

from helpers import make_settings, ny_ms
from usstock.errors import INVALID_RESPONSE, INSTRUMENT_NOT_FOUND, UPSTREAM_UNAVAILABLE, MarketDataError
from usstock.market import to_utc_ms
from usstock.massive import MassiveClient, RateLimiter, normalize_daily_timestamp
from usstock.network import NetworkManager


def _response_json() -> dict:
    """包含盘前、常规与夜盘分钟的最小响应。"""
    day = date(2026, 12, 18)
    return {
        "status": "DELAYED",
        "results": [
            {"t": to_utc_ms(day, 540), "o": 1, "h": 1, "l": 1, "c": 1, "v": 10},
            {"t": to_utc_ms(day, 570), "o": 331.7, "h": 332.8, "l": 330.5, "c": 330.6, "v": 1000},
            {"t": to_utc_ms(day, 959), "o": 337.2, "h": 338.3, "l": 336.2, "c": 338.0, "v": 900},
            {"t": to_utc_ms(day, 960), "o": 337.7, "h": 338, "l": 336, "c": 336.8, "v": 2000},
            {"t": to_utc_ms(day, 1260), "o": 2, "h": 2, "l": 2, "c": 2, "v": 20},
        ],
    }


@pytest.mark.asyncio
async def test_massive_client_filters_regular_session_and_sets_adjusted_false(tmp_path) -> None:
    """只保留 09:30–15:59 常规盘分钟并强制 adjusted=false。"""
    settings = make_settings(tmp_path)
    network = NetworkManager(tmp_path, environ={})
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=_response_json())

    client = MassiveClient(settings, network, transport=httpx.MockTransport(handler))
    bars = await client.fetch_minutes("AAPL", "2026-12-18", "2026-12-18")
    assert [bar["timestamp"] for bar in bars] == [ny_ms(2026, 12, 18, 9, 30), ny_ms(2026, 12, 18, 15, 59)]
    assert bars[0]["open"] == 331.7 and bars[-1]["close"] == 338.0
    assert len(seen) == 1
    assert seen[0].url.params["adjusted"] == "false"
    assert seen[0].url.params["sort"] == "asc"
    assert seen[0].url.params["apiKey"] == "massive-test-key"


@pytest.mark.asyncio
async def test_massive_error_mapping_and_key_sanitization(tmp_path) -> None:
    """401/403 不泄露密钥，404 映射品种不存在，畸形记录映射 INVALID_RESPONSE。"""
    settings = make_settings(tmp_path)
    network = NetworkManager(tmp_path, environ={})

    def make_client(status: int, payload: dict | None = None) -> MassiveClient:
        return MassiveClient(
            settings,
            network,
            transport=httpx.MockTransport(lambda request: httpx.Response(status, json=payload or {})),
        )

    with pytest.raises(MarketDataError) as error:
        await make_client(401, {"status": "AUTHENTICATION_ERROR"}).fetch_minutes("AAPL", "2026-12-18", "2026-12-18")
    assert error.value.kcq_code == UPSTREAM_UNAVAILABLE
    assert "massive-test-key" not in error.value.message
    with pytest.raises(MarketDataError) as error404:
        await make_client(404).fetch_minutes("NOPE", "2026-12-18", "2026-12-18")
    assert error404.value.kcq_code == INSTRUMENT_NOT_FOUND
    with pytest.raises(MarketDataError) as bad:
        await make_client(200, {"results": [{"t": ny_ms(2026, 12, 18, 9, 30), "o": 1}]}).fetch_minutes("AAPL", "2026-12-18", "2026-12-18")
    assert bad.value.kcq_code == INVALID_RESPONSE


@pytest.mark.asyncio
async def test_rate_limiter_slides_window() -> None:
    """滑动窗口满额后等待最老请求过期再放行。"""
    now = [0.0]
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        now[0] += delay

    limiter = RateLimiter(2, 60.0, clock=lambda: now[0], sleep=fake_sleep)
    await limiter.acquire()
    await limiter.acquire()
    await limiter.acquire()
    assert sleeps == [60.0]
    assert now[0] == 60.0


def test_normalize_daily_timestamp_handles_midnight_and_previous_21_et() -> None:
    """Massive 日线两种原始时间戳都归一到同一交易日纽约零点，并兼容夏令时。"""
    assert normalize_daily_timestamp(ny_ms(2026, 12, 18, 0, 0)) == ny_ms(2026, 12, 18, 0, 0)
    assert normalize_daily_timestamp(ny_ms(2026, 12, 17, 21, 0)) == ny_ms(2026, 12, 18, 0, 0)
    # 2026-07-06 21:00 EDT（前一日）表示 2026-07-07 交易日。
    assert normalize_daily_timestamp(ny_ms(2026, 7, 6, 21, 0)) == ny_ms(2026, 7, 7, 0, 0)


@pytest.mark.asyncio
async def test_fetch_daily_normalizes_timestamps_and_filters_range(tmp_path) -> None:
    """Massive 日线请求强制 adjusted=false，时间戳归一为纽约零点并过滤区间外记录。"""
    settings = make_settings(tmp_path)
    network = NetworkManager(tmp_path, environ={})
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            json={
                "status": "OK",
                "results": [
                    {"t": ny_ms(2026, 12, 17, 0, 0), "o": 10, "h": 12, "l": 9, "c": 11, "v": 100},
                    {"t": ny_ms(2026, 12, 17, 21, 0), "o": 11, "h": 13, "l": 10, "c": 12.5, "v": 200},
                    {"t": ny_ms(2026, 12, 18, 21, 0), "o": 99, "h": 99, "l": 99, "c": 99, "v": 999},
                ],
            },
        )

    client = MassiveClient(settings, network, transport=httpx.MockTransport(handler))
    bars = await client.fetch_daily("AAPL", "2026-12-17", "2026-12-18")
    assert len(bars) == 2
    assert bars[0] == {"timestamp": ny_ms(2026, 12, 17, 0, 0), "open": 10.0, "high": 12.0, "low": 9.0, "close": 11.0, "volume": 100.0}
    assert bars[1] == {"timestamp": ny_ms(2026, 12, 18, 0, 0), "open": 11.0, "high": 13.0, "low": 10.0, "close": 12.5, "volume": 200.0}
    assert len(seen) == 1
    assert seen[0].url.path == "/v2/aggs/ticker/AAPL/range/1/day/2026-12-17/2026-12-18"
    assert seen[0].url.params["adjusted"] == "false"
    assert seen[0].url.params["apiKey"] == "massive-test-key"
