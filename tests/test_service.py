"""运行时与协议端点测试：历史回填、周期聚合、实时存储、SSE 帧与错误码。"""
from __future__ import annotations

import asyncio
import json
from datetime import date

import pytest
from fastapi.testclient import TestClient

from helpers import FakeMassive, make_settings, ny_ms
from usstock.main import create_app
from usstock.market import to_utc_ms
from kcq_protocol.protocol_models import BarsRequest
from usstock.service import MarketDataRuntime

INSTRUMENT_ID = "usstock:AAPL"


def bars_body(**overrides) -> dict:
    """标准 bars 请求体，按用例覆盖字段。"""
    body = {
        "sourceId": "usstock",
        "instrumentId": INSTRUMENT_ID,
        "period": "1",
        "adjustment": "none",
        "aggregation": "original",
        "limit": 10,
    }
    body.update(overrides)
    return body


def test_probe_catalog_and_timeshare(tmp_path) -> None:
    """数据源自述能力、自选目录搜索与不支持分时的显式拒绝。"""
    now = ny_ms(2026, 12, 20, 12, 0)
    settings = make_settings(tmp_path)
    runtime = MarketDataRuntime(settings, massive=FakeMassive(), enable_finnhub=False, run_tick_loop=False, clock=lambda: now)
    app = create_app(settings, runtime)
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client:
        probe = client.get("/api/v2/market-data/sources/usstock/probe")
        assert probe.status_code == 200
        data = probe.json()["data"]
        assert data["protocolVersion"] == "2" and data["status"] == "online"
        model = data["marketModels"][0]
        assert model["id"] == "US" and model["timeZone"] == "America/New_York"
        assert model["sessions"] == [{"open": 570, "close": 960}]
        caps = data["capabilities"]
        assert caps["aggregations"] == ["original"]
        assert caps["capabilities"]["bars"]["periods"] == ["1", "2", "3", "5", "15", "30", "60", "120", "240", "D", "W", "M"]
        assert caps["capabilities"]["bars"]["adjustments"] == ["none"]
        assert caps["capabilities"]["tradingCalendar"] is True
        assert "timeShare" not in caps["capabilities"]
        found = client.post("/api/v2/market-data/instruments/search", json={"sourceId": "usstock", "keyword": "aa", "limit": 10})
        items = found.json()["data"]["items"]
        assert [item["id"] for item in items] == ["usstock:AAPL"]
        assert items[0]["instrumentType"] == "stock" and items[0]["volumeUnit"] == "share"
        assert items[0]["providerRef"] == {"symbol": "AAPL"}
        etf = client.post("/api/v2/market-data/instruments/search", json={"sourceId": "usstock", "keyword": "spy", "limit": 10, "instrumentTypes": ["etf"]})
        assert [item["id"] for item in etf.json()["data"]["items"]] == ["usstock:SPY"]
        none = client.post("/api/v2/market-data/instruments/search", json={"sourceId": "usstock", "keyword": "ZZZZ", "limit": 10})
        assert none.json()["data"]["items"] == []
        ts = client.post("/api/v2/market-data/timeshare", json={})
        assert ts.status_code == 400 and ts.json()["error"]["code"] == "UNSUPPORTED_CAPABILITY"
        assert client.get("/api/v2/market-data/sources/other/probe").status_code == 404


def test_bars_history_aggregation_pagination_and_validation(tmp_path) -> None:
    """Massive 历史分页、周期聚合、游标排他与错误码契约。"""
    now = ny_ms(2026, 12, 20, 12, 0)
    settings = make_settings(tmp_path)
    massive = FakeMassive()
    runtime = MarketDataRuntime(settings, massive=massive, enable_finnhub=False, run_tick_loop=False, clock=lambda: now)
    app = create_app(settings, runtime)
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client:
        one = client.post("/api/v2/market-data/bars", json=bars_body(limit=10))
        assert one.status_code == 200
        payload = one.json()["data"]
        assert len(payload["items"]) == 10 and payload["olderData"] == "available"
        assert payload["items"][-1]["timestamp"] == ny_ms(2026, 12, 18, 15, 59)
        assert [item["timestamp"] for item in payload["items"]] == sorted(item["timestamp"] for item in payload["items"])
        assert len(massive.calls) == 1
        assert massive.calls[0][1:] == ("2026-11-13", "2026-12-18")
        five = client.post("/api/v2/market-data/bars", json=bars_body(period="5", limit=3))
        items = five.json()["data"]["items"]
        assert [item["timestamp"] for item in items] == [
            ny_ms(2026, 12, 18, 15, 45), ny_ms(2026, 12, 18, 15, 50), ny_ms(2026, 12, 18, 15, 55)
        ]
        last = items[-1]
        assert last["open"] == 103.85 and last["high"] == 103.94 and last["low"] == 103.81 and last["close"] == 103.91
        assert last["volume"] == 2435.0
        assert len(massive.calls) == 1
        cursor = items[0]["timestamp"]
        older = client.post("/api/v2/market-data/bars", json=bars_body(period="5", limit=3, beforeTimestamp=cursor))
        older_items = older.json()["data"]["items"]
        assert len(older_items) == 3 and all(item["timestamp"] < cursor for item in older_items)
        assert older_items[-1]["timestamp"] == ny_ms(2026, 12, 18, 15, 40)
        four_h = client.post("/api/v2/market-data/bars", json=bars_body(period="240", limit=2))
        assert [item["timestamp"] for item in four_h.json()["data"]["items"]] == [
            ny_ms(2026, 12, 18, 9, 30), ny_ms(2026, 12, 18, 13, 30)
        ]
        bad_period = client.post("/api/v2/market-data/bars", json=bars_body(period="7"))
        assert bad_period.status_code == 400 and bad_period.json()["error"]["code"] == "UNSUPPORTED_CAPABILITY"
        bad_adjust = client.post("/api/v2/market-data/bars", json=bars_body(adjustment="qfq"))
        assert bad_adjust.status_code == 400 and bad_adjust.json()["error"]["code"] == "UNSUPPORTED_CAPABILITY"
        too_many = client.post("/api/v2/market-data/bars", json=bars_body(limit=5001))
        assert too_many.status_code == 400 and too_many.json()["error"]["code"] == "INVALID_REQUEST"
        unknown = client.post("/api/v2/market-data/bars", json=bars_body(instrumentId="usstock:ZZZZ"))
        assert unknown.status_code == 404 and unknown.json()["error"]["code"] == "INSTRUMENT_NOT_FOUND"
        wrong_source = client.post("/api/v2/market-data/bars", json=bars_body(sourceId="ths"))
        assert wrong_source.status_code == 400 and wrong_source.json()["error"]["code"] == "INVALID_REQUEST"
        zero_cursor = client.post("/api/v2/market-data/bars", json=bars_body(beforeTimestamp=0))
        assert zero_cursor.status_code == 200 and zero_cursor.json()["data"]["items"] == []


def test_calendar_periods_fetch_daily_cache_and_aggregate(tmp_path) -> None:
    """日/周/月线共享 Massive 日线缓存，分页排他，周期聚合正确。"""
    now = ny_ms(2026, 12, 20, 12, 0)
    settings = make_settings(tmp_path)
    massive = FakeMassive()
    runtime = MarketDataRuntime(settings, massive=massive, enable_finnhub=False, run_tick_loop=False, clock=lambda: now)
    app = create_app(settings, runtime)
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client:
        daily = client.post("/api/v2/market-data/bars", json=bars_body(period="D", limit=3))
        assert daily.status_code == 200
        daily_payload = daily.json()["data"]
        daily_items = daily_payload["items"]
        assert [item["timestamp"] for item in daily_items] == [ny_ms(2026, 12, 16, 0, 0), ny_ms(2026, 12, 17, 0, 0), ny_ms(2026, 12, 18, 0, 0)]
        assert daily_payload["olderData"] == "available"
        assert daily_items[-1]["open"] == 100.0 and daily_items[-1]["close"] == 103.91
        assert massive.daily_calls == [("AAPL", "2024-12-20", "2026-12-19")]
        assert massive.calls == []

        older = client.post("/api/v2/market-data/bars", json=bars_body(period="D", limit=2, beforeTimestamp=daily_items[0]["timestamp"]))
        older_items = older.json()["data"]["items"]
        assert [item["timestamp"] for item in older_items] == [ny_ms(2026, 12, 14, 0, 0), ny_ms(2026, 12, 15, 0, 0)]
        assert len(massive.daily_calls) == 1

        weekly = client.post("/api/v2/market-data/bars", json=bars_body(period="W", limit=2))
        weekly_items = weekly.json()["data"]["items"]
        assert [item["timestamp"] for item in weekly_items] == [ny_ms(2026, 12, 7, 0, 0), ny_ms(2026, 12, 14, 0, 0)]
        assert weekly_items[-1]["open"] == 100.0 and weekly_items[-1]["close"] == 103.91
        assert weekly_items[-1]["volume"] == daily_items[-1]["volume"] * 5
        assert len(massive.daily_calls) == 1

        monthly = client.post("/api/v2/market-data/bars", json=bars_body(period="M", limit=2))
        monthly_items = monthly.json()["data"]["items"]
        assert [item["timestamp"] for item in monthly_items] == [ny_ms(2026, 11, 1, 0, 0), ny_ms(2026, 12, 1, 0, 0)]
        assert len(massive.daily_calls) == 1


@pytest.mark.asyncio
async def test_live_day_feeds_daily_and_weekly_forming(tmp_path) -> None:
    """当天实时分钟先形成日线，再并入周线；日线 SSE 时间戳为纽约零点。"""
    now = [ny_ms(2026, 12, 21, 10, 0, 5)]
    massive = FakeMassive()
    runtime = MarketDataRuntime(make_settings(tmp_path), massive=massive, enable_finnhub=False, run_tick_loop=False, clock=lambda: now[0])
    await runtime.start()
    generator = runtime.stream_frames(["usstock:AAPL"], "D")
    await anext(generator)
    msg = json.dumps({"type": "trade", "data": [{"s": "AAPL", "p": 100.0, "v": 5, "t": ny_ms(2026, 12, 21, 10, 0, 1), "c": ["@"]}]})
    runtime.ingest_raw_messages([msg])
    forming = await asyncio.wait_for(anext(generator), timeout=1)
    assert forming["state"] == "forming" and forming["bar"]["timestamp"] == ny_ms(2026, 12, 21, 0, 0)
    now[0] = ny_ms(2026, 12, 21, 10, 1, 2, 500)
    runtime.tick()
    def calendar_request(period: str, limit: int) -> BarsRequest:
        return BarsRequest.model_validate({
            "sourceId": "usstock", "instrumentId": INSTRUMENT_ID, "period": period,
            "adjustment": "none", "aggregation": "original", "limit": limit,
        })

    daily = await runtime.fetch_bars(calendar_request("D", 2))
    items = daily["items"]
    assert [item["timestamp"] for item in items] == [ny_ms(2026, 12, 18, 0, 0), ny_ms(2026, 12, 21, 0, 0)]
    assert items[-1]["open"] == 100.0 and items[-1]["close"] == 100.0 and items[-1]["volume"] == 5.0
    weekly = await runtime.fetch_bars(calendar_request("W", 1))
    assert weekly["items"][-1]["timestamp"] == ny_ms(2026, 12, 21, 0, 0)
    assert weekly["items"][-1]["open"] == 100.0 and weekly["items"][-1]["volume"] == 5.0
    assert all(call[2] <= "2026-12-20" for call in massive.daily_calls)
    await generator.aclose()
    await runtime.stop()


def test_trading_calendar_returns_future_trade_days(tmp_path) -> None:
    """交易日历跳过感恩节与周末，返回纽约午夜 UTC 毫秒。"""
    now = ny_ms(2026, 12, 20, 12, 0)
    settings = make_settings(tmp_path)
    runtime = MarketDataRuntime(settings, massive=FakeMassive(), enable_finnhub=False, run_tick_loop=False, clock=lambda: now)
    app = create_app(settings, runtime)
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client:
        response = client.post(
            "/api/v2/market-data/trading-calendar",
            json={"sourceId": "usstock", "instrumentId": INSTRUMENT_ID, "period": "1", "adjustment": "none", "aggregation": "original", "anchorTimestamp": ny_ms(2026, 11, 25, 12, 0), "count": 4},
        )
        assert response.status_code == 200
        stamps = response.json()["data"]["futureTimestamps"]
        assert stamps == [to_utc_ms(day, 0) for day in (date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2))]


def test_live_today_bar_persists_across_restart(tmp_path) -> None:
    """当天 K 线只来自实时聚合；封口落盘后重启可用且不从 Massive 拉当天。"""
    now = [ny_ms(2026, 12, 21, 10, 0, 5)]
    settings = make_settings(tmp_path)
    massive = FakeMassive()
    runtime = MarketDataRuntime(settings, massive=massive, enable_finnhub=False, run_tick_loop=False, clock=lambda: now[0])
    app = create_app(settings, runtime)
    trade_msg = json.dumps({"type": "trade", "data": [
        {"s": "AAPL", "p": 210.0, "v": 10, "t": ny_ms(2026, 12, 21, 10, 0, 1), "c": ["@"]},
        {"s": "AAPL", "p": 211.0, "v": 5, "t": ny_ms(2026, 12, 21, 10, 0, 2), "c": ["T"]},
    ]})
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client:
        runtime.ingest_raw_messages([trade_msg])
        now[0] = ny_ms(2026, 12, 21, 10, 1, 2, 500)
        runtime.tick()
        response = client.post("/api/v2/market-data/bars", json=bars_body(limit=2))
        assert response.status_code == 200
        items = response.json()["data"]["items"]
        assert items[-1]["timestamp"] == ny_ms(2026, 12, 21, 10, 0)
        assert items[-1]["open"] == 210.0 and items[-1]["close"] == 210.0 and items[-1]["volume"] == 10.0
        assert all(call[2] <= "2026-12-18" for call in massive.calls)
    now[0] = ny_ms(2026, 12, 21, 10, 5, 0)
    massive2 = FakeMassive()
    runtime2 = MarketDataRuntime(settings, massive=massive2, enable_finnhub=False, run_tick_loop=False, clock=lambda: now[0])
    app2 = create_app(settings, runtime2)
    with TestClient(app2, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 1)) as client2:
        response2 = client2.post("/api/v2/market-data/bars", json=bars_body(limit=1))
        assert response2.status_code == 200
        item = response2.json()["data"]["items"][-1]
        assert item["timestamp"] == ny_ms(2026, 12, 21, 10, 0) and item["close"] == 210.0
        assert all(call[2] <= "2026-12-18" for call in massive2.calls)


@pytest.mark.asyncio
async def test_stream_frames_forming_closed_ping_and_cleanup(tmp_path) -> None:
    """SSE 生成器输出 hello、forming、closed；断连后清理订阅，迟到成交不更新。"""
    now = [ny_ms(2026, 12, 21, 10, 0, 5)]
    runtime = MarketDataRuntime(make_settings(tmp_path), massive=FakeMassive(), enable_finnhub=False, run_tick_loop=False, clock=lambda: now[0])
    await runtime.start()
    generator = runtime.stream_frames(["usstock:AAPL"], "1")
    hello = await anext(generator)
    assert hello["type"] == "hello" and hello["seq"] == 0 and hello["instruments"] == ["usstock:AAPL"]
    assert hello["snapshotSize"] == 0 and hello["period"] == "1"
    msg = json.dumps({"type": "trade", "data": [{"s": "AAPL", "p": 100.0, "v": 5, "t": ny_ms(2026, 12, 21, 10, 0, 1), "c": ["@"]}]})
    runtime.ingest_raw_messages([msg])
    forming = await asyncio.wait_for(anext(generator), timeout=1)
    assert forming["type"] == "bar" and forming["seq"] == 1 and forming["state"] == "forming"
    assert forming["bar"]["timestamp"] == ny_ms(2026, 12, 21, 10, 0) and forming["bar"]["volume"] == 5.0
    now[0] = ny_ms(2026, 12, 21, 10, 1, 2, 500)
    runtime.tick()
    closed = await asyncio.wait_for(anext(generator), timeout=1)
    assert closed["type"] == "bar" and closed["seq"] == 2 and closed["state"] == "closed"
    assert closed["bar"]["close"] == 100.0
    runtime.ingest_raw_messages([json.dumps({"type": "trade", "data": [{"s": "AAPL", "p": 200.0, "v": 1, "t": ny_ms(2026, 12, 21, 10, 0, 30), "c": ["@"]}]})])
    assert runtime.aggregator.late_trades == 1
    await asyncio.sleep(0)
    assert runtime._subscribers
    await generator.aclose()
    assert runtime._subscribers == set()
    await runtime.stop()


@pytest.mark.asyncio
async def test_stream_five_minute_closes_on_boundary_even_without_last_minute_trade(tmp_path) -> None:
    """5 分钟桶从 09:30 起算；最后一分钟无成交也在边界后封口并发送 closed。"""
    now = [ny_ms(2026, 12, 21, 10, 0, 5)]
    runtime = MarketDataRuntime(make_settings(tmp_path), massive=FakeMassive(), enable_finnhub=False, run_tick_loop=False, clock=lambda: now[0])
    await runtime.start()
    generator = runtime.stream_frames(["usstock:AAPL"], "5")
    await anext(generator)
    runtime.ingest_raw_messages([json.dumps({"type": "trade", "data": [{"s": "AAPL", "p": 100.0, "v": 5, "t": ny_ms(2026, 12, 21, 10, 0, 1), "c": ["@"]}]})])
    forming = await anext(generator)
    assert forming["state"] == "forming" and forming["bar"]["timestamp"] == ny_ms(2026, 12, 21, 10, 0)
    now[0] = ny_ms(2026, 12, 21, 10, 1, 5)
    runtime.ingest_raw_messages([json.dumps({"type": "trade", "data": [{"s": "AAPL", "p": 102.0, "v": 2, "t": ny_ms(2026, 12, 21, 10, 1, 1), "c": ["@"]}]})])
    now[0] = ny_ms(2026, 12, 21, 10, 5, 2, 500)
    runtime.tick()
    frames = []
    for _ in range(10):
        frame = await asyncio.wait_for(anext(generator), timeout=1)
        frames.append(frame)
        if frame.get("state") == "closed":
            break
    closed = frames[-1]
    assert closed["type"] == "bar" and closed["state"] == "closed" and closed["bar"]["timestamp"] == ny_ms(2026, 12, 21, 10, 0)
    assert closed["bar"]["open"] == 100.0 and closed["bar"]["high"] == 102.0 and closed["bar"]["low"] == 100.0 and closed["bar"]["close"] == 102.0 and closed["bar"]["volume"] == 7.0
    assert any(frame.get("state") == "forming" for frame in frames[:-1])
    await generator.aclose()
    await runtime.stop()
