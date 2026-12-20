"""Finnhub 消息解析与无密钥降级状态单测。"""
import json

import pytest

from helpers import make_settings, ny_ms
from usstock.finnhub import FinnhubLive, parse_finnhub_message
from usstock.network import NetworkManager


def test_parse_finnhub_trade_message() -> None:
    """标准 trade 消息批量解析，保留条件码并大写 symbol。"""
    payload = {
        "type": "trade",
        "data": [
            {"s": "aapl", "p": 101.25, "v": 10, "t": 1797604201000, "c": ["@", "I"]},
            {"s": "MSFT", "p": 200, "v": 5, "t": 1797604202000},
        ],
    }
    trades = parse_finnhub_message(json.dumps(payload))
    assert len(trades) == 2
    assert trades[0].symbol == "AAPL" and trades[0].price == 101.25 and trades[0].volume == 10.0
    assert trades[0].conditions == ("@", "I")
    assert trades[1].conditions == ()
    assert parse_finnhub_message({"type": "ping"}) == []
    assert parse_finnhub_message("not json") == []
    assert parse_finnhub_message({"type": "trade", "data": [{"s": "AAPL", "p": "x", "v": 1, "t": 1}]}) == []


@pytest.mark.asyncio
async def test_finnhub_without_key_degrades_without_network(tmp_path) -> None:
    """缺少 FINNHUB_API_KEY 时不发起连接，只上报 no-data 状态。"""
    settings = make_settings(tmp_path, finnhub_api_key=None)
    network = NetworkManager(tmp_path, environ={})
    statuses: list[tuple[str, str | None]] = []
    live = FinnhubLive(settings, network, lambda trades: None, lambda status, error: statuses.append((status, error)))
    await live.start()
    assert live.status == ("no-data", "未配置 FINNHUB_API_KEY")
    assert statuses == [("no-data", "未配置 FINNHUB_API_KEY")]
    await live.stop()
