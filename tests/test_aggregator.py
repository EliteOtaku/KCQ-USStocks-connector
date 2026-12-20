"""逐笔过滤、1 分钟聚合、迟到丢弃、封口窗口与重启恢复单测。"""
from helpers import ny_ms
from usstock.aggregator import MinuteAggregator, Trade, is_publishable_trade


def trade(hour: int, minute: int, second: int, price: float, volume: float = 1.0, conditions: tuple[str, ...] = ("@",), day=(2026, 12, 21)) -> Trade:
    """构造纽约时间的测试成交。"""
    return Trade("AAPL", price, volume, ny_ms(*day, hour, minute, second), conditions)


def test_condition_and_price_filters() -> None:
    """标准条件码接受，非定价条件码与非法数值拒绝。"""
    assert is_publishable_trade(trade(10, 0, 1, 100.0))
    for code in ("T", "U", "I", "W", "P", "37"):
        assert not is_publishable_trade(trade(10, 0, 1, 100.0, conditions=(code,)))
    assert not is_publishable_trade(trade(10, 0, 1, 0.0))
    assert not is_publishable_trade(trade(10, 0, 1, 100.0, volume=0.0))


def test_ingest_filters_extended_hours_and_builds_one_minute_bar() -> None:
    """只接收常规盘成交，OHLCV 正确，未封口时触发 forming 更新。"""
    updates: list[tuple[str, dict]] = []
    closed: list[tuple[str, dict]] = []
    agg = MinuteAggregator(late_grace_ms=2000, on_update=lambda s, b: updates.append((s, b)), on_closed=lambda s, b: closed.append((s, b)))
    now = ny_ms(2026, 12, 21, 10, 0, 5)
    agg.ingest(
        [
            Trade("AAPL", 100.0, 10.0, ny_ms(2026, 12, 21, 9, 29, 59)),
            trade(10, 0, 1, 100.0, 5.0),
            trade(10, 0, 2, 101.0, 3.0, ("I",)),
            trade(10, 0, 3, 99.5, 2.0),
            trade(10, 0, 4, 500.0, 1.0, ("T",)),
            Trade("AAPL", 100.0, 1.0, ny_ms(2026, 12, 17, 21, 0, 1)),
        ],
        now,
    )
    assert agg.accepted_trades == 2
    assert agg.rejected_trades == 4
    assert len(updates) == 2
    minute = ny_ms(2026, 12, 21, 10, 0)
    assert updates[-1][1] == {"timestamp": minute, "open": 100.0, "high": 100.0, "low": 99.5, "close": 99.5, "volume": 7.0}
    assert closed == []


def test_seal_after_grace_late_trade_dropped_and_no_empty_minutes() -> None:
    """分钟结束 + 迟到窗口后才封口；封口后不改线，迟到成交丢弃计数。"""
    updates: list[tuple[str, dict]] = []
    closed: list[tuple[str, dict]] = []
    agg = MinuteAggregator(late_grace_ms=2000, on_update=lambda s, b: updates.append((s, b)), on_closed=lambda s, b: closed.append((s, b)))
    minute = ny_ms(2026, 12, 21, 10, 0)
    agg.ingest([trade(10, 0, 1, 100.0, 5.0)], minute + 1000)
    agg.seal(minute + 60_000 + 1999)
    assert closed == []
    agg.seal(minute + 60_000 + 2000)
    assert len(closed) == 1 and closed[0][1]["volume"] == 5.0
    assert agg.open_buckets == {}
    # 10:01 分钟没有成交，不应出现空分钟。
    assert len(agg.closed_by_symbol["AAPL"]) == 1
    # 封口后到达的 10:00 迟到成交丢弃且不改线。
    agg.ingest([trade(10, 0, 30, 200.0, 9.0)], minute + 2 * 60_000)
    assert agg.late_trades == 1
    assert agg.closed_by_symbol["AAPL"][minute]["close"] == 100.0
    assert len(agg.closed_by_symbol["AAPL"]) == 1


def test_period_bar_combines_closed_and_open_minutes_and_reset_restores() -> None:
    """5 分钟周期合并已封口与当前分钟；reset 后从落盘分钟恢复可继续聚合。"""
    agg = MinuteAggregator(late_grace_ms=2000)
    agg.ingest([trade(10, 0, 1, 100.0, 5.0)], ny_ms(2026, 12, 21, 10, 0, 2))
    agg.ingest([trade(10, 1, 1, 102.0, 3.0)], ny_ms(2026, 12, 21, 10, 1, 5))
    # 10:00 已封口 (now 10:01:05 > 10:01:02)，10:01 未封口 (阈值 10:02:02)。
    assert ny_ms(2026, 12, 21, 10, 0) in agg.closed_by_symbol["AAPL"]
    bucket_start = ny_ms(2026, 12, 21, 10, 0)
    bar = agg.period_bar("AAPL", "5", bucket_start)
    assert bar is not None
    assert bar["open"] == 100.0 and bar["high"] == 102.0 and bar["low"] == 100.0 and bar["close"] == 102.0 and bar["volume"] == 8.0
    assert bar["timestamp"] == bucket_start
    # 重启恢复：把已封口分钟载入新聚合器，再加当前分钟。
    restored = MinuteAggregator(late_grace_ms=2000)
    restored.reset({"AAPL": list(agg.closed_by_symbol["AAPL"].values())})
    restored.ingest([trade(10, 1, 30, 104.0, 2.0)], ny_ms(2026, 12, 21, 10, 1, 35))
    bar2 = restored.period_bar("AAPL", "5", bucket_start)
    assert bar2 is not None and bar2["high"] == 104.0 and bar2["close"] == 104.0 and bar2["volume"] == 7.0
