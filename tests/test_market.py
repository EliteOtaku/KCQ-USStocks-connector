"""市场日历、时区、常规盘边界与 09:30 锚周期聚合单测。"""
from datetime import date

import pytest

from usstock.market import (
    aggregate_daily,
    aggregate_minutes,
    calendar_period_bounds,
    expected_bars_per_day,
    is_regular_bar_timestamp,
    is_regular_time,
    is_trading_day,
    period_bucket,
    session_for_date,
    trading_days_between,
    trading_days_ending_on,
)
from helpers import ny_ms, regular_minute_bars


def test_calendar_holidays_early_close_and_weekends() -> None:
    """节日休市、半日市与周末规则。"""
    assert not is_trading_day(date(2026, 4, 3))  # Good Friday
    assert not is_trading_day(date(2026, 12, 25))  # Christmas
    assert not is_trading_day(date(2026, 12, 19))  # Saturday
    early = session_for_date(date(2026, 11, 27))
    assert early is not None and early.early_close and early.close_minute == 780
    normal = session_for_date(date(2026, 12, 18))
    assert normal is not None and not normal.early_close and normal.open_minute == 570 and normal.close_minute == 960
    assert session_for_date(date(2026, 12, 20)) is None


def test_regular_session_time_boundaries_ignore_extended_hours() -> None:
    """常规盘时间窗排除夜盘/盘前/盘后，半日市按 13:00 截止。"""
    day = (2026, 12, 18)
    assert not is_regular_time(ny_ms(*day, 21, 0, 0))  # 前一晚夜盘? 此处是当天 21:00 夜盘
    assert not is_regular_time(ny_ms(2026, 12, 18, 4, 0))
    assert not is_regular_time(ny_ms(*day, 9, 29, 59, 999000))
    assert is_regular_time(ny_ms(*day, 9, 30, 0))
    assert is_regular_time(ny_ms(*day, 15, 59, 59, 999000))
    assert not is_regular_time(ny_ms(*day, 16, 0, 0))
    assert not is_regular_time(ny_ms(*day, 16, 0, 1))
    assert is_regular_time(ny_ms(2026, 11, 27, 12, 59, 59))
    assert not is_regular_time(ny_ms(2026, 11, 27, 13, 0, 0))
    assert is_regular_bar_timestamp(ny_ms(*day, 9, 30, 0))
    assert not is_regular_bar_timestamp(ny_ms(*day, 9, 30, 1))
    assert not is_regular_bar_timestamp(ny_ms(*day, 16, 0, 0))


def test_dst_offsets_are_respected() -> None:
    """夏令时与冬令时同一美东墙钟对应不同 UTC 时刻。"""
    assert ny_ms(2026, 7, 6, 9, 30) - ny_ms(2026, 7, 6, 9, 30) == 0
    # 2026-07-06 09:30 EDT = 13:30 UTC；2026-12-18 09:30 EST = 14:30 UTC
    assert ny_ms(2026, 7, 6, 9, 30) == 1783344600000
    assert ny_ms(2026, 12, 18, 9, 30) == 1797604200000


def test_period_buckets_anchor_at_0930_and_do_not_cross_days() -> None:
    """周期桶以 09:30 为锚，4h/8h 最后一段截到收盘，不跨交易日。"""
    start = ny_ms(2026, 12, 18, 9, 30)
    assert period_bucket(start, "5").start_ms == start
    assert period_bucket(ny_ms(2026, 12, 18, 9, 34), "5").start_ms == start
    assert period_bucket(ny_ms(2026, 12, 18, 9, 35), "5").start_ms == ny_ms(2026, 12, 18, 9, 35)
    b240 = period_bucket(ny_ms(2026, 12, 18, 15, 59), "240")
    assert b240 is not None and b240.start_ms == ny_ms(2026, 12, 18, 13, 30) and b240.end_ms == ny_ms(2026, 12, 18, 16, 0)
    b60 = period_bucket(ny_ms(2026, 12, 18, 15, 59), "60")
    assert b60 is not None and b60.start_ms == ny_ms(2026, 12, 18, 15, 30) and b60.end_ms == ny_ms(2026, 12, 18, 16, 0)
    early = period_bucket(ny_ms(2026, 11, 27, 12, 59), "240")
    assert early is not None and early.start_ms == ny_ms(2026, 11, 27, 9, 30) and early.end_ms == ny_ms(2026, 11, 27, 13, 0)
    assert expected_bars_per_day("5") == 78
    assert expected_bars_per_day("240") == 2


def test_aggregate_minutes_ohlcv_and_cross_day_isolation() -> None:
    """聚合 OHLCV 正确，且不同交易日的最后一根不会拼到同一根。"""
    day1 = date(2026, 12, 17)
    day2 = date(2026, 12, 18)
    minutes = regular_minute_bars(day1) + regular_minute_bars(day2)
    bars = aggregate_minutes(minutes, "240")
    assert len(bars) == 4
    assert [bar["timestamp"] for bar in bars] == [
        ny_ms(2026, 12, 17, 9, 30), ny_ms(2026, 12, 17, 13, 30),
        ny_ms(2026, 12, 18, 9, 30), ny_ms(2026, 12, 18, 13, 30),
    ]
    day2_first = bars[2]
    assert day2_first["open"] == minutes[390]["open"]
    assert day2_first["close"] == minutes[389 + 240]["close"]
    assert day2_first["volume"] == sum(item["volume"] for item in minutes[390:630])
    bars5 = aggregate_minutes(regular_minute_bars(day2), "5")
    assert len(bars5) == 78
    assert bars5[-1]["timestamp"] == ny_ms(2026, 12, 18, 15, 55)
    with pytest.raises(ValueError):
        aggregate_minutes(minutes, "7")


def test_trading_days_helpers_skip_holidays_and_weekends() -> None:
    """交易日列表跳过周末与节假日。"""
    days = trading_days_between(date(2026, 11, 25), date(2026, 11, 30))
    assert days == [date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)]
    last_two = trading_days_ending_on(date(2026, 12, 20), 2)
    assert last_two == [date(2026, 12, 17), date(2026, 12, 18)]


def test_calendar_buckets_normalize_to_new_york_midnight() -> None:
    """日线取纽约零点；周线从周一起算；月线从自然月 1 日起算。"""
    assert calendar_period_bounds(date(2026, 12, 18), "D") == (date(2026, 12, 18), date(2026, 12, 19))
    assert calendar_period_bounds(date(2026, 12, 18), "W") == (date(2026, 12, 14), date(2026, 12, 21))
    assert calendar_period_bounds(date(2026, 12, 18), "M") == (date(2026, 12, 1), date(2027, 1, 1))
    daily = period_bucket(ny_ms(2026, 12, 18, 9, 30), "D")
    assert daily is not None and daily.start_ms == ny_ms(2026, 12, 18, 0, 0) and daily.end_ms == ny_ms(2026, 12, 19, 0, 0)
    weekly = period_bucket(ny_ms(2026, 12, 18, 15, 59), "W")
    assert weekly is not None and weekly.start_ms == ny_ms(2026, 12, 14, 0, 0) and weekly.end_ms == ny_ms(2026, 12, 21, 0, 0)
    monthly = period_bucket(ny_ms(2026, 12, 18, 9, 30), "M")
    assert monthly is not None and monthly.start_ms == ny_ms(2026, 12, 1, 0, 0) and monthly.end_ms == ny_ms(2027, 1, 1, 0, 0)
    # 非交易时段与非交易日不归属日历桶。
    assert period_bucket(ny_ms(2026, 12, 18, 16, 0), "D") is None
    assert period_bucket(ny_ms(2026, 12, 19, 10, 0), "D") is None


def test_minutes_and_daily_bars_aggregate_to_calendar_periods() -> None:
    """分钟线可聚合成日线；日线可聚合成周线与月线，时间戳取桶起点。"""
    days = [date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 18), date(2026, 12, 21)]
    minutes = [bar for day in days for bar in regular_minute_bars(day)]
    daily_from_minutes = aggregate_minutes(minutes, "D")
    assert [bar["timestamp"] for bar in daily_from_minutes] == [ny_ms(2026, 12, 14, 0, 0), ny_ms(2026, 12, 15, 0, 0), ny_ms(2026, 12, 18, 0, 0), ny_ms(2026, 12, 21, 0, 0)]
    assert daily_from_minutes[0]["open"] == 100.0 and daily_from_minutes[0]["close"] == 103.91
    weekly = aggregate_daily(daily_from_minutes, "W")
    assert [bar["timestamp"] for bar in weekly] == [ny_ms(2026, 12, 14, 0, 0), ny_ms(2026, 12, 21, 0, 0)]
    assert weekly[0]["open"] == 100.0 and weekly[0]["close"] == 103.91
    assert weekly[0]["volume"] == sum(bar["volume"] for bar in daily_from_minutes[:3])
    monthly = aggregate_daily(daily_from_minutes, "M")
    assert len(monthly) == 1 and monthly[0]["timestamp"] == ny_ms(2026, 12, 1, 0, 0)
    assert monthly[0]["volume"] == sum(bar["volume"] for bar in daily_from_minutes)
