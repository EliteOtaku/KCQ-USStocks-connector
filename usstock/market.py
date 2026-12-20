"""美股常规盘日历、时区换算与分钟/周期聚合的纯函数层。

所有时间判断使用 America/New_York 与 NYSE 交易日历；第一版只接受常规盘
09:30–16:00（半日市 09:30–13:00），盘前、盘后、夜盘一律排除。
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

NY_TZ = ZoneInfo("America/New_York")
UTC = timezone.utc

SESSION_OPEN_MINUTE = 9 * 60 + 30
SESSION_CLOSE_MINUTE = 16 * 60
EARLY_CLOSE_MINUTE = 13 * 60
INTRADAY_PERIODS = ("1", "2", "3", "5", "15", "30", "60", "120", "240")
CALENDAR_PERIODS = ("D", "W", "M")
SUPPORTED_PERIODS = INTRADAY_PERIODS + CALENDAR_PERIODS
PERIOD_MINUTES: dict[str, int] = {period: int(period) for period in INTRADAY_PERIODS}
PAGE_LIMIT = 5000

# 2025–2027 NYSE/Nasdaq 常规休市日（周末自动休市；临时休市不在此表）。
_HOLIDAY_STRINGS = (
    # 2025
    "2025-01-01", "2025-01-20", "2025-02-17", "2025-04-18", "2025-05-26",
    "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25",
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
)
NYSE_HOLIDAYS = frozenset(date.fromisoformat(item) for item in _HOLIDAY_STRINGS)
# 提前收盘日（13:00 ET 收盘）。
EARLY_CLOSE_DAYS = frozenset(
    date.fromisoformat(item)
    for item in (
        "2025-07-03", "2025-11-28", "2025-12-24",
        "2026-11-27", "2026-12-24",
        "2027-11-26",
    )
)


@dataclass(frozen=True)
class TradingSession:
    """某个自然日对应的美股常规盘时段（分钟数，纽约本地时间）。"""

    trading_date: date
    open_minute: int
    close_minute: int
    early_close: bool


@dataclass(frozen=True)
class PeriodBucket:
    """一个周期桶的 UTC 毫秒起止与所属交易日。"""

    trading_date: date
    start_ms: int
    end_ms: int


def is_trading_day(day: date) -> bool:
    """是否 NYSE/Nasdaq 常规交易日（周一至周五且非休市日）。"""
    return day.weekday() < 5 and day not in NYSE_HOLIDAYS


def session_for_date(day: date) -> TradingSession | None:
    """返回某自然日的常规盘时段；非交易日返回 None。"""
    if not is_trading_day(day):
        return None
    early = day in EARLY_CLOSE_DAYS
    return TradingSession(
        trading_date=day,
        open_minute=SESSION_OPEN_MINUTE,
        close_minute=EARLY_CLOSE_MINUTE if early else SESSION_CLOSE_MINUTE,
        early_close=early,
    )


def local_datetime(ms: int) -> datetime:
    """UTC 毫秒 → 纽约本地 aware datetime。"""
    return datetime.fromtimestamp(ms / 1000.0, tz=UTC).astimezone(NY_TZ)


def local_date(ms: int) -> date:
    """UTC 毫秒所属的纽约定居自然日。"""
    return local_datetime(ms).date()


def local_date_str(ms: int) -> str:
    """UTC 毫秒 → 纽约自然日 YYYY-MM-DD。"""
    return local_date(ms).isoformat()


def to_utc_ms(day: date, minute_of_day: int) -> int:
    """纽约本地某日的分钟起点 → UTC 毫秒（自动处理 EST/EDT）。"""
    hour, minute = divmod(minute_of_day, 60)
    local = datetime.combine(day, time(hour, minute), tzinfo=NY_TZ)
    return int(local.astimezone(UTC).timestamp() * 1000)


def is_regular_time(ms: int) -> bool:
    """瞬时时间戳是否落在常规盘 [09:30:00, 15:59:59.999]（半日市至 13:00）。"""
    local = local_datetime(ms)
    session = session_for_date(local.date())
    if session is None:
        return False
    seconds = local.hour * 3600 + local.minute * 60 + local.second + local.microsecond / 1_000_000
    return session.open_minute * 60 <= seconds < session.close_minute * 60


def is_regular_bar_timestamp(ms: int) -> bool:
    """分钟 K 线起始时间戳是否属于常规盘（要求整分钟且落在盘内）。"""
    local = local_datetime(ms)
    if local.second != 0 or local.microsecond != 0:
        return False
    session = session_for_date(local.date())
    if session is None:
        return False
    minute = local.hour * 60 + local.minute
    return session.open_minute <= minute < session.close_minute


def active_live_trading_date(now_ms: int) -> date | None:
    """当前纽约自然日若是交易日则返回该日，否则 None（休市日无实时归属）。"""
    day = local_date(now_ms)
    return day if is_trading_day(day) else None


def trading_days_between(start: date, end: date) -> list[date]:
    """[start, end] 闭区间内的交易日列表（升序）。"""
    if start > end:
        return []
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1) if is_trading_day(start + timedelta(days=offset))]


def trading_days_ending_on(end: date, count: int) -> list[date]:
    """从 end（含）往前取至多 count 个交易日，返回升序列表。"""
    if count <= 0:
        return []
    result: list[date] = []
    cursor = end
    # 2 年内最多约 730 个自然日；多留一点余量避免死循环。
    for _ in range(max(1, count) * 2 + 30):
        if is_trading_day(cursor):
            result.append(cursor)
            if len(result) >= count:
                break
        cursor -= timedelta(days=1)
    result.reverse()
    return result


def previous_trading_day(day: date) -> date:
    """day 之前最近的交易日（不含 day）。"""
    cursor = day - timedelta(days=1)
    while not is_trading_day(cursor):
        cursor -= timedelta(days=1)
    return cursor


def earliest_history_date(today: date) -> date:
    """Massive Basic 近 2 年历史的可回溯下界（按自然日粗估，早于该日不请求）。"""
    return today - timedelta(days=730)


def expected_bars_per_day(period: str) -> int:
    """常规盘 390 分钟内按 period 切桶的每日预期根数（最后一段可不足周期）。"""
    minutes = PERIOD_MINUTES[period]
    return math.ceil(390 / minutes)


def calendar_period_bounds(day: date, period: str) -> tuple[date, date]:
    """返回日/周/月桶的起止自然日（右开）；周以周一起算，月以自然月 1 日起算。"""
    if period == "D":
        return day, day + timedelta(days=1)
    if period == "W":
        start = day - timedelta(days=day.weekday())
        return start, start + timedelta(days=7)
    if period == "M":
        start = day.replace(day=1)
        if start.month == 12:
            return start, date(start.year + 1, 1, 1)
        return start, date(start.year, start.month + 1, 1)
    raise ValueError(f"不是日历周期：{period}")


def period_bucket(ms: int, period: str) -> PeriodBucket | None:
    """把常规盘分钟时间戳归入周期桶；分钟周期以 09:30 ET 为锚，日/周/月取纽约自然边界。"""
    if period not in SUPPORTED_PERIODS:
        raise ValueError(f"不支持的周期：{period}")
    local = local_datetime(ms)
    session = session_for_date(local.date())
    if session is None:
        return None
    minute = local.hour * 60 + local.minute
    if minute < session.open_minute or minute >= session.close_minute:
        return None
    if period in PERIOD_MINUTES:
        p = PERIOD_MINUTES[period]
        start_minute = session.open_minute + ((minute - session.open_minute) // p) * p
        end_minute = min(start_minute + p, session.close_minute)
        return PeriodBucket(
            trading_date=local.date(),
            start_ms=to_utc_ms(local.date(), start_minute),
            end_ms=to_utc_ms(local.date(), end_minute),
        )
    start_day, end_day = calendar_period_bounds(local.date(), period)
    return PeriodBucket(
        trading_date=local.date(),
        start_ms=to_utc_ms(start_day, 0),
        end_ms=to_utc_ms(end_day, 0),
    )


def aggregate_minutes(minute_bars: list[dict], period: str) -> list[dict]:
    """把常规盘 1 分钟 K 线聚合为分钟/日/周/月周期；分钟周期按日、按 09:30 锚，日以上按纽约日历边界。"""
    if period not in SUPPORTED_PERIODS:
        raise ValueError(f"不支持的周期：{period}")
    if period == "1":
        return [dict(bar) for bar in sorted(minute_bars, key=lambda item: item["timestamp"])]
    buckets: dict[int, dict] = {}
    for bar in sorted(minute_bars, key=lambda item: item["timestamp"]):
        timestamp = int(bar["timestamp"])
        bucket = period_bucket(timestamp, period)
        if bucket is None:
            continue
        existing = buckets.get(bucket.start_ms)
        volume = float(bar.get("volume") or 0.0)
        if existing is None:
            buckets[bucket.start_ms] = {
                "timestamp": bucket.start_ms,
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "volume": volume,
            }
        else:
            existing["high"] = max(existing["high"], float(bar["high"]))
            existing["low"] = min(existing["low"], float(bar["low"]))
            existing["close"] = float(bar["close"])
            existing["volume"] += volume
    return [buckets[timestamp] for timestamp in sorted(buckets)]


def aggregate_daily(daily_bars: list[dict], period: str) -> list[dict]:
    """把纽约零点的日线聚合为日/周/月线；周按周一起算，月按自然月 1 日起算。"""
    if period not in CALENDAR_PERIODS:
        raise ValueError(f"不是日历周期：{period}")
    if period == "D":
        return [dict(bar) for bar in sorted(daily_bars, key=lambda item: item["timestamp"])]
    buckets: dict[int, dict] = {}
    for bar in sorted(daily_bars, key=lambda item: item["timestamp"]):
        timestamp = int(bar["timestamp"])
        start_day, _ = calendar_period_bounds(local_date(timestamp), period)
        start_ms = to_utc_ms(start_day, 0)
        existing = buckets.get(start_ms)
        volume = float(bar.get("volume") or 0.0)
        if existing is None:
            buckets[start_ms] = {
                "timestamp": start_ms,
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "volume": volume,
            }
        else:
            existing["high"] = max(existing["high"], float(bar["high"]))
            existing["low"] = min(existing["low"], float(bar["low"]))
            existing["close"] = float(bar["close"])
            existing["volume"] += volume
    return [buckets[timestamp] for timestamp in sorted(buckets)]
