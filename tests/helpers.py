"""测试公共构造：Settings、东八区无关的纽约时间戳与合成 Massive 数据。"""
from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from usstock.config import Settings, SymbolSpec
from usstock.market import aggregate_minutes, is_trading_day, to_utc_ms

NY = ZoneInfo("America/New_York")
DEFAULT_SYMBOLS = (
    SymbolSpec("AAPL", "Apple Inc.", "stock"),
    SymbolSpec("MSFT", "Microsoft Corp.", "stock"),
    SymbolSpec("SPY", "SPDR S&P 500 ETF Trust", "etf"),
)


def ny_ms(year: int, month: int, day: int, hour: int, minute: int, second: int = 0, micro: int = 0) -> int:
    """纽约本地墙钟 → UTC 毫秒。"""
    value = datetime(year, month, day, hour, minute, second, micro, tzinfo=NY)
    return int(value.astimezone(timezone.utc).timestamp() * 1000)


def make_settings(tmp_path: Path, **overrides) -> Settings:
    """测试用 Settings：默认两个假 Key、高限流、区县隔离可覆盖。"""
    defaults = dict(
        data_root=tmp_path,
        symbols=DEFAULT_SYMBOLS,
        massive_api_key="massive-test-key",
        finnhub_api_key="finnhub-test-key",
        massive_requests_per_minute=1000,
        massive_chunk_days=36,
        timeout_s=5.0,
        proxy_environment={},
    )
    defaults.update(overrides)
    return Settings(**defaults)


def regular_minute_bars(day: date, base_price: float = 100.0) -> list[dict]:
    """生成某交易日 09:30–15:59 的 390 根可预测 1 分钟线。"""
    if not is_trading_day(day):
        return []
    bars: list[dict] = []
    for index in range(390):
        timestamp = to_utc_ms(day, 570 + index)
        open_p = base_price + index * 0.01
        close_p = open_p + 0.02
        high = close_p + 0.03
        low = open_p - 0.04
        bars.append(
            {
                "timestamp": timestamp,
                "open": round(open_p, 4),
                "high": round(high, 4),
                "low": round(low, 4),
                "close": round(close_p, 4),
                "volume": 100.0 + index,
            }
        )
    return bars


class FakeMassive:
    """按请求闭区间合成工作日 1 分钟线与日线，并分别记录调用次数。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str]] = []
        self.daily_calls: list[tuple[str, str, str]] = []
        self._cache: dict[date, list[dict]] = {}

    async def fetch_minutes(self, symbol: str, start_date: str, end_date: str) -> list[dict]:
        """返回区间内全部工作日的合成常规盘分钟线。"""
        self.calls.append((symbol, start_date, end_date))
        start = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)
        result: list[dict] = []
        if symbol == "UNKNOWN":
            return result
        cursor = start
        from datetime import timedelta

        while cursor <= end:
            if cursor.weekday() < 5:
                bars = self._cache.get(cursor)
                if bars is None:
                    bars = regular_minute_bars(cursor)
                    self._cache[cursor] = bars
                result.extend(bars)
            cursor += timedelta(days=1)
        # 周末等非交易日不造数据，但模拟 Massive 对交易日的返回；只保留工作日已经足够。
        return result

    async def fetch_daily(self, symbol: str, start_date: str, end_date: str) -> list[dict]:
        """返回区间内全部工作日的合成日线（纽约零点时间戳），与分钟线口径一致。"""
        self.daily_calls.append((symbol, start_date, end_date))
        start = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)
        result: list[dict] = []
        if symbol == "UNKNOWN":
            return result
        cursor = start
        from datetime import timedelta

        while cursor <= end:
            if cursor.weekday() < 5:
                daily = aggregate_minutes(regular_minute_bars(cursor), "D")
                if daily:
                    result.append(daily[0])
            cursor += timedelta(days=1)
        return result
