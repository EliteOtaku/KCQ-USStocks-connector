"""实时逐笔聚合：把 Finnhub 常规盘成交聚合成 1 分钟 K 线并封口。

规则：只接受常规盘时间、价格/成交量合法且不带 Form T/U 等非定价条件码的成交；
每根分钟线在分钟结束后等待 late_grace_ms 再封口，已封口分钟不再修改，迟到成交丢弃并计数。
没有成交的分钟不生成 K 线。
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Callable, Iterable

from .market import aggregate_minutes, is_regular_time, period_bucket

# 不参与常规盘 OHLC 定价的条件码：Form T 延时/盘外、U 盘外乱序、I 零股、W 均价、P 前参考价、37 零股。
# 夜间/盘外成交同时会被常规盘时间窗过滤；数字条件码只屏蔽已确认的 37，避免误伤 Finnhub 旧式数字组合。
BLOCKED_CONDITIONS = frozenset({"T", "U", "I", "W", "P", "37"})
MINUTE_MS = 60_000


@dataclass(frozen=True)
class Trade:
    """Finnhub 一笔逐笔成交。"""

    symbol: str
    price: float
    volume: float
    timestamp: int
    conditions: tuple[str, ...] = ()


def is_publishable_trade(trade: Trade) -> bool:
    """价格/成交量/时间戳合法且不含屏蔽条件码。"""
    if not (math.isfinite(trade.price) and trade.price > 0):
        return False
    if not (math.isfinite(trade.volume) and trade.volume > 0):
        return False
    if not (math.isfinite(trade.timestamp) and trade.timestamp > 0):
        return False
    for code in trade.conditions:
        if str(code).strip().upper() in BLOCKED_CONDITIONS:
            return False
    return True


def list_trade_bar(open_p: float, high: float, low: float, close_p: float, volume: float, timestamp: int) -> dict:
    """构造协议 Bar 字典（UTC 毫秒起始时间）。"""
    return {
        "timestamp": int(timestamp),
        "open": float(open_p),
        "high": float(high),
        "low": float(low),
        "close": float(close_p),
        "volume": float(volume),
    }


class MinuteAggregator:
    """维护当天未封口与已封口 1 分钟线的内存聚合器。"""

    def __init__(
        self,
        *,
        late_grace_ms: int = 2000,
        on_update: Callable[[str, dict], None] | None = None,
        on_closed: Callable[[str, dict], None] | None = None,
    ) -> None:
        self.late_grace_ms = late_grace_ms
        self._on_update = on_update
        self._on_closed = on_closed
        # key=(symbol, minute_start_ms)；value 为当前未封口的 1 分钟 OHLCV。
        self.open_buckets: dict[tuple[str, int], dict] = {}
        # symbol → {minute_start_ms: 已封口 1 分钟 bar}；仅保当前交易日的实时已封口数据。
        self.closed_by_symbol: dict[str, dict[int, dict]] = {}
        self.accepted_trades = 0
        self.rejected_trades = 0
        self.late_trades = 0

    def reset(self, by_symbol: dict[str, list[dict]] | None = None) -> None:
        """清空未封口与已封口内存态，并按给定已落盘分钟恢复（重启恢复/跨日切换）。"""
        self.open_buckets.clear()
        self.closed_by_symbol = {
            symbol: {int(bar["timestamp"]): dict(bar) for bar in bars}
            for symbol, bars in (by_symbol or {}).items()
        }

    def ingest(self, trades: Iterable[Trade], now_ms: int) -> None:
        """按当前墙钟先封口到期分钟，再逐笔接收成交并更新当前分钟。"""
        self.seal(now_ms)
        for trade in trades:
            if not is_publishable_trade(trade) or not is_regular_time(trade.timestamp):
                self.rejected_trades += 1
                continue
            symbol = trade.symbol.strip().upper()
            minute_start = (int(trade.timestamp) // MINUTE_MS) * MINUTE_MS
            key = (symbol, minute_start)
            bucket = self.open_buckets.get(key)
            if bucket is None:
                if minute_start + MINUTE_MS + self.late_grace_ms <= now_ms:
                    # 该分钟已过封口时点且不在未封口表：迟到成交丢弃，由次日 Massive 历史覆盖。
                    self.late_trades += 1
                    continue
                bucket = list_trade_bar(trade.price, trade.price, trade.price, trade.price, trade.volume, minute_start)
                self.open_buckets[key] = bucket
            else:
                bucket["high"] = max(bucket["high"], float(trade.price))
                bucket["low"] = min(bucket["low"], float(trade.price))
                bucket["close"] = float(trade.price)
                bucket["volume"] += float(trade.volume)
            self.accepted_trades += 1
            if self._on_update is not None:
                self._on_update(symbol, dict(bucket))

    def seal(self, now_ms: int) -> list[tuple[str, dict]]:
        """封口所有已过迟到窗口的分钟线，移入 closed 并触发 on_closed 回调。"""
        due_keys = [
            key
            for key in self.open_buckets
            if key[1] + MINUTE_MS + self.late_grace_ms <= now_ms
        ]
        due_keys.sort(key=lambda item: (item[1], item[0]))
        closed: list[tuple[str, dict]] = []
        for key in due_keys:
            bucket = self.open_buckets.pop(key)
            symbol, minute_start = key
            final_bar = dict(bucket)
            self.closed_by_symbol.setdefault(symbol, {})[minute_start] = final_bar
            closed.append((symbol, final_bar))
            if self._on_closed is not None:
                self._on_closed(symbol, final_bar)
        return closed

    def period_bar(self, symbol: str, period: str, bucket_start_ms: int, *, include_open: bool = True) -> dict | None:
        """按 09:30 锚合成指定周期的某一桶；包含已封口分钟与（可选）当前未封口分钟。"""
        minutes: list[dict] = []
        for timestamp, bar in self.closed_by_symbol.get(symbol, {}).items():
            bucket = period_bucket(timestamp, period)
            if bucket is not None and bucket.start_ms == bucket_start_ms:
                minutes.append(bar)
        if include_open:
            for (open_symbol, timestamp), bar in self.open_buckets.items():
                if open_symbol != symbol:
                    continue
                bucket = period_bucket(timestamp, period)
                if bucket is not None and bucket.start_ms == bucket_start_ms:
                    minutes.append(bar)
        if not minutes:
            return None
        aggregated = aggregate_minutes(minutes, period)
        return aggregated[0] if aggregated else None

    def latest_open_bar(self, symbol: str) -> dict | None:
        """返回该品种当前最新的未封口 1 分钟线。"""
        timestamps = [timestamp for (sym, timestamp) in self.open_buckets if sym == symbol]
        if not timestamps:
            return None
        return self.open_buckets[(symbol, max(timestamps))]
