"""本地持久化：SQLite 保存历史分钟缓存、历史日线缓存、当天实时已封口分钟与 Massive 抓取区间。

实时与历史分表存储，查询层按交易日分别取，避免同一天混入两个来源。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

from .market import local_date_str


def _bar_from_row(row: tuple) -> dict:
    """SQLite 行 → 协议 K 线字典。"""
    return {
        "timestamp": int(row[0]),
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[5]),
    }


class MarketStore:
    """SQLite 存储封装；所有写操作加锁，支持在事件循环中直接调用。"""

    def __init__(self, data_root: Path) -> None:
        self.data_root = data_root
        data_root.mkdir(parents=True, exist_ok=True)
        self.path = data_root / "market.sqlite3"
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._create_schema()

    def _create_schema(self) -> None:
        """建立历史、实时与抓取区间三张表（幂等）。"""
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS history_minute_bars (
                    symbol TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                    volume REAL NOT NULL,
                    trading_date TEXT NOT NULL,
                    PRIMARY KEY (symbol, timestamp)
                );
                CREATE INDEX IF NOT EXISTS idx_history_symbol_date
                    ON history_minute_bars (symbol, trading_date);
                CREATE TABLE IF NOT EXISTS live_minute_bars (
                    symbol TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                    volume REAL NOT NULL,
                    trading_date TEXT NOT NULL,
                    PRIMARY KEY (symbol, timestamp)
                );
                CREATE INDEX IF NOT EXISTS idx_live_symbol_date
                    ON live_minute_bars (symbol, trading_date);
                CREATE TABLE IF NOT EXISTS history_fetches (
                    symbol TEXT NOT NULL,
                    start_date TEXT NOT NULL,
                    end_date TEXT NOT NULL,
                    fetched_at INTEGER NOT NULL,
                    PRIMARY KEY (symbol, start_date, end_date)
                );
                CREATE TABLE IF NOT EXISTS history_daily_bars (
                    symbol TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                    volume REAL NOT NULL,
                    trading_date TEXT NOT NULL,
                    PRIMARY KEY (symbol, trading_date)
                );
                CREATE INDEX IF NOT EXISTS idx_history_daily_symbol_ts
                    ON history_daily_bars (symbol, timestamp);
                CREATE TABLE IF NOT EXISTS history_daily_fetches (
                    symbol TEXT PRIMARY KEY,
                    end_date TEXT NOT NULL,
                    fetched_at INTEGER NOT NULL
                );
                """
            )
            self._conn.commit()

    def close(self) -> None:
        """关闭 SQLite 连接。"""
        with self._lock:
            self._conn.close()

    def upsert_history_minutes(self, symbol: str, bars: list[dict]) -> None:
        """批量写入 Massive 历史常规盘分钟线（按 symbol+timestamp 幂等覆盖）。"""
        if not bars:
            return
        rows = [
            (
                symbol, int(bar["timestamp"]), float(bar["open"]), float(bar["high"]),
                float(bar["low"]), float(bar["close"]), float(bar.get("volume") or 0.0),
                local_date_str(int(bar["timestamp"])),
            )
            for bar in bars
        ]
        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO history_minute_bars "
                "(symbol, timestamp, open, high, low, close, volume, trading_date) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            self._conn.commit()

    def upsert_live_minute(self, symbol: str, bar: dict, trading_date: str) -> None:
        """写入当天已封口的 Finnhub 自聚合 1 分钟线。"""
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO live_minute_bars "
                "(symbol, timestamp, open, high, low, close, volume, trading_date) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    symbol, int(bar["timestamp"]), float(bar["open"]), float(bar["high"]),
                    float(bar["low"]), float(bar["close"]), float(bar.get("volume") or 0.0),
                    trading_date,
                ),
            )
            self._conn.commit()

    def upsert_daily_bars(self, symbol: str, bars: list[dict]) -> None:
        """批量写入 Massive 历史日线（按 symbol+trading_date 幂等覆盖）。"""
        if not bars:
            return
        rows = [
            (
                symbol, int(bar["timestamp"]), float(bar["open"]), float(bar["high"]),
                float(bar["low"]), float(bar["close"]), float(bar.get("volume") or 0.0),
                local_date_str(int(bar["timestamp"])),
            )
            for bar in bars
        ]
        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO history_daily_bars "
                "(symbol, timestamp, open, high, low, close, volume, trading_date) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            self._conn.commit()

    def read_history(self, symbol: str, start_ts: int, end_ts: int) -> list[dict]:
        """读取 [start_ts, end_ts) 历史分钟线，升序返回。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT timestamp, open, high, low, close, volume FROM history_minute_bars "
                "WHERE symbol = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp ASC",
                (symbol, start_ts, end_ts),
            )
            rows = cursor.fetchall()
        return [_bar_from_row(row) for row in rows]

    def read_daily(self, symbol: str, start_ts: int, end_ts: int) -> list[dict]:
        """读取 [start_ts, end_ts) 历史日线，升序返回。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT timestamp, open, high, low, close, volume FROM history_daily_bars "
                "WHERE symbol = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp ASC",
                (symbol, start_ts, end_ts),
            )
            rows = cursor.fetchall()
        return [_bar_from_row(row) for row in rows]

    def read_live(self, symbol: str, trading_date: str, start_ts: int, end_ts: int) -> list[dict]:
        """读取某交易日 [start_ts, end_ts) 的已封口实时分钟线，升序返回。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT timestamp, open, high, low, close, volume FROM live_minute_bars "
                "WHERE symbol = ? AND trading_date = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp ASC",
                (symbol, trading_date, start_ts, end_ts),
            )
            rows = cursor.fetchall()
        return [_bar_from_row(row) for row in rows]

    def load_live_for_date(self, trading_date: str) -> dict[str, list[dict]]:
        """读取某交易日全部已封口实时分钟，供连接器重启后恢复内存态。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT symbol, timestamp, open, high, low, close, volume FROM live_minute_bars "
                "WHERE trading_date = ? ORDER BY symbol, timestamp ASC",
                (trading_date,),
            )
            rows = cursor.fetchall()
        result: dict[str, list[dict]] = {}
        for row in rows:
            result.setdefault(str(row[0]), []).append(_bar_from_row(row[1:]))
        return result

    def record_fetch(self, symbol: str, start_date: str, end_date: str) -> None:
        """记录一次成功的 Massive 抓取日期区间（ISO 日期，闭区间）。"""
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO history_fetches (symbol, start_date, end_date, fetched_at) VALUES (?, ?, ?, ?)",
                (symbol, start_date, end_date, int(time.time() * 1000)),
            )
            self._conn.commit()

    def daily_fetched_end(self, symbol: str) -> str | None:
        """返回某品种 Massive 日线最近一次成功抓取的截止日期。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT end_date FROM history_daily_fetches WHERE symbol = ?",
                (symbol,),
            )
            row = cursor.fetchone()
        return str(row[0]) if row is not None else None

    def record_daily_fetch(self, symbol: str, end_date: str) -> None:
        """记录某品种 Massive 日线已成功抓取到 end_date（ISO 日期，含当日）。"""
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO history_daily_fetches (symbol, end_date, fetched_at) VALUES (?, ?, ?)",
                (symbol, end_date, int(time.time() * 1000)),
            )
            self._conn.commit()

    def chunks_for_symbol(self, symbol: str) -> list[tuple[str, str]]:
        """返回某品种已抓取的历史日期区间列表。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT start_date, end_date FROM history_fetches WHERE symbol = ? ORDER BY start_date ASC",
                (symbol,),
            )
            rows = cursor.fetchall()
        return [(str(row[0]), str(row[1])) for row in rows]

    def is_range_fetched(self, symbol: str, start_date: str, end_date: str) -> bool:
        """判断已有抓取区间是否完全覆盖 [start_date, end_date] 闭区间。"""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT 1 FROM history_fetches WHERE symbol = ? AND start_date <= ? AND end_date >= ? LIMIT 1",
                (symbol, start_date, end_date),
            )
            return cursor.fetchone() is not None
