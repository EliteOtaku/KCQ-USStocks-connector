"""行情运行时：装配上游、缓存、实时聚合、周期聚合与 SSE 订阅分发。

同一个运行时实例持有连接器全部可变状态（SQLite、网络配置、实时连接、订阅者），
HTTP 路由只做协议校验与信封封装。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, AsyncIterator, Callable

from .aggregator import MinuteAggregator, Trade
from .config import SOURCE_ID, Settings, SymbolSpec
from .errors import (
    INVALID_REQUEST,
    INSTRUMENT_NOT_FOUND,
    MarketDataError,
    UNSUPPORTED_CAPABILITY,
    UPSTREAM_UNAVAILABLE,
)
from .finnhub import FinnhubLive, parse_finnhub_message
from .market import (
    CALENDAR_PERIODS,
    PAGE_LIMIT,
    SUPPORTED_PERIODS,
    active_live_trading_date,
    aggregate_daily,
    aggregate_minutes,
    earliest_history_date,
    expected_bars_per_day,
    is_trading_day,
    local_date,
    local_date_str,
    period_bucket,
    session_for_date,
    to_utc_ms,
    trading_days_between,
    trading_days_ending_on,
)
from .massive import MassiveClient
from .network import NetworkManager
from kcq_protocol.protocol_models import (
    BarsData,
    BarsRequest,
    InstrumentDescriptor,
    InstrumentSearchData,
    InstrumentSearchRequest,
    MarketDataStatus,
    MarketModel,
    ProbeData,
    ProtocolVersion,
    SourceCapabilities,
    TradingCalendarData,
    TradingCalendarRequest,
)
from .storage import MarketStore

logger = logging.getLogger(__name__)
PROTOCOL_VERSION = "2"

MARKET_MODEL = MarketModel.model_validate(
    {
        "id": "US",
        "timeZone": "America/New_York",
        "dayBoundary": {"time": "00:00", "zone": "America/New_York"},
        "sessions": [{"open": 570, "close": 960}],
        "slotMinutes": 1,
        "defaultAggregation": "original",
        "supportedAggregations": ["original"],
        "pageLimit": PAGE_LIMIT,
        "tradingDays": [1, 2, 3, 4, 5],
    }
)

SOURCE_CAPABILITIES = SourceCapabilities.model_validate(
    {
        "instrumentTypes": ["stock", "etf"],
        "aggregations": ["original"],
        "capabilities": {
            "bars": {
                "periods": list(SUPPORTED_PERIODS),
                "adjustments": ["none"],
                "maxBarsPerRequest": PAGE_LIMIT,
            },
            "tradingCalendar": True,
        },
    }
)


def instrument_descriptor(spec: SymbolSpec) -> dict:
    """把配置中的美股/ETF 转成协议 InstrumentDescriptor。"""
    return InstrumentDescriptor.model_validate(
        {
            "id": spec.instrument_id,
            "sourceId": SOURCE_ID,
            "symbol": spec.symbol,
            "name": spec.name,
            "instrumentType": spec.instrument_type,
            "exchange": "US",
            "marketModelId": "US",
            "currency": "USD",
            "volumeUnit": "share",
            "providerRef": {"symbol": spec.symbol},
            "capabilities": {
                "bars": {
                    "periods": list(SUPPORTED_PERIODS),
                    "adjustments": ["none"],
                    "maxBarsPerRequest": PAGE_LIMIT,
                },
                "tradingCalendar": True,
            },
        }
    ).model_dump(mode="json", by_alias=True, exclude_unset=True)


@dataclass(eq=False)
class StreamSubscriber:
    """一条 SSE 订阅：订阅的品种、周期、待发帧队列与连接内序号。"""

    instrument_ids: list[str]
    symbols: dict[str, str]  # symbol → instrumentId
    period: str
    queue: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    seq: int = 0
    closed_buckets: set[tuple[str, int]] = field(default_factory=set)


class MarketDataRuntime:
    """连接器运行时：历史按需回填、当天逐笔聚合、SSE 分发与网络热更新。"""

    def __init__(
        self,
        settings: Settings,
        *,
        network: NetworkManager | None = None,
        store: MarketStore | None = None,
        massive: MassiveClient | None = None,
        clock: Callable[[], int] | None = None,
        enable_finnhub: bool = True,
        run_tick_loop: bool = True,
    ) -> None:
        self.settings = settings
        self.network = network or NetworkManager(settings.data_root, environ=settings.proxy_environment)
        self.store = store or MarketStore(settings.data_root)
        self.massive = massive or MassiveClient(settings, self.network)
        self._clock = clock or (lambda: int(time.time() * 1000))
        self.aggregator = MinuteAggregator(
            late_grace_ms=settings.late_grace_ms,
            on_update=self._on_minute_update,
            on_closed=self._on_minute_closed,
        )
        self._live_status = "no-data"
        self._live_error: str | None = None
        self._live_date: date | None = None
        self._subscribers: set[StreamSubscriber] = set()
        self._history_locks: dict[str, asyncio.Lock] = {}
        self._daily_history_locks: dict[str, asyncio.Lock] = {}
        self._tick_task: asyncio.Task[None] | None = None
        self._run_tick_loop = run_tick_loop
        self._enable_finnhub = enable_finnhub
        self.finnhub: FinnhubLive | None = None
        if enable_finnhub:
            self.finnhub = FinnhubLive(settings, self.network, self._ingest_trades, self._on_live_status)

    @property
    def live_status(self) -> tuple[str, str | None]:
        """实时连接状态（live/connecting/upstream-error/no-data）及最近错误。"""
        return self._live_status, self._live_error

    def _on_live_status(self, status: str, error: str | None) -> None:
        """记录 Finnhub 连接状态，供 probe 展示。"""
        self._live_status = status
        self._live_error = error

    async def start(self) -> None:
        """启动运行时：恢复当天实时分钟、建立 Finnhub 连接与定时封口循环。"""
        now_ms = self._clock()
        self._live_date = active_live_trading_date(now_ms)
        if self._live_date is not None:
            by_symbol = self.store.load_live_for_date(self._live_date.isoformat())
            self.aggregator.reset(by_symbol)
        else:
            self.aggregator.reset({})
        if self.finnhub is not None:
            await self.finnhub.start()
        if self._run_tick_loop and self._tick_task is None:
            self._tick_task = asyncio.create_task(self._tick_loop(), name="usstock-tick")

    async def stop(self) -> None:
        """停止定时循环与 Finnhub 连接并关闭 SQLite。"""
        if self._tick_task is not None:
            self._tick_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._tick_task
            self._tick_task = None
        if self.finnhub is not None:
            await self.finnhub.stop()
        self.store.close()

    async def on_network_changed(self) -> None:
        """网络控制面 PUT 成功后热应用：重建 Finnhub WS；Massive 每次请求动态解析代理。"""
        if self.finnhub is not None:
            await self.finnhub.restart()

    async def _tick_loop(self) -> None:
        """每 100ms 检查一次分钟/周期封口与实时交易日切换。"""
        while True:
            await asyncio.sleep(0.1)
            try:
                self.tick()
            except Exception:
                logger.exception("定时封口失败")

    def tick(self, now_ms: int | None = None) -> None:
        """按当前墙钟封口到期分钟、关闭到期周期并处理跨日内存切换。"""
        now = self._clock() if now_ms is None else now_ms
        self.aggregator.seal(now)
        self._flush_boundaries(now)
        self._maybe_roll_live_date(now)

    def _maybe_roll_live_date(self, now_ms: int) -> None:
        """纽约自然日进入新交易日/休市时，切换实时内存态并加载对应已落盘分钟。"""
        active = active_live_trading_date(now_ms)
        if active == self._live_date:
            return
        self.aggregator.seal(now_ms)
        self._live_date = active
        by_symbol = self.store.load_live_for_date(active.isoformat()) if active is not None else {}
        self.aggregator.reset(by_symbol)

    def _on_minute_update(self, symbol: str, bar: dict) -> None:
        """未封口 1 分钟变化 → 为每条 SSE 订阅发布对应周期的 forming 帧。"""
        if not self._subscribers:
            return
        for subscriber in list(self._subscribers):
            instrument_id = subscriber.symbols.get(symbol)
            if instrument_id is None:
                continue
            bucket = period_bucket(bar["timestamp"], subscriber.period)
            if bucket is None:
                continue
            period_bar = self.aggregator.period_bar(symbol, subscriber.period, bucket.start_ms, include_open=True)
            if period_bar is None:
                continue
            subscriber.queue.put_nowait(
                {"instrumentId": instrument_id, "state": "forming", "bar": period_bar}
            )

    def _on_minute_closed(self, symbol: str, bar: dict) -> None:
        """1 分钟封口：落盘到实时表，并按周期是否结束发布 forming/closed 帧。"""
        timestamp = int(bar["timestamp"])
        trading_date = local_date_str(timestamp)
        self.store.upsert_live_minute(symbol, bar, trading_date)
        if not self._subscribers:
            return
        minute_end = timestamp + 60_000
        for subscriber in list(self._subscribers):
            instrument_id = subscriber.symbols.get(symbol)
            if instrument_id is None:
                continue
            bucket = period_bucket(timestamp, subscriber.period)
            if bucket is None:
                continue
            period_bar = self.aggregator.period_bar(
                symbol, subscriber.period, bucket.start_ms, include_open=True
            )
            if period_bar is None:
                continue
            is_closed = minute_end >= bucket.end_ms
            if is_closed:
                subscriber.closed_buckets.add((symbol, bucket.start_ms))
            subscriber.queue.put_nowait(
                {
                    "instrumentId": instrument_id,
                    "state": "closed" if is_closed else "forming",
                    "bar": period_bar,
                }
            )

    def _flush_boundaries(self, now_ms: int) -> None:
        """周期最后一分钟无成交时，由定时器在封口窗口后补发 closed 帧。"""
        if not self._subscribers:
            return
        for subscriber in list(self._subscribers):
            for symbol, instrument_id in subscriber.symbols.items():
                closed_map = self.aggregator.closed_by_symbol.get(symbol, {})
                open_timestamps = [ts for (sym, ts) in self.aggregator.open_buckets if sym == symbol]
                timestamps = list(closed_map) + open_timestamps
                if not timestamps:
                    continue
                latest_ts = max(timestamps)
                bucket = period_bucket(latest_ts, subscriber.period)
                if bucket is None:
                    continue
                key = (symbol, bucket.start_ms)
                if key in subscriber.closed_buckets:
                    continue
                if now_ms < bucket.end_ms + self.aggregator.late_grace_ms:
                    continue
                period_bar = self.aggregator.period_bar(
                    symbol, subscriber.period, bucket.start_ms, include_open=True
                )
                if period_bar is None:
                    continue
                subscriber.closed_buckets.add(key)
                subscriber.queue.put_nowait(
                    {"instrumentId": instrument_id, "state": "closed", "bar": period_bar}
                )

    def _ingest_trades(self, trades: list[Trade]) -> None:
        """把 Finnhub 解析出的成交送入聚合器（可被测试直接调用）。"""
        self.aggregator.ingest(trades, self._clock())

    def ingest_raw_messages(self, messages: list[str | bytes | dict[str, Any]]) -> None:
        """解析原始 Finnhub 消息并送入聚合器，供离线测试与回放使用。"""
        trades: list[Trade] = []
        for message in messages:
            trades.extend(parse_finnhub_message(message))
        if trades:
            self._ingest_trades(trades)

    def parse_instrument_id(self, instrument_id: str) -> SymbolSpec:
        """校验 instrumentId 并返回配置中的品种；未知品种抛 INSTRUMENT_NOT_FOUND。"""
        spec = self.settings.by_instrument_id(instrument_id)
        if spec is None:
            raise MarketDataError(INSTRUMENT_NOT_FOUND, f"未在当前数据源自选清单中找到品种：{instrument_id}")
        return spec

    def search_instruments(self, request: InstrumentSearchRequest) -> dict:
        """只在自选清单内按代码/名称子串检索，不做全市场搜索。"""
        keyword = request.keyword.strip().lower()
        wanted_types = {item.value for item in request.instrumentTypes} if request.instrumentTypes else None
        items: list[dict] = []
        for spec in self.settings.symbols:
            if wanted_types is not None and spec.instrument_type not in wanted_types:
                continue
            if keyword and keyword not in spec.symbol.lower() and keyword not in spec.name.lower():
                continue
            items.append(instrument_descriptor(spec))
            if len(items) >= request.limit:
                break
        return InstrumentSearchData.model_validate({"items": items}).model_dump(
            mode="json", by_alias=True, exclude_unset=True
        )

    def probe_payload(self) -> dict:
        """按当前密钥与实时连接状态生成 ProbeData。"""
        missing: list[str] = []
        if not self.settings.has_massive_key:
            missing.append("MASSIVE_API_KEY")
        if not self.settings.has_finnhub_key:
            missing.append("FINNHUB_API_KEY")
        status = MarketDataStatus.online
        message: str | None = None
        if missing:
            status = MarketDataStatus.degraded
            message = "未配置环境变量：" + "、".join(missing)
        elif self._live_status == "upstream-error":
            status = MarketDataStatus.degraded
            message = f"Finnhub 实时连接异常：{self._live_error or '未知错误'}"
        payload: dict[str, Any] = {
            "protocolVersion": ProtocolVersion.field_2,
            "status": status,
            "checkedAt": self._clock(),
            "marketModels": [MARKET_MODEL],
            "capabilities": SOURCE_CAPABILITIES,
        }
        if message is not None:
            payload["message"] = message
        return ProbeData.model_validate(payload).model_dump(mode="json", by_alias=True, exclude_unset=True)

    def fetch_trading_calendar(self, request: TradingCalendarRequest) -> dict:
        """返回锚点日期之后的未来交易日（纽约午夜 UTC 毫秒，升序）。"""
        anchor_day = local_date(request.anchorTimestamp)
        future: list[int] = []
        cursor = anchor_day + timedelta(days=1)
        # 最多扫描两年；遇到已知日历终点后按工作日近似，足以覆盖前端窗口。
        for _ in range(740):
            if is_trading_day(cursor):
                future.append(to_utc_ms(cursor, 0))
                if len(future) >= request.count:
                    break
            cursor += timedelta(days=1)
        return TradingCalendarData.model_validate({"futureTimestamps": future}).model_dump(
            mode="json", by_alias=True, exclude_unset=True
        )

    async def _ensure_history(self, symbol: str, required_days: list[date], today: date) -> None:
        """按缺失的交易日范围抓取 Massive 常规盘分钟并写入历史缓存（按品种串行）。"""
        if not required_days:
            return
        if not self.settings.has_massive_key:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, "未配置 MASSIVE_API_KEY，无法加载历史分钟线")
        lock = self._history_locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            earliest = earliest_history_date(today)
            cursor_end = required_days[-1]
            required_start = required_days[0]
            chunk_days = max(1, self.settings.massive_chunk_days)
            while cursor_end >= required_start and cursor_end >= earliest:
                chunk_end = cursor_end
                chunk_start = max(earliest, chunk_end - timedelta(days=chunk_days - 1))
                start_s, end_s = chunk_start.isoformat(), chunk_end.isoformat()
                if not self.store.is_range_fetched(symbol, start_s, end_s):
                    logger.info("Massive 回填 %s %s..%s", symbol, start_s, end_s)
                    bars = await self.massive.fetch_minutes(symbol, start_s, end_s)
                    self.store.upsert_history_minutes(symbol, bars)
                    self.store.record_fetch(symbol, start_s, end_s)
                cursor_end = chunk_start - timedelta(days=1)

    async def _ensure_daily_history(self, symbol: str, today: date) -> None:
        """按需抓取 Massive 日线并缓存，每个交易日最多刷新一次（截止昨天，今天由实时表提供）。"""
        if not self.settings.has_massive_key:
            raise MarketDataError(UPSTREAM_UNAVAILABLE, "未配置 MASSIVE_API_KEY，无法加载历史日线")
        hist_end = today - timedelta(days=1)
        fetch_start = earliest_history_date(today)
        if hist_end < fetch_start:
            return
        lock = self._daily_history_locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            fetched_end = self.store.daily_fetched_end(symbol)
            if fetched_end is not None and fetched_end >= hist_end.isoformat():
                return
            logger.info("Massive 日线回填 %s %s..%s", symbol, fetch_start.isoformat(), hist_end.isoformat())
            bars = await self.massive.fetch_daily(symbol, fetch_start.isoformat(), hist_end.isoformat())
            self.store.upsert_daily_bars(symbol, bars)
            self.store.record_daily_fetch(symbol, hist_end.isoformat())

    async def _fetch_calendar_bars(
        self,
        symbol: str,
        period: str,
        limit: int,
        before_ms: int | None,
        now_ms: int,
        today: date,
    ) -> dict:
        """返回日/周/月线：历史来自 Massive 日线缓存，今天由已封口实时分钟聚合成日线再并入。"""
        await self._ensure_daily_history(symbol, today)
        earliest = earliest_history_date(today)
        daily_bars = self.store.read_daily(
            symbol,
            to_utc_ms(earliest, 0),
            to_utc_ms(today, 0),
        )
        if active_live_trading_date(now_ms) == today:
            live_minutes = self.store.read_live(
                symbol,
                today.isoformat(),
                to_utc_ms(today, 0),
                now_ms + 60_000,
            )
            if live_minutes:
                daily_bars = sorted(
                    daily_bars + aggregate_minutes(live_minutes, "D"),
                    key=lambda item: item["timestamp"],
                )
        aggregated = aggregate_daily(daily_bars, period)
        if before_ms is not None:
            aggregated = [bar for bar in aggregated if bar["timestamp"] < before_ms]
        selected = aggregated[-limit:]
        older = "available" if len(aggregated) > limit else "exhausted"
        items = [
            {
                "timestamp": int(bar["timestamp"]),
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "volume": float(bar.get("volume", 0.0)),
            }
            for bar in selected
        ]
        return BarsData.model_validate({"items": items, "olderData": older}).model_dump(
            mode="json", by_alias=True, exclude_unset=True
        )

    async def fetch_bars(self, request: BarsRequest) -> dict:
        """按请求周期返回分钟或日/周/月 K 线，支持排他游标向前分页。"""
        if request.sourceId != SOURCE_ID:
            raise MarketDataError(INVALID_REQUEST, "sourceId 必须是 usstock")
        if not request.instrumentId.startswith(f"{SOURCE_ID}:"):
            raise MarketDataError(INVALID_REQUEST, "instrumentId 必须形如 usstock:AAPL")
        spec = self.settings.by_instrument_id(request.instrumentId)
        if spec is None:
            raise MarketDataError(INSTRUMENT_NOT_FOUND, f"未在当前自选清单中找到品种：{request.instrumentId}")
        provider_symbol = (
            request.providerRef.root.get("symbol") if request.providerRef is not None else None
        )
        if isinstance(provider_symbol, str) and provider_symbol.strip().upper() != spec.symbol:
            raise MarketDataError(INVALID_REQUEST, "providerRef.symbol 与 instrumentId 不一致")
        period = request.period.root
        if period not in SUPPORTED_PERIODS:
            raise MarketDataError(UNSUPPORTED_CAPABILITY, f"不支持的周期：{period}")
        if request.adjustment.value != "none":
            raise MarketDataError(UNSUPPORTED_CAPABILITY, "本数据源仅支持不复权(none)")
        if request.aggregation.value != "original":
            raise MarketDataError(UNSUPPORTED_CAPABILITY, "本数据源仅支持 original 聚合口径")
        if request.limit > PAGE_LIMIT:
            raise MarketDataError(INVALID_REQUEST, f"limit 超过单页上限 {PAGE_LIMIT}")
        now_ms = self._clock()
        if request.beforeTimestamp == 0:
            return BarsData.model_validate({"items": [], "olderData": "exhausted"}).model_dump(
                mode="json", by_alias=True, exclude_unset=True
            )
        today = local_date(now_ms)
        before_ms = request.beforeTimestamp
        if period in CALENDAR_PERIODS:
            return await self._fetch_calendar_bars(spec.symbol, period, request.limit, before_ms, now_ms, today)
        cursor_end_day = local_date(before_ms - 1) if before_ms is not None else today
        # 历史只覆盖今天之前的已收盘交易日；当天只由实时表提供。
        hist_end_day = min(cursor_end_day, today - timedelta(days=1))
        earliest = earliest_history_date(today)
        bars_per_day = expected_bars_per_day(period)
        needed_days = math.ceil((request.limit + 1) / bars_per_day) + 1
        available_hist_days = trading_days_between(earliest, hist_end_day)
        required_days = available_hist_days[-needed_days:] if available_hist_days else []
        await self._ensure_history(spec.symbol, required_days, today)
        # 查询范围：最早所需交易日的纽约零点到次日零点，受 before 游标限制。
        if required_days:
            query_start_ms = to_utc_ms(required_days[0], 0)
        else:
            query_start_ms = to_utc_ms(today, 0)
        history_end_excl = to_utc_ms(hist_end_day + timedelta(days=1), 0)
        if before_ms is not None:
            history_end_excl = min(history_end_excl, before_ms)
        history_bars: list[dict] = []
        if history_end_excl > query_start_ms:
            history_bars = self.store.read_history(spec.symbol, query_start_ms, history_end_excl)
        live_bars: list[dict] = []
        active_live = active_live_trading_date(now_ms)
        if active_live == today:
            today_start = to_utc_ms(today, 0)
            live_start = max(query_start_ms, today_start)
            live_end = before_ms if before_ms is not None else now_ms + 60_000
            if live_end > live_start:
                live_bars = self.store.read_live(spec.symbol, today.isoformat(), live_start, live_end)
        base_bars = sorted(history_bars + live_bars, key=lambda item: item["timestamp"])
        aggregated = aggregate_minutes(base_bars, period)
        if before_ms is not None:
            aggregated = [bar for bar in aggregated if bar["timestamp"] < before_ms]
        selected = aggregated[-request.limit:]
        if len(selected) < request.limit:
            older = "exhausted"
        else:
            oldest_date = local_date(selected[0]["timestamp"])
            older = "available" if oldest_date > earliest else "exhausted"
        items = [
            {
                "timestamp": int(bar["timestamp"]),
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "volume": float(bar.get("volume", 0.0)),
            }
            for bar in selected
        ]
        return BarsData.model_validate({"items": items, "olderData": older}).model_dump(
            mode="json", by_alias=True, exclude_unset=True
        )

    async def stream_frames(
        self, instrument_ids: list[str], period: str
    ) -> AsyncIterator[dict[str, Any]]:
        """SSE 帧异步生成器：hello → bar 更新/封口，15 秒无帧发 ping。"""
        symbols = {self.parse_instrument_id(instrument_id).symbol: instrument_id for instrument_id in instrument_ids}
        subscriber = StreamSubscriber(instrument_ids=list(instrument_ids), symbols=symbols, period=period)
        self._subscribers.add(subscriber)
        try:
            yield {
                "type": "hello",
                "seq": 0,
                "ts": self._clock(),
                "instruments": list(instrument_ids),
                "snapshotSize": 0,
                "period": period,
                "adjustment": "none",
                "aggregation": "original",
            }
            while True:
                try:
                    payload = await asyncio.wait_for(subscriber.queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    subscriber.seq += 1
                    yield {"type": "ping", "seq": subscriber.seq, "ts": self._clock()}
                    continue
                subscriber.seq += 1
                yield {
                    "type": "bar",
                    "seq": subscriber.seq,
                    "ts": self._clock(),
                    "instrumentId": payload["instrumentId"],
                    "state": payload["state"],
                    "bar": payload["bar"],
                }
        finally:
            self._subscribers.discard(subscriber)
