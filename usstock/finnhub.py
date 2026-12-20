"""Finnhub 实时成交 WebSocket 客户端：单连接、≤50 标的、显式代理、自动重连。

解析只做消息形状转换；过滤与聚合在 aggregator 中完成。密钥出现在 WS URL 查询参数，
日志与异常文本不得包含该 URL 或密钥。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from typing import Any, Callable

from websockets.asyncio.client import connect as ws_connect

from .aggregator import Trade
from .config import Settings
from .network import NetworkManager

logger = logging.getLogger(__name__)


def parse_finnhub_message(message: str | bytes | dict[str, Any]) -> list[Trade]:
    """解析 Finnhub WebSocket 消息；非 trade 或畸形数据返回空列表。"""
    try:
        payload = json.loads(message) if isinstance(message, (str, bytes)) else message
    except (ValueError, TypeError):
        return []
    if not isinstance(payload, dict) or payload.get("type") != "trade":
        return []
    raw_items = payload.get("data")
    if not isinstance(raw_items, list):
        return []
    trades: list[Trade] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        symbol = item.get("s")
        price = item.get("p")
        volume = item.get("v")
        timestamp = item.get("t")
        if not isinstance(symbol, str) or not symbol.strip():
            continue
        if any(not isinstance(value, (int, float)) or isinstance(value, bool) for value in (price, volume, timestamp)):
            continue
        raw_conditions = item.get("c")
        conditions: list[str] = []
        if isinstance(raw_conditions, list):
            conditions = [str(code) for code in raw_conditions]
        elif isinstance(raw_conditions, (str, int)):
            conditions = [str(raw_conditions)]
        trades.append(
            Trade(
                symbol=symbol.strip().upper(),
                price=float(price),
                volume=float(volume),
                timestamp=int(timestamp),
                conditions=tuple(conditions),
            )
        )
    return trades


class FinnhubLive:
    """Finnhub 单连接实时流；start/stop/restart 管理唯一后台任务。"""

    def __init__(
        self,
        settings: Settings,
        network: NetworkManager,
        on_trades: Callable[[list[Trade]], None],
        on_status: Callable[[str, str | None], None] | None = None,
    ) -> None:
        self._settings = settings
        self._network = network
        self._on_trades = on_trades
        self._on_status = on_status
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._status = "no-data"
        self._last_error: str | None = None

    @property
    def status(self) -> tuple[str, str | None]:
        """当前实时连接状态与最近错误。"""
        return self._status, self._last_error

    @property
    def connected(self) -> bool:
        """是否已成功连上并完成订阅。"""
        return self._status == "live"

    def _notify_status(self) -> None:
        """通知宿主连接状态变化（不抛异常到接收循环）。"""
        if self._on_status is None:
            return
        try:
            self._on_status(self._status, self._last_error)
        except Exception:
            logger.exception("Finnhub 状态回调失败")

    def _sanitize(self, message: str) -> str:
        """移除错误文本中可能出现的密钥。"""
        key = self._settings.finnhub_api_key or ""
        return message.replace(key, "***") if key else message

    async def start(self) -> None:
        """启动实时连接任务；未配置 Key 时停在 no-data，不影响历史接口。"""
        if self._task is not None:
            return
        if not self._settings.finnhub_api_key:
            self._status = "no-data"
            self._last_error = "未配置 FINNHUB_API_KEY"
            self._notify_status()
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="finnhub-live")

    async def stop(self) -> None:
        """停止并等待实时连接任务退出。"""
        self._stop.set()
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._status = "no-data"

    async def restart(self) -> None:
        """网络配置热更新后重建唯一 WebSocket 连接与订阅。"""
        await self.stop()
        await self.start()

    async def _run(self) -> None:
        """连接主循环：断开后指数退避并带抖动重连，直到 stop。"""
        attempt = 0
        while not self._stop.is_set():
            self._status = "connecting"
            self._last_error = None
            self._notify_status()
            failure: str | None = None
            try:
                await self._connect_once()
                attempt = 0
                failure = "Finnhub WebSocket 连接已关闭"
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 网络库异常类型多样，统一转可读状态
                failure = self._sanitize(f"Finnhub 实时连接失败：{type(exc).__name__}: {exc}")
            self._status = "upstream-error"
            self._last_error = failure
            self._notify_status()
            if self._stop.is_set():
                break
            base = min(60.0, 2.0 ** min(attempt, 6))
            delay = base * (0.5 + random.random() * 0.5)
            attempt += 1
            logger.warning("%s；%.1fs 后重连", failure, delay)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def _connect_once(self) -> None:
        """建立一次 WebSocket 连接并订阅配置清单中的全部标的。"""
        assert self._settings.finnhub_api_key is not None
        url = f"{self._settings.finnhub_ws_url}?token={self._settings.finnhub_api_key}"
        try:
            proxy = self._network.resolve(url)
        except ValueError as exc:
            raise RuntimeError(f"网络配置无效：{exc}") from exc
        async with ws_connect(
            url,
            proxy=proxy,
            open_timeout=self._settings.timeout_s,
            ping_interval=20,
            ping_timeout=20,
            max_size=16 * 1024 * 1024,
        ) as websocket:
            for spec in self._settings.symbols:
                await websocket.send(json.dumps({"type": "subscribe", "symbol": spec.symbol}))
            logger.info("Finnhub WebSocket 已连接并订阅 %s 只标的", len(self._settings.symbols))
            self._status = "live"
            self._last_error = None
            self._notify_status()
            async for message in websocket:
                trades = parse_finnhub_message(message)
                if trades:
                    self._on_trades(trades)
                if self._stop.is_set():
                    break
