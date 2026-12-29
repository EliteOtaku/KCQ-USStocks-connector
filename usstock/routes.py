"""HTTP 路由：KCQ market-data V2 的 probe / search / bars / calendar / stream。"""
from __future__ import annotations

import json
from typing import Any, TypeVar

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ValidationError

from .config import SOURCE_ID
from .envelope import fail, ok
from .errors import INVALID_REQUEST, UNSUPPORTED_CAPABILITY, MarketDataError, http_status_for
from .market import SUPPORTED_PERIODS
from kcq_protocol.protocol_models import (
    BarsRequest,
    InstrumentSearchRequest,
    TradingCalendarRequest,
    ProbeData,
)
from .service import MarketDataRuntime

router = APIRouter()
V2_BASE = "/api/v2/market-data"
ModelT = TypeVar("ModelT", bound=BaseModel)


def _runtime(request: Request) -> MarketDataRuntime:
    """从应用状态取唯一运行时。"""
    return request.app.state.runtime


async def _parse_model(request: Request, model_cls: type[ModelT]) -> tuple[ModelT | None, JSONResponse | None]:
    """按协议生成模型校验请求体；失败转 INVALID_REQUEST 非 2xx 信封。"""
    try:
        body = await request.json()
        return model_cls.model_validate(body), None
    except (ValueError, ValidationError) as exc:
        return None, JSONResponse(status_code=400, content=fail(INVALID_REQUEST, str(exc)))


@router.get(f"{V2_BASE}/sources/{{source_id}}/probe")
async def probe(source_id: str, request: Request) -> Any:
    """探测数据源状态：检查密钥配置与实时连接健康，返回市场模型与能力声明。"""
    if source_id != SOURCE_ID:
        return JSONResponse(status_code=404, content=fail(INVALID_REQUEST, "未知数据源"))
    runtime = _runtime(request)
    return ok(runtime.probe_payload())


@router.post(f"{V2_BASE}/instruments/search")
async def search_instruments(request: Request) -> Any:
    """在连接器自选清单内按代码或名称检索品种。"""
    req, error = await _parse_model(request, InstrumentSearchRequest)
    if error is not None:
        return error
    assert req is not None
    if req.sourceId != SOURCE_ID:
        return JSONResponse(status_code=400, content=fail(INVALID_REQUEST, "sourceId 必须是 usstock"))
    return ok(_runtime(request).search_instruments(req))


@router.post(f"{V2_BASE}/bars")
async def bars(request: Request) -> Any:
    """K 线端点：常规盘分钟与日/周/月线，支持按游标向前分页。"""
    req, error = await _parse_model(request, BarsRequest)
    if error is not None:
        return error
    assert req is not None
    runtime = _runtime(request)
    return ok(await runtime.fetch_bars(req))


@router.post(f"{V2_BASE}/trading-calendar")
async def trading_calendar(request: Request) -> Any:
    """未来交易日历（仅常规交易日）。"""
    req, error = await _parse_model(request, TradingCalendarRequest)
    if error is not None:
        return error
    assert req is not None
    if req.sourceId != SOURCE_ID:
        return JSONResponse(status_code=400, content=fail(INVALID_REQUEST, "sourceId 必须是 usstock"))
    return ok(_runtime(request).fetch_trading_calendar(req))


@router.post(f"{V2_BASE}/timeshare")
async def timeshare() -> Any:
    """分时不支持：只提供常规盘 K 线。"""
    return JSONResponse(
        status_code=http_status_for(UNSUPPORTED_CAPABILITY),
        content=fail(UNSUPPORTED_CAPABILITY, "分时不受支持：本数据源仅提供常规盘 K 线"),
    )


@router.get(f"{V2_BASE}/sources/{{source_id}}/stream")
async def stream(source_id: str, request: Request) -> Any:
    """K 线 SSE 流：hello → forming/closed bar → 15 秒 ping。"""
    if source_id != SOURCE_ID:
        return JSONResponse(status_code=404, content=fail(INVALID_REQUEST, "未知数据源"))
    raw_instruments = request.query_params.get("instruments", "")
    period = request.query_params.get("period", "")
    adjustment = request.query_params.get("adjustment", "")
    aggregation = request.query_params.get("aggregation", "")
    instrument_ids = [part.strip() for part in raw_instruments.split(",") if part.strip()]
    if not instrument_ids:
        return JSONResponse(status_code=400, content=fail(INVALID_REQUEST, "instruments 不能为空"))
    runtime = _runtime(request)
    if period not in SUPPORTED_PERIODS:
        return JSONResponse(
            status_code=http_status_for(UNSUPPORTED_CAPABILITY),
            content=fail(UNSUPPORTED_CAPABILITY, f"不支持的周期：{period}"),
        )
    if adjustment != "none":
        return JSONResponse(
            status_code=http_status_for(UNSUPPORTED_CAPABILITY),
            content=fail(UNSUPPORTED_CAPABILITY, "本数据源仅支持 adjustment=none"),
        )
    if aggregation != "original":
        return JSONResponse(
            status_code=http_status_for(UNSUPPORTED_CAPABILITY),
            content=fail(UNSUPPORTED_CAPABILITY, "本数据源仅支持 aggregation=original"),
        )
    for instrument_id in instrument_ids:
        try:
            runtime.parse_instrument_id(instrument_id)
        except MarketDataError as exc:
            return JSONResponse(
                status_code=http_status_for(exc.kcq_code),
                content=fail(exc.kcq_code, exc.message),
            )

    async def event_generator():
        """把运行时帧序列编码为 SSE data 行。"""
        async for frame in runtime.stream_frames(instrument_ids, period):
            yield f"data: {json.dumps(frame, ensure_ascii=False, separators=(',', ':'))}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/health/live")
async def health_live() -> Any:
    """进程探活。"""
    return ok({"status": "alive"})


@router.get("/health/ready")
async def health_ready(request: Request) -> Any:
    """依赖就绪检查：两个密钥均配置才算 ready。"""
    runtime = _runtime(request)
    ready = runtime.settings.has_massive_key and runtime.settings.has_finnhub_key
    return ok({"status": "ready" if ready else "degraded"})
