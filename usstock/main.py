"""应用装配层：创建 FastAPI 实例、装配运行时与网络控制面、统一异常信封。"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .config import Settings, load_settings
from .envelope import fail
from .errors import INVALID_REQUEST, UNKNOWN, MarketDataError, http_status_for
from .network_api import create_network_router
from .routes import router
from .service import MarketDataRuntime

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None, runtime: MarketDataRuntime | None = None) -> FastAPI:
    """创建应用；settings 缺省从环境加载，runtime 可注入测试替身/独立时钟。"""
    resolved = settings or load_settings()
    rt = runtime or MarketDataRuntime(resolved)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        """启动/停止运行时（恢复实时分钟、连接 Finnhub、关闭 SQLite）。"""
        await rt.start()
        try:
            yield
        finally:
            await rt.stop()

    app = FastAPI(title="KCQ-USStocks-connector", lifespan=lifespan)
    app.state.runtime = rt
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(router)
    test_target = f"{resolved.finnhub_http_url}/api/v1/quote?symbol=AAPL"
    app.include_router(create_network_router(rt.network, test_target, rt.on_network_changed))

    @app.exception_handler(MarketDataError)
    async def handle_market_data_error(_: Request, exc: MarketDataError) -> JSONResponse:
        """业务错误转非 2xx 协议信封，保留错误码供 KCQ 源流转。"""
        return JSONResponse(
            status_code=http_status_for(exc.kcq_code),
            content=fail(exc.kcq_code, exc.message),
        )

    @app.exception_handler(ValueError)
    async def handle_value_error(_: Request, exc: ValueError) -> JSONResponse:
        """请求参数/配置值非法 → INVALID_REQUEST。"""
        return JSONResponse(
            status_code=http_status_for(INVALID_REQUEST),
            content=fail(INVALID_REQUEST, f"请求不合法：{exc}"),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected(_: Request, exc: Exception) -> JSONResponse:
        """兜底：未预期异常 -> UNKNOWN 信封，避免泄露堆栈与密钥。"""
        logger.exception("未预期异常")
        return JSONResponse(
            status_code=http_status_for(UNKNOWN),
            content=fail(UNKNOWN, "连接器内部错误"),
        )

    return app
