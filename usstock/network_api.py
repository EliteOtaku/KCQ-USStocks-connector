"""连接器网络控制面端点：GET/PUT /api/v2/connector/network 与 POST .../test。

控制端点只允许本机回环访问；PUT 落盘后通过回调触发出站客户端热应用。
"""
from __future__ import annotations

import asyncio
import inspect
import socket
import time
from typing import Any, Awaitable, Callable
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from .envelope import new_request_id, ok
from .network import NetworkManager, parse_config, resolve_proxy_url

NETWORK_PATH = "/api/v2/connector/network"
NETWORK_TEST_PATH = f"{NETWORK_PATH}/test"


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"code": code, "message": message}, "requestId": new_request_id()},
    )


def _is_loopback_address(host: str | None) -> bool:
    return host in ("127.0.0.1", "::1", "localhost")


def _is_loopback_host(host_header: str | None) -> bool:
    if not host_header:
        return False
    host = host_header
    if host.startswith("["):
        host = host[1:host.find("]")] if "]" in host else host
    elif host.count(":") == 1:
        host = host.rsplit(":", 1)[0]
    return host.lower() in ("localhost", "127.0.0.1", "::1")


def _is_loopback_origin(origin: str | None) -> bool:
    if not origin:
        return True
    parsed = urlsplit(origin)
    if parsed.scheme not in ("http", "https"):
        return False
    return (parsed.hostname or "").lower() in ("localhost", "127.0.0.1", "::1")


def _guard(request: Request) -> JSONResponse | None:
    """控制面安全门禁：客户端地址、Host 与 Origin 均须为本机回环。"""
    client = request.client.host if request.client else None
    if (
        not _is_loopback_address(client)
        or not _is_loopback_host(request.headers.get("host"))
        or not _is_loopback_origin(request.headers.get("origin"))
    ):
        return _error(403, "ACCESS_DENIED", "控制接口只允许本机访问")
    return None


async def test_network_config(
    manager: NetworkManager,
    config: dict[str, Any],
    target_url: str,
) -> dict[str, Any]:
    """用候选草稿访问真实上游只读端点，区分代理连接、握手与上游失败阶段。"""
    started = time.monotonic()
    try:
        proxy_url = resolve_proxy_url(config, target_url, manager.original_environ)
    except ValueError as exc:
        return {"status": "failed", "stage": "proxy-connect", "message": str(exc)}
    if proxy_url is not None:
        parsed = urlsplit(proxy_url)
        try:
            await asyncio.to_thread(
                socket.create_connection, (parsed.hostname or "", parsed.port or 80), timeout=5
            )
        except OSError as exc:
            return {
                "status": "failed",
                "stage": "proxy-connect",
                "message": f"代理不可用 {parsed.hostname}:{parsed.port}：{exc}",
            }
    try:
        async with httpx.AsyncClient(
            trust_env=False,
            proxy=proxy_url,
            timeout=8.0,
            follow_redirects=False,
        ) as client:
            response = await client.get(target_url)
    except httpx.ProxyError as exc:
        return {"status": "failed", "stage": "proxy-handshake", "message": str(exc)}
    except httpx.TimeoutException as exc:
        return {"status": "failed", "stage": "upstream", "message": f"上游超时：{exc}"}
    except httpx.HTTPError as exc:
        return {"status": "failed", "stage": "upstream", "message": str(exc)}
    if response.status_code >= 500:
        return {
            "status": "failed",
            "stage": "upstream",
            "message": f"上游返回 HTTP {response.status_code}",
        }
    return {"status": "ok", "latencyMs": int((time.monotonic() - started) * 1000)}


def create_network_router(
    manager: NetworkManager,
    test_target_url: str,
    on_apply: Callable[[], Awaitable[None] | None] | None = None,
) -> APIRouter:
    """创建控制面路由；测试与运行共享同一 manager 与 on_apply。"""
    router = APIRouter()

    @router.get(NETWORK_PATH)
    async def get_network(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        return ok(manager.config)

    @router.put(NETWORK_PATH)
    async def put_network(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        try:
            raw = await request.json()
        except ValueError:
            return _error(400, "INVALID_REQUEST", "请求体不是合法 JSON")
        try:
            manager.update(raw)
        except ValueError as exc:
            return _error(400, "INVALID_REQUEST", str(exc))
        except OSError as exc:
            return _error(500, "INTERNAL", str(exc))
        if on_apply is not None:
            result = on_apply()
            if inspect.isawaitable(result):
                await result
        return Response(status_code=204)

    @router.post(NETWORK_TEST_PATH)
    async def post_network_test(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        try:
            raw = await request.json()
            config = parse_config(raw)
        except ValueError as exc:
            return _error(400, "INVALID_REQUEST", str(exc))
        return ok(await test_network_config(manager, config, test_target_url))

    return router
