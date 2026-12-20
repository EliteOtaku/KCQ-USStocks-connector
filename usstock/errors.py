"""KCQ market-data V2 错误码映射与错误类型。

只有协议定义的八个错误码；UNSUPPORTED_CAPABILITY 与 INSTRUMENT_NOT_FOUND 会触发 KCQ 源流转。
"""
from __future__ import annotations

INVALID_REQUEST = "INVALID_REQUEST"
UNSUPPORTED_CAPABILITY = "UNSUPPORTED_CAPABILITY"
INSTRUMENT_NOT_FOUND = "INSTRUMENT_NOT_FOUND"
UPSTREAM_UNAVAILABLE = "UPSTREAM_UNAVAILABLE"
TIMEOUT = "TIMEOUT"
ABORTED = "ABORTED"
INVALID_RESPONSE = "INVALID_RESPONSE"
UNKNOWN = "UNKNOWN"

KCQ_CODES = frozenset({
    INVALID_REQUEST,
    UNSUPPORTED_CAPABILITY,
    INSTRUMENT_NOT_FOUND,
    UPSTREAM_UNAVAILABLE,
    TIMEOUT,
    ABORTED,
    INVALID_RESPONSE,
    UNKNOWN,
})

HTTP_STATUS_BY_CODE: dict[str, int] = {
    INVALID_REQUEST: 400,
    UNSUPPORTED_CAPABILITY: 400,
    INSTRUMENT_NOT_FOUND: 404,
    UPSTREAM_UNAVAILABLE: 502,
    TIMEOUT: 504,
    INVALID_RESPONSE: 502,
    ABORTED: 499,
    UNKNOWN: 500,
}


def http_status_for(code: str) -> int:
    """KCQ 错误码 → HTTP 非 2xx 状态码，确保客户端解析错误信封并保留错误码。"""
    return HTTP_STATUS_BY_CODE.get(code, 500)


class MarketDataError(Exception):
    """业务错误：携带 KCQ 错误码、可读信息与是否可重试。"""

    def __init__(self, kcq_code: str, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.kcq_code = kcq_code
        self.message = message
        self.retryable = retryable
