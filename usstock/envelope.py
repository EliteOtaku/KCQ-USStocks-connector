"""KCQ 协议信封唯一封装点：成功 {data, requestId} 与失败 {error, requestId}。"""
from __future__ import annotations

import uuid

from .errors import KCQ_CODES, INVALID_REQUEST
from kcq_protocol.protocol_models import ErrorBody, ErrorEnvelope, ProtocolErrorCode, SuccessEnvelope


def new_request_id() -> str:
    """生成 32 位十六进制 requestId。"""
    return uuid.uuid4().hex


def ok(data: object) -> dict:
    """把 Pydantic 模型或字典包装成成功信封。"""
    payload = data.model_dump(mode="json", by_alias=True, exclude_unset=True) if hasattr(data, "model_dump") else data
    return SuccessEnvelope(data=payload, requestId=new_request_id()).model_dump(
        mode="json", by_alias=True, exclude_unset=True
    )


def fail(code: str, message: str) -> dict:
    """构造失败信封；错误码必须是协议定义的八码之一。"""
    resolved = code if code in KCQ_CODES else INVALID_REQUEST
    return ErrorEnvelope(
        error=ErrorBody(code=ProtocolErrorCode(resolved), message=message),
        requestId=new_request_id(),
    ).model_dump(mode="json", by_alias=True, exclude_unset=True)
