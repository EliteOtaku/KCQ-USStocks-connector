"""连接器启动入口：uvicorn 加载 `server:app`，或直接 `uv run python server.py`。"""
from __future__ import annotations

import logging

import uvicorn

from usstock.config import load_settings
from usstock.main import create_app

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
settings = load_settings()
app = create_app(settings)


def main() -> None:
    """启动本地 HTTP 服务（仅绑定 127.0.0.1）。"""
    uvicorn.run(app, host="127.0.0.1", port=settings.port, log_level="info")


if __name__ == "__main__":
    main()
