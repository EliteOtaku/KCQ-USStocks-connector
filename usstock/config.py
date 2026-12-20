"""配置层：环境变量与 symbols.json → Settings 的唯一入口。

密钥只从环境变量读取，不写入仓库；其他模块禁止直接读取 os.environ。
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

SOURCE_ID = "usstock"
DEFAULT_PORT = 8096
DEFAULT_MASSIVE_BASE_URL = "https://api.massive.com"
DEFAULT_FINNHUB_WS_URL = "wss://ws.finnhub.io"
DEFAULT_FINNHUB_HTTP_URL = "https://api.finnhub.io"
MAX_SYMBOLS = 50
PROXY_ENV_KEYS = (
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "NO_PROXY",
    "no_proxy",
)
_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,14}$")

# 未配置自选清单时的示例池：两只宽基 ETF 与三只大盘股，便于开箱看盘。

@dataclass(frozen=True)
class SymbolSpec:
    """自选清单中的一只美股/ETF。"""

    symbol: str
    name: str
    instrument_type: str = "stock"
    @property
    def instrument_id(self) -> str:
        """KCQ 统一品种身份：usstock:<symbol>。"""
        return f"{SOURCE_ID}:{self.symbol}"


_KNOWN_SPECS: dict[str, tuple[str, str]] = {
    "SPY": ("SPDR S&P 500 ETF Trust", "etf"),
    "QQQ": ("Invesco QQQ Trust", "etf"),
    "AAPL": ("Apple Inc.", "stock"),
    "MSFT": ("Microsoft Corp.", "stock"),
    "NVDA": ("NVIDIA Corp.", "stock"),
}
DEFAULT_SYMBOLS = (
    SymbolSpec("SPY", "SPDR S&P 500 ETF Trust", "etf"),
    SymbolSpec("QQQ", "Invesco QQQ Trust", "etf"),
    SymbolSpec("AAPL", "Apple Inc.", "stock"),
    SymbolSpec("MSFT", "Microsoft Corp.", "stock"),
    SymbolSpec("NVDA", "NVIDIA Corp.", "stock"),
)


def default_data_root() -> Path:
    """连接器默认数据根：项目目录下 data/。"""
    return Path(__file__).resolve().parent.parent / "data"


def _parse_symbol_entry(raw: Any) -> SymbolSpec:
    """解析单个自选条目；支持字符串代码或 {symbol,name,type} 对象。"""
    if isinstance(raw, str):
        symbol = raw.strip().upper()
        known = _KNOWN_SPECS.get(symbol)
        name, kind = known if known else (symbol, "stock")
    elif isinstance(raw, dict):
        raw_symbol = raw.get("symbol")
        if not isinstance(raw_symbol, str):
            raise ValueError("symbols.json 条目的 symbol 必须是字符串")
        symbol = raw_symbol.strip().upper()
        known = _KNOWN_SPECS.get(symbol)
        name = raw.get("name") if isinstance(raw.get("name"), str) and raw.get("name").strip() else (known[0] if known else symbol)
        raw_kind = raw.get("type", raw.get("instrumentType", "stock"))
        if raw_kind not in ("stock", "etf"):
            raise ValueError(f"{symbol} 的 type 只能是 stock 或 etf")
        kind = raw_kind
    else:
        raise ValueError("自选条目必须是字符串或对象")
    if not _SYMBOL_RE.match(symbol):
        raise ValueError(f"非法美股代码：{raw!r}")
    return SymbolSpec(symbol=symbol, name=name, instrument_type=kind)


def parse_symbols(raw: Any) -> tuple[SymbolSpec, ...]:
    """校验自选清单：非空、不超过 50、去重并保留顺序。"""
    if not isinstance(raw, list) or not raw:
        raise ValueError("自选清单必须是非空数组")
    result: list[SymbolSpec] = []
    seen: set[str] = set()
    for entry in raw:
        spec = _parse_symbol_entry(entry)
        if spec.symbol in seen:
            continue
        seen.add(spec.symbol)
        result.append(spec)
    if len(result) > MAX_SYMBOLS:
        raise ValueError(f"自选清单最多 {MAX_SYMBOLS} 只，当前 {len(result)} 只")
    return tuple(result)


def load_symbols(data_root: Path, env_symbols: str | None) -> tuple[SymbolSpec, ...]:
    """环境变量 USSTOCK_SYMBOLS 优先，其次 <data_root>/symbols.json，缺省示例池。"""
    if env_symbols is not None and env_symbols.strip():
        return parse_symbols([part.strip() for part in env_symbols.split(",") if part.strip()])
    symbols_path = data_root / "symbols.json"
    if symbols_path.exists():
        try:
            raw = json.loads(symbols_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError(f"读取 symbols.json 失败：{exc}") from exc
        if not isinstance(raw, list):
            raise ValueError("symbols.json 必须是数组")
        return parse_symbols(raw)
    return DEFAULT_SYMBOLS


@dataclass(frozen=True)
class Settings:
    """连接器运行参数；密钥只存在于进程环境变量中。"""

    data_root: Path
    symbols: tuple[SymbolSpec, ...]
    massive_api_key: str | None = None
    finnhub_api_key: str | None = None
    port: int = DEFAULT_PORT
    massive_base_url: str = DEFAULT_MASSIVE_BASE_URL
    finnhub_ws_url: str = DEFAULT_FINNHUB_WS_URL
    finnhub_http_url: str = DEFAULT_FINNHUB_HTTP_URL
    timeout_s: float = 20.0
    massive_max_retries: int = 2
    massive_requests_per_minute: int = 5
    massive_chunk_days: int = 36
    late_grace_ms: int = 2000
    proxy_environment: Mapping[str, str] = field(default_factory=dict)

    @property
    def has_massive_key(self) -> bool:
        """是否已配置 Massive 历史密钥。"""
        return bool(self.massive_api_key)

    @property
    def has_finnhub_key(self) -> bool:
        """是否已配置 Finnhub 实时密钥。"""
        return bool(self.finnhub_api_key)

    def symbol(self, symbol: str) -> SymbolSpec | None:
        """按代码查找清单中的品种；未知代码返回 None。"""
        wanted = symbol.strip().upper()
        for item in self.symbols:
            if item.symbol == wanted:
                return item
        return None

    def by_instrument_id(self, instrument_id: str) -> SymbolSpec | None:
        """按 KCQ instrumentId（usstock:AAPL）查找品种。"""
        prefix = f"{SOURCE_ID}:"
        if not instrument_id.startswith(prefix):
            return None
        return self.symbol(instrument_id[len(prefix):])


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """从环境变量与数据目录构造 Settings；环境变量是唯一入口。"""
    env = os.environ if environ is None else environ
    data_root_raw = env.get("KCQ_USSTOCK_DATA_ROOT")
    data_root = Path(data_root_raw).expanduser() if data_root_raw else default_data_root()
    data_root = data_root.resolve()
    massive_key = (env.get("MASSIVE_API_KEY") or "").strip() or None
    finnhub_key = (env.get("FINNHUB_API_KEY") or "").strip() or None
    proxy_env = {key: env[key] for key in PROXY_ENV_KEYS if env.get(key)}
    return Settings(
        data_root=data_root,
        symbols=load_symbols(data_root, env.get("USSTOCK_SYMBOLS")),
        massive_api_key=massive_key,
        finnhub_api_key=finnhub_key,
        port=int(env.get("USSTOCK_PORT", str(DEFAULT_PORT))),
        massive_base_url=(env.get("USSTOCK_MASSIVE_BASE_URL") or DEFAULT_MASSIVE_BASE_URL).rstrip("/"),
        finnhub_ws_url=(env.get("USSTOCK_FINNHUB_WS_URL") or DEFAULT_FINNHUB_WS_URL).rstrip("/"),
        finnhub_http_url=(env.get("USSTOCK_FINNHUB_HTTP_URL") or DEFAULT_FINNHUB_HTTP_URL).rstrip("/"),
        timeout_s=float(env.get("USSTOCK_TIMEOUT_S", "20.0")),
        massive_max_retries=int(env.get("USSTOCK_MASSIVE_MAX_RETRIES", "2")),
        massive_requests_per_minute=int(env.get("USSTOCK_MASSIVE_RPM", "5")),
        massive_chunk_days=int(env.get("USSTOCK_MASSIVE_CHUNK_DAYS", "36")),
        late_grace_ms=int(env.get("USSTOCK_LATE_GRACE_MS", "2000")),
        proxy_environment=proxy_env,
    )
