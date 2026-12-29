"""连接器出站网络配置：严格校验、network.json 持久化与代理 URL 解析。

配置归连接器所有，位置为 `<data_root>/network.json`；缺省 direct（直连）。
manual 模式固定代理端点、失败不回退直连；environment 模式读取启动时原始环境变量快照。
"""
from __future__ import annotations

import ipaddress
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

from pydantic import ValidationError

from kcq_protocol.connector_models import ConnectorNetworkConfig as WireConnectorNetworkConfig


def default_config() -> dict[str, Any]:
    """配置文件缺失时的显式缺省配置。"""
    return {"mode": "direct"}


def parse_config(raw: Any) -> dict[str, Any]:
    """按 generated 契约严格校验网络配置；错误转 ValueError。"""
    if isinstance(raw, dict) and isinstance(raw.get("proxy"), dict) and isinstance(raw["proxy"].get("port"), bool):
        raise ValueError("proxy.port 必须是 1-65535 的整数")
    try:
        config = WireConnectorNetworkConfig.model_validate(raw).model_dump(mode="json")
    except ValidationError as exc:
        raise ValueError(str(exc)) from exc
    if config["mode"] == "manual":
        host = config["proxy"]["host"]
        if host != host.strip() or any(ch.isspace() or ch == "/" for ch in host):
            raise ValueError("proxy.host 必须是主机名或 IP，不含空白、端口与路径")
    return config


def _config_path(root_dir: Path) -> Path:
    return root_dir / "network.json"


def read_config(root_dir: Path) -> dict[str, Any]:
    """读取 network.json；文件不存在返回缺省 direct，损坏时显式报错。"""
    path = _config_path(root_dir)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return default_config()
    except OSError as exc:
        raise ValueError(f"读取 network.json 失败：{exc}") from exc
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError("network.json 不是合法 JSON") from exc
    return parse_config(raw)


def write_config(root_dir: Path, raw: Any) -> dict[str, Any]:
    """校验后原子写入 network.json（临时文件 + os.replace）。"""
    config = parse_config(raw)
    root_dir.mkdir(parents=True, exist_ok=True)
    path = _config_path(root_dir)
    data = json.dumps(config, ensure_ascii=False, indent=2) + "\n"
    fd, temp_name = tempfile.mkstemp(prefix="network.", suffix=".tmp", dir=root_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(data)
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise
    return config


def _is_loopback(hostname: str) -> bool:
    if hostname.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname.strip("[]")).is_loopback
    except ValueError:
        return False


def _bypasses_no_proxy(hostname: str, no_proxy: str) -> bool:
    host = hostname.lower()
    for raw in no_proxy.split(","):
        entry = raw.strip().lower()
        if not entry:
            continue
        if entry == "*":
            return True
        if entry.startswith("["):
            if "]" in entry:
                entry = entry[1:entry.index("]")]
        elif ":" in entry and entry.count(":") == 1:
            entry = entry.rsplit(":", 1)[0]
        entry = entry.lstrip(".")
        if entry and (host == entry or host.endswith(f".{entry}")):
            return True
    return False


def _parse_env_proxy(raw: str) -> str:
    """解析环境变量代理；只允许无凭据的 http / socks5，socks5 规范成 socks5h。"""
    parsed = urlsplit(raw)
    scheme = parsed.scheme.lower()
    if scheme == "http":
        normalized = "http"
        default_port = 80
    elif scheme in ("socks5", "socks5h"):
        normalized = "socks5h"
        default_port = 1080
    else:
        raise ValueError(f"环境变量代理协议只支持 http / socks5：{raw}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("环境变量代理暂不支持用户名密码")
    hostname = parsed.hostname
    if not hostname:
        raise ValueError(f"环境变量代理缺少主机：{raw}")
    try:
        port = parsed.port or default_port
    except ValueError as exc:
        raise ValueError(f"环境变量代理端口无效：{raw}") from exc
    host_display = f"[{hostname}]" if ":" in hostname else hostname
    return f"{normalized}://{host_display}:{port}"


def config_proxy_url(config: Mapping[str, Any], target_url: str) -> str | None:
    """manual 模式转换为客户端代理 URL；非 manual 返回 None。"""
    if config.get("mode") != "manual":
        return None
    proxy = config["proxy"]
    scheme = "socks5h" if proxy["scheme"] == "socks5" else "http"
    host = proxy["host"]
    host_display = f"[{host}]" if ":" in host else host
    return f"{scheme}://{host_display}:{proxy['port']}"


def resolve_proxy_url(
    config: Mapping[str, Any],
    target_url: str,
    environ: Mapping[str, str] | None = None,
) -> str | None:
    """为单次目标 URL 解析生效代理；None 表示直连，非法环境配置显式抛 ValueError。"""
    env = os.environ if environ is None else environ
    mode = config.get("mode")
    if mode == "direct":
        return None
    if mode == "manual":
        return config_proxy_url(config, target_url)
    if mode != "environment":
        raise ValueError(f"mode 必须是 direct / environment / manual：{mode!r}")
    parsed_target = urlsplit(target_url)
    hostname = parsed_target.hostname or ""
    if not hostname:
        raise ValueError(f"目标地址缺少主机：{target_url}")
    if _is_loopback(hostname):
        return None
    no_proxy = env.get("NO_PROXY") or env.get("no_proxy") or ""
    if _bypasses_no_proxy(hostname, no_proxy):
        return None
    if parsed_target.scheme.lower() == "https" or parsed_target.scheme.lower() == "wss":
        raw = (
            env.get("HTTPS_PROXY")
            or env.get("https_proxy")
            or env.get("HTTP_PROXY")
            or env.get("http_proxy")
            or ""
        )
    else:
        raw = env.get("HTTP_PROXY") or env.get("http_proxy") or ""
    raw = raw.strip()
    return None if not raw else _parse_env_proxy(raw)


class NetworkManager:
    """持有 data_root 与当前配置快照，是连接器出站网络的唯一所有者。"""

    def __init__(self, root_dir: Path, *, environ: Mapping[str, str] | None = None) -> None:
        self.root_dir = root_dir
        self._environ = {key: value for key, value in (environ or {}).items() if value}
        self._config = read_config(root_dir)

    @property
    def config(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._config))

    @property
    def original_environ(self) -> Mapping[str, str]:
        """启动时环境变量代理快照，environment 模式只读这一份。"""
        return self._environ

    def update(self, raw: Any) -> dict[str, Any]:
        """校验并落盘新配置，更新内存快照；文件写入失败时保留旧快照。"""
        saved = write_config(self.root_dir, raw)
        self._config = saved
        return self.config

    def resolve(self, target_url: str) -> str | None:
        """解析目标 URL 的当前生效代理。"""
        return resolve_proxy_url(self._config, target_url, self._environ)
