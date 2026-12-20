"""网络配置契约、代理解析与控制面路由单测。"""
from fastapi.testclient import TestClient
import pytest

from helpers import FakeMassive, make_settings
from usstock.main import create_app
from usstock.network import NetworkManager, parse_config, read_config, resolve_proxy_url, write_config
from usstock.service import MarketDataRuntime


def test_network_config_validation_and_roundtrip(tmp_path) -> None:
    """三态契约严格校验并原子落盘；损坏文件显式报错。"""
    valid = [
        ({"mode": "direct"}, {"mode": "direct"}),
        ({"mode": "environment"}, {"mode": "environment"}),
        ({"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}, {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}),
        ({"mode": "manual", "proxy": {"scheme": "socks5", "host": "proxy.local", "port": 1080}}, {"mode": "manual", "proxy": {"scheme": "socks5", "host": "proxy.local", "port": 1080}}),
    ]
    for raw, expected in valid:
        assert parse_config(raw) == expected
    invalid = [
        None, {}, {"mode": "system"},
        {"mode": "direct", "proxy": {"scheme": "http", "host": "h", "port": 1}},
        {"mode": "environment", "extra": True},
        {"mode": "manual"},
        {"mode": "manual", "proxy": {"scheme": "https", "host": "h", "port": 1}},
        {"mode": "manual", "proxy": {"scheme": "http", "host": "h/path", "port": 1}},
        {"mode": "manual", "proxy": {"scheme": "http", "host": "h", "port": 0}},
        {"mode": "manual", "proxy": {"scheme": "http", "host": "h", "port": 65536}},
        {"mode": "manual", "proxy": {"scheme": "http", "host": "h", "port": True}},
    ]
    for raw in invalid:
        with pytest.raises(ValueError):
            parse_config(raw)
    assert read_config(tmp_path) == {"mode": "direct"}
    manual = {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}
    assert write_config(tmp_path, manual) == manual
    assert read_config(tmp_path) == manual
    (tmp_path / "network.json").write_text("{", encoding="utf-8")
    with pytest.raises(ValueError):
        read_config(tmp_path)


def test_proxy_resolution_modes() -> None:
    """direct/manual/environment 解析与 NO_PROXY 例外。"""
    target = "https://api.finnhub.io/api/v1/quote?symbol=AAPL"
    manual = {"mode": "manual", "proxy": {"scheme": "socks5", "host": "127.0.0.1", "port": 1080}}
    cases = [
        ({"mode": "direct"}, {"HTTPS_PROXY": "http://127.0.0.1:9000"}, None),
        (manual, {"HTTPS_PROXY": "http://127.0.0.1:9000"}, "socks5h://127.0.0.1:1080"),
        ({"mode": "environment"}, {"HTTPS_PROXY": "http://127.0.0.1:7890"}, "http://127.0.0.1:7890"),
        ({"mode": "environment"}, {"HTTP_PROXY": "http://127.0.0.1:7890"}, "http://127.0.0.1:7890"),
        ({"mode": "environment"}, {"HTTPS_PROXY": "http://127.0.0.1:7890", "NO_PROXY": ".finnhub.io"}, None),
    ]
    for config, env, expected in cases:
        assert resolve_proxy_url(config, target, env) == expected
    with pytest.raises(ValueError):
        resolve_proxy_url({"mode": "environment"}, target, {"HTTPS_PROXY": "ftp://127.0.0.1:21"})


def test_network_manager_persists_and_updates(tmp_path) -> None:
    """NetworkManager 保存配置并更新内存快照。"""
    manager = NetworkManager(tmp_path, environ={"HTTPS_PROXY": "http://127.0.0.1:9000"})
    assert manager.config == {"mode": "direct"}
    manual = {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}
    assert manager.update(manual) == manual
    assert manager.resolve("https://api.finnhub.io/api/v1/quote") == "http://127.0.0.1:7890"
    assert read_config(tmp_path) == manual
    with pytest.raises(ValueError):
        manager.update({"mode": "manual"})
    assert manager.config == manual


def test_network_control_endpoints_guard_persist_and_test(tmp_path) -> None:
    """控制面仅本机可访问，PUT 落盘并触发热应用，test 对候选配置做代理连接预检。"""
    settings = make_settings(tmp_path)
    runtime = MarketDataRuntime(settings, massive=FakeMassive(), enable_finnhub=False, run_tick_loop=False)
    app = create_app(settings, runtime)
    with TestClient(app, base_url="http://127.0.0.1:8094", client=("127.0.0.1", 50000)) as client:
        response = client.get("/api/v2/connector/network")
        assert response.status_code == 200
        assert response.json()["data"] == {"mode": "direct"}
        manual = {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}
        saved = client.put("/api/v2/connector/network", json=manual)
        assert saved.status_code == 204
        assert read_config(tmp_path) == manual
        assert client.get("/api/v2/connector/network").json()["data"] == manual
        bad = client.put("/api/v2/connector/network", content="not json", headers={"content-type": "application/json"})
        assert bad.status_code == 400
        failed = client.post(
            "/api/v2/connector/network/test",
            json={"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 1}},
        )
        result = failed.json()["data"]
        assert result["status"] == "failed" and result["stage"] == "proxy-connect"
        denied = client.get("/api/v2/connector/network", headers={"Origin": "http://evil.example"})
        assert denied.status_code == 403
