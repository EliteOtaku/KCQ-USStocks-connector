# KCQ-USStocks-connector — Agent Guide

KCQ 美股个人看盘连接器（数据源 `usstock`）：FastAPI + httpx + websockets 实现 KCQ market-data V2 与 connector network 控制面。

## 命令

| 命令 | 作用 |
| --- | --- |
| `uv sync` | 安装依赖（含 tzdata，Windows ZoneInfo 必需） |
| `uv run python server.py` | 启动连接器（默认 127.0.0.1:8096） |
| `uv run pytest -q` | 全量单测（不访问真实网络） |

## 架构边界

- `usstock/config.py`：环境变量与 symbols.json 的唯一入口；禁止在其他模块直接读 `os.environ`。密钥只在 Settings，不写日志/仓库。
- `usstock/network.py` / `network_api.py`：`<data_root>/network.json` 三态（direct/environment/manual）；所有出站（Massive HTTP、Finnhub WS、控制面测试）都经过 `NetworkManager.resolve`；PUT 后 `MarketDataRuntime.on_network_changed` 重建 Finnhub WebSocket。
- `usstock/market.py`：NYSE 常规盘日历、时区、周期桶与 09:30 锚聚合的纯函数；新周期/会话规则先改这里并补测试。
- `usstock/aggregator.py`：Finnhub 逐笔过滤、1 分钟聚合、2 秒迟到窗口、封口与迟到丢弃；已封口不改线。
- `usstock/massive.py`：唯一 Massive HTTP 客户端；`adjusted=false`、36 天 chunk（由 service 控制）、滑动窗口限流、失败映射与 Key 清理。
- `usstock/finnhub.py`：唯一 Finnhub WS 客户端；单连接 ≤50 标的、显式 `proxy=`（不跟随环境默认）、指数退避重连、状态回调。
- `usstock/storage.py`：SQLite 历史/实时分表 + 抓取区间表；历史与实时绝不混表。
- `usstock/service.py`：运行时；历史按需回填、实时表聚合、SSE 订阅分发与周期封口。

## 领域不变量（勿破坏）

1. 只做美东常规盘 `09:30–16:00`（半日市到 13:00）；夜盘/盘前/盘后绝不进入 K 线。
2. 周期只有分钟 `1/2/3/5/15/30/60/120/240` 与日历周期 `D/W/M`，`adjustment=none`，`aggregation=original`；其余必须返回 `UNSUPPORTED_CAPABILITY`。
3. 同一天不能混用 Finnhub 与 Massive 的分钟线：当天只查 `live_minute_bars`，之前交易日只查 `history_minute_bars`；日/周/月历史只查 `history_daily_bars`（Massive 日线），当天先由实时已封口分钟聚合成日线，再并入周线/月线。
4. 未封口更新为 `forming`，分钟结束后 + `late_grace_ms` 才 `closed`；迟到成交丢弃并计数；无成交不造分钟；分钟大周期不跨日，周线以周一起算，月线以自然月 1 日起算。
5. 未配置密钥时 probe 必须返回 `degraded` 而非崩溃；密钥不得进入错误文本、日志或仓库。
6. 交易日历目前是 2025–2027 的 NYSE 节假日与提前收盘日表；跨年需更新并补测试。
7. Massive 16:00 分钟柱混合收盘集合竞价与盘后成交，第一版排除。Massive 日线原始时间戳有交易日 00:00 ET 与前一日 21:00 ET 两种写法，必须经 `normalize_daily_timestamp` 归一为纽约零点；日线含收盘集合竞价，成交量口径与分钟聚合可能不同。

## 提交

- 只在用户明确要求时 commit/push；Conventional Commits。
- 文档、测试与实现同步更新；`docs/PROVIDER_SETUP.md` 面向普通用户和协助注册的 Agent，不写机器私密值。
