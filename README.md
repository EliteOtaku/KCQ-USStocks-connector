# KCQ-USStocks-connector

KCQ 的美股个人看盘数据源连接器（数据源 ID：`usstock`），实现 KCQ market-data V2 与 connector network 控制面。

- 当天实时：Finnhub WebSocket 逐笔成交 → 按美东常规盘过滤 → 本地聚合成 1 分钟 K 线 → SSE 推送 `forming` / `closed`。
- 之前交易日历史：分钟线按需从 Massive Basic 拉取 1 分钟聚合线，只缓存常规盘 `09:30–16:00` 分钟；日/周/月线历史按需拉取 Massive 日线并缓存。
- 周期：分钟 `1/2/3/5/15/30/60/120/240` 以 `09:30 ET` 为锚，不跨日拼接；日历周期 `D` / `W` / `M` 分别按纽约自然日、周一起算的周、自然月聚合；不复权。
- 不提供：盘前/盘后/夜盘、季线/年线、分时、足迹、全市场搜索。

> 口径声明：日内分钟由 Finnhub 逐笔成交本地聚合，历史分钟由 Massive 1 分钟线回填；日/周/月线历史来自 Massive 日线聚合，当天日线由实时常规盘分钟聚合。仅常规交易时段、不复权，非交易所官方 K 线，盘中可能缺分钟，成交量口径可能不完整，仅个人参考。

## 前置条件与注册

使用前需要 `MASSIVE_API_KEY`（Massive Basic，历史）与 `FINNHUB_API_KEY`（Finnhub Free，实时）。手动注册步骤、Agent 协助清单、安全边界与代理配置见 [docs/PROVIDER_SETUP.md](docs/PROVIDER_SETUP.md)。

## 启动

```powershell
uv sync
uv run python server.py
```

默认监听 `http://127.0.0.1:8096`。在 KCQ 主仓使用 `pnpm connector usstock` 启动。

首次需要代理时，在 KCQ「设置 → 数据源 → 美股·逐笔聚合（实验）→ 网络代理」配置 `manual`，并填写你可用的 HTTP/SOCKS 代理地址（示例为 `http` `127.0.0.1` `7890`，按实际修改）。也可直接调用：

```powershell
# 测试候选代理并保存（仅本机回环可访问）
curl.exe -X POST http://127.0.0.1:8096/api/v2/connector/network/test -H "Content-Type: application/json" -d '{"mode":"manual","proxy":{"scheme":"http","host":"127.0.0.1","port":7890}}'
curl.exe -X PUT http://127.0.0.1:8096/api/v2/connector/network -H "Content-Type: application/json" -d '{"mode":"manual","proxy":{"scheme":"http","host":"127.0.0.1","port":7890}}'
```

## 自选清单

连接器只服务配置里的 ≤50 只美股/ETF。未配置时使用内置示例：`SPY, QQQ, AAPL, MSFT, NVDA`。

- 环境变量：`USSTOCK_SYMBOLS=AAPL,MSFT,SPY`（优先）。
- 或 `<data_root>/symbols.json`：`["AAPL", {"symbol":"SPY","name":"SPDR S&P 500 ETF Trust","type":"etf"}]`。
- 数据目录：默认项目下 `data/`，可用 `KCQ_USSTOCK_DATA_ROOT` 覆盖；SQLite 文件为 `<data_root>/market.sqlite3`。

## 协议端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/v2/market-data/sources/usstock/probe` | 数据源状态、市场模型 `US`、能力声明 |
| POST | `/api/v2/market-data/instruments/search` | 只在自选清单内检索 |
| POST | `/api/v2/market-data/bars` | 分钟与日/周/月 K 线分页（`beforeTimestamp` 排他） |
| POST | `/api/v2/market-data/trading-calendar` | 未来交易日（纽约午夜 UTC 毫秒） |
| GET | `/api/v2/market-data/sources/usstock/stream?instruments=usstock:AAPL&period=1&adjustment=none&aggregation=original` | SSE：`hello` / `bar` / `ping` |
| GET/PUT | `/api/v2/connector/network` | 代理配置读取/保存 |
| POST | `/api/v2/connector/network/test` | 用候选配置测试上游连通性 |
| GET | `/health/live`、`/health/ready` | 探活/就绪 |

错误沿用协议 V2 信封：成功 `{data, requestId}`，失败 `{error:{code,message},requestId}`，非 2xx 状态码保留错误码。

## 数据口径与边界

1. 时间全部按 `America/New_York` 处理；夏令时、半日市（13:00 提前收盘）、节假日见 `usstock/market.py`。
2. 常规盘定义 `[09:30:00, 16:00:00)`（半日市 `[09:30:00, 13:00:00)`）；盘前、盘后、夜盘全部排除。
3. Massive 分钟线先过滤再缓存；实测 2026-12-18 AAPL：`09:30` 柱开盘价与日线开盘价一致，`16:00` 分钟柱混有收盘集合竞价与盘后成交，故第一版不纳入 `16:00` 柱，收盘价取 `15:59` 分钟最后一笔；正式收盘集合竞价价格不包含在第一版中。
4. Finnhub 成交过滤：时间必须在常规盘内，价格/成交量 > 0，条件码屏蔽 `T`（Form T 盘外）、`U`（盘外乱序）、`I`（零股）、`W`（均价）、`P`（前参考价）、`37`（零股）；未确认的数字组合码不擅自屏蔽。
5. 每秒成交即时更新当前分钟 `forming`；分钟结束后等 2 秒封口并发送 `closed`；已封口分钟不再修改，迟到成交丢弃并计数；没有成交的分钟不生成 K 线。
6. 大周期按 09:30 锚定并只在同一交易日分钟线内聚合；5 分钟最后一段为 15:55–15:59，4 小时为 09:30–13:29 与 13:30–15:59（以包含分钟起点计）。
7. 历史与实时分表：当天只来自 `live_minute_bars`，之前交易日只来自 `history_minute_bars`；不混来源。当天已封口分钟落盘，重启恢复；历史按 36 天分块按需拉取并缓存，节省 Massive 每分钟 5 次额度。
8. 连接器不支持复权（只声明 `none`），只使用 `adjusted=false` 的原始价格；不提供分时/足迹。
9. 日/周/月线：历史来自 Massive `1/day` 聚合，交易日时间戳统一归一为纽约零点；Massive 日线含收盘集合竞价，成交量口径与本地分钟聚合可能不同。当天先由实时常规盘分钟聚合成日线，再并入周线/月线；周线时间戳为周一纽约零点，月线为自然月 1 日纽约零点。Massive Basic 历史约 2 年，日线最多约 500 根、周线约 100 根、月线约 25 根；季线/年线因历史不足暂不提供。

## 测试

```powershell
uv run pytest -q
```

31 条单元测试覆盖交易日历/时区/半日市/常规盘边界、分钟与日/周/月周期桶及聚合、逐笔过滤与聚合、迟到成交、SSE forming/closed、重启恢复、Massive 分钟/日线解析与时间戳归一、错误映射/限流、网络三态与控制面安全、协议校验与信封。

## 直接连接 KCQ 主仓

- 主仓 `DataSource.usstock`、`sourceRegistry`、`builtinProviders` 与 `scripts/connectors.mjs` 已接入；`pnpm connector usstock` 启动本目录。
- 来源说明与免责声明写在数据源注册表，由 KCQ 数据源界面显示。
