# FOMO — 半自动永续合约交易与信号雷达系统（Go）

面向 **Binance U 本位永续合约（USDⓈ-M Futures）** 的高性能半自动交易与异动监控引擎。

## 第一阶段已实现能力

* **Binance 全市场高并发行情接入**：`!miniTicker@arr` 扫盘 + 分片 `<symbol>@kline_1m` WebSocket（自动重连/心跳）+ 后台限频预热 `1d(20日高低点)`、`30m(200根历史压力支撑)`、`1m(300根合成3m/10m)`。
* **PIN 1K/2K 接针策略 + 不抵消星级评分引擎 (`+X / -Y`)**：
  * 阶梯仓位：`8-25%` 档位（默认 `200 USDT`）与 `25%+` 档位（默认 `400 USDT`）。
  * 精确微观指标：`Pin 1K/2K 振幅`、`针尖位置`、`成交重心(VWAP)`、`实体/BOLL宽度比 Q`、`3m M7/M14`、`30m 历史支撑/压力位聚类及确认次数`、`旧24h高低点`、`10m M14/中轨金叉基准偏离`。
  * **数据完整性熔断**：20 日高低点数据未就绪时自动暂停下单（仅推送警报）。
* **辅助雷达信号**：`3分钟步步低`（主流币）与 `【重点关注】接近 30 分钟压力位`（日K监控名单）。
* **风控与模拟盘闭环 (`PAPER` / `ALERT`)**：默认开启真实行情模拟撮合（含滑点/手续费模拟、2.5% 硬止损、可选止盈/移动止盈、冷却期、最大持仓与单日亏损熔断），所有配置与订单持久化到 SQLite WAL。
* **多渠道通知与 Bot 控制**：内置控制台日志、Telegram Bot（推送 + 指令交互控制）、飞书 Webhook、企业微信 Webhook，以及本地 REST API（`http://127.0.0.1:8080/api/status`）。

## 快速启动

1. 复制配置文件模板并按需修改（如填写代理 `proxy_url` 或 Telegram/飞书配置）：

```powershell
Copy-Item configs\config.example.yaml configs\config.yaml
```

2. 运行单元测试：

```powershell
go test ./...
```

3. 启动监控引擎（默认 `paper` 模拟盘模式，不涉及真实资金）：

```powershell
go run ./cmd/fomo -config configs/config.yaml
```

## 常用 Bot / API 指令

通过 Telegram Bot 直接发送，或通过 `POST http://127.0.0.1:8080/api/command` 调用：

* `/status` — 查看服务器当前配置、WS 状态、20 日历史预热进度、持仓与今日盈亏
* `/auto on` / `/auto off` — 一键开关自动下单
* `/mode alert` / `/mode paper` — 切换仅警报 / 模拟盘模式
* `/set sl 2.5` — 修改默认止损百分比
* `/set tp 0` — 修改固定止盈百分比（`0` 为手动平仓）
* `/set pin 200 400` — 修改 8-25% / 25%+ 两档下单金额
* `/set neg -1` — 修改负星放行门槛（如 `-1` 表示出现 `-2` 及以上仅警报不下单）
* `/watchlist` / `/watch add AGTUSDT` / `/watch del AGTUSDT` — 管理日K监控名单
* `/positions` / `/close AGTUSDT` / `/closeall` — 查看持仓与一键平仓
