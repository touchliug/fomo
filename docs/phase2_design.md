# FOMO 第二阶段详细技术设计方案（策略补齐 + Binance 双向持仓实盘执行）

> [!NOTE]
> 本文档基于第一阶段已落地的 Go 引擎与 20 张真实运行截图逆向校验结果编写，并已确认以下核心业务前提：
> 1. **日 K · 放量下跌追空**：采用默认规则（`5m` 成交量 ≥ 近 20 根均量 `3.0x` + 阴线实体跌幅 ≥ `2.0%` + 跌破前低或 30m 支撑，市价开空 `200 USDT`）。
> 2. **ETH 单边价差策略**：`5m` 滑动时间窗口，**逆势接针**（5m 暴涨满价差开空 / 暴跌满价差开多）。
> 3. **Binance 实盘账户模式**：**双向持仓（Hedge Mode，`dualSidePosition = true`）**，所有实盘下单、止损与平仓严格携带 `positionSide`（`LONG` / `SHORT`）。

---

## 1. 第一阶段公式与信号引擎对齐（Phase 2A-1）

对照实拍日志与群聊说明，需先对现有指标、星级和辅助雷达完成 5 项精确校准：

### 1.1 `2K 合成 · 当前 1m 实体` 公式修正
* **现状**：`indicator.Cur1mBodyPct` 使用 `|Close - Open| / Open * 100`。
* **校准**：实测 `AGTUSDT (3.63%)` 与 `DRIFTUSDT (4.93%)` 均为当前 1m 的单边极值振幅：
  * 做空方向：`(cur.High - cur.Open) / cur.Open * 100`
  * 做多方向：`(cur.Open - cur.Low) / cur.Open * 100`

### 1.2 实体 / BOLL 宽度比 `Q` 阈值下调
* **现状**：默认 `boll_body_q_threshold = 2.5`。
* **校准**：默认调整为 **`1.3`**（截图实测 `Q=1.368`、`1.522`、`1.926` 均触发 `-1 星`），保留配置热调。

### 1.3 高价币（`> 30 USDT`）与普通币分档规则
在 `PinConfig` 中新增高价币分档参数（默认 `high_price_threshold: 30.0`）：

| 维度 | 普通币（`Price <= 30 USDT`） | 高价币（`Price > 30 USDT`，如 BTC/ETH/BNB/LTC/ZEC） |
| :--- | :---: | :---: |
| `Pin 1K / 2K` 触发起步振幅 | `8.0%` | **`1.0%`** |
| `10m M14/中轨` 交叉参考幅度 | `10.0%` | **`5.0%`** |
| 10m BOLL 刺穿自动接针条件（可选开关） | 当前 1m 刺穿前一根 10m BOLL 宽度 ≥ `50%` 且单边涨幅 ≥ `4%` 且处于针尖 | 当前 1m 刺穿前一根 10m BOLL 宽度 ≥ `50%` 且单边涨幅 ≥ `0.2%` 且处于针尖 |

### 1.4 星级评分与诊断文案补齐
在 `internal/strategy/pin.go` 中补齐以下规则（保持 `+X / -Y` 不抵消）：
1. **假突破回落支持 `+1 星`**：
   * 做空：`cur.High > res.Price && price < res.Price`（冲过已收线 `30m` 历史压力后回到其下）→ `PosStars++`，文案：`冲过压力后回到其下 · 开空支持+1`。
   * 做多（对称）：`cur.Low < sup.Price && price > sup.Price` → `PosStars++`，文案：`跌破支撑后回到其上 · 开多支持+1`。
2. **连续同向动量统计升级**：
   * 统计连续上涨/下跌根数 `n`（`n >= 2` 均给 `+1 星`，文案按实际输出 `2涨后上涨` / `3涨后上涨`）。
   * 反向急拉（如 `2跌后上涨`）不加星，输出 `2跌后上涨，注意压力位 <px> (<k>次确认)`。
3. **3m 均线顺逆势提示补全**：
   * 做空时若 `M7 < M14`：不扣星、不加星，输出 `反弹候选，不仅凭均线+1`。

### 1.5 辅助雷达升级
1. **接近 `30m` 支撑位预警**：在 `AuxiliaryEngine` 中对称增加 `SignalNear30mSupport`（`【重点关注】接近 30 分钟支撑位`），默认距离阈值放宽至 **`1.2%`**。
2. **完整版 `3分钟步步高 / 3分钟步步低` 状态机**：
   * 引入 `3m` 周期的 `M3 / M7 / M14`，记录 `M7/M14` 交叉时间点。
   * **确认条件（`已确认`）**：交叉后形成连续同向台阶（如 `3 个 6 分钟台阶` 或 `4 个 9 分钟台阶`）、累计净幅 ≥ 门槛（`0.30%` / `0.60%`）、趋势效率 `|净位移| / 累计波幅 >= 10%`、且交叉后 `3m M7` 贴合率 ≥ `80%`。
   * **结束条件（`形态结束`）**：已收盘 `3m` K 线实体至少 **`20%`** 位于 `M14` 反向一侧时推送形态结束提醒（纯观察不下单）。

---

## 2. 第二阶段三大新增策略（Phase 2A-2）

所有新策略均**先在 `PAPER` 模拟盘完整跑通并落库，再接入 `LIVE` 实盘**。

### 2.1 策略二 A：日 K 名单 · 档位 2 每分钟移动限价挂单
* **配置项**（复用 `DailyWatchlistConfig`）：
  * `auto_limit_tier2_enabled`（默认 `false`）
  * `auto_limit_rise_pct`（默认 `15.0`，支持热改为 `10.0` 等）
  * 挂单金额：使用 `Pin.Tier2OrderUSDT`（默认 `400 USDT`）
* **执行机制**（按每分钟 `1m` 新 K 线开盘触发）：
  1. 仅针对 `DailyWatchlist.Symbols` 中**当前无空仓持仓**且不处于冷却期的币种。
  2. 计算目标限价：`limitPrice = cur1m.Open * (1 + auto_limit_rise_pct / 100)`，按 `TickSize` 向上/就近裁剪。
  3. 计算数量：`qty = Tier2OrderUSDT / limitPrice`，按 `StepSize` 向下裁剪并校验 `>= MinQty` 与 `>= MinNotional`。
  4. 若该币种上一分钟已有未成交的移动限价空单：
     * 价格变化 `< 0.2%` 时跳过改单（节省 API 权重）；
     * 否则先撤销旧 `LIMIT` 单（确认撤单结果，若在撤单前已成交则立即转入持仓止损流程），再挂新单。
  5. 成交后立刻绑定默认硬止损（`2.5%`）。
* **模拟盘撮合支持**：`PaperExecutor` 新增 `RestingLimitOrder` 管理，每次 `OnPriceTick` / `OnKline1m` 检查 `cur.High >= order.LimitPrice` 即按 `order.LimitPrice` 成交（零滑点限价成交，收取 Maker 手续费 `paper_maker_fee_bps`，默认 `2 bps`），并立即生成 `Position` 与硬止损。

### 2.2 策略二 B：日 K 名单 · 5m 放量下跌追空
* **数据准备**：在 `market.Hub` 中增加 `agg5m` 与 `Closed5m` 环形缓冲区（容量 `120`，并在 `Seed1m` 预热 300 根 1m 时自动聚合出最近 60 根 `5m` K 线）。
* **配置项**（在 `DailyWatchlistConfig` 中补充默认参数）：
  * `volume_drop_short_enabled: true`
  * `volume_drop_order_usdt: 200.0`
  * `volume_drop_vol_mult: 3.0`（成交量 ≥ 近 20 根 `5m` 均量的 `3.0` 倍）
  * `volume_drop_min_body_pct: 2.0`（阴线实体跌幅 `(Open - Close) / Open >= 2.0%`）
* **触发条件**（对 `DailyWatchlist.Symbols`，在 `5m` 收线或实时达到极端条件时评估，防抖 + 冷却）：
  1. 当前/刚收线 `5m` 为阴线且 `(Open - Close) / Open >= 2.0%`；
  2. `Volume >= SMA20(Closed5m.Volume) * 3.0`；
  3. 满足**破位条件**之一：收盘价跌破最近 10 根 `5m` 最低价，或跌破最近一个已确认的 `30m` 历史支撑位。
* **执行**：发出 `SignalDailyVolDropShort`（`Side = "SELL"`，`SuggestedOrderUSDT = 200`），通过统一风控网关后市价开空并挂硬止损。

### 2.3 策略三：ETH 专属价差策略（`ETHUSDT`）
1. **单边大价差逆势接针**（`ETH.Enabled`）：
   * **窗口**：滑动 **`5m`**（使用最近 5 根 1m K 线，含当前未收线 1m）。
   * **触发公式**：
     * 暴涨接空：`winOpen = bar[now-4].Open`（或 5m 窗口最低价 `winLow`），当 `cur.High - winLow >= UnilateralSpreadUSDT`（如 `100` 或 `40 USDT`）且现价处于窗口上半区（`PinTip >= 0.6`）→ 触发 `SignalETHSpreadUp`（`SELL`）。
     * 暴跌接多：当 `winHigh - cur.Low >= UnilateralSpreadUSDT` 且现价处于窗口下半区 → 触发 `SignalETHSpreadDown`（`BUY`）。
   * **下单数量**：固定 `ETH.OrderQtyETH`（如 `2` 或 `10 ETH`，折算 `NotionalUSDT = qty * price` 参与单笔上限风控校验），自动绑定默认硬止损 `2.5%`。
2. **小价差自动移动挂单（手动平仓模式）**（`ETH.ManualCloseLimitEnabled`）：
   * 每分钟在 `ETHUSDT` 当前 `1m` 开盘价上方 **`+ManualCloseRiseSpreadUSDT`**（默认 `+25 USDT`）挂 `ManualCloseLimitQtyETH`（默认 `2 ETH`）的限价空单。
   * 成交后**仅挂硬止损 `2.5%`，不自动止盈**，立即推送强提醒由人工或 `/close ETHUSDT` 平仓。

---

## 3. 统一执行层与 Binance 双向持仓实盘引擎（Phase 2B）

### 3.1 统一 `Executor` 接口抽象
在 `internal/execution/executor.go` 中抽象统一接口，`cmd/fomo/main.go`、`notify.CommandRouter` 和 `api.Server` 面向接口编程，彻底解耦 `PAPER` 与 `LIVE`：

```go
type LimitOrder struct {
    ClientOrderID string    `json:"client_order_id"`
    OrderID       string    `json:"order_id"`
    Mode          string    `json:"mode"`
    Symbol        string    `json:"symbol"`
    Strategy      string    `json:"strategy"`
    Side          string    `json:"side"`          // BUY | SELL
    PositionSide  string    `json:"position_side"` // LONG | SHORT
    Price         float64   `json:"price"`
    Quantity      float64   `json:"quantity"`
    NotionalUSDT  float64   `json:"notional_usdt"`
    ManualClose   bool      `json:"manual_close"`
    CreatedAt     time.Time `json:"created_at"`
}

type Executor interface {
    Mode() string
    OpenCount() int
    HasOpen(symbol string) bool
    HasOpenSide(symbol, posSide string) bool
    Positions() []Position
    OpenLimitOrders() []LimitOrder

    OpenMarket(ctx context.Context, sig strategy.Signal, notionalUSDT float64, cfg config.Config) (Position, error)
    UpsertLimitOrder(ctx context.Context, req LimitOrder, cfg config.Config) (LimitOrder, error)
    CancelLimitOrder(ctx context.Context, symbol, strategy string) error

    CloseSymbol(ctx context.Context, symbol string, markPrice float64, reason string, cfg config.Config) ([]CloseReceipt, error)
    CloseAll(ctx context.Context, priceLookup func(string) (float64, bool), reason string, cfg config.Config) []CloseReceipt
}
```

> **双向持仓兼容**：`Position` 与 `orders` 表增加 `position_side`（`LONG` / `SHORT`）及 `stop_order_id` 字段；内存持仓 Map 键由 `symbol` 升级为 `symbol + ":" + positionSide`（同一币种在极端情况下允许清晰区分多/空单，默认风控仍可按 `HasOpen(symbol)` 禁止同币种同时双开）。

### 3.2 Binance 双向持仓（Hedge Mode）实盘 API 契约
在 `internal/exchange/binance/trade.go` 中实现 HMAC-SHA256 签名客户端（自动对齐服务器时间戳 `/fapi/v1/time` 防 `-1021` 报错）：

| 操作 | Binance 端点与核心参数（Hedge Mode） | 关键注意 |
| :--- | :--- | :--- |
| **启动前置检查** | `GET /fapi/v1/positionSide/dual` | 必须返回 `dualSidePosition: true`，否则拒绝切入 `LIVE` 并推送错误告警 |
| **设置杠杆/保证金** | `POST /fapi/v1/leverage`、`POST /fapi/v1/marginType` | 按币种首次下单前缓存设置（忽略 `-4046 No need to change margin type`） |
| **市价开空 / 开多** | `POST /fapi/v1/order` (`type=MARKET`, `side=SELL, positionSide=SHORT` 或 `side=BUY, positionSide=LONG`, `newClientOrderId=FOMO-...`, `newOrderRespType=RESULT`) | **双向持仓严禁同时传 `reduceOnly`**，方向完全由 `side + positionSide` 决定 |
| **限价挂单（移动挂单）** | `POST /fapi/v1/order` (`type=LIMIT`, `timeInForce=GTX` 或 `GTC`, `side=SELL, positionSide=SHORT`) | 建议使用 `GTX`（Post-Only）防挂单价瞬穿变成吃单 |
| **原子挂硬止损单** | `POST /fapi/v1/order` (`type=STOP_MARKET`, `side=BUY, positionSide=SHORT` 或 `side=SELL, positionSide=LONG`, `stopPrice=...`, `closePosition=true` 或精确 `quantity`, `workingType=MARK_PRICE`) | 优先使用精确 `quantity`（匹配该仓位成交量），`workingType` 默认 `CONTRACT_PRICE` 或 `MARK_PRICE` 可配 |
| **市价平仓** | `POST /fapi/v1/order` (`type=MARKET`, 平空 `side=BUY, positionSide=SHORT` / 平多 `side=SELL, positionSide=LONG`, `quantity=...`) | 平仓成功后自动撤销关联的 `stop_order_id` |

### 3.3 精度裁剪模块 (`internal/exchange/binance/precision.go`)
所有实盘订单提交前必须经过统一裁剪器（使用 `hub.Filter(symbol)`）：
1. 价格按 `TickSize` 舍入（避免浮点尾差，转为精确小数位字符串）；
2. 数量按 `StepSize` **向下取整**；
3. 校验 `qty >= MinQty` 且 `qty * price >= MinNotional`，不满足直接拒绝并上报清晰原因。

### 3.4 原子止损保护与失败兜底（资金安全核心）
```mermaid
sequenceDiagram
    participant Strat as 策略/风控
    participant Live as LiveExecutor
    participant BN as Binance Futures REST
    participant Notify as 紧急告警

    Strat->>Live: OpenMarket(SELL, SHORT, 200U)
    Live->>BN: POST /fapi/v1/order (MARKET, newClientOrderId)
    alt 网络超时/未知结果
        Live->>BN: GET /fapi/v1/order (按 clientOrderId 查单)
    end
    BN-->>Live: FILLED (avgPrice, executedQty)
    loop 最多重试 3 次 (间隔 200ms / 500ms / 1s)
        Live->>BN: POST /fapi/v1/order (STOP_MARKET, 2.5%)
    end
    alt 3 次挂止损均失败
        Live->>BN: 立即发送反向 MARKET 强平单 (裸奔保护)
        Live->>Notify: 发送最高级别🚨告警
    else 止损单挂载成功
        Live->>Notify: 推送 ✅ 自动下单回执 + 止损单号
    end
```

### 3.5 User Data Stream 实时同步与对账（`internal/exchange/binance/userdata.go`）
1. 启动 `LIVE` 模式时调用 `POST /fapi/v1/listenKey` 获取 `listenKey`，连接 `wss://fstream.binance.com/ws/<listenKey>`。
2. 后台每 **25 分钟** 调用 `PUT /fapi/v1/listenKey` 保活；若返回 `-1125` 立即重新申请并重连。
3. 监听 `ORDER_TRADE_UPDATE` 与 `ACCOUNT_UPDATE`：
   * 移动限价单（`LIMIT`）成交 → 自动建仓并立即执行 **3.4 原子挂止损流程**；
   * 止损单触发或在 Binance App 手动平仓 → 实时更新 SQLite 订单状态、计算已实现盈亏并推送平仓回执、自动撤销多余的残留止损单。
4. **启动对账 & 60 秒低频兜底对账**：调用 `GET /fapi/v2/positionRisk` 与 `GET /fapi/v1/openOrders`，校验本地持仓与交易所真实仓位一致性，发现不一致立即同步并推送告警。

---

## 4. 实盘硬风控与安全闸门升级

在 `RiskConfig` 新增以下实盘保护项：
1. **单笔下单名义价值硬上限**（`max_single_order_usdt`，默认 **`1000.0`**）：防止误把 `ETH` 配成 `10 ETH`（数万 USDT）直接打进实盘，超出上限直接拒单。
2. **切入 `LIVE` 二次确认机制**：
   * 发送 `/mode live` 不会立即切换，而是生成 60 秒有效的随机确认码（如 `/mode live confirm A3F9`）并回显当前风控上限与余额概览；
   * 同时要求 `BINANCE_API_KEY`、`BINANCE_API_SECRET` 已配置且账户通过 `dualSidePosition == true` 检查。
3. **单日亏损熔断联动关停**：触发 `DailyMaxLossUSDT` 时，自动将 `cfgMgr` 的 `AutoOrder` 置为 `false` 持久化到 SQLite，并立即广播一次最高级别熔断通知（防止重复刷屏）。

---

## 5. Vue 前端控制台同步升级（Phase 2C）

1. **顶部模式栏**：新增 `LIVE 实盘` 按钮（点击弹出带二次确认码输入框的红色风险确认框）。
2. **参数与名单页**：
   * 补齐第二阶段可热调开关与参数：`日K名单·档位2 自动挂单开关 + 上涨幅度%`、`日K 5m 放量下跌开空开关 + 金额`、`ETH 单边价差开关 + 价差/数量`、`ETH 2ETH 手动平仓移动挂单开关 + 上涨价差`、`单笔最大名义价值上限`。
3. **挂单监控 Tab**：新增「活跃限价挂单」视图，实时展示移动挂单的币种、方向、挂单价、距离现价百分比、最近刷新时间，支持单笔撤单。

---

## 6. 推荐分阶段落地顺序

| 子阶段 | 范围 | 验收标准 |
| :--- | :--- | :--- |
| **Phase 2A** | 1) 对齐 4 处公式/星级 + 高价币分档 + 完整版 3m 步步高/低 + 30m 支撑位<br>2) 实现 `5m` 聚合、日 K 移动挂单、日 K 放量下跌、ETH 5m 逆势接针 & +25U 挂单（先跑通 `PAPER` 模拟撮合）<br>3) 单日亏损熔断自动关 `auto_order` | 全部新增单元测试通过；模拟盘完整跑通市价开仓 + 限价挂单撮合 + 移动止盈/硬止损 |
| **Phase 2B** | 1) 抽象 `Executor` 接口并升级 `orders` 表支持 `position_side` / `stop_order_id`<br>2) 实现 Binance HMAC 签名下单、精度裁剪、双向持仓原子止损（含失败强平保护）、User Data Stream 与启动对账<br>3) 实现 `/mode live confirm` 二次确认与单笔金额硬上限 | Mock Binance REST/WS 集成测试全部通过；可在 Binance Futures Testnet 实测开平仓与止损联动 |
| **Phase 2C** | 更新 Vue 控制台（新增二期策略开关、活跃挂单 Tab、LIVE 确认弹窗）并重新打包单文件 `fomo.exe` | `build.ps1` 一键构建通过，浏览器端所有新增开关、挂单与指令实测可用 |
