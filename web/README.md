# Matching Flash · 币币交易前端（兼容版）

从 `Matching Engine/web` 复制过来的币币交易页面，已按 Matching Flash 的接口与服务拆分完成适配：

- **下单 / 撤单**：不再走源项目的 Kafka HTTP 接口，改为调用 admin 兼容接口
  `POST /api/trade/orders` / `POST /api/trade/orders/cancel`，由 admin（8081）通过本项目的
  **Gateway TCP（9090，SBE 帧）** 受理；返回成功只代表 Gateway 已把委托写入 Order Submit WAL 队列，
  冻结 / 撮合结果异步体现在「当前委托」「历史委托」中。
- **WebSocket 行情推送**：盘口、最新成交与各周期最新 K 线共用 `exchange-websocket`
  的 `/ws/orderbook` 订阅与推送（默认 200ms 一帧，`orderbook` 消息附带 `trades` 与 `klines`）。
  交易页只在切换交易对 / 周期时通过 REST 查询一次历史 K 线集合（并合并一次内存最新 K 线），
  之后由 WebSocket 增量更新；最新成交列表同样由 WebSocket 实时推送，不再轮询历史成交接口。
- **机器人自动交易演示**：K 线面板右上角「开启自动交易 / 关闭自动交易」按钮调用 Admin
  `GET /api/v1/bot/status`、`POST /api/v1/bot/enable`、`POST /api/v1/bot/disable`；
  开启时把当前登录 JWT 作为请求体 `{"token":"..."}` 传给后端，Admin 校验 Token 后以 Token 中的
  `uid` 作为下单用户；下单抛出异常时 Admin 会立即中止自动交易。开启后 Admin 用币安最新价经
  **Gateway TCP 9090（SBE NewOrder 帧）** 持续下单，与交易页下单走同一条 TCP 链路。
- 只保留币币交易页面；源项目的后台管理页未复制，本项目后台监控仍在 Admin
  `http://127.0.0.1:8081/admin/`。
- **登录鉴权（JWT）**：右上角「登录」弹框使用 `sys_user` 用户名 + 密码调用
  `POST /api/auth/login`（Vite 代理 `/api/auth` → Admin 8081），成功后把 JWT 保存到
  `localStorage`（`mf.token`），随后所有 Admin 接口（`/api/admin/**`、`/api/trade/**`、
  `/api/v1/bot/**`）自动携带 `Authorization: Bearer <token>`；遇到 401 自动清除登录态并
  弹出登录框。内置账号 `dev007 / Aa123456`（Flyway V4，登录框默认填充；管理后台默认账号为
  `admin / admin`）；关闭
  `exchange.admin.security-enabled=false` 时可免登陆调试。Account / History / MarketData
  与 WebSocket 行情接口当前不校验 JWT。

## 接口映射

| 页面功能 | 调用接口 | 路由服务 |
|---|---|---|
| 交易对 | `GET /api/admin/symbols?page=0&size=200` | Admin 8081（MySQL `exchange_symbol`） |
| 币种精度 | 由交易对推导 | 基础币 `quantityScale`；计价币 `priceScale + quantityScale` |
| 资产余额 | `GET /api/account/balances?userId=` | Account 9103（新增只读端点） |
| K 线历史集合 | `GET /api/marketdata/klines?symbol=&interval=&limit=` | MarketData 9107（QuestDB `mf_kline`） |
| 最新 K 线 | `WS /ws/orderbook` 帧 `klines` 字段；首次加载附带 `GET /api/marketdata/klines/latest?symbol=` | WebSocket 9108 ← MarketData 9107（内存聚合） |
| 订单簿 | `WS /ws/orderbook` 帧 `bids` / `asks`（REST 降级实现保留在 `fetchOrderBook`） | WebSocket 9108 ← Order 盘口快照队列 |
| 最新成交 | `WS /ws/orderbook` 帧 `trades` 字段；REST 降级 `GET /api/marketdata/trades?symbol=&limit=` | WebSocket 9108 / MarketData 9107（内存成交缓存） |
| 下单 | `POST /api/trade/orders` → Gateway TCP 9090 NewOrder SBE | Admin 8081 → Gateway |
| 撤单 | `POST /api/trade/orders/cancel` → Gateway TCP 9090 CancelOrder SBE | Admin 8081 → Gateway |
| 当前委托 | `GET /api/admin/orders/live?userId=&status=ACTIVE` | Admin 8081 → Order Aeron 查询 |
| 历史委托 | `GET /api/history/orders/user?userId=&size=` | History 9106（QuestDB `order_history`） |
| 历史成交 | `GET /api/history/trades/user?userId=&size=` | History 9106（QuestDB `mf_trade`） |
| 历史流水 | `GET /api/history/funds-flow/user?userId=&size=` | History 9106（QuestDB `mf_funds_flow`） |
| 登录（JWT） | `POST /api/auth/login`（用户名/密码 → `{token, userId, username, ...}`） | Admin 8081（BCrypt 校验 `sys_user`） |
| 登录态 | 请求头 `Authorization: Bearer <token>`（保存在 `localStorage` 的 `mf.token`）；401 时自动弹出登录框 | Admin 8081（`/api/**`） |
| 模拟充值 | `POST /api/trade/recharges` | Admin 8081 → Account Aeron RPC |
| 机器人状态 / 开关 | `GET /api/v1/bot/status`、`POST /api/v1/bot/enable`（请求体 `{"token":"<登录 JWT>"}`）、`POST /api/v1/bot/disable` | Admin 8081（以 Token 用户身份、按币安行情经 Gateway TCP 9090 下单） |

## 数值口径

Matching Flash 的 Order/Account 以 `price × quantity` 原值冻结和结算，不做额外精度换算。
前端把币种 `rawScale` 对齐到账本口径：

- 基础币 `rawScale = 交易对 quantityScale`（默认 BTC/ETH = 8）
- 计价币 `rawScale = priceScale + quantityScale`（默认 USDT = 2 + 8 = 10）

这样前端 `exactQuoteAmount(price, quantity)` 与后端冻结金额 `price * quantity` 完全一致，
`formatDisplayUnits` 展示成交额时也能还原为正常报价单位。

## 限制 / 后续

- 撮合支持 **LIMIT / MARKET**：以数量为基准 `min(taker 剩余量, maker 剩余量)`、成交金额
  `floor(price × quantity)`；金额为 0 的微尘不产生成交，挂单/吃单微尘剩余按终态收尾并退回未使用冻结。
  市价单按 IOC 永不挂单，市价买入按 `amount` 计价币预算约束成交数量、余量退回；市价卖单按数量成交。
- 订单簿由撮合引擎原始深度快照经 WebSocket 推送（非当前委托聚合）；最新成交与 K 线也随同一帧
  推送，K 线历史集合仍在首次加载 / 切换周期时通过 REST 查询。
- 历史委托 / 成交 / 流水依赖 History 服务与 QuestDB（`history.enabled=true` 且 QuestDB 已启动）；
  History 服务不可用时对应面板会显示 503/连接错误。
- Gateway 受理后资金不足等冻结拒绝由 Order/Account 异步处理，体现在历史委托 `REJECTED`，
  不会出现在下单接口的同步响应里。
- `config/market.properties` 的 `market.symbols` 顺序决定 Gateway `symbolId`（1 起），
  admin 新增交易对需同步配置并重启服务。

## 启动

1. 启动本项目核心服务（WAL / History / Account / MarketData / Order / Gateway）与 Admin（8081），
   例如 `.\\scripts\\start-cluster.ps1` + `.\\scripts\\start-admin.ps1` 或
   `.\\scripts\\start-monolith.ps1`。
2. 启动前端开发服务器：

```bash
cd web
npm install
npm run dev
```

打开 <http://localhost:5173>。Vite 代理默认指向本机各服务（可用环境变量覆盖）：

```bash
VITE_PROXY_TARGET_ADMIN=http://127.0.0.1:8081
VITE_PROXY_TARGET_ACCOUNT=http://127.0.0.1:9103
VITE_PROXY_TARGET_HISTORY=http://127.0.0.1:9106
VITE_PROXY_TARGET_MARKETDATA=http://127.0.0.1:9107
VITE_PROXY_TARGET_WS=http://127.0.0.1:9108
```

构建：

```bash
npm run build   # tsc 类型检查 + vite build，产物在 dist/
```
