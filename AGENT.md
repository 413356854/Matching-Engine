# AGENT.md

## 数据库写入边界（强制）

- `exchange-order`、`exchange-account` 两个模块禁止直接 insert/update 任何数据库表：禁止 JDBC、SQL、ORM/MyBatis、QuestDB（ILP/HTTP）等直接写入方式，也禁止直接持有数据库连接或数据源。
- 需要持久化的业务数据，只能由这两个模块把消息带出去：**委托终态历史 `order_history` 走每个 Order Slot 的 `order-slot-N-history-aeron`（默认 Stream 1300+N），撮合成交历史 `mf_trade` 走 `order-slot-N-trade-aeron`（默认 Stream 1400+N），账户资金流水 `mf_funds_flow` 走 `account-funds-flow-aeron`（默认 Stream 1600）**，三者均由 history 服务（`--service=history`）经 Aeron Archive 录制/按 checkpoint 回放后写 QuestDB，Order/Account 不得直连数据库。被拒委托等其余历史事件仍走 Kafka topic（默认 `mftp.history.events`），由 `exchange-history` 统一处理。
- 除上述 `order_history`、成交 `mf_trade` 与账户资金流水 `mf_funds_flow` 三条专用 Aeron 历史链路外，其他历史数据不使用 Aeron 传输。`order_history` 只记录委托终态（FILLED/CANCELED/REJECTED），不得借此恢复逐事件快照写入；任意终态（FILLED/CANCELED/REJECTED）都须生成一条终态委托历史并从活动 `orders` 移除订单，成交每次撮合产生一条 `TradeHistoryRecord` 走成交专用队列（同成交不会因 Maker/Taker 双方重复写）。`OrderService` 不保存 `results` 结果表，也不做 orderId 幂等/重复判断：重复请求由外部接入模块（如接口请求模块）拦截，进入 Order 的一定是新委托。压测（`loadtest.mainchain.enabled=true`）的唯一代码区别是 history 服务跳过 QuestDB insert（仍消费排空三条队列），`OrderService`/`AccountEngine` 等业务代码不得再按 loadTestMode 分支，终态移除、归档与成交/资金流水历史路径在普通模式和压测模式一致。
- `com.exchange.common.history.HistorySink#onOrder`（以及同一出口的 `onReject`；旧 `onTrade`/`onFundsFlow` 保留接口兼容）只是 Order 热路径上的拒单等事件出口：只能构造消息并写入 Kafka topic，不得在这两个模块中执行数据库写入，也不得将 QuestDB 写入器或其他存储实现直接注入这两个模块。成交由 `OrderService.onTrade → TradeHistorySink` 进入每 lane 的成交缓冲；账户资金流水由 `AccountEngine → FundsFlowSink`（`AeronFundsFlowSink`）在 Account Slot 入站 WAL 信封批次末尾封装为 `FundsFlowBatchCodec` 批次发出，不走 Kafka。
- Order/Account 启动装配不得调用 `HistorySchema.ensure`、建立 QuestDB/其他数据库连接或执行 DDL；建表、查询和后续 Kafka 消费落库由 `exchange-history` 及其运维入口负责。
- 历史数据落库由 `exchange-history` 负责；需要新增或修改持久化逻辑时，应改动 `exchange-history`，不要在上述两个模块新增 DAO、SQL、JDBC 或 QuestDB 写入代码。
- 不得恢复 `OrderService#publishOrder(OrderRecord, long)` 这种随委托事件逐条更新快照的方式；`OrderService` 不再逐条调用 `HistorySink#onOrder`，`mf_order` 快照后续由影子状态定时全量备份负责。终态 `OrderHistorySink`（`OrderHistoryRecord` → `order_history`）、成交 `TradeHistorySink`（`TradeHistoryRecord` → `mf_trade`）与资金流水 `FundsFlowSink`（`FundsFlowRecord` → `mf_funds_flow`）是三条独立的 Aeron 归档链路：每张委托只发一条终态记录、每笔撮合成交只发一条成交记录、每次余额变动只发一行资金流水；history 每写入一批记录后更新一次对应 Stream 的 `aeron_checkpoint`。

## 启动后打开后台页面 / 压测脚本规则（强制）

- 本地启动或重启本项目包含 Admin 的流程后，必须等 Admin 就绪并打开后台实时监控中心页面：默认 `http://127.0.0.1:8081/admin/`；使用自定义 `AdminUrl` 时按该基址拼接 `/admin/`。
- 启动入口统一调用 `scripts/open-monitor-center.ps1`，不得默认省略。仅无桌面/CI 场景可显式传 `-SkipOpenMonitor`；浏览器打开失败不得掩盖服务或压测本身的失败。
- **压测脚本规则**：使用 `scripts/loadtest-batchtest.ps1` / `scripts/loadtest-mainchain.ps1` 启动程序（含单体）或 `-SkipStart` 复用已运行实例时，Admin 就绪后都必须默认调用 `scripts/open-monitor-center.ps1` 打开后台页面 `$AdminUrl/admin/`；`-SkipOpenMonitor` 只允许无桌面/CI 场景显式传入。自定义 `-AdminUrl` 必须同时用于健康检查、压测客户端参数和页面打开，保证压测目标与打开的页面一致。
- 当前接入：`scripts/start-admin.ps1`、`scripts/start-monolith.ps1`、`scripts/e2e-order-flow.ps1`、`scripts/loadtest-batchtest.ps1`、`scripts/loadtest-mainchain.ps1`。只启动未包含 Admin 的核心子服务时，需要监控页面应先启动 Admin，再按上述规则打开。
