# Matching Engine · 币币撮合演示系统

用 **Java 21 + Spring Boot 4.1.2** 构建的现货（Spot）撮合演示系统，**单体架构**：账户、币币、委托与撮合、结算中心、行情五个业务模块跑在同一进程，以文件夹隔离模拟独立模块（撮合内核作为委托模块的进程内纯 JDK 子包）；核心目标 **单机 10,000+ orders/s（端到端）**，覆盖下单、风控、撮合、清算、记录、行情推送、K 线七条流程。

> 当前状态：**核心链路已实现并通过压测**（下单 → 冻结 → 撮合 → 结算 → 行情 / 流水归档）。
> 冻结 / 清算 / 冻结回执走 **Aeron + 自研序列号模块 WAL**（独立刷盘线程、按接收方 /
> 链路分文件、原始帧直写）；下单 / 撤单命令、充值等非冻结资金命令、操作序列、资金流水、
> 委托历史、撮合对与行情走 **Kafka**。撮合内核自研，并在委托模块冻结回执流程中
> **进程内同步调用**（不再经 `me.orders` / `me.trades` 往返）。主链在归档关闭、
> 单机 4C/8G 下已通过 **100k/s × 5min（受理 30M / 目标 30M）** 压测，0 次 503；主链尾 5.4s（broker 进程 High + 逻辑核 0/1）。

> 压测报告：[`loadtest/TEST-REPORT.md`](loadtest/TEST-REPORT.md)（环境与口径、HTTP c16 / c32、
> 批量 100k/s × 5min、WS 入口结果与对比）。

> 系统形态：**单体（modular monolith）**——五个业务模块同进程、同 Spring 上下文，靠 `com.me.<module>` 包边界隔离，**不是微服务**。
> 订单簿**先集合版**：`TreeMap` 价格梯 + `LinkedHashMap` FIFO + `HashMap` 订单索引，实现见 `com.me.matching.service.impl.CollectionOrderBook`。
> **数组化（分页价格梯 + 两级位图 + 64B 槽 + 侵入式 FIFO）不作为 M0 方案**，推迟到 M3 优化；两种实现共用 `OrderBook` 接口，届时整层替换、调用方不动。

---

## 技术栈

| 类别 | 选型 | 版本 | 说明 |
|---|---|---|---|
| 语言 / 运行时 | Java（JDK） | **21 (LTS)** | 编译与运行统一 `--release 21`；Spring Boot 4.1.2 要求 JDK **≥ 17**、兼容至 **27** |
| 应用框架 | Spring Boot | **4.1.2** | 当前 GA 稳定版（2026-10-23 发布），依赖 Spring Framework **7.0.10+**；负责单体启动、DI、配置 |
| 构建工具 | Maven | **3.6.3+** | Spring Boot 4.1.2 官方最低要求；本机验证 3.9.11 |
| 接入层 | Spring MVC / Spring WebSocket / Netty | — | REST 下单、交易对/余额/行情查询、管理端充值已实现（`/api/v1`）；盘口 WebSocket 实时推送已实现（`/ws/orderbook`）；WebSocket 下单/撤单已实现（`/ws/trade`，Aeron IPC）；Netty TCP 网关（规划） |
| 消息 / 持久化 | Apache Kafka | broker **4.4.0** / client **4.2.2** | 直接使用 `org.apache.kafka:kafka-clients`（不引入 Spring Kafka）；下单 / 撤单命令、充值等资金命令、操作序列、资金流水、委托历史、撮合对与行情事件走 Kafka；冻结 / 清算 / 冻结回执走 **Aeron + 自研序列号 WAL**，详见「自研序列号 WAL 与并行流水线」；本地单节点已装，见「本地 Kafka 环境（4.4.0）」 |
| 模块间传输 | Aeron | — | 冻结 / 清算 / 冻结回执（2002 / 2003 / 2004）、WAL 追加（2001 order / 2007 account / 2008 admin）与水位查询（2005 / 2006）走 Aeron IPC；media driver（seq.aeron）归 seq 模块：demo 内嵌在 seq，独立部署由 `SeqServerMain` 托管 driver + receiver + WAL（业务侧 `embedded-driver=false` 只连接） |
| 查询投影 | QuestDB（当前）/ ClickHouse / PostgreSQL | — | 异步写入，不进撮合热路径 |
| 前端 | React + Vite + lightweight-charts | — | `web/` 演示前端（已实现）：币币交易（交易对、余额、下单、多周期 K 线、最新成交）+ 后台管理（交易对、流水、委托历史、异常订单、成交记录、K 线、备份） |

> **基线口径：JDK 21 + Spring Boot 4.1.2 + Maven 3.6.3+**。
> 撮合内核（`com.me.matching.entity` / `service`）仍是零第三方依赖、纯 JDK，不引入 Spring/Kafka；它现在是**委托与撮合模块的进程内子包**，可独立编译、单测与压测。

## 系统形态：单体 + 模块化

**一个 Maven 模块、一个 Spring Boot jar、一个进程**，五个业务模块用文件夹（包）隔离，模拟独立模块的边界。撮合内核不再单独算一个模块，而是委托模块内部的纯 JDK 子包。

- **部署形态：单体**。`java -jar` 一条命令起全链路，断点能进任意模块，压测不受网络抖动干扰。
- **逻辑形态：模块化**。一个模块 = `com.me.<module>` 一个包 = 一个文件夹，模块内部按 Java 习惯分层：`controller / service / service.impl / mapper / entity / dto / vo`。
- **隔离手段**：跨模块只准调对方 `service` 接口或订阅事件；不直接访问对方 `mapper` / `entity`；不共享数据表；依赖方向固定，通过包结构与代码评审守护。
- **拆分路径**：边界写进目录与 import 规则后，将来要拆服务就是“搬文件夹”，业务代码基本不动。

### 五个业务模块（③委托与撮合合并）

| # | 模块 | 包 / 文件夹 | 职责 | 关键类 | 向外依赖 |
|---|---|---|---|---|---|
| ① | **账户模块** | `com.me.account` | 开户、余额（available / frozen）、冻结与解冻、资金流水、对账口径 | `AccountService`、`AccountController` | `shared` |
| ② | **币币模块** | `com.me.currency` | 币种、交易对（symbol）、价格/数量精度、最小下单量、费率档位、上下架；**下单接入**（同步校验后写入 Disruptor，聚合为 `OrderCommandBatch` 投递 `me.order.commands-batch`，不直接调用委托模块）；**用户历史流水 / 历史成交查询**（经 shared 只读查询端口读取 QuestDB `funds_flow` / `user_trade`，最新在前） | `PairService`、`OrderPlacementController`、`OrderCommandPublisher`、`OrderIngressRing`、`CurrencyConfigCache`、`UserFundsFlowController`、`UserTradeController` | `shared` + `com.me.kafka` 基础设施 |
| ③④ | **委托与撮合模块** | `com.me.order` + 内部纯 JDK 子包 `com.me.matching` | 消费 `me.order.commands-batch`（**唯一接单入口**）、参数与幂等校验、订单状态机、委托查询；撤单/改单（规划）；订单簿、价格-时间优先、成交生成；冻结回执后进程内撮合与成交清算；**终态委托历史收集**（撮合完成 `FILLED` / 未成交撤销 `CANCELED` / 部分成交终态 `PARTIALLY_FILLED` → `me.order.history-batch`）与用户历史委托查询 | `OrderCommandListener`、`OrderService`、`OrderMatchingService`、`MatchingEngine`、`OrderBook`、`OrderHistoryPublisher` | account、currency、`shared` |
| ⑤ | **结算中心** | `com.me.settlement` | （规划）双边记账、手续费、资金划转、清算幂等、日终对账；当前仅保留包结构，结算逻辑在 account / order 内 | 规划 | account、order |
| ⑥ | **行情模块** | `com.me.marketdata` | 消费撮合对、K 线聚合、成交 / 深度查询；落 QuestDB | `MarketDataListener`、`MarketDataService`、`MarketDataRepository`、`KlineAggregator` | 撮合对事件（order → marketdata） |

另有 `com.me.websocket`：演示用 WebSocket 接入层（**不是业务模块**）。`/ws/orderbook` 只读查询撮合引擎订单簿并向浏览器推送；`/ws/trade` 通过 Aeron IPC 把客户端下单/撤单交给币币模块，不直接依赖 `currency` / `order`，协议见「WebSocket 盘口实时推送」与「WebSocket 下单 / 撤单」。

### 依赖方向（单向，无环）

- `account` → 只依赖 `shared`
- `currency` → `shared` + `com.me.kafka` 基础设施（下单接口只发布委托命令）；**不依赖 `order`**；市价卖最小金额校验通过 shared 的 `LatestPriceQueryPort` 取最近成交价（marketdata 实现），不直接引用 marketdata 类型
- `order` → `account`、`currency`；消费 `me.order.commands-batch` 接单；**进程内直接调用** `com.me.matching.service.MatchingEngine`（撮合内核属于本模块）
- `matching` → 只依赖 `shared` 的命令/事件 DTO；**纯 JDK、零 Spring、零 Kafka**，不依赖 account / order / settlement
- `settlement` → `account`、`order`
- `marketdata` → 订阅 `order` 进程内撮合后输出的撮合对事件（只认 `shared` 事件类型）
- `websocket`（演示接入层，非业务模块）→ 盘口端点只读调用撮合引擎 `MatchingEngine.depth()`；交易端点只发布 `shared` 的 Aeron 下单/撤单契约，不 import `currency` / `order`，不直接修改委托或账户，也不落库
- `admin` → `account.service`（管理端充值、账户序列水位）、`order.service`（委托序列水位）、
  `currency.service`（币种校验），消费撮合对事件归档用户成交；只调 service 接口，不直接访问
  对方 mapper / entity

### 模块边界规则

| 规则 | 要求 | 落地手段 |
|---|---|---|
| 一模块一分层 | 一个模块 = `com.me.<module>` 一个包，内部固定 `controller / service / service.impl / mapper / entity / dto / vo` | 目录结构 |
| 只准依赖 `service` | 跨模块只能调对方 `service` 接口；`mapper` / `entity` 是模块私有，不直接跨模块访问 | 包结构 + 评审 |
| 分层职责 | `controller` 只做接入与校验；`service` 承载业务；`mapper` 只做持久化；`entity / dto / vo` 不混用 | 评审 |
| 不共享数据表 | 每模块独立表前缀：`acct_` `pair_` `ord_` `stl_` `md_`，跨模块读走对方 service | schema 约定 + 评审 |
| 禁止环依赖 | 依赖方向固定，禁止反向 import | 评审 + 依赖检查 |
| 同步走接口、异步走事件 | 撮合由委托模块在冻结回执流程中进程内调用；行情、结算用事件解耦 | 进程内调用 / Kafka |
| 撮合内核零框架 | `matching/entity`、`matching/service` 中不出现 `org.springframework.*` / `org.apache.kafka.*`；只有只读查询接入层 `matching/controller` 例外 | 编译期 + 单测断言 |

## 方案速览

```
Client
  │ POST /api/v1/currency/orders
  ▼
② 币币模块 currency（校验：交易对/精度/最小下单量）
  │ 命令写入 Disruptor；单聚合线程按 symbol 放入 Map，任一 symbol 2000 条或 20ms 组装 OrderCommandBatch
  ▼
Kafka me.order.commands-batch（8 分区，key=symbol，每个 symbol 一条批量消息）
  │ ③④ 委托模块唯一接单入口 OrderCommandListener 消费，顺序保存委托，冻结命令按原顺序聚合
  ▼
③④ 委托与撮合模块 order（保存委托 → 发出冻结账单）
  │ 冻结资金：Aeron 2001 写序列号模块 WAL，2002 发账户模块
  ▼
① 账户模块 account（available → frozen，预占成功才接单）
  │ 冻结回执：Aeron 2003（先写序列号模块 WAL）
  ▼
③④ 委托模块 order 冻结回执消费端
  │ 顺序推进委托（ACCEPTED → PAID；冻结失败则移除），生成撮合单
  │ 聚合撮合单，在该 symbol 的 OrderBook 锁内调用 MatchingEngine.place()
  ▼
MatchingEngine（订单簿，价格-时间优先，M0 集合版）
  │ 同步返回 MatchResult 成交对
  ▼
③④ 委托模块 order 顺序成交清算：PAID → PARTIALLY_FILLED / FILLED
  │
  ├─ 撮合对 Kafka me.match-pair-batch（key=symbol，每个 symbol 一条批量撮合对）
  │     ├─▶ ⑥ 行情模块 marketdata（→ 成交明细 / K 线 → QuestDB）
  │     └─▶ admin（→ 用户成交记录 user_trade → QuestDB）
  │
  └─ 清算：Aeron 2004 发账户模块（先写序列号模块 WAL；撤单解冻同样走这条链路）
        │
        ▼
     ① 账户模块 account（买方/卖方两条单用户命令分别结清，产出 me.funds-batch）
     （⑤ 结算中心 settlement：手续费 / 对账，规划）
```

**五个业务模块跑在同一个进程里**：Kafka 是同机部署的持久化与消息组件，不是服务边界；模块间同步调用走 `service` 接口，异步解耦走事件。撮合引擎不再是 Kafka 消费者/生产者，而是委托模块进程内的纯 JDK 组件。

**接单与撮合**：`币币模块 REST（仅投递命令）→ me.order.commands-batch → 委托模块唯一接单入口 OrderCommandListener → Aeron 冻结账单（先写序列号模块 WAL，再发账户模块）→ 账户模块预占 → Aeron 2003 冻结回执 → 委托模块进程内调用 MatchingEngine → 委托清算 → Aeron 2004 清算账单 / me.match-pair-batch`。
充值等非冻结资金命令仍走 `me.account.commands`（key=userId）；账户的 Kafka 输入（充值 / 结算）批次由 `AccountOperationService` 在 `accountLock` 内按输入顺序分配 `accountSeq` 并拆成 8 个 userId slot 并行 apply，由 `account-epilogue` 按 linkSeq / opSeq 聚合。委托侧的下单、冻结回执、撤单不再有全局 `orderLock`：下单按 Kafka 分区取入口锁、再按 symbol 取 insert 锁；冻结回执 / 撤单只取 symbol update 锁；冻结回执再按 symbol 首次出现顺序稳定分配到 8 个 Disruptor 并行撮合。两个模块各自把批次输出封装成 `SendPackage` 放入有界 FIFO 队列，由唯一的 `order-committer` / `account-committer` 按入队顺序提交 Kafka 事务；业务锁只覆盖状态修改、seq 分配和入队，Kafka 提交与下一批业务可以重叠。
下单命令、撮合对按 symbol 分组，每个 symbol 一条批量消息（key=symbol）；资金流水按 userId 分组发送（key=userId），每个目标分区一条批量消息。消息体分别是 `OrderCommandBatch` / `MatchPairBatch` / `FundsFlowBatch` / `AccountOffsetSeqBatch`；冻结、清算、冻结回执全部走 Aeron，只有充值等非冻结资金命令 `me.account.commands` 仍是逐条消息。
`me.orders` 与 `me.trades` 两个 topic 已从撮合链路移除；订单/订单簿状态仍是内存态（演示口径），通过本地 JSON 快照 + 序列号模块 WAL 回放在启动时恢复，管理端可手动或每 8 小时自动备份。

## 持久化组件（当前实现与规划）

| 层 | 组件 | 作用 | 关键配置 |
|---|---|---|---|
| **订单 / 撮合状态** | **进程内内存 + 本地 JSON 快照** | 委托状态机、订单簿；管理端手动或每 8 小时自动快照，启动时加载快照并重放已提交输入 | `app.snapshot.*`；快照文件 + MySQL `snapshot_backup`；非逐条持久化 |
| **冻结 / 结算消息** | **Aeron + 自研序列号 WAL**；Kafka `me.account.commands` / `me.account.offset-seq-batch` / `me.order.offset-seq-batch` / `me.funds-batch` / `me.order.history-batch` | 冻结 / 清算 / 冻结回执经 Aeron + 自研 WAL（可回放）；资金命令、操作全局序列（输入 offset → seq）、资金流水、委托历史走 Kafka | 8 分区；本地 RF=1，RF=3 为生产规划；`acks=all`，幂等 Producer |
| **生产化订单簿快照（规划）** | **本地 NVMe + 可选 S3** | 当前实现为低频本地 JSON 快照；高频温态快照用于进一步缩短 RPO | 规划；每 1000 万条/15s，CRC 校验，保留 3 份 |
| 撮合对输出 | Kafka `me.match-pair-batch`（order 生产） | 成交 tick；行情模块聚合 K 线，admin 归档用户成交记录 | 本地 RF=1；RF=3 为生产规划 |
| 查询投影 | QuestDB（当前）/ ClickHouse / PostgreSQL（规划） | 流水、委托历史、用户成交、成交 / K 线审计与查询 | 异步，不进热路径 |

**一句话**：冻结 / 清算 / 冻结回执由 **Aeron + 自研序列号 WAL** 负责可回放持久化；
Kafka 负责下单 / 撤单命令、资金命令、操作序列、资金流水、委托历史、撮合对与行情的
持久化/解耦；**订单与撮合状态是进程内内存态**（演示口径），通过本地 JSON 快照 +
序列号模块 WAL 回放恢复，不是逐条持久化。

**七个关键决策**

1. 撮合在委托模块冻结回执流程中进程内执行；冻结回执由单个 Aeron poller 按 linkSeq 收取，按 symbol 首次出现顺序稳定分配到 8 个 Disruptor 并行撮合，同一 symbol 固定同一 ring / 同一 update 锁，不同 symbol 并行且各自保持价格-时间优先；下单按 Kafka 分区 + symbol insert 锁并行，insert 与 update 对同一 symbol 也可并行；冻结账单走 Aeron 链路，充值等非冻结资金命令留在 `me.account.commands`（key=userId）
2. 撮合在冻结回执的 ring 线程内同步完成；冻结回执 / 清算走 Aeron + 自研 WAL，账户 apply 按 userId slot 并行；行情、资金流水、委托历史与 K 线通过 Kafka 异步解耦
3. 订单簿**先集合版、后数组化**：M0 用 `TreeMap` 价格梯 + `LinkedHashMap` FIFO + `HashMap` 索引，先把正确性与确定性跑通；数组化（分页价格梯 + 两级位图 + 64B 订单槽 + 侵入式 FIFO，全 O(1)、零分配）列为 M3，换实现不动 `OrderBook` 接口
4. 批量：下单入口 Disruptor 按 symbol 维护 `Map<String, List<Order>>`，任一 symbol 达到 2000 条或 20ms 窗口到达时，把 map 中所有 symbol 的订单分别封装为 `OrderCommandBatch`；批量 topic 消费 `max.poll.records=10`（逐条的 `me.account.commands` 仍为 2000）+ `fetch.max.wait.ms=20ms` + `fetch.min.bytes≈1MB`，每个 poll 批次一个 Kafka 事务；提交失败即 abort 并进入 fatal，不做整批重试，进程重启后从 committed offset 继续消费，资金流水由账户模块分配全局流水号、QuestDB 按 poll 批次批量写入
5. 确定性：冻结回执由单个 Aeron poller 按 linkSeq 收取，再按 symbol 首次出现顺序稳定分配到 8 个 Disruptor（同一 symbol 固定同一 ring / update 锁），不同 symbol 并行、同 symbol 串行；撮合使用整数运算；演示版**不缓存撮合输出**，冻结成功回执只允许把委托从 `ACCEPTED` 推进为 `PAID` 一次，重复 linkSeq 在 Aeron 收取侧去重，回执一旦落不到委托（不存在 / requestId 不匹配 / 状态不是 `ACCEPTED`）即按 fatal 中止，不再静默忽略；充值的 Kafka 输入由 `AccountOperationService` 在 `accountLock` 内按输入顺序分配 `accountSeq` 并拆 8 个 userId slot 并行 apply，跨链路执行先后由该序号确定，余额正确性由账户分片锁保证；委托侧下单按 Kafka 分区入口锁 + symbol insert 锁并行，冻结回执 / 撤单只取 symbol update 锁，并按输入分配 `orderSeq`；快照 + 序列号 WAL 回放见「备份消息 + 内存状态恢复」
6. 资金预占前置，撮合器只接收已冻结订单
7. 背压快速失败（Kafka buffer / consumer lag 水位），绝不无限排队

## 自研序列号 WAL 与并行流水线

### 自研序列号 WAL（seq 模块）

冻结 / 清算 / 冻结回执不再依赖 Kafka，而是走 **Aeron + 自研序列号模块 WAL**；
Kafka 承载下单 / 撤单命令、资金命令、操作序列、资金流水、委托历史、撮合对与行情。

**部署**：`com.me.seq` 是独立的基础设施模块。独立部署时由 `SeqServerMain` 在一个
进程内同时托管 **seq.aeron media driver** 与 `SeqReceiver` + WAL：
业务进程设置 `app.aeron.embedded-driver=false` 并连接同一个 `AERON_DIR`，只做
Aeron 客户端；业务进程崩溃不会带走 driver 的 term buffer，seq 继续把已 offer 的
尾部帧写入 WAL。业务进程必须同时设置 `app.seq-receiver.enabled=false`，避免与
seq 进程重复订阅同一 stream。demo 把 driver + receiver 内嵌在同一进程（`SeqAeronHost`
+ `SeqReceiverLifecycle`），但业务模块只通过 Aeron 通信，不读进程内水位、不直接写
WAL 文件，后续拆进程不需要改业务代码：

| 流 | 方向 / 用途 |
|---|---|
| 2001 | order → seq：冻结 / 清算 WAL 记录 |
| 2007 | account → seq：冻结回执 WAL 记录 |
| 2008 | admin → seq：充值等 admin WAL 记录 |
| 2005 / 2006 | 业务模块 → seq：水位查询 / 应答 |

**写入路径**：

1. 业务模块把记录编码成 `4B 大端长度 + WAL payload` 发到对应 append 流；
   `seq-receiver-poll` 对每个 append 流一次最多 poll 64 帧，整帧拷贝后 `RawWalRecord.parse()`
   校验长度 / magic / version / bodyLen / CRC32C，**不 decode body、不重新编码**。
2. 落盘前按接收方目录分配 `accountLogSeq` / `orderLogSeq`，原地 patch logSeq 并
   重算 CRC，追加到页缓存；`linkSeq` 水位在页缓存写完后立即推进，不等待 fsync。
3. `seq-wal-flusher` 线程每 500ms `force` 一次，并统一处理切段后的旧 channel
   `force + close`；fsync 不阻塞 poll / 水位查询。

**目录与帧**：

```text
seq-receiver-wal/
  account/order-freeze-<start>-<end>.log    # 接收方 account，按 linkSeq 每 1000 号一段
  account/order-settle-<start>-<end>.log
  account/admin-deposit-<start>-<end>.log
  order/account-freeze-ack-<start>-<end>.log
  order/account-settle-ack-<start>-<end>.log
  order/account-account-applied-<start>-<end>.log
  order/order-opseq-<start>-<end>.log        # ORDER 输入索引：opSeq → Kafka/Peer 定位
  opseq/<account|admin>-input-<start>-<end>.log  # 账户 / admin 的无接收方输入，按 opSeq 分段
```

记录头包含 module / recordType / linkType / opSeq / linkSeq / bodyLen / CRC32C /
logSeq；每个目录一个单调 `logSeq`，启动扫描目录恢复最大值，尾部半写 / CRC 损坏
截断到最后一条完整记录。

`order/order-opseq-<start>-<end>.log` 是 ORDER 模块的正式 WAL 索引：每次输入一行
`OrderWalIndexEntry`（opSeq + linkType + linkSeq + topic/partition/offset）。
`linkType` 是索引语义枚举：`8 = Kafka`（用 offset 取原记录）、`2 = FREEZE_ACK`
（journal / 无输出完成，按 linkSeq 取参数）、`9 = FREEZE_ACK_DONE`（带清算输出的完成
记录，单行即完成）；`4/10` 预留给 SETTLE_ACK。同一 opSeq 的 journal + 无输出完成
记录写两行（两行 `2`），回放按组大小识别完成。原 `opseq/order-input-*` 不再写入；
委托→账户的 `FREEZE`/`SETTLE` 参数块仍保存在 `account/order-freeze-*` /
`account/order-settle-*`，供账户回放和 2004 缺口回补读取。

**恢复**：快照 + WAL 回放。先从 MySQL `tb_offset_seq` 选快照并恢复内存状态与两个
主序列号；再按 `accountSeq + 1` / `orderSeq + 1` 逐条回放——Aeron 输出抑制，Kafka 输出
按 at-least-once 全部重发（已经归档过的行会重复，由下游按主键 / 业务键去重）；
最后比较三条 Aeron 链路两端 `send/recv` 水位，有缺口按 linkSeq 区间取原始帧重发，
补齐后打开队列开关。回放起点永远是快照水位 + 1，不做全量重放。

**为什么自研**：冻结 / 清算 / 回执是每单必经的强顺序链路，需要「先写 WAL 再发下游」、
按 linkSeq 精确取参数块、与快照水位严格对齐；Kafka 的分区 / 事务 / 消费位点语义
难以按 opSeq 逐 +1 精确回放。自研 WAL 只做 append + 按链路分段，把低延迟传递交给
Aeron、把可回放持久化交给 WAL。

### 并行流水线：如何做到多线程

原则：**只在必须定序的交接点保留单线程，其余按 symbol / userId / Kafka 分区拆开并行**。

| 阶段 | 线程 / 并行单元 | 并行方式 | 顺序保证 |
|---|---|---|---|
| 下单入口 | Tomcat 线程 + `OrderIngressRing` 聚合线程 | 多连接并行；聚合线程按 symbol 攒批（2000 单 / 20ms），一次组装多个 symbol | 同一 symbol 的订单在聚合 map 内按到达顺序 |
| 下单消费 | `order-command-consumer` × 8 分区 | 8 个 consumer 并行；每批只取本分区入口锁 + 本批 symbol 的 insert 锁 | 同一分区 / 同一 symbol 串行；不同分区 / 不同 symbol 并行 |
| 冻结发送 | `order-freeze-sender` 单线程 FIFO | 业务线程把 `(linkSeq, frame)` 放入有界 FIFO，单线程按 linkSeq 发 2001 / 2002 | 单线程 FIFO 保证 2002 的 linkSeq 与 WAL 写入一致 |
| 账户接收 | `aeron-account-poller` 单线程 | 单 poller 按 linkSeq 收 2002 / 2004 / 2009，按 userId slot 拆 8 个子包（空 slot 也发空包） | poller 保证接收顺序；每个 slot 内按批 FIFO |
| 账户 apply | `account-slot-0..7` × 8 | 按 `AccountSharding.slot(userId)` 并行；不同用户落在不同 slot | 同一 userId 固定同一 slot；epilogue 按 linkSeq 重排完成顺序 |
| 账户聚合 | `account-epilogue` 单线程 | 第 8 个完成的 slot 只标记完成并唤醒 epilogue；epilogue 按 `sendAckSeq + 1` 聚合 | 期望号缺失 / 跳号直接 fatal |
| 冻结回执 / 撮合 | `order-ack-match-0..7` × 8 | 单 2003 poller 按 linkSeq 收，按 symbol 首次出现顺序稳定分配到 8 个 Disruptor；同 symbol 固定同 ring，不同 symbol 并行 | poller 保证到达顺序；连续完成序列器只推进 `[nextApplied..]` 连续前缀，水位不越过未应用 linkSeq |
| 清算发送 | `order-settlement-sender` 单线程 FIFO | handler 按 linkSeq 入 FIFO，单线程发 2004 | 单线程 FIFO 保证 2004 顺序 |
| Kafka 提交 | `order-committer` / `account-committer` 各单线程 | 业务线程只把 `SendPackage` 入队；committer 与下一批业务重叠 | 每模块 FIFO + `DurabilityGate` 逐包等待 WAL 持久化 |
| 查询 / 归档 | Kafka 多消费组独立线程 | marketdata / funds-flow / order-history / user-trade 等按 topic / 分区并行 | 各自 group offset；off-path 不反压主链 |

**关键点**：

- **锁不再全局**：委托侧没有 `orderLock`。下单按 Kafka 分区拆入口锁，再按 symbol
  拆 insert 锁；冻结回执 / 撤单只取 symbol update 锁。同一 symbol 的 insert 与
  update 可并行（insert 只新增委托、update 只改状态 / 订单簿），不同 symbol 天然并行。
- **有序交接 + 并行执行**：2002 / 2003 / 2004 的接收都是单 poller，只做 linkSeq
  连续性检查与分发；耗时的 apply / 撮合 / 清算下沉到 8 路 Disruptor 或 8 个 slot，
  完成后由 epilogue / 连续序列器按对标号聚合，做到「并行执行、顺序可见」。
- **单线程只出现在出口**：冻结 / 清算发送和 Kafka committer 是单线程，但只做
  offer / 入队，不做业务计算；业务线程提交后立即处理下一批。
- **全程有界**：slot ring、Aeron 窗口、有界 FIFO、`in-flight-limit` 都有限制，
  慢 consumer 通过 ring 满 / Aeron 窗口反压上游，不无限堆积。

## 账户模块

账户是整条链路里唯一“每笔订单都要写一次”的模块。当前演示版为**内存账本**：
`ConcurrentHashMap<(userId, currency), available + frozen + seq>`，按 userId 分 8 个写入 slot；
余额不落库、不落盘，进程重启清零。资金流水通过 `me.funds-batch` 归档到 QuestDB，
用于查询与审计。实现细节见下文「已实现：账户模块 M0（内存版）」。

## 仓库结构（单体）

```
Matching Engine/                     # 工作区根
├── matching-engine/                 # ★ 单体应用：一个 Maven 模块 → 一个 Spring Boot jar
│   ├── pom.xml                      # spring-boot-starter-parent 4.1.2 · Java 21
│   ├── src/main/java/com/me/
│   │   ├── MeApplication.java       # 唯一启动类（@SpringBootApplication）
│   │   ├── shared/                  # 公共类型：ID、金额、事件、错误码（无业务逻辑）
│   │   ├── account/                 # ① 账户模块（内存账本 / 冻结回执 / 资金流水）
│   │   ├── currency/                # ② 币币模块（币种 / 交易对 / REST 下单入口）
│   │   ├── order/                   # ③④ 委托与撮合模块（消费委托命令 / 状态机 / 进程内撮合编排）
│   │   ├── matching/                #     委托模块内部的纯 JDK 撮合内核（订单簿，零 Spring、无 Kafka）
│   │   ├── settlement/              # ⑤ 结算中心（当前仅包结构，结算逻辑在 account / order 内）
│   │   ├── marketdata/              # ⑥ 行情模块（成交 / K 线 / QuestDB 查询）
│   │   ├── seq/                     # 序列号模块（自研 WAL / Aeron 2001·2007·2008 追加 / 水位查询）
│   │   ├── admin/                   # 管理端（充值 / 流水 / 委托历史 / K 线归档与查询 / 备份快照与定时任务）
│   │   ├── kafka/                   # 裸 kafka-clients 基础设施（Fory 序列化 / 批量消费 / 事务）
│   │   └── config/                  # Spring 配置（数据源 / 撮合引擎 Bean）
│   └── src/main/resources/          # application.yml
├── doc/
│   ├── mysql/                       # 币种 / 交易对建表与种子数据
│   └── questdb/                     # QuestDB 表脚本（ord_history 委托历史、ord_abnormal 异常订单）
├── loadtest/                        # 压测报告
│   └── TEST-REPORT.md               # 撮合引擎压测报告
├── web/                             # React + Vite 演示前端（币币交易 + 后台管理）
└── README.md
```

> 五个业务模块之间**没有 Maven 坐标依赖**，只有包依赖：`com.me.matching` 是委托模块内部的纯 JDK 子包（逻辑合并），不再单独算一个可拆分的业务模块。
>
> 每个模块固定七层；`matching` 只保留只读 `controller`（订单簿查询）与空的 `mapper`，**没有 `mq` 适配层**——撮合内核不消费、不生产 Kafka。

## 环境

- JDK 21（已验证 21.0.12；基线 21，下限 17）
- Maven 3.6.3+（已验证 3.9.11）
- Kafka **4.4.0**（KRaft，本地单节点安装目录记为 `<KAFKA_HOME>`；4.x 起无 ZooKeeper、要求 JDK 17+）
- MySQL **8.0.17**（本地 `localhost:3306`，库 `db_exchange`，`utf8mb4`）
- 开发与当前压测在 Windows 4C/8T 本机；Linux 物理机验收为后续计划

## 本地 MySQL 与 MyBatis-Plus

数据库接入配置在 `matching-engine/src/main/resources/application.yml`：

| 项 | 值 |
|---|---|
| URL | `jdbc:mysql://localhost:3306/db_exchange?useUnicode=true&characterEncoding=utf8&connectionTimeZone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false` |
| 用户名 / 密码 | `admin` / `admin`，可用 `DB_USERNAME` / `DB_PASSWORD` 环境变量覆盖；URL 用 `DB_URL` 覆盖 |
| 连接池 | HikariCP：`minimum-idle=2`、`maximum-pool-size=10`、`connection-timeout=3000` |
| 依赖 | `mybatis-plus-spring-boot4-starter:3.5.18.1`（Spring Boot 4 专用；Boot 3 用 `mybatis-plus-spring-boot3-starter`） |
| 驱动 | `com.mysql:mysql-connector-j`（版本由 Spring Boot 4.1.2 BOM 管理，9.7.0） |

- 启动类 `com.me.MeApplication` 使用 `@MapperScan("com.me.**.mapper")`，Mapper 统一放各模块 `mapper` 包。
- 本地库 `db_exchange` 使用 `utf8mb4 / utf8mb4_0900_ai_ci`；建表与种子数据脚本见 `doc/mysql/`。

## 本地 Kafka 环境（4.4.0）

**版本**：Apache Kafka **4.4.0** —— 官网 downloads 页 `Supported releases` 首位，**2026-10-22 发布**，当前最新稳定版（同列 4.3.2、4.2.2）。来源：
<https://kafka.apache.org/community/downloads/> · 二进制包 `kafka_2.13-4.4.0.tgz`（129 MB，SHA512 已与官网核对一致）。

> 4.x 起只用 **KRaft**（ZooKeeper 已在 4.0 移除），Broker 要求 **JDK 17+**；本机 JDK 21.0.12 满足。

**安装位置**：`<KAFKA_HOME>`（放在仓库外：官方发行版约 134 MB，跑起来后 `data` 目录约 1.5 GB——每个分区的 offset index 预分配 10 MB——不适合进 Git）

> 下文 `<KAFKA_HOME>` / `<QUESTDB_HOME>` 表示本地安装目录，按实际路径替换。

```
<KAFKA_HOME>\
├── kafka_2.13-4.4.0\                  # 官方发行版（原样解压）
│   └── config\kraft-local.properties  # 本地单节点配置：log.dirs、默认 8 分区
├── data\kraft-combined-logs\          # KRaft 元数据 + 各分区日志
├── logs\                              # broker / 工具日志（server.log、broker.err.log）
├── downloads\                         # 安装包
├── bin-local\kafka-tool.cmd           # 命令行工具入口（替代官方 bat）
├── start-kafka.ps1 / stop-kafka.ps1   # 启停
└── cluster.id                         # 格式化时生成的 cluster id
```

**启停**：

```powershell
cd <KAFKA_HOME>
pwsh -File .\start-kafka.ps1     # 就绪即监听 localhost:9092，PID 写入 kafka.pid
pwsh -File .\stop-kafka.ps1
```

**常用命令**：

```powershell
# 列表 / 建 topic
.\bin-local\kafka-tool.cmd org.apache.kafka.tools.TopicCommand --list --bootstrap-server localhost:9092
.\bin-local\kafka-tool.cmd org.apache.kafka.tools.TopicCommand --create --topic me.order.commands-batch --partitions 8 --replication-factor 1 --bootstrap-server localhost:9092
# 生产 / 消费（value 是 Fory 二进制，ConsoleConsumer 只用于确认消息到达，不可读内容）
.\bin-local\kafka-tool.cmd org.apache.kafka.tools.ConsoleProducer --bootstrap-server localhost:9092 --topic me.match-pair-batch
.\bin-local\kafka-tool.cmd org.apache.kafka.tools.consumer.ConsoleConsumer --bootstrap-server localhost:9092 --topic me.match-pair-batch --from-beginning
# KRaft 元数据 quorum 状态（4.x 没有 ZooKeeper，元数据由 controller quorum 管）
.\bin-local\kafka-tool.cmd org.apache.kafka.tools.MetadataQuorumCommand --bootstrap-server localhost:9092 describe --status
```

**已建 topic**（本地 RF=1；生产规划为 RF=3、minISR=2）：

| topic | 分区 | 用途 |
|---|---|---|
| `me.order.commands-batch` | 8 | 委托命令批量消息（`key=symbol`，每个 symbol 一条，body=`OrderCommandBatch`；币币 REST 经 Disruptor 按 symbol 攒批，任一 symbol 2000 条或 20ms flush，委托模块唯一接单入口；应用内部 topic，只由币币模块的批量 producer 写入，不支持外部直写；消费端按原顺序保存、冻结命令按原顺序聚合） |
| `me.order.cancels-batch` | 8 | 撤单批量消息（`key=symbol`，每个 symbol 一条，body=`OrderCancelBatch`；币币 REST 经**独立撤单 Disruptor** 按「单 symbol 1000 条或 20ms」聚合，委托模块消费后撤销挂单并解冻剩余资金） |
| `me.account.commands` | 8 | 充值 / 扣账等**非冻结**资金命令（`key=userId`，`logType` 指定业务日志类型；逐条消息） |
| `me.match-pair-batch` | 8 | 撮合对批量消息（`key=symbol`，每个 symbol 一条，body=`MatchPairBatch`；行情模块消费生成 K 线 / 成交明细，admin 以独立消费组 `admin-user-trade` 消费并归档用户成交记录 `user_trade`，建表脚本 `doc/questdb/user_trade.sql`） |
| `me.account.offset-seq-batch` | 8 | 账户操作全局序列（固定 `key=batch`，body=`AccountOffsetSeqBatch`；每个元素是输入消费记录 `(topic, partition, offset)` 与自己的 `accountSeq` 的映射；与资金流水 / 冻结回执 / 消费 offset 同事务提交，供备份快照恢复后按序回溯 Kafka 消息；offset-seq 记录在本包业务输出之后直接发送（不等待 broker-ack，避免堵住单线程 committer）；admin 消费组 `admin-account-offset-seq` 每个 poll 批次只取最后一条有效记录写入 MySQL `tb_offset_seq`（`op_seq` 取该记录内最后一条映射）；链路序号水位由快照 payload 的 `AccountLinkSeqSnapshot` 在切点记录并在恢复时还原） |
| `me.funds-batch` | 8 | 资金流水批量消息（按 userId 哈希分区，每个分区每批一条，body=`FundsFlowBatch`；8 个 admin consumer 并行归档 QuestDB） |
| `me.order.history-batch` | 8 | 委托历史批量消息（`key=symbol`，每个 symbol 一条，body=`OrderHistoryBatch`；只包含终态：撮合完成 `FILLED`、未成交撤销 `CANCELED`、部分成交终态 `PARTIALLY_FILLED`；admin 消费并归档 QuestDB `ord_history`，建表脚本 `doc/questdb/ord_history.sql`） |
| `me.order.offset-seq-batch` | 8 | 委托操作全局序列（固定 `key=batch`，body=`OrderOffsetSeqBatch`；每个元素是输入消费记录 `(topic, partition, offset)` 与自己的 `orderSeq` 的映射；与撮合输出 / 结算命令 / 委托历史 / 消费 offset 同事务提交，供备份快照恢复后按序回溯 Kafka 消息；offset-seq 记录在本包业务输出之后直接发送（不等待 broker-ack，避免堵住单线程 committer）；admin 消费组 `admin-order-offset-seq` 每个 poll 批次只取最后一条有效记录写入 MySQL `tb_offset_seq`（`op_seq` 取该记录内最后一条映射，`partition_offsets_json` 作为输入回溯游标）；链路序号水位由快照 payload 的 `OrderLinkSeqSnapshot` 在切点记录并在恢复时还原） |
| `me.depth` | 8 | 深度 / BBO 事件（规划；当前代码未使用） |

> 下单、撤单、撮合对、委托历史按 symbol 分组（`key=symbol`），同一 symbol 的批次落在同一分区并保持顺序；资金流水按 userId 哈希分区，每个分区每批聚合一条批量消息；账户 / 委托 offset-seq 映射使用固定 `key=batch`，所有批次写入同一分区。单条批量消息最多封装 2000 个元素，超过时拆成多条。冻结 / 清算 / 冻结回执已改走 Aeron；旧的 `me.account.order-freeze-commands` / `me.account.order-freeze-commands-batch` / `me.order.freeze-results-batch` / `me.account.settlements-batch` / `me.order.freeze-results` / `me.marketdata` / `me.marketdata-batch` / `me.account.settlements` / `me.funds` topic 已删除或被 `-batch` topic 取代（行情批量 topic 现为 `me.match-pair-batch`），broker 中可能保留历史消息。

> `me.orders` / `me.trades` 已从撮合链路退役（撮合改为委托模块进程内调用），broker 中可能仍保留历史消息；不再有消费者，可按需在停 broker 后清理。

**验证记录**：`kafka-storage format --standalone` 生成 cluster id `ZodMednSQJeE9XkyrTsBaA`，metadata.version = **4.4-IV2**；日志出现 `Kafka version: 4.4.0` / `Kafka Server started`；3 条消息生产→消费回读一致；`me.order.freeze-results` / `me.marketdata` 等 topic 8 个分区 leader/ISR 均正常；重启 broker 后 topic 与数据保留。KRaft 生效的直接证据：`MetadataQuorumCommand --bootstrap-server localhost:9092 describe --status` 返回 `LeaderId: 1`、`CurrentVoters: [{"id": 1, ..., "endpoints": ["CONTROLLER://localhost:9093"]}]`、`MaxFollowerLag: 0`。

**Windows 上踩到的坑（本地开发注意）**：

1. **官方 `bin\windows\*.bat` 在 4.4.0 上直接不可用**，报 `The input line is too long. The syntax of the command is incorrect.`——110 个 jar 拼出的 classpath 加引号后超过 cmd.exe 的 8191 字符上限。绕法：用 JVM 的 `-cp "libs\*"` 通配 classpath，已封装为 `bin-local\kafka-tool.cmd`，官方脚本保持原样不动。
2. **不要在 Windows 上删 topic**：删除要把 `topic-partition` 目录重命名成 `*-delete`，Windows 不允许重命名仍有打开句柄的目录，Kafka 会把整个 log dir 标记 failed 并**直接关闭 broker**（`Shutdown broker because all log dirs ... have failed`）。需要重建就停 broker 后手工删 `data\kraft-combined-logs\<topic>-*` 再启。
3. 单节点 RF 只能 1，`acks=all` 的语义与 3 副本不同；吞吐/延迟的生产验收计划按 Linux 物理机口径（当前为本机 4C/8T 压测）。

## 已实现：下单入口 Disruptor 批量聚合（单 symbol 2000 条或 20ms）

`POST /api/v1/currency/orders` 不再直接调用 producer，而是把命令非阻塞写入
`OrderIngressRing`（LMAX Disruptor，多生产者 / 单 handler）：

1. HTTP 线程：`tryPublishEvent` 入队，ring 满或未启动时返回 503，不阻塞、不无限排队；
2. `order-ingress-handler` 单线程：维护 `Map<String, List<OrderCommand>>`，把订单按
   symbol 放入对应列表；**任一** symbol 的列表达到
   `app.currency.ingress.batch-size`（默认 **2000**）立即把整个 map flush；定时 tick 每
   `app.currency.ingress.flush-interval-ms`（默认 **20ms**）触发一次 flush；
3. flush 时把 map 中所有 symbol 分别封装成一条 `OrderCommandBatch`（`key=symbol`），
   由单实例幂等 producer 异步发送到 `me.order.commands-batch`，不等待 broker ack。
   同步入队失败（缓冲区满 / 等元数据超时等）按
   `app.currency.ingress.send-retries`（默认 **2**）做有界重试；重试耗尽后把该 symbol
   整批命令以 `REJECTED` 写入 `me.order.history-batch`，由 admin 归档到 QuestDB
   `ord_history`，使 `by-request-id` 能区分“从未收到”和“已受理但被丢弃”。

同一 symbol 的命令在批次内保序，批次之间也按聚合线程的发送顺序进入同一分区；
不同 symbol 仍可按分区并行消费，价格-时间优先不变。ring 槽位默认 65536，必须是 2 的幂。

> 停机时先发布一个屏障事件，等 handler 处理完屏障之前的命令并 flush，再 `shutdown`；
> 屏障等待上限 5s，超时则 halt 并跳过最终 flush。

## 已实现：Kafka 批量消费（批量 topic 10 条 / 20ms / 一批一事务）

七条消费链路直接使用 `org.apache.kafka:kafka-clients`（4.2.2），不依赖 Spring Kafka。
`KafkaConsumerConfiguration` 默认为每条链路创建一个 `KafkaConsumerRunner`，单线程 poll；
`order-command`、`funds-flow` 链路分别通过
`app.kafka.consumer.concurrency.order-command=8`、`funds-flow=8` 起多个 runner，
同组内按分区分配、并行消费。order-command 按 symbol 分区，同一 symbol 内顺序不变；
资金流水按 userId 哈希分区，8 个 consumer 并行写 QuestDB。撮合产出的行情与结算也按 symbol 分组发送。
处理方法与原来一致，接收 `List<ConsumerRecord<...>>`，按顺序处理一个 poll 批次；
下单 topic 的每条 record 是 `OrderCommandBatch`，批内订单顺序保存，结果再按
`msgList` 顺序收集并聚合冻结命令：

| 配置 | 值 | 说明 |
|---|---|---|
| `app.kafka.consumer.max-poll-records` | `2000` | 逐条 topic（仅 `me.account.commands`）单次 poll 最多 2000 条 |
| `app.kafka.consumer.batch-max-poll-records` | `10` | 八个被消费的 `-batch` topic（下单入口 + 七个下游）单次 poll 最多 10 条批量消息（每条含 `msgList`） |
| `app.kafka.consumer.fetch-max-wait-ms` | `50` | broker 等待 `fetch.min.bytes` 的最长时间 |
| `app.kafka.consumer.fetch-min-size-bytes` | `1048576` | 约 2000 条消息的字节量，凑够或等 20ms 即返回 |
| `app.kafka.consumer.max-poll-interval-ms` | `600000` | 批量处理阻塞 poll 的余量 |
| `app.kafka.producer.transaction-timeout-ms` | `180000` | 一批最多 10 条批量消息（每条 ≤2000 元素），给足事务时间 |

> 有状态模块（委托 / 账户）的 poll 批次不再由 runner 直接提交：runner 在模块锁内完成业务、
> 分配 seq，并把本批输出消息 / 输入 offset / groupMetadata 封装成 `SendPackage`，放入模块的
> 有界 FIFO 队列（`app.kafka.commit.queue-capacity`，默认 128；满时 `put()` 阻塞，不拒绝）。
> 释放模块锁后等待 committer；每个模块一个 committer 线程，按入队顺序执行
> `beginTransaction → send`（一次最多合并 `max-packages-per-transaction` 个包，默认 16）
> `→ sendOffsetsToTransaction → commitTransaction`，提交顺序 == seq 顺序。
> 审计 / 投影 stage（marketdata / user-trade / funds-flow / order-history）仍由 runner 直接提交。
> poll 只返回“当前可用的记录”，不会跨 poll 精确凑满上限（逐条 topic 2000 条，批量 topic 10 条）。

**错误处理与幂等**：

- `KafkaConsumerRunner`：有状态交易 / 账户 stage 与 `marketdata` **不做整批重试**。
  业务处理或 Kafka 事务失败时先置全局 fatal（停止全部 consumer、HTTP 统一返回 503），
  abort 当前事务后线程退出，进程等待外部监控重启；失败批次可能已经修改内存状态，重启丢弃脏状态。
  有状态 stage 的 committer 失败时还会异常完成队列中所有未提交包，避免 runner 永久等待。
- **QuestDB 归档 stage 例外**：`funds-flow` / `order-history` / `user-trade` 由
  `app.kafka.fatal-exempt-stages` 配置为 `LOCAL_RETRY`。失败只 abort 当前事务并指数退避
  重试同一批输入，**不置全局 fatal**；重试预算（明显小于 `max.poll.interval`）耗尽后只停
  本 stage 的 consumer，撮合 / 冻结 / 结算 / 撤单继续运行，offset 未提交、重启后重投。
  有状态 stage 配置到豁免列表会在 runner 构造时 fail-fast，避免把交易链路误配成本地重试。
- `AccountOperationService`（三条账户输入链路共用）：不按记录身份缓存拒绝结果。整批回滚后的重投会按当时的余额重新执行，可能出现“先拒绝、后入账”被重算成成功；结算被拒绝时直接抛错进入 fatal，等待重启与恢复。
- `FundsFlowConsumer`：整批展开后按 `INSERT_BATCH_SIZE` 切块写入 QuestDB；`funds_flow` 无 DEDUP，Kafka 事务回滚重投可能重复写入已写入的前缀行。
- `OrderOperationService`（下单 / 冻结回执 / 撤单三条链路共用）：业务执行迁到 service 后保持原有幂等语义；演示版不缓存撮合输出，冻结成功回执只允许推进 `ACCEPTED → PAID` 一次，重复 linkSeq 在 Aeron 收取侧去重；回执落不到委托（不存在 / requestId 不匹配 / 状态不是 `ACCEPTED`）即按 fatal 中止，不会静默丢弃或重复产生行情/结算；若上一次事务未提交，重投可能丢输出（后续由备份消息/内存恢复解决）。
- `MarketDataListener`：`md_trade` DEDUP 与 K 线 offset 水位保证批量重投幂等。
- `OrderCommandListener`：每个批次只查一次币种表，并按 symbol 在批内缓存交易对，消除逐条 2 次 MySQL 查询。

## 已实现：账户模块 M0（内存版）+ Admin 流水归档

当前已落地一条最小可运行的账户资金链路（不依赖 MySQL 持久化）：

- **账户模块（充值 / 扣账链路）**：`com.me.account` 消费 `me.account.commands`（key=userId），在内存
  `ConcurrentHashMap<(userId, currency), available + frozen + seq>` 中执行资金操作。
  命令携带日志类型 `logType`（如 `DEPOSIT` / `WITHDRAW` / `ORDER_FREEZE` / `ORDER_UNFREEZE` /
  `TRADE_SETTLE_IN` / `TRADE_SETTLE_OUT` / `FEE` / `FROZEN_ADJUST_IN` / `FROZEN_ADJUST_OUT`），账户服务只按日志类型
  映射出的六种原子操作执行：**可用入账、可用扣账、冻结入账、冻结扣账、可用转冻结、冻结转可用**，
  不按具体日志类型分支。可用 / 冻结余额不足分别返回
  `INSUFFICIENT_AVAILABLE_BALANCE` / `INSUFFICIENT_FROZEN_BALANCE`，且不产生流水。
- **账户操作执行器**：`AccountOperationService` 统一承接充值/扣账、下单冻结、成交结算三条链路
  的批次业务。批次先竞争全局 `accountLock`，拿到锁后按输入顺序分配 `accountSeq`，并把每批按
  `AccountSharding.slot(userId)` 拆成 8 个子包发布到 8 路 Disruptor 并行 apply（空 slot 也发空包）；
  `AccountService` 对涉及的用户 slot 加锁，保证同一账户的余额修改互斥。8 个 slot 的 handler
  可能乱序完成，`account-epilogue` 按 `sendAckSeq + 1` 聚合，保证完成顺序 == opSeq 顺序；
  回放 / 测试路径可退回串行执行。每条输入消费记录 `(topic, partition, offset)` 与自己的
  `accountSeq` 配对，封装成 `AccountOffsetSeqBatch` 发往 `me.account.offset-seq-batch`。
  本批输出（资金流水 / 冻结回执 / offset-seq）由 epilogue 聚合后封装成 `SendPackage`，由
  `account-committer` 统一提交，与消费 offset 在同一个 Kafka 事务内；因此 `accountLock`
  只覆盖「linkSeq 去重 + seq 分配 + APPLY_ORDER journal + 分发」，不覆盖 apply 与网络提交。
  账户输入已全部走 Aeron：dispatch 时在 `accountLock` 内写 APPLY_ORDER journal
  （`accountSeq → 输入 linkType/linkSeq`），快照恢复后按 `accountSeq + 1` 逐 +1 回放 WAL，
  参数块按 linkSeq 到发送方链路文件读取；offset-seq 批次只保留为审计序列，不再作为恢复依据。
- **资金流水**：成功操作生成 `FundsFlowEvent`，封装进 `FundsFlowBatch` 发送到
  `me.funds-batch`（按 userId 哈希分区），事件携带日志类型、可用/冻结余额前后值。
- **下单冻结回执**：`ORDER_FREEZE` 命令处理完（无论成功还是余额不足）都会经 Aeron（2003）
  向委托模块回执 `OrderFreezeResultEvent`（封装进 `AeronFreezeResultBatch`），不再写 Kafka；
  回执中的 `orderId` 来自命令的 `refId`，资金流水仍走 `me.funds-batch`。
- **Kafka 事务（消费 offset + 产出流水原子提交）**：有状态 stage 由模块 committer 统一提交，
  `transactional.id = 前缀 + order/account-committer + instance-id`；committer 按 FIFO 队列
  一次处理最多 2 个 `SendPackage`，`beginTransaction → 发送流水/回执 → sendOffsetsToTransaction
  → commitTransaction`。审计 / 投影 stage 仍由每条消费链路自己的事务型 producer 提交
  （`transactional.id = 前缀 + runner + instance-id`）。消费端使用 `isolation.level=read_committed`、
  关闭自动提交。演示版账户服务不做 `requestId` 防重，Kafka 重启后的未提交消息会被重新消费；
  后续由持久化备份与内存状态恢复解决。有状态 stage 与 `marketdata` 的任何失败进入全局 fatal，
  不在本进程重试；三个 QuestDB 归档 stage（`funds-flow` / `order-history` / `user-trade`）
  例外，按 `LOCAL_RETRY` 本地退避重试，不拖垮交易链路。
- **消费起点**：`KafkaRebalanceListener` 在分区分配时查询本消费组已提交的 offset 并显式 `seek`
  到该位置；没有提交记录则从最早位置开始。
- **admin 模块**：`com.me.admin` 消费 `me.funds-batch`，默认通过 QuestDB 官方 Java 客户端的
  **QWP**（WebSocket 9000，`app.questdb.write-mode=client`）批量写入 `funds_flow`；
  同时消费 `me.order.history-batch`（8 个 consumer 按 symbol 分区并行）写入 `ord_history`，
  该表按 `(final_at, order_id)` DEDUP，Kafka 事务回滚重投不会产生重复行；
  PostgreSQL wire（8812）只用于查询、DDL 与 `write-mode=jdbc` 回退。
  `user_id` / `currency` / `log_type` 建 SYMBOL 索引，按天分区，WAL；
  同时保存 `op`（六种原子操作）和日志描述。QWP 每批等待服务端 ack 后才返回；
  `me.match-pair-batch` 的 `md_trade` / `md_kline` / 锚点，以及 admin 用户成交 `user_trade`
  的写入同样走 QWP。
- **QuestDB 写入配置**：`app.questdb.ingest-conf-string` 为官方客户端连接串
  （默认 `ws::addr=localhost:9000;...`），`app.questdb.write-mode=client|jdbc` 控制
  QWP / JDBC batch；已建 WAL 表在磁盘满时会 `suspended`，需用
  `ALTER TABLE <t> RESUME WAL` 恢复，否则行只进 WAL、查询不可见。
- **QuestDB 本地安装**：`<QUESTDB_HOME>`（10.1.0），Web Console
  <http://localhost:9000>，数据目录 `<QUESTDB_HOME>\data`。
  启动：`pwsh -File <QUESTDB_HOME>\start-questdb.ps1 -Background`；
  停止：`pwsh -File <QUESTDB_HOME>\stop-questdb.ps1`。
- **持久化边界**：账户余额不持久化，进程重启清零；QuestDB 中的流水用于查询/审计。

### 本地验证

```powershell
# 1) 向 me.account.commands 发送命令（key=1001）
#    logType: DEPOSIT / WITHDRAW / ORDER_FREEZE / ORDER_UNFREEZE / TRADE_SETTLE_OUT / FROZEN_ADJUST_IN ...
# 2) 查询 QuestDB
curl -G http://localhost:9000/exec `
  --data-urlencode "query=SELECT * FROM funds_flow WHERE user_id = '1001' ORDER BY occurred_at DESC"
```

预期（示例）：依次发送 `DEPOSIT` / `ORDER_FREEZE` / `ORDER_UNFREEZE` / `WITHDRAW` / `TRADE_SETTLE_OUT` /
`FROZEN_ADJUST_IN` 六条命令后，QuestDB 中应有 6 条流水，覆盖六种原子操作；余额不足的命令
（如超额 `WITHDRAW`）被拒绝且不产生流水。

### 管理端接口（交易对 / 流水 / 委托历史 / 成交记录 / K 线）

- **交易对列表（含下线）**：`GET /api/v1/admin/pairs`
  - 返回 `pair_symbol` 全部交易对，按 `sort_order`、`id` 升序。
- **新增交易对**：`POST /api/v1/admin/pairs`
  - 请求体包含 `baseCurrency` / `quoteCurrency`、价格 / 数量精度、最小下单量 / 金额、
    maker / taker 费率、状态与排序；symbol 由 `基础币-计价币` 派生。
  - `quantityScale` 必须等于基础币种的 `raw_scale`，价格 / 数量精度范围 `0~18`，
    费率范围 `-10000~10000` bps（负值返佣）。`priceScale` 不能高于计价币的
    `raw_scale`（`priceScale <= quoteCurrency.raw_scale`），否则 amount 无法换算回
    计价币原始整数，创建请求返回 `PRICE_SCALE_EXCEEDS_RAW_SCALE`。
  - 币种表的 `scale` 是**展示小数上限**，`raw_scale` 是**账本原始精度**，必须
    `scale <= raw_scale`。例如 USDT `scale=2, raw_scale=6`：内部按 6 位记账，
    界面最多展示 2 位；这时 `0.1211` 与 `0.1299` 的 amount 仍是两个不同的 raw 值。
    最小下单量按基础币 `raw_scale`、最小下单金额按计价币 `raw_scale` 存储。
  - 启动时 `OrderConfigCache` 还会校验每个上线交易对：`quantityScale ==
    base.raw_scale` 且 `priceScale <= quote.raw_scale`；不满足会直接启动失败，
    避免带着单位不一致的配置接单（升级 `raw_scale` 前需迁移交易对 quantityScale）。
  - 成功后立即刷新币币入口与委托模块的配置缓存，无需重启应用。
- **修改交易对**：`PUT /api/v1/admin/pairs/{id}`
  - 可调整最小下单量 / 金额、费率、状态与排序；symbol、币种与价格 / 数量精度不可修改
    （订单簿按最小单位整数撮合，改精度会让新旧委托混用单位）。
- **删除交易对**：`DELETE /api/v1/admin/pairs/{id}`
  - 只允许删除已下线且订单簿没有挂单的交易对。交易对下线后撤单接口会拒绝该 symbol，
    因此需要保持上线、撤销全部挂单后再下线删除。
- 后台管理页「交易对」已对接上述接口：可新增、编辑、一键上下线、删除，
  操作成功后同步刷新交易页的交易对列表。
- **流水列表**：`GET /api/v1/admin/funds-flows?userId=1001&currency=USDT&logType=DEPOSIT&limit=100`
  - 四个参数都可选；`currency` / `logType` 不区分大小写，结果按 `occurred_at` 倒序。
  - `limit` 缺省 100，服务端上限 1000；响应体 `flows` 是流水列表，`userId` / `currency` /
    `logType` 回显实际生效的筛选条件。筛选参数非法时返回 400 和对应错误码
    （`USER_ID_INVALID` / `CURRENCY_INVALID` / `LOG_TYPE_INVALID` / `LIMIT_INVALID`）。
- **一键删除流水**：`DELETE /api/v1/admin/funds-flows`
  - QuestDB 不支持行级 `DELETE FROM`，实现为 `TRUNCATE TABLE funds_flow`，返回清空前的
    记录数 `deletedCount`；表结构与索引保留，之后新产生的流水继续归档。
  - 只清空 QuestDB 中的查询投影，不影响 `me.funds-batch` topic 与账户内存余额。
- **委托历史列表**：`GET /api/v1/admin/order-history?userId=1001&symbol=BTC-USDT&status=FILLED&limit=100`
  - 参数均可选；`status` 只接受 `FILLED`（撮合完成）/ `PARTIALLY_FILLED`（部分成交终态）/
    `CANCELED`（未成交撤销），结果按 `final_at` 倒序；`limit` 缺省 100、上限 1000。
  - 数据来自 admin 模块消费 `me.order.history-batch` 后归档的 QuestDB `ord_history`；
    委托模块在撤单推进或成交清算到 `FILLED` 时产出事件，与消费 offset 同事务发送。
  - 建表脚本见 `doc/questdb/ord_history.sql`。
- **异常订单列表**：`GET /api/v1/admin/abnormal-orders?userId=1001&symbol=BTC-USDT&limit=100`
  - 参数均可选；结果按 `failed_at` 倒序；`limit` 缺省 100、上限 1000。
  - 数据由币币模块在自己的下单 producer 异步回调中直接写入 QuestDB `ord_abnormal`：
    投递失败（重试耗尽 / 超过 delivery timeout 等）时留存整批 `OrderCommand`，不重发、
    不做 orderId / requestId 去重，用于排查“202 之后既没有终态也没有拒绝记录”的订单；
    admin 只负责查询。
  - 建表脚本见 `doc/questdb/ord_abnormal.sql`。
- **成交记录列表**：`GET /api/v1/admin/user-trades?userId=1001&symbol=BTC-USDT&role=TAKER&limit=100`
  - 参数均可选；`role` 只接受 `TAKER`（主动成交）/ `MAKER`（被动成交），结果按
    `executed_at` 倒序；`limit` 缺省 100、上限 1000。
  - 数据来自 admin 模块消费 `me.match-pair-batch` 后归档的 QuestDB `user_trade`：每个撮合对
    拆成 taker / maker 两条，包含当前用户的委托号、对手单号、方向、价格、数量与成交额。
  - 建表脚本见 `doc/questdb/user_trade.sql`。
- **K 线列表**：`GET /api/v1/admin/klines?symbol=BTC-USDT&interval=1m&limit=100`
  - `symbol` / `interval` 可选，结果按 `bucket_start` 倒序；`interval` 支持
    `1m / 5m / 15m / 30m / 1h / 4h / 12h / 1d / 1M`，`limit` 缺省 100、上限 1000。
- **一键删除 K 线**：`DELETE /api/v1/admin/klines`
  - 实现为 `TRUNCATE TABLE md_kline` + `TRUNCATE TABLE md_kline_anchor`，并清空内存聚合状态；
    返回删除前的 K 线条数；成交明细 `md_trade` 不受影响。
- **备份快照**：`POST /api/v1/admin/snapshots`
  - 同步执行一次内存快照：先拿下单 / 撤单 / 充值三个入口锁，等待两个模块 committer 队列
    提交完成、三个内部级联 topic 排空、序列号 WAL 追平快照记录的 seq，再在账户 / 委托
    模块锁内复制内存，校验
    「每 (userId, currency) 的未成交委托剩余冻结 == 账户冻结」后写入本地 JSON 文件。
  - 返回 `backupId`、`path`、`fileSizeBytes`、`accountSeq` / `orderSeq` 水位、账户 /
    委托 / 订单簿 / offset 数量与 SHA-256 校验和；并发调用返回 409，引擎 fatal /
    排空超时 / 一致性校验失败返回 503。快照只包含内存中仍保留的未完成委托；终态委托在
    历史事件发布后已从委托内存移除，冻结失败的委托不保留，按 requestId 查询回退到
    QuestDB `ord_history`。
  - 每次成功快照同时写入 MySQL `snapshot_backup`（文件路径、大小、校验和、seq 水位、
    统计信息）和 `snapshot_backup_offset`（六条状态机输入 topic 的逐分区 next offset）；
    建表脚本见 `doc/mysql/snapshot_backup.sql`。主表 + offset 表在同一事务写入。
  - 输出目录由 `app.snapshot.directory`（环境变量 `SNAPSHOT_DIR`）配置，默认 `./snapshots`。
    文件记录六条状态机输入 topic 的 next offset、seq 水位、结算 ID 生成器与订单簿
    `nextTradeId`，以及格式版本 2 新增的两个 offset-seq topic 在切点的
    逐分区端位点（`replayCheckpoints`），供启动恢复使用。
- **快照列表**：`GET /api/v1/admin/snapshots?limit=50`
  - 按 id 倒序返回 MySQL 中的快照记录；`limit` 缺省 50、上限 200。
- **快照详情**：`GET /api/v1/admin/snapshots/{id}`
  - 返回快照记录和逐分区恢复 offset；不存在返回 404。
- **自动备份定时任务**：`GET /api/v1/admin/snapshots/schedule`
  - admin 模块的 `SnapshotAutoBackupScheduler` 默认每 **8 小时**自动触发一次与「立即备份」
    相同的快照流程，写入同一组 `snapshot_backup / snapshot_backup_offset` 表。
  - 进程启动、快照恢复和 consumer 都就绪后开始计时：首次在 `initial-delay`（默认 1 分钟）
    后执行，之后每隔 `interval`（默认 8 小时）执行一次；调度线程独立于 Spring
    `@Scheduled` 默认单线程，快照排空期间不会阻塞 WebSocket 盘口推送 / ack 超时扫描。
  - 手动快照执行中或恢复未完成时跳过本次；引擎 fatal、排空超时、元数据写库失败只记录
    状态与日志，不停止后续周期。
  - 配置见 `app.snapshot.schedule.*`：`enabled`（默认 true）、`interval`（默认 `8h`）、
    `initial-delay`（默认 `1m`）；对应环境变量 `SNAPSHOT_SCHEDULE_ENABLED` /
    `SNAPSHOT_SCHEDULE_INTERVAL` / `SNAPSHOT_SCHEDULE_INITIAL_DELAY`。
  - 状态响应包含开关、间隔、下次执行时间、已触发次数，以及上一次
    `SUCCESS / FAILED / SKIPPED` 结果（备份 id、耗时、失败原因），管理端备份页直接展示；
    调度状态只保存在进程内存，重启后重新计时，快照记录本身仍在 MySQL 中持久化。
- **启动恢复状态**：`GET /api/v1/admin/snapshots/recovery`
  - 返回当前恢复阶段（DISABLED / PENDING / RUNNING / READY / FAILED）、选中的 backup id、
    重放的批次 / 记录数、调整过的消费组数量和失败原因。恢复期间其他接口统一返回 503。
- **实时队列监控**：`GET /api/v1/admin/queues`
  - 返回主链路全部已注册队列的当前堆积：Aeron（`freeze-2002` / `freeze-ack-2003` /
    `settle-2004` / `seq-*`）以未消费字节为单位，FIFO 发送器 / committer 队列与
    Disruptor ring（下单 / 撤单入口、`order-ack-ring-*`、`account-slot-ring-*`）以条目
    为单位；每条只返回监控页需要的 `depth` / `capacity` / `peakDepth` /
    `peakAtMillis` / `connected` / `sampledAtMillis`。首次非空、最后非空、最后排空、
    Aeron position 等开发测试指标不进入本接口。
  - `QueueBacklogStats` 不在后台采样：只有接口调用（本接口 / 快照排空检查）时才读取
    一次队列当前位置，避免监控线程周期性触碰业务线程的缓存行；峰值与首末活动时间的
    精度取决于调用频率。`app.metrics.queues.enabled=false` 时返回空数组。
    引擎 fatal 后仍可读取，便于确认失败时各队列的残留。
- 后台管理页「实时监控」已对接该接口：按主链路流程图展示各队列当前值 / 占比，
  下方附逐队列明细表；默认每 5 秒刷新，可暂停或手动刷新。
- 后台管理页「备份」已对接上述接口：可查看快照列表、展开详情、点击「立即备份」触发快照，
  并在顶部展示自动备份的开关、间隔、下次执行时间和上一次执行结果。

### 启动快照恢复与序列号 WAL 回放

恢复只在进程启动阶段执行，默认关闭：

```bash
SNAPSHOT_RECOVERY_ENABLED=true \
java -jar matching-engine.jar
```

执行顺序（phase 10 清队列 + 加载快照，phase 70 回放 WAL，phase 75 同步队列并打开开关，
均早于 consumer 100）：

1. **队列关闭与清空（回放第 1 步）**：`SeqQueueService.clearQueues()` 先关闭 account / order
   的 freeze / freeze-ack / settle 队列开关（`AtomicBoolean`，默认 false），再清空三条 Aeron
   队列的存量消息。关闭期间 account poller 不消费 2002 / 2004，order ack poller 不消费 2003；
   order 不分配 `sendFreezeSeq / sendSettleSeq`，account 不分配 `sendFreezeAckSeq`。开关与
   清队列方法由 `AccountOperationService` / `OrderOperationService` 暴露，seq 只调用 service，
   实现留在 account / order 的 serviceImpl；
2. 从 MySQL `tb_offset_seq` 读取 order / account 最新 opSeq 水位，选择满足
   `snapshot.account_seq <= account.op_seq` 且 `snapshot.order_seq <= order.op_seq` 的最新
   快照；
3. 校验格式版本、SHA-256、topic 分区 / 消费组拓扑，恢复账户、委托、订单簿、两个
   主序列号和全部链路水位；
4. 序列号 WAL 主段回放：account 从 `accountSeq + 1`、order 从 `orderSeq + 1` 开始，按 opSeq
   逐 +1 读取全部记录并重执行（discard `BatchOutput`，只改内存、不发输出）；
   - 委托：`KafkaInputRef` 取下单 / 撤单原记录；`PeerInputRef` 指向账户 FREEZE_ACK，
     按 linkType/linkSeq 到账户链路文件取回报文参数；
   - 账户：APPLY_ORDER journal 只记录 `(opSeq, 输入 linkType, linkSeq)`，参数块按
     linkSeq 区间到发送方链路文件（`order/order-freeze-*` / `order-settle-*` /
     `account/admin-deposit-*`）读取；
   - 本段只回放已经落 WAL 的记录；发送方 WAL 有、接收方尚未消费/写 journal 的队列消息
     不在这里补放（旧“已读未记 / pending ack / derived ack”回放已删除），统一由下一步的
     队列同步回补，避免回执重放产生的清算在 discard 模式下被丢弃；
   - DEPOSIT（2009）不属于三条队列，未 journal 的充提输入不在本流程补放范围内；
5. **队列同步（回放最后一步）**：account / order 各自回放完成后调用
   `SeqQueueService.synchronizeQueues(ModuleId)` 注销模块标记；最后一个取消标记的调用触发
   同步任务，比较三条链路两端水位：
   `order.sendFreezeSeq - account.recvFreezeSeq`、
   `account.sendFreezeAckSeq - order.recvFreezeAckSeq`、
   `order.sendSettleSeq - account.recvSettleSeq`。只要 `send > recv`（存在缺口；等价于
   「下一个发送号 `send + 1` 与最后接收号 `recv` 的差 > 1」）就按 linkSeq 区间从 WAL
   取原始帧，经 account / order serviceImpl 重发到 2002 / 2003 / 2004 队列；发完打开
   两个模块的就绪开关。若 WAL 回放服务未运行（`replay-on-start=false`），phase 75 的
   `SeqQueueServiceImpl` 兜底同步并打开开关，避免默认关闭的队列让业务永久停摆；
6. broker committed offset 缺失或落后于快照时，用 `alterConsumerGroupOffsets` 写回快照
   位点；正常情况保持 broker 位点，启动后 consumer 从该位点继续消费。

WAL 回放不会从 0 全量加载：起点是快照水位 + 1；只有没有快照的空状态启动才从第一条
WAL 记录重建。回放期间 HTTP 统一返回 503（`RECOVERY_IN_PROGRESS`）；恢复失败会阻止
consumer 启动。主要配置见 `application.yml` 中的 `app.snapshot.recovery.*` 与
`app.seq-receiver.replay-on-start`。

```powershell
curl "http://localhost:8080/api/v1/admin/funds-flows?userId=1001&limit=50"
curl -X DELETE "http://localhost:8080/api/v1/admin/funds-flows"
curl "http://localhost:8080/api/v1/admin/order-history?userId=1001&status=FILLED&limit=50"
curl "http://localhost:8080/api/v1/admin/user-trades?userId=1001&role=TAKER&limit=50"
curl "http://localhost:8080/api/v1/admin/klines?symbol=BTC-USDT&interval=1m&limit=50"
curl -X DELETE "http://localhost:8080/api/v1/admin/klines"
curl -X POST "http://localhost:8080/api/v1/admin/snapshots"
curl "http://localhost:8080/api/v1/admin/snapshots?limit=10"
curl "http://localhost:8080/api/v1/admin/snapshots/1"
curl "http://localhost:8080/api/v1/admin/snapshots/schedule"
curl "http://localhost:8080/api/v1/admin/snapshots/recovery"
```

### 交易端用户历史流水、委托历史与成交

- `GET /api/v1/currency/funds-flows?userId=1001&currency=USDT&limit=50`
  - `userId` 必填；`currency` 可选（不区分大小写）；`limit` 缺省 50、服务端上限 1000。
  - 返回该用户的历史流水，按 `occurred_at` 倒序（最新记录在前），字段与后台流水列表一致。
  - 币币模块通过 shared 的 `FundsFlowHistoryQueryPort` 读取；QuestDB 访问层与
    `funds_flow` 表仍归 admin 模块，币币模块不直接访问表。
  - 参数非法返回 400（`USER_ID_REQUIRED` / `USER_ID_INVALID` / `CURRENCY_INVALID` /
    `LIMIT_INVALID`）；QuestDB 不可用时返回 503 `QUERY_FAILED`。

- `GET /api/v1/orders/history?userId=1001&symbol=BTC-USDT&limit=50`
  - `userId` 必填；`symbol` 可选（不区分大小写）；`limit` 缺省 50、服务端上限 1000。
  - 返回该用户已撤单 / 已撮合完成的委托，按 `final_at` 倒序（最新在前）。
  - 委托模块通过 shared 的 `OrderHistoryQueryPort` 读取；QuestDB 访问层与 `ord_history`
    表仍归 admin 模块，委托模块不直接访问表。
  - 参数非法返回 400（`USER_ID_REQUIRED` / `USER_ID_INVALID` / `SYMBOL_INVALID` /
    `LIMIT_INVALID`）；QuestDB 不可用时返回 503 `QUERY_FAILED`。

- `GET /api/v1/currency/user-trades?userId=1001&symbol=BTC-USDT&limit=50`
  - `userId` 必填；`symbol` 可选（不区分大小写）；`limit` 缺省 50、服务端上限 1000。
  - 返回该用户的成交记录（每个撮合对只返回当前用户自己的一侧），按 `executed_at` 倒序；
    包含角色（主动 / 被动）、委托号、对手单号、方向、价格、数量与成交额。
  - 币币模块通过 shared 的 `UserTradeQueryPort` 读取；QuestDB 访问层与 `user_trade`
    表仍归 admin 模块，币币模块不直接访问表。
  - 参数非法返回 400（`USER_ID_REQUIRED` / `USER_ID_INVALID` / `SYMBOL_INVALID` /
    `LIMIT_INVALID`）；QuestDB 不可用时返回 503 `QUERY_FAILED`。

```powershell
curl "http://localhost:8080/api/v1/currency/funds-flows?userId=1001&limit=50"
curl "http://localhost:8080/api/v1/orders/history?userId=1001&limit=50"
curl "http://localhost:8080/api/v1/currency/user-trades?userId=1001&limit=50"
```

前端 `web/` 顶栏提供「币币交易 / 后台管理」两个并排栏目；进入后台管理后左侧子栏目为
「交易对 / 流水 / 委托历史 / 成交记录 / K 线 / 备份」，分别对接上面几组接口。

> `admin` 是新增的支撑模块（独立包），不在五个业务模块链路中；后续可把查询投影
> 从 QuestDB 扩展到 ClickHouse / 运营接口。

## 已实现：委托与撮合 M1（保存 → 冻结 → 已支付 → 进程内撮合）

委托模块完成「接单 → 资金冻结 → 进程内撮合 → 成交清算」的闭环（余额、委托与订单簿仍是内存态，进程重启后丢失）：

> **按分区 / symbol 并行 + 每条输入独立 orderSeq + FIFO 提交**：下单、冻结回执、撤单三条链路的
> 业务执行统一由 `OrderOperationService` 承接。下单批次先取本 Kafka 分区的入口锁，再取本批
> symbol 的 insert 锁；冻结回执 / 撤单只取对应 symbol 的 update 锁，批内顺序处理。处理完成后按
> ConsumerRecord 输入顺序为每条输入记录 `orderSeq.incrementAndGet()`，每条
> `(topic, partition, offset)` 与自己的 `orderSeq` 配对，封装成 `OrderOffsetSeqBatch`。
> 本批撮合输出 / 结算命令 / 委托历史 / offset-seq 收集成 `SendPackage`，释放业务锁后由唯一的
> `order-committer` 按 FIFO 顺序提交，与消费 offset 同事务。批次水位可由最后一条 offset 的
> 序号推导，备份快照恢复后按该顺序回溯 Kafka 消息。

1. **接单入口**：币币模块 `POST /api/v1/currency/orders` 只做同步校验，把命令写入
   `OrderIngressRing`，由聚合线程按 symbol 攒入 `Map<String, List<OrderCommand>>`，
   任一 symbol 达到 2000 条或 20ms 窗口到达时把 map 中所有 symbol 分别组装成 `OrderCommandBatch`
   投递 `me.order.commands-batch`（`key=symbol`），不直接调用委托模块；委托模块
   `OrderCommandListener` 消费该 topic，是**唯一的下单方式与入口**。消费端按批内原顺序校验
   并保存在内存 `ConcurrentHashMap<orderId, Order>`，初始状态 `ACCEPTED`
   （`seq=1`）；结果按批内原顺序收集，保证同一 symbol 的冻结命令顺序与下单顺序一致。
2. **发出冻结账单**：委托模块把每条有冻结输出的输入 record 组装成 `AeronFreezeCommandsBatch`
   （元素为 `FundsCommand`），分配 `sendFreezeSeq` 后经 Aeron 发序列号模块（2001，先落 WAL），
   再发账户模块（2002）执行；冻结不经过 Kafka：
   - `logType=ORDER_FREEZE`，`requestId=<orderId>`，`refId=orderId`；
   - 限价买单按 `ceil(price × quantity × 10^quoteRawScale / 10^(priceScale + baseRawScale))`
     换算成计价币**原始最小单位**后冻结（`baseRawScale` / `quoteRawScale` 是基础币 / 计价币
     的账本 `raw_scale`，与账户余额单位一致；`priceScale` 只是价格 tick）；卖单冻结基础币
     `quantity`（基础币 raw 单位）；
   - 市价买入冻结前端提交的 `amount`（卖一价，没有卖一则最新价 × 1.05 × 数量）。
     撮合时按实际卖价把预算换算成可买数量，未用完的金额在撮合结束后退回。
3. **账户回执**：账户模块处理完冻结命令后，把成功 / 失败原因作为 `OrderFreezeResultEvent`
   经 Aeron（2003，`AeronFreezeResultBatch`）回执给委托模块；不再写 Kafka。
4. **更新为已支付**：委托模块的 Aeron 回执 poller 推进委托状态，成功时 `ACCEPTED → PAID`
   （`seq+1`）；余额不足时委托直接从内存和 requestId 索引中移除，不撮合。
5. **进程内撮合与清算**：冻结回执 poller 顺序推进委托状态
   （`ACCEPTED → PAID`；冻结失败则移除），生成撮合单；按原回执顺序聚合后由
   `OrderMatchingService.matchBatch` 在该 symbol 的 OrderBook 锁内调用
   `MatchingEngine.place()`，收集成交对；再顺序调用 `OrderMatchingService.clear`
   （内部 `OrderService.onTrade` / `OrderService.complete`），最后发布
   `me.match-pair-batch` 并经 Aeron（2004）发送清算账单。不再写 `me.orders`，
   也不再由 matching 模块消费 Kafka。OrderBook 锁覆盖该 symbol 的撮合与清算两个阶段，
   同一 symbol 的撤单引擎阶段会等待，避免与清算交错；不同 symbol 并行。
   - 冻结回执重复由 Aeron 收取侧按 linkSeq 去重，同一 linkSeq 只应用一次（账户模块对重复
     `requestId` 会再次发布回执，且 ack linkSeq 与冻结输入 linkSeq 同号）。回执必须落到委托上：
     成功推进 `ACCEPTED → PAID`，失败移除委托；落不到（找不到 / requestId 不匹配 / 状态不是
     `ACCEPTED`）即按 fatal 中止，**不再静默忽略或重复产生行情/结算**。
   - 回滚重投若上一次撮合输出未提交，可能丢失该输出；后续用备份消息 + 内存状态恢复解决。

- **命令字段**：`requestId`（命令标识；演示版不做 requestId 级防重）、`orderId`、`userId`、`symbol`（`BASE-QUOTE`）、
  `side`（`BUY` / `SELL`）、`type`（`LIMIT` / `MARKET`）、`price`、`quantity`、`amount`，以及
  `priceScale` / `baseRawScale` / `quoteRawScale`。价格按 `10^-priceScale`（交易对 tick）、
  数量按 `10^-baseRawScale`、金额按 `10^-quoteRawScale` 存储；`baseRawScale` /
  `quoteRawScale` 是基础币 / 计价币的账本 `raw_scale`，与账户余额单位一致
  （见 `com.me.shared.money.Amounts`）。amount 的展示精度由 `priceScale` 决定，
  与计价币 `scale` 的展示上限解耦。
  **金额不再要求整除**：下单冻结按 `ceil`，撮合成交按 `floor`；金额为 0 的成交按粉尘
  处理（不产生成交，订单按终态收尾并退回未使用冻结）。因此数量不需要对齐全局步长，
  不再返回 `QUANTITY_STEP_INVALID`。
- **参数校验**：`requestId` / `orderId` / `userId` / `symbol` / `side` / `type` 必填且合法，
  `requestId` 最长 128 字符；`symbol` 必须是 `BASE-QUOTE` 形式；限价单 `price > 0`，
  市价单 `price = 0`，`quantity > 0`；市价买入必须携带 `amount > 0`（计价币冻结预算），
  其他委托类型不允许携带 `amount`；数量不得低于交易对最小下单量，最小下单金额按配置校验
  （限价单用 `price × quantity`，市价买用 `amount`，市价卖按最近成交价估算；
  没有成交价时跳过金额校验，订单按 IOC 撤销）。
- **命令投递语义**：不做 requestId / 成交对 / 撮合输出的内存防重缓存。生产链路不会重复
  投递同一命令：`me.order.commands-batch` 只由币币模块的批量 producer 写入（幂等、不重发），
  消费端把输出与 offset 放在同一 Kafka 事务，失败即 fatal。`orderId` 由下单入口统一生成
  且每单唯一，委托模块不做 orderId 重复校验。终态委托在历史事件发布后从内存移除。
  账户模块不按 `requestId` 去重。
- **查询**：`OrderService.view(orderId)`，委托不存在返回 `null`；`OrderView` 携带状态、
  委托内状态序号 `seq`，以及冻结的币种和金额。`OrderService.openOrders(userId, symbol, limit)`
  返回用户当前未完成委托。
- **撤单**：`POST /api/v1/currency/orders/cancel`，独立 Disruptor + `me.order.cancels-batch`
  批量消息，消费端顺序查询 / 更新委托，详见下文「撤单」。
- **未实现**：改单、手续费缓冲、委托记录持久化、日终对账。

### 查询用户当前委托

`GET /api/v1/orders?userId=1001&symbol=BTC-USDT&limit=100`

- `userId` 必填；`symbol` 可选，不传时返回用户全部交易对的当前委托；
- 只返回未完成委托：`ACCEPTED`（等待冻结）/ `PAID`（撮合中）/ 进行中的 `PARTIALLY_FILLED`
  （部分成交且仍在簿中）；已进入终态的委托（`FILLED` / `CANCELED` / 部分成交终态）不返回；
- 按创建时间倒序（最新在前），`limit` 缺省 100、上限 200；
- 响应中每笔委托包含 `orderId`、`userId`、`symbol`、`side`、`type`、`price`、`quantity`、
  `filledQuantity`、`frozenCurrency`、`frozenAmount`、`status`、`seq`、`createdAt`。

```bash
curl "http://localhost:8080/api/v1/orders?userId=1001&limit=20"
```

错误响应（400）：`USER_ID_REQUIRED` / `USER_ID_INVALID` / `SYMBOL_INVALID` / `LIMIT_INVALID`。

### 按 requestId 查询委托

`GET /api/v1/orders/by-request-id?userId=1001&requestId=req-1`

- `userId` / `requestId` 必填；`requestId` 最长 128 字符。
- 先查委托模块内存中仍保留的委托，未命中再通过币币模块的 `OrderHistoryLookupService`
  查询 QuestDB `ord_history`。冻结失败的委托不保留在内存，也未归档到历史；下单入口在
  Kafka 同步入队失败且重试耗尽时会把整批命令写成 `REJECTED` 历史，两处都没有时
  返回 **404 + `ORDER_NOT_FOUND`**。
- 响应 `source` 表示命中位置：`CURRENT`（当前内存）或 `HISTORY`（已归档终态）。
- 同一用户重复使用同一 `requestId` 时返回 `orderId` 最大（最新）的一笔；当前委托的
  `finalAt` 只在终态时非空（进行中的 `PARTIALLY_FILLED` 为空），历史委托只包含终态：
  `FILLED` / `CANCELED` / 已收尾的 `PARTIALLY_FILLED`。
- 参数非法返回 400（`USER_ID_REQUIRED` / `USER_ID_INVALID` / `REQUEST_ID_REQUIRED` /
  `REQUEST_ID_INVALID`）；QuestDB 不可用时返回 503 `QUERY_FAILED`。

```bash
curl "http://localhost:8080/api/v1/orders/by-request-id?userId=1001&requestId=req-1"
```

响应示例（当前委托）：

```json
{
  "success": true,
  "reason": null,
  "source": "CURRENT",
  "orderId": 1794568772000001,
  "requestId": "req-1",
  "userId": 1001,
  "symbol": "BTC-USDT",
  "side": "BUY",
  "type": "LIMIT",
  "status": "ACCEPTED",
  "price": 50000,
  "quantity": 2,
  "filledQuantity": 0,
  "frozenCurrency": "USDT",
  "frozenAmount": 100000,
  "priceScale": 2,
  "baseRawScale": 8,
  "quoteRawScale": 6,
  "seq": 1,
  "createdAt": "2026-11-18T00:00:00Z",
  "finalAt": null
}
```

### 撤单

`POST /api/v1/currency/orders/cancel`（币币模块）。`symbol` 与 `orderId` 由前端提供，
`requestId` 缺省由服务端生成（最长 128 字符），`userId` **必填**（当前由前端传入当前用户；接入登录后改为
从 token 取 userId，不再信任 body）。委托模块只在 `userId` 与委托归属一致时才撤销，
不一致的命令直接丢弃。接口只做同步校验并把撤单命令非阻塞写入**独立的撤单 Disruptor**；
委托模块的 `OrderCancelListener` 消费 `me.order.cancels-batch`，是系统唯一的撤单入口。

```bash
curl -X POST http://localhost:8080/api/v1/currency/orders/cancel \
  -H "Content-Type: application/json" \
  -d '{"requestId":"cancel-1","userId":1001,"symbol":"BTC-USDT","orderId":5002}'
```

成功返回 `202 Accepted`。与下单一致，**202 只表示撤单命令已成功写入撤单入口 ring（Disruptor），不代表撤单已执行**：

```json
{"success":true,"reason":null,"requestId":"cancel-1","orderId":5002,"symbol":"BTC-USDT"}
```

- **可撤状态**：`PAID`（已冻结、已进入撮合）与仍在进行中的 `PARTIALLY_FILLED`
  （`finalAt` 为空）；`ACCEPTED` 仍在冻结回执途中，此阶段的撤单会被**静默忽略**
  （命令已接收但不生效），委托仍可能进入 `PAID` 并成交；已收尾的部分成交、
  `FILLED` / `CANCELED` 以及冻结失败已移除的委托不再产生解冻。
- **结果确认**：撤单是否生效以委托状态为准；收到 202 后应查询委托，`CANCELED`
  或带 `finalAt` 的 `PARTIALLY_FILLED` 才表示撤单已生效。
- **撤单终态**：没有成交量的委托进入 `CANCELED`；有成交量的委托保持 `PARTIALLY_FILLED`
  并固定 `finalAt`，以该终态展示「部分成交」。
- **撤单链路**（与下单一致，但使用独立 Disruptor 与 topic）：
  1. HTTP 线程 `tryPublishEvent` 写入 `OrderCancelIngressRing`，ring 满或未启动返回 503；
  2. `order-cancel-ingress-handler` 单线程把撤单按 symbol 放入 `Map<String,List>`；
     任一 symbol 达到 1000 条或 20ms tick 到达时，把 map 中所有 symbol 的撤单分别封装成
     `OrderCancelBatch`，按 `key=symbol` 发往 `me.order.cancels-batch`；
  3. `OrderCancelListener` 消费批量消息：先取撤单入口锁，再在本批 symbol 的 update 锁内
     顺序校验委托并生成撮合撤消单 → 在该 symbol 的 **OrderBook 锁**内逐条调用
     `MatchingEngine.cancel` 并标记“撤单中” → 顺序把委托
     推进为终态（无成交 `CANCELED`，有成交则 `PARTIALLY_FILLED` 终态）并生成
     `ORDER_UNFREEZE` 清算单 → 按来源撤单 record 经 Aeron（2004）发送清算账单；
  4. 账户模块结算解冻，资金流水 `logType=ORDER_UNFREEZE`。
- **并发安全**：`MatchingEngine.place` 与 `cancel` 都以 `OrderBook` 实例为监视器
  （每个 symbol 一把锁），下单撮合与撤单不会同时修改同一订单簿，不同 symbol 可并行。
  撤单在同一个锁内把委托标记为“撤单中”，
  `OrderMatchingService.matchBatch` 在锁内检查该标记后才挂单，避免“撤单先生效、下单后挂单”
  的幽灵挂单竞争。委托状态在 `orders.computeIfPresent` 中按 orderId 原子推进，重复撤单不会重复解冻。
- **解冻金额**：买单 `frozenAmount - settledQuoteAmount`（冻结计价币减已成交消耗），
  卖单 `quantity - filledQuantity`（冻结基础币减已成交量）。
- **消息契约**：`me.order.cancels-batch`（8 分区，`key=symbol`，body=`OrderCancelBatch`，
  元素为 `OrderCancelCommand`）；消费组 `order-cancel-consumer`，8 个 consumer 按分区并行。
- **演示版取舍**：与成交清算相同，Kafka 事务回滚后的重投可能丢失上一次未提交的解冻命令；
  后续由备份消息与内存状态恢复解决。

### 本地验证

先给用户充值，再下单。所有下单入口最终都写入同一个 `me.order.commands-batch` topic：

```powershell
# 1) 充值 100000 USDT（topic me.account.commands，key=1001）
#    {"requestId":"dep-1","userId":1001,"currency":"USDT","logType":"DEPOSIT","amount":100000,"refId":0}
# 2a) 推荐：走币币模块 REST 单笔下单（写入 Disruptor 聚合，返回 202，orderId 由服务端生成）
#     curl -X POST http://localhost:8080/api/v1/currency/orders -H "Content-Type: application/json" -d '{...}'
# 2b) 压测 / 外部批量接入：POST /api/v1/currency/orders/kafka-test-batch
#     每批最多 10000 条，服务端逐单生成 orderId，见下文「批量下单测试接口（压测）」
#     历史压测方法与结果见 loadtest/TEST-REPORT.md
```

> 旧 topic `me.order.commands`（单条 `OrderCommand`）已由 `me.order.commands-batch`
> （批量 `OrderCommandBatch`）取代。升级时需删除 / 排空旧 topic；若消费组仍从旧 topic
> 的 offset 启动，会因消息格式不匹配而反序列化失败。

下单后的可观测信号：`me.match-pair-batch` 可消费到撮合对，`me.funds-batch` 可消费到
结算资金流水；`me.orders` / `me.trades` 不再有新增消息。未充值或余额不足时冻结失败，
委托直接从内存移除、不会撮合，按 requestId 查询返回 404；`FILLED` / `CANCELED` 等终态委托
在历史事件发布后已从内存移除，按 requestId 查询回退到 QuestDB `ord_history`；
`GET /api/v1/orders` 只返回未完成委托。
下单接口每次请求都由服务端生成新的 `orderId`，重复发送同一个 `requestId` 会产生新委托；
`me.order.commands-batch` 是应用内部 topic，只由币币模块的批量 producer 写入，不支持外部
生产者直写。`orderId` 由下单入口统一生成且每单唯一，委托模块不做重复校验。

## 已实现：撮合内核 M0（集合版订单簿，委托模块进程内）

`com.me.matching` 是**委托与撮合模块内部的纯 JDK 撮合内核**：冻结回执成功后，委托模块的
`OrderMatchingService.matchBatch` 在该 symbol 的 OrderBook 锁内调用
`MatchingEngine.place()` 收集成交对，
`OrderMatchingService.clear` 顺序完成成交清算。
撮合内核（`entity` / `service`）零 Spring、零 Kafka；`com.me.matching.mq` 已删除，只保留
`matching.controller` 只读订单簿查询接口。`MatchingEngine` bean 仍由
`com.me.config.MatchingConfig` 注册。

### 进程内化与重投语义（演示版）

> 本文中的“重投”均指进程重启后从 committed offset 重新消费。消费端提交失败会 abort 并
> 进入 fatal，不在本进程内整批重试。

- 去掉 `me.orders`、`me.trades` 两次 Kafka 往返和两个消费阶段；一单从“冻结回执”直接进入撮合。
- 冻结回执经 Aeron 按 `linkSeq` 顺序到达，再按 symbol 稳定分到 8 个 Disruptor；
  同一 symbol 的 update 锁内串行、不同 symbol 并行；按 symbol 过滤后的子序列与旧
  `me.orders` 路径一致，价格-时间优先不变。
- 演示版**不做防重/重放缓存**：
  - `OrderServiceImpl` 不再缓存 `appliedRequests` / `appliedTrades`；
  - `AccountServiceImpl` 不再缓存 `appliedRequests` / `appliedSettlements`；
  - `OrderMatchingServiceImpl` 不再缓存 `MatchResult` / 行情 / 结算输出；
  - 冻结成功回执只允许把委托从 `ACCEPTED` 推进为 `PAID` 一次；重复 linkSeq 在 Aeron
    收取侧去重，回执落不到委托即按 fatal 中止，不重复发行情/结算；
  - 成交重复调用由订单状态拒绝。
- Kafka 事务仍保证：已提交事务内的输出与 offset 原子提交；事务回滚后的重投可能丢失上一次
  未提交的撮合输出，这是演示版的取舍。
- 代价：订单不再写入 Kafka 事实源；订单/订单簿都是内存态，进程重启丢失。

### 备份消息 + 内存状态恢复

已实现：本地 JSON 快照（`POST /api/v1/admin/snapshots`）+ 启动恢复
（`app.snapshot.recovery.enabled=true`）。恢复流程：

1. 快照提供账户 / 委托 / 订单簿 / seq 水位 / 结算 ID 生成器的静止点；
2. 两个 offset-seq topic 提供快照切点之后每条输入记录的全局 seq 和原始批次边界；
3. 启动时先恢复内存，再按 seq 重放快照切点之后已提交的输入（只改状态、不发输出），
   最后按 broker committed offset 继续正常消费；
4. 未提交批次没有映射，由正常消费链路重投；下游投影（资金流水 / 委托历史 / 成交、
   K 线）从各自 committed offset 继续消费，不会因恢复重复写入。

恢复的自动化入口是 admin 模块的 `SnapshotAutoBackupScheduler`：默认每 8 小时触发一次
快照（首次在启动完成后 1 分钟），采用 **固定延迟** —— 一次快照完成后才开始计算下一个
8 小时，避免慢快照与下一轮重叠；手动快照 / 启动恢复期间自动任务跳过，单次失败不影响
后续周期。快照结果仍写入 MySQL 与本地文件，当前没有自动清理旧备份文件的保留策略，
需要按磁盘容量另行归档 / 删除。

后续可继续补齐：

1. **持久化幂等**：用恢复后的状态实现模块级 exactly-once/重投重放；
2. **运行中恢复**：目前只支持启动恢复，热恢复需要停止 consumer / committer 并清空状态，
   风险较高，暂不提供；
3. **快照配置一致性**：交易对 / 币种精度配置在快照之后变更会影响重放结果，必要时把配置
   一并写入快照；
4. **影子状态快照（生产版本待开发）**：由独立的影子实例追 seq WAL 并生成 checkpoint，
   把快照复制从正式进程移出去，见下文。

#### 影子状态快照（生产版本待开发）

当前快照在正式进程内同步执行，capture 阶段持有模块锁并复制全部内存状态，耗时随状态量
增长。生产版本的方向是把快照移出正式进程：

- 影子实例持续追 seq WAL（按 opSeq 拉取），复用 `OrderWalReplay` / `AccountWalReplay`
  的回放语义；不订阅正式模块的业务 Aeron 流，避免共享 publication 流控反压主链，
  也避免跨流顺序问题；
- 影子不向 Kafka / Aeron 发正式输出（`BatchOutput.discard`），只在回放到自己的
  `orderSeq` / `accountSeq` 后生成 checkpoint 并登记；
- 正式进程不再拿入口锁、不再排空、不再复制内存；影子建议独立进程 / 独立机器，
  WAL 与 Kafka 保留期需覆盖影子的最大滞后。

当前未实现，正式进程仍使用同步快照（`SnapshotService`）。

### 订单簿结构

| 类型 | 结构 | 作用 |
|---|---|---|
| 限价单 | `TreeMap<price, LinkedHashMap<orderId, BookOrder>>`，买卖各一 | TreeMap 价格优先（买盘降序、卖盘升序），LinkedHashMap 同价 FIFO |
| 市价单 | 不挂单 | 按 **IOC**（Immediate-Or-Cancel）处理：只在到达当次撮合，剩余量立即撤销 |

### 撮合规则

1. 新委托**只与对手方限价单撮合**：买吃最低卖价、卖吃最高买价；限价单价格不穿越时停止，
   市价单一路吃到没有可成交的限价单。
2. **市价单按 IOC 处理**：撮合结束后未成交部分立即撤销，不进入订单簿；委托模块把剩余
   冻结资金以 `ORDER_UNFREEZE` 清算消息退回可用余额（买单退回未用完的计价币预算，
   卖单退回未成交的基础币）。市价单不与其他市价单撮合。
3. **市价买入（`frozenAmount > 0`）是金额驱动的即时单**：每笔成交量还要满足
   「剩余预算 ÷ 卖价」，预算买不起下一单位即停止，剩余预算同样退回。
4. 限价单撮合后的剩余量挂入本方价格梯；剩余量在本方限价下也永远算不出非零金额时不挂单。
5. 每笔成交**以数量为基准**：成交量 = `min(新单剩余量, 挂单剩余量)`；金额 =
   `floor(成交量 × 成交价 × 10^quoteRawScale / 10^(priceScale + baseRawScale))`。
6. **粉尘规则**：金额 floor 为 0 的成交不产生；挂单剩余在成交后变成粉尘时由引擎从簿中
   移除，taker 剩余是粉尘时不挂单。两类订单都由委托模块按终态收尾，并按
   `frozenAmount - 已结算`（买单）/ `quantity - 已成交`（卖单）退回未使用冻结。
7. 成交价：取挂单（maker）的限价；市价单没有价格，成交价完全由对手方限价决定。

### 事件链路

- 委托模块的 Aeron 冻结回执 poller 先顺序推进委托状态，再调用
  `OrderMatchingService.matchBatch(List<OrderPlacedEvent>)`，按原顺序在该 symbol 的
  OrderBook 锁内撮合；
- `MatchingEngine.place()` 同步返回 `MatchResult`；同一委托只会在 `ACCEPTED → PAID` 时进入一次；
- 成交清算顺序调用 `OrderMatchingService.clear`，委托状态推进后再聚合发送输出；
- 委托模块先按 symbol 分组发布 `me.match-pair-batch` 撮合对批量消息，再经 Aeron（2004）
  发送清算账单（`amount` 已按交易对 / 币种 raw_scale 换算成计价币原始最小单位）；
- 撮合对由模块 committer 发送；清算账单经 Aeron（2004）发送；输入 offset 只做诊断水位。
  行情模块与 admin 各自以独立消费组消费 `me.match-pair-batch`（见「行情模块 M0」与「用户成交记录」）。

## 已实现：成交清算 + 双边资金结清

### 链路

1. **撮合出成交对**：`MatchingEngine.place()` 同步返回每笔成交（taker / maker、价格、数量、金额），
   不再写入 `me.trades`。
2. **委托清算**：`OrderMatchingService.clear` 在冻结回执消费端顺序调用
   `OrderService.onTrade()`，不再消费 `me.trades`：
   - taker、maker 两笔委托同时推进 `filledQuantity`；
   - 状态 `PAID → PARTIALLY_FILLED → FILLED`，每次推进 `seq + 1`；
   - 成交对不做内存幂等缓存；重复清算由订单状态拒绝。
3. **两条单用户命令**：每笔成交拆成买方、卖方两条 `TradeSettlementCommand`，封装进
   `AeronSettlementBatch` 经 Aeron（2004）发账户模块，每条命令取一个独立的进程内计数器
   `requestId`：
   - 买方：冻结计价币扣账（`TRADE_SETTLE_OUT`）、可用基础币到账（`TRADE_SETTLE_IN`）；
   - 卖方：冻结基础币扣账、可用计价币到账；
   - 买单全部成交且成交价优于限价时，买方命令附一条 `ORDER_UNFREEZE` 把多冻结的计价币释放回可用。
4. **账户按命令原子结算**：`AccountOperationService` 在 `accountLock` 内承接 Aeron 清算账单、
   按输入顺序分配 `accountSeq`，再按 userId slot 分发到 8 路 Disruptor 并行 apply。
   每条命令在涉及的账户分片锁内、先在副本上顺序执行
   全部资金腿，全部腿成功后才写回余额；任一腿余额不足则该条命令不生效并抛错重试。
   全部完成后按原始命令顺序汇合资金流水，发送 `me.funds-batch`（`FundsFlowBatch`）。
   买卖两侧是两条独立命令，不保证跨用户原子性，可能出现一侧已结算、另一侧重试中的短暂状态。

### 消息示例（`AeronSettlementBatch.msgList` 中的 `TradeSettlementCommand` 元素，每笔成交两条）

```json
[
  {
    "requestId": "1794466000000-b",
    "tradeId": 1,
    "symbol": "BTC-USDT",
    "takerOrderId": 201,
    "makerOrderId": 101,
    "legs": [
      {"userId": 9201, "currency": "USDT", "logType": "TRADE_SETTLE_OUT", "amount": 98000},
      {"userId": 9201, "currency": "BTC",  "logType": "TRADE_SETTLE_IN",  "amount": 2},
      {"userId": 9201, "currency": "USDT", "logType": "ORDER_UNFREEZE",  "amount": 2000}
    ]
  },
  {
    "requestId": "1794466000000-s",
    "tradeId": 1,
    "symbol": "BTC-USDT",
    "takerOrderId": 201,
    "makerOrderId": 101,
    "legs": [
      {"userId": 9101, "currency": "BTC",  "logType": "TRADE_SETTLE_OUT", "amount": 2},
      {"userId": 9101, "currency": "USDT", "logType": "TRADE_SETTLE_IN",  "amount": 98000}
    ]
  }
]
```

### 幂等与事务

- 成交对（演示版）：委托模块不缓存清算结果；冻结成功回执只推进 `ACCEPTED → PAID` 一次，
  重复 linkSeq 在 Aeron 收取侧去重，回执落不到委托即按 fatal 中止；重复成交由订单状态拒绝。
- 结算消息：`requestId` 由委托模块的进程内 `AtomicLong` 计数器生成（当前毫秒时间戳起步，避免每笔成交做两次 Long 转字符串 + 拼接），仅用于日志/审计/资金流水；演示版账户模块不做 requestId 防重，重投会再次执行。计数器后续随内存状态持久化/恢复。
- `me.match-pair-batch` 撮合对由模块 committer 发送；清算账单经 Aeron，发送失败进入 fatal。
- 账户结算成功时每条资金腿生成一条 `me.funds-batch` 流水（4~5 条/成交），由模块 committer 发送。

## 已实现：行情模块 M0（撮合对消费 + K 线落 QuestDB）

委托模块在进程内撮合完成后，把每笔成交封装为 `MatchPairEvent` 写入
`me.match-pair-batch`（key=symbol）。行情模块与 admin 各以独立消费组消费同一 topic：
行情模块生成 K 线并把近期成交（每个 poll 批次最后 50 条）保存到 QuestDB，同时维护每个
交易对的最新 50 笔内存缓存供接口 / WebSocket 查询；admin 把每个
撮合对拆成 taker / maker 两条用户成交记录归档到 QuestDB `user_trade`。
行情写库与 K 线聚合在独立消费组中异步进行，不占用撮合/清算线程；撮合对由模块
committer 发送，清算账单 / 冻结回执走 Aeron，任一发送失败进入 fatal。

### 链路

1. **撮合输出撮合对**：`OrderMatchingService` 为每笔成交生成 `MatchPairEvent`（tradeId、symbol、
   taker / maker orderId、taker / maker userId、方向、价格、数量、金额、成交时间），由
   Aeron 冻结回执 poller 与清算账单一起产出。
2. **消费撮合对**：`com.me.marketdata.mq.MarketDataListener` 消费 `me.match-pair-batch`
   （group `marketdata-trade-consumer`），把记录与 `partition/offset` 交给 `MarketDataService`。
3. **成交明细**：每个 poll 批次只取**最后 50 条**成交写入 QuestDB `md_trade`（近期成交查询口径，
   不为历史全量保留）；落库前先写入每个交易对容量 50 的内存缓存，最新成交接口与
   WebSocket 推送只读缓存。指定时间戳 `executed_at`，DEDUP 键
   `(executed_at, symbol, taker_order_id, maker_order_id)` 保证消费重投不产生重复行。
4. **K 线**：按 `(symbol, interval)` 在进程内聚合。消费线程只更新当前 K 线和待落库快照，
   不做 K 线写库 I/O；独立的后台线程每 `app.marketdata.kline-flush-interval-ms`（默认
   1000ms）把有变化的 bucket 整批写入 QuestDB，同一 bucket 只写最新一份快照。跨 bucket 时
   补齐没有成交的空 bucket。代价是数据库里的当前 K 线最多滞后一个刷新间隔，进程崩溃时
   最多丢失一个间隔内已提交 offset 的 K 线增量（成交明细 `md_trade` 不受影响）。
   `source_partition/source_offset` 取快照时批内最后一条成交的水位。
   `open/high/low/close/volume/amount/trade_count` 按 bucket 累加；DEDUP 键
   `(bucket_start, symbol, bar_interval)` 等价于按 bucket upsert。续线创建新 bucket 时，
   `open` 取上一根 K 线的 `close`（`high/low` 同时覆盖 open 与首笔成交价），只有新线第一根
   以成交价开盘，从而保证相邻 K 线首尾相接。
   每个周期另有一行**锚点**（`md_kline_anchor`），记录已经计算到的最新 bucket：缓存未命中
   （进程重启 / 再均衡）时按锚点恢复——锚点早于新成交 bucket 时，把中间没有成交的 bucket
   补成平线 K 线（OHLC 沿用上一根收盘价，量为 0）并把锚点推进到新 bucket；锚点与成交 bucket
   相等时取出已有快照更新。锚点缺失（锚点表刚上线 / 锚点被清空）时不会直接当成新线，而是
   读取该周期在 `md_kline` 里最新的一根 K 线作为上一根，同样补齐它到事件 bucket 之间的空柱，
   并补写锚点；只有库里一根 K 线都没有时才以当前成交新建。锚点晚于成交 bucket 的迟到成交
   不参与 K 线计算。重投或进程重启后从锚点 / QuestDB 的最新快照续算，不会用不完整快照覆盖
   已有数据。
5. **周期配置**：`app.marketdata.kline-intervals`，默认
   `1m,5m,15m,30m,1h,4h,12h,1d,1M`。label 大小写敏感：`1m` 是 1 分钟，`1M` 是自然月。
   固定长度周期按 UTC epoch 对齐；`1M` 对齐到 UTC 每月 1 日 00:00，相邻 bucket 长度按
   日历月为 28~31 天，不能按固定毫秒数计算。

### 用户成交记录（admin 归档）

admin 模块以消费组 `admin-user-trade` 消费同一个 `me.match-pair-batch`（8 个 consumer
按 symbol 分区并行），把每个撮合对拆成 taker / maker 两条记录写入 QuestDB `user_trade`：

- `role=TAKER` 行：`user_id=takerUserId`、`order_id=takerOrderId`、`side=takerSide`、
  `counter_order_id=makerOrderId`；
- `role=MAKER` 行：`user_id=makerUserId`、`order_id=makerOrderId`、`side` 与 taker 相反、
  `counter_order_id=takerOrderId`；
- 两行共享 `trade_id / symbol / price / quantity / amount / executed_at`。

每个 poll 批次一个 Kafka 事务，按 20,000 个撮合对分块走 QWP 批量写入并等待服务端 ack；
`user_trade` 按 `(executed_at, trade_id, order_id)` DEDUP，Kafka 重投不会产生重复行。
消费端另用有界的 `symbol + tradeId` 集合跳过已成功归档的成交，减少重复写入。
建表脚本：`doc/questdb/user_trade.sql`（应用首次写入前也会用同一 DDL 自动补建）。

管理端查询：`GET /api/v1/admin/user-trades?userId=1001&symbol=BTC-USDT&role=TAKER&limit=100`
（筛选参数均可选，按 `executed_at` 倒序），演示前端「后台管理 → 成交记录」子栏目已接入。

### 查询 K 线

`GET /api/v1/marketdata/klines?symbol=BTC-USDT&interval=1m&limit=100`

- `symbol` 必填，统一转大写；
- `interval` 缺省 `1m`，支持 `1m / 5m / 15m / 30m / 1h / 4h / 12h / 1d / 1M`（只有
  `app.marketdata.kline-intervals` 配置过的周期才有数据；`1m` 为分钟、`1M` 为自然月）；
- `limit` 缺省 100、上限 1000；
- 返回最近 N 条 K 线，按 `bucketStart` 升序，可直接用于画图；同一交易对首次成交之后，
  两次成交之间没有成交的周期会由平线 K 线补齐（首次成交之前的区间不回溯生成）。

```bash
curl "http://localhost:8080/api/v1/marketdata/klines?symbol=BTC-USDT&interval=1m&limit=2"
```

```json
{
  "success": true,
  "reason": null,
  "symbol": "BTC-USDT",
  "interval": "1m",
  "klines": [
    {
      "symbol": "BTC-USDT",
      "interval": "1m",
      "bucketStart": "2026-11-08T10:00:00Z",
      "openPrice": 50000,
      "highPrice": 50000,
      "lowPrice": 50000,
      "closePrice": 50000,
      "volume": 1,
      "amount": 50000,
      "tradeCount": 1
    }
  ]
}
```

错误响应（400）：`SYMBOL_REQUIRED` / `INTERVAL_INVALID` / `LIMIT_INVALID`，格式同上，
`success=false`、`klines=[]`。

### 查询最新成交

`GET /api/v1/marketdata/trades?symbol=BTC-USDT&limit=50`

- `symbol` 必填，统一转大写；
- `limit` 缺省 50、上限 50（超过按 50 截断）；
- 返回每个交易对内存缓存中的最近成交，按 `executedAt` 倒序（最新在前），
  不实时查询 QuestDB；缓存容量 50，启动时从 `md_trade` 预热，消费落库前先更新缓存；
  `takerSide` 是吃单方向，历史数据缺失时为 `null`。

```bash
curl "http://localhost:8080/api/v1/marketdata/trades?symbol=BTC-USDT&limit=2"
```

```json
{
  "success": true,
  "reason": null,
  "symbol": "BTC-USDT",
  "trades": [
    {
      "tradeId": 1,
      "symbol": "BTC-USDT",
      "price": 5560000,
      "quantity": 100000000,
      "amount": 55600000000,
      "takerSide": "BUY",
      "executedAt": "2026-11-07T14:16:13.791262Z"
    }
  ]
}
```

错误响应（400）：`SYMBOL_REQUIRED` / `LIMIT_INVALID`。

### 查询订单簿

`GET /api/v1/marketdata/orderbook?symbol=BTC-USDT&depth=20`

- 直接读取撮合引擎内存订单簿，不经过 QuestDB；`symbol` 必填并统一转大写；
- `depth` 缺省 20、上限 100，返回买卖两边各最多 `depth` 个价位；
- `bids` 价格降序（买一在前）、`asks` 价格升序（卖一在前）；每个价位是
  `price / quantity / orderCount` 的聚合；
- 市价单按 IOC 处理，不挂单，不会出现在深度里；
- 没有委托时返回 `success=true` 和空列表，`bestBid` / `bestAsk` 为 `null`。

```bash
curl "http://localhost:8080/api/v1/marketdata/orderbook?symbol=BTC-USDT&depth=5"
```

```json
{
  "success": true,
  "reason": null,
  "symbol": "BTC-USDT",
  "depth": 5,
  "bids": [{ "price": 4990000, "quantity": 300000000, "orderCount": 1 }],
  "asks": [{ "price": 5000000, "quantity": 200000000, "orderCount": 1 }],
  "bestBid": 4990000,
  "bestAsk": 5000000,
  "timestamp": "2026-11-08T10:00:00Z"
}
```

错误响应（400）：`SYMBOL_REQUIRED` / `SYMBOL_INVALID` / `DEPTH_INVALID`。

实现说明：订单簿由委托模块进程内撮合线程写入；REST 查询与写入共用同一个监视器锁，
保证快照一致性（M0 简化，后续可换无锁快照）。

### WebSocket 盘口实时推送

模块 `com.me.websocket`（演示用接入层，非业务模块），端点 `ws://localhost:8080/ws/orderbook`。
前端建立一条原生 WebSocket 连接并订阅交易对，服务端默认每 **500ms** 从撮合引擎读取一次
订单簿快照推送给该连接；切换交易对时客户端重新发送 `subscribe`，服务端用新订阅替换旧订阅
（一个连接同一时刻只推送一个交易对）。

客户端 → 服务端：

```json
{"action":"subscribe","symbol":"BTC-USDT","depth":10}
{"action":"unsubscribe"}
```

服务端 → 客户端：

```json
{"type":"subscribed","symbol":"BTC-USDT","depth":10,"timestamp":"2026-11-17T11:20:00Z"}
{"type":"orderbook","symbol":"BTC-USDT","depth":10,"bids":[{"price":5000000,"quantity":1000000,"orderCount":1}],"asks":[{"price":5010000,"quantity":1000000,"orderCount":1}],"bestBid":5000000,"bestAsk":5010000,"trades":[{"tradeId":1,"symbol":"BTC-USDT","price":5000000,"quantity":1000000,"amount":5000000000000,"takerSide":"BUY","executedAt":"2026-11-17T11:19:59Z"}],"klines":[{"symbol":"BTC-USDT","interval":"1m","bucketStart":"2026-11-17T11:19:00Z","openPrice":5000000,"highPrice":5010000,"lowPrice":4990000,"closePrice":5010000,"volume":3000000,"amount":15015000000000,"tradeCount":3}],"timestamp":"2026-11-17T11:20:00.500Z"}
{"type":"unsubscribed","timestamp":"2026-11-17T11:20:01Z"}
{"type":"error","symbol":"BTC-USDT","reason":"SYMBOL_INVALID","timestamp":"2026-11-17T11:20:02Z"}
```

- 订阅成功后立即回执并推送首帧，之后按 `app.websocket.push-interval-ms`（默认 500ms）推送；
- 每帧 `orderbook` 同时附带该交易对最新 50 笔成交（`trades`，最新在前）和各配置周期当前
  正在聚合的最新 K 线（`klines`，每周期一根），成交 / K 线都不单独订阅；K 线读进程内
  聚合器，可能领先已落库数据一个刷新间隔，前端按 `bucketStart` 决定覆盖最后一根还是追加新柱子；
- 同一推送周期内相同 `(symbol, depth)` 只查询引擎一次、只序列化一次，再广播给所有订阅者；
  没有订阅时不访问引擎；
- `depth` 缺省 `app.websocket.default-depth`（20），超过 `app.websocket.max-depth`（100）按上限截断；
- `symbol` 统一转大写，校验规则与 REST 订单簿接口一致；
- 会话发送统一包装为 `ConcurrentWebSocketSessionDecorator`，发送超时 / 缓冲超限的慢连接会被断开；
- 盘口推送只读：订单簿仍由委托模块进程内写入，推送不经过 Kafka，也不写 QuestDB。
  交易端点 `/ws/trade` 是独立的写路径，只发布 Aeron 契约，不直接修改订单簿 / 账户。

前端 `web/src/hooks/useOrderBookSocket.ts` 负责建连、订阅、切换交易对后重新订阅与
1s→8s 指数退避重连，并从同一帧里同时更新订单簿、最新成交与最新 K 线（均无需额外订阅）；
`OrderBookPanel` 的徽标从「3s 轮询」改为「WS 500ms」。K 线面板先用 REST 拉取历史 180 根
（每 5 秒兜底刷新），之后每帧 WS 推送与最后一根比较：时间戳相同覆盖最后一根，时间戳更大
追加新柱子；REST 结果与实时快照合并时保留成交笔数更多的一份，避免轮询把实时柱子回退。

### WebSocket 下单 / 撤单（/ws/trade）

模块 `com.me.websocket.trading`（演示接入层），端点 `ws://localhost:8080/ws/trade`。
WS 只负责连接级校验（login、requestId、限流、消息大小）和 Aeron offer；字段级业务校验、
委托号生成、ingress ring 入队由币币模块的 `AeronRequestProcessor` 复用
`OrderCommandAssembler` / `OrderCancelAssembler` 完成。WS 不 import `com.me.currency` /
`com.me.order`，订单只通过 Aeron 传递。

客户端 → 服务端：

```json
{"action":"login","userId":1001}
{"action":"placeOrder","requestId":"r-1","symbol":"BTC-USDT","side":"BUY","type":"LIMIT","price":50000,"quantity":2}
{"action":"cancelOrder","requestId":"r-2","orderId":123,"symbol":"BTC-USDT"}
{"action":"ping"}
```

撤单归属取连接 `login` 时的 `userId`（由 `TradeSession` 注入 Aeron 请求），
`cancelOrder` 消息体中的 `userId` 字段会被忽略。

服务端 → 客户端：

```json
{"type":"loggedIn","userId":1001}
{"type":"orderAck","stage":"INGRESS","requestId":"r-1","success":true,"orderId":1794568772000001,"symbol":"BTC-USDT"}
{"type":"orderAck","stage":"INGRESS","requestId":"r-2","success":false,"reason":"SYMBOL_NOT_TRADING"}
{"type":"error","requestId":"r-1","reason":"SERVER_BUSY"}
{"type":"orderAckTimeout","requestId":"r-1"}
```

#### SBE 二进制协议（高性能路径）

同一端点同时接受文本帧（上面的 JSON）和二进制帧（SBE）。连接收到首个二进制帧后固定为
二进制模式，login / 下单 / 撤单 / ack / 超时全部使用二进制帧；文本连接保持 JSON，兼容
现有演示前端。schema 见 `matching-engine/src/main/resources/sbe/trade-ws.xml`，由 Maven
`generate-sources` 生成 codec。一个 WebSocket 二进制帧承载一条 SBE 消息
（`messageHeader` + 消息体）。

客户端消息：`Login(10)` = userId；`Order(20)` = action / side / orderType（uint8）+
price / quantity / amount / orderId（int64）+ requestId / symbol（UTF-8 变长）；
`Ping(42)`。

服务端消息：`LoginAck(11)`；`AckBatch(30)`（重复组：success + orderId + requestId +
reason）；`Error(40)`；`AckTimeout(41)`；`Pong(43)`。`Order` 中 int64 字段为 0 表示
“未提供”，解码后还原为 null，交给币币模块复用 REST 的必填校验。

- **批量 ack**：`TradeAckPoller` 把同一次 Aeron poll 内同一连接的多条 ack 聚合为一个
  `AckBatch` 帧，不额外等待。单帧条数由 `app.websocket.trading.ack-batch-size`（默认 64）
  和 `max-message-bytes` 共同限制，超出自动拆帧；`ack-batch-size=1` 可关闭批量用于 A/B。
- **实测**（100 万单、128 连接、inflight=100、同机 4 核 8 线程、隔离 Kafka 下游）：
  JSON + 逐条 ack 约 **40k/s**；SBE + 逐条 ack 约 **44k/s**；SBE + 批量 ack（batch=64）
  约 **108k/s**，平均每帧约 33~35 条 ack。

- **ack 语义**：`orderAck success=true` 只表示请求通过币币模块同步校验并写入下单 / 撤单
  Disruptor（进入 ingress ring），不代表 Kafka ack、委托受理、冻结或成交。最终状态仍通过
  `GET /api/v1/orders` 或 `GET /api/v1/orders/by-request-id` 查询。
- **传输**：media driver（seq.aeron）归 seq 模块：单 jar demo 由 `SeqAeronHost`
  在进程内启动，独立部署由 seq 进程的 `SeqServerMain` 托管，业务侧
  `app.aeron.embedded-driver=false` 只做客户端连接。WS → 币币 request stream
  1001..1001+stream-count-1，币币 → WS ack stream 1101..1101+stream-count-1。
  按 connectionId 固定分片：同一连接固定落在一个 request/ack stream 上，连接内顺序不变；
  不同连接分摊到 N 路接收/ack poller。后续 WS 独立部署时连接同一个 seq driver，
  或把 `channel` 改为 `aeron:udp?endpoint=...`。
- **失败 / 丢弃**：WS JSON 非法、未登录、限流、offer 失败立即回 `error`；币币校验失败回
  `orderAck success=false`；ring 满、ring 未启动或内部异常时记录 error 并丢弃订单，
  best-effort 回 `SERVER_BUSY` / `ENGINE_UNAVAILABLE` / `INTERNAL_ERROR`，**不重试**。
- **异步发送**：WS handler 在 offer 后立即返回，不等待 ack；客户端可以连续发送多单。
  `max-pending-requests` 只限制单连接在途跟踪数（内存保护），不是逐单 ack 门闩；
  压测时可调大（例如 1200）。
- **ack 回程**：ack publication 遇到 `BACK_PRESSURED` / `ADMIN_ACTION` 时重试（最多 5s），
  期间反压币币请求 poller；`NOT_CONNECTED` 仍直接丢弃，应用刚启动后第一波 ack 可能
  因 publication 尚未连接而丢失，客户端应以 `orderAckTimeout` 后查单处理。
- **无幂等**：同一 requestId 重发仍会生成新委托；客户端收到 `orderAckTimeout` 或连接断开
  后应查询委托，不能自动重试。`requestId` 只用于关联 ack。
- **单实例**：Aeron 消费者只能有一个 active 币币实例；多个实例订阅同一 stream 会各自收到
  全部请求并重复撮合。当前系统仍依赖快照恢复做重启，不是 active-active。
- **鉴权**：演示期没有 token 校验，`login.userId` 即视为授权；后续生产替换为 token 校验，
  订单消息不再携带 userId。未鉴权的端点只能本地 / 内网使用，不要公网暴露。
- **吞吐参考**：
  - 全链路（200 连接 × 1000 单，JSON，`stream-count=8`）：ingress 提交约 **16,019/s**；
    到 settlement 消费完的 e2e 约 **9,266/s**，下游 order / matching / settlement 是 e2e 瓶颈。
  - 隔离下游（100 万单，128 连接 × inflight 100，`publish-enabled=false`）：
    JSON + 逐条 ack 约 40k/s；SBE + 逐条 ack 约 44k/s；SBE + 批量 ack 约 **108k/s**。
    逐条 ack 的每帧固定开销是主要瓶颈，批量 ack 把它摊薄约 2.5 倍。
  - 开启下游（100 万单，128 连接，SBE + 批量 ack，全新应用 / Kafka）：全链路 e2e 约
    **29.7k/s**，100 万单 33.7s；服务端 5.5/8 核，下游单 symbol 只占一个 Kafka 分区。
    连续 1M 轮次之间必须重启应用并重置消费组（第 3 轮曾触发 Kafka 事务超时 →
    FatalState）。
- **配置**：`app.websocket.trading.*`（端点、限流、pending 上限、ack 超时、ack 批量条数、
  实例 ID）和 `app.aeron.*`（channel、stream、driver 目录、term buffer、消息上限、
  stream-count）。`stream-count` 同时决定 request/ack 分片数、接收
  poller 数、ack poller 数和 WS publication 数；`app.currency.ingress.ring-size`
  在 100k+/s 压测时建议放大到 262144，避免突发填满 ring。
- **前端**：`web/src/hooks/useTradeSocket.ts` 负责连接、login、requestId pending、超时和
  1s→8s 重连；WS 未就绪时下单 / 撤单自动回退 REST，已通过 WS 发出后绝不回退，避免重复下单。

### 本地验证

```powershell
# 下两笔可撮合委托（见上文 REST 下单）后，查看撮合对 topic
kafka-console-consumer --bootstrap-server localhost:9092 --topic me.match-pair-batch --from-beginning

# QuestDB：最新成交
curl -G http://localhost:9000/exec `
  --data-urlencode "query=SELECT * FROM md_trade WHERE symbol = 'BTC-USDT' ORDER BY executed_at DESC, trade_id DESC LIMIT 50"
# QuestDB：1m K 线
curl -G http://localhost:9000/exec `
  --data-urlencode "query=SELECT * FROM md_kline WHERE symbol = 'BTC-USDT' AND bar_interval = '1m' ORDER BY bucket_start DESC LIMIT 20"
# QuestDB：K 线锚点
curl -G http://localhost:9000/exec `
  --data-urlencode "query=SELECT * FROM md_kline_anchor ORDER BY symbol, bar_interval"
```

预期：`md_trade` 每个 poll 批次写入最后 50 条成交；`md_kline` 每个 bucket 一行，OHLC / volume / amount /
trade_count 与成交一致，无成交的间隔由平线 K 线补齐；`md_kline_anchor` 每个
`(symbol, interval)` 一行，指向最新已计算的 bucket；重复消费 / 重启后值不回退。

## 已实现：币币 REST API（交易对列表 + 下单 + 账户余额查询）

新增 `spring-boot-starter-webmvc`（Spring Boot 4 推荐的 MVC starter），单体启动后监听 `8080`。

### 交易对列表

`GET /api/v1/pairs` 返回全部上线交易对（`pair_symbol.status = 1`），按 `sort_order`、`id` 升序：

```bash
curl http://localhost:8080/api/v1/pairs
```

```json
[
  {
    "id": 1,
    "symbol": "BTC-USDT",
    "baseCurrency": "BTC",
    "quoteCurrency": "USDT",
    "priceScale": 2,
    "quantityScale": 8,
    "minOrderQuantity": 0,
    "minOrderAmount": 0,
    "makerFeeBps": 10,
    "takerFeeBps": 20,
    "status": 1,
    "sortOrder": 1
  }
]
```

演示数据见 [`doc/mysql/pair_seed.sql`](doc/mysql/pair_seed.sql)，建表脚本为
[`pair_currency.sql`](doc/mysql/pair_currency.sql) / [`pair_symbol.sql`](doc/mysql/pair_symbol.sql)
（`pair_currency` 直接包含 `raw_scale` 与 `CHECK (scale <= raw_scale)`）；
备份快照记录表见 [`snapshot_backup.sql`](doc/mysql/snapshot_backup.sql)，
offset-seq 消费水位表见 [`tb_offset_seq.sql`](doc/mysql/tb_offset_seq.sql)：

```powershell
mysql --default-character-set=utf8mb4 -uadmin -padmin db_exchange < doc/mysql/pair_seed.sql
mysql --default-character-set=utf8mb4 -uadmin -padmin db_exchange < doc/mysql/snapshot_backup.sql
mysql --default-character-set=utf8mb4 -uadmin -padmin db_exchange < doc/mysql/tb_offset_seq.sql
```

### 下单

`POST /api/v1/currency/orders`（币币模块）。该接口只做同步校验，并把委托命令非阻塞写入
Disruptor；聚合线程按 symbol 维护 `Map<String, List<OrderCommand>>`，任一 symbol 达到
2000 条或 20ms 后将 map 中所有 symbol 分别组装成 `OrderCommandBatch`，按 symbol 写入
Kafka `me.order.commands-batch`（`key=symbol`，**不同步创建委托、不冻结资金**）；委托模块的
`OrderCommandListener` 消费命令，是**唯一接单入口**。价格按 `10^-priceScale`、数量按交易对
`quantityScale` 的整数提交，入账时换算成基础币 `raw_scale`；冻结按 `ceil`、成交按 `floor`
换算成计价币 `raw_scale` 最小单位：

```bash
curl -X POST http://localhost:8080/api/v1/currency/orders \
  -H "Content-Type: application/json" \
  -d '{"requestId":"req-1","userId":1001,
       "symbol":"BTC-USDT","side":"BUY","type":"LIMIT","price":50000,"quantity":2}'
```

成功返回 `202 Accepted`，body 是命令回执，不含订单快照：

```json
{
  "success": true,
  "reason": null,
  "requestId": "req-1",
  "orderId": 1794568772000001,
  "symbol": "BTC-USDT"
}
```

- **接口内同步部分**：基础字段校验 → 交易对存在且上线 → 最小下单量 / 金额 → 金额溢出 →
  `orderId` 由币币模块生成（`OrderIdGenerator`）、`requestId` 缺省生成 → 非阻塞写入
  Disruptor（**不等待 Kafka 聚合或 broker ack**；202 只表示命令已进入 ring，ring 满时返回 503）。
- **异步部分**：Kafka broker ack、委托保存、`ACCEPTED → PAID`（冻结失败则移除）、进程内撮合、
  成交清算全部由委托模块消费 `me.order.commands-batch` 后推进。余额不足、成交状态等都不会
  通过本接口返回；冻结失败的委托不保留，可通过 `GET /api/v1/orders` 观察未完成委托。
- **模块边界**：币币模块不 import / 调用任何 `com.me.order` 类型或服务；
  `OrderCommandListener` 是唯一接单入口。
- **字段**：`requestId` 缺省时服务端生成 UUID，客户端重试应带上；<b>`orderId` 始终由币币模块
  生成，请求不接受客户端指定</b>。
- **校验错误**（`400 Bad Request`）：`SYMBOL_NOT_FOUND`、`SYMBOL_NOT_TRADING`、
  `BELOW_MIN_ORDER_QUANTITY`、`BELOW_MIN_ORDER_AMOUNT`、
  `PRICE_SCALE_EXCEEDS_RAW_SCALE`、`QUANTITY_SCALE_EXCEEDS_RAW_SCALE`、
  `PRICE_REQUIRED_FOR_LIMIT`、
  `PRICE_NOT_ALLOWED_FOR_MARKET`、`QUANTITY_INVALID`、
  `AMOUNT_OVERFLOW`、`AMOUNT_REQUIRED_FOR_MARKET_BUY`、`AMOUNT_NOT_ALLOWED` 等。
- **同步入队失败**（producer 已关闭、序列化失败、缓冲区满等）返回
  `503 Service Unavailable` + `ORDER_COMMAND_PUBLISH_FAILED`；入队后的 broker 侧发送失败
  只在服务端记录错误日志，不会返回给调用方。客户端重试会得到新的 `orderId`（即新委托）；
  演示版委托模块不做 requestId 级别缓存，调用方需要幂等时应在接入层自行去重。
- **REST 线程没有消费批次事务**：`OrderCommandPublisher` 通过 `KafkaRestPublisher` 的幂等、
  **非事务** producer 池异步发送（`enable.idempotence=true` + `acks=all`，只调用 `send`
  入队、不等待 ack）。下游消费端仍为 `read_committed`：非事务消息对 read_committed 消费者可见，
  不冲突；只有排在未提交事务之后的非事务消息会等到该事务结束（LSO），不会丢消息或乱序。
- **未实现**：鉴权、小数价格 / 数量的精度换算（接口只收最小单位整数）。撤单接口见上文
  「撤单」。

### 批量下单测试接口（压测）

`POST /api/v1/currency/orders/kafka-test-batch`（兼容 `/kafkaTestBatch`）用于压测 / 外部批量接入：
一次提交多条下单请求，服务端逐单校验并由币币模块生成 `orderId`，再写入与单笔下单相同的
Disruptor，后续 Kafka 聚合、冻结、撮合链路完全一致。请求同样**不携带 `orderId`**。

```bash
curl -X POST http://localhost:8080/api/v1/currency/orders/kafka-test-batch \
  -H "Content-Type: application/json" \
  -d '{"orders":[
        {"requestId":"b-1","userId":1001,"symbol":"BTC-USDT","side":"BUY","type":"LIMIT","price":1000000,"quantity":1000000},
        {"requestId":"b-2","userId":1001,"symbol":"ETH-USDT","side":"SELL","type":"LIMIT","price":300000,"quantity":10000000}
      ]}'
```

成功返回 `202 Accepted`：

```json
{"success":true,"reason":null,"accepted":2,"rejected":0,
 "firstOrderId":1794572489845001,"lastOrderId":1794572489845002,
 "firstRejectReason":null}
```

- 单条校验失败不影响其它条目，`accepted` / `rejected` 分别计数，`firstRejectReason` 返回
  第一条拒绝原因；
- 单次请求上限 10,000 条，超过返回 `400 BATCH_TOO_LARGE`；空数组返回 `400 ORDERS_REQUIRED`；
- 命令进入 ring 后异步推进，202 不代表委托已保存或已冻结；ring 满或发布失败返回
  `503 ORDER_COMMAND_PUBLISH_FAILED`，已受理条数仍会回传；
- 该接口与单笔接口共用同一套校验、委托号生成与 Kafka 聚合链路，仅用于压测 / 批量接入。

### 账户余额查询

`GET /api/v1/accounts/{userId}/balances` 按用户 ID 返回该用户全部币种的余额，按币种升序；
用户没有任何账户时返回空列表。金额都是币种最小单位的整数，`available` / `frozen`
分别为可用、冻结余额，`seq` 是账户变更序号：

```bash
curl http://localhost:8080/api/v1/accounts/1001/balances
```

```json
{
  "success": true,
  "reason": null,
  "userId": 1001,
  "balances": [
    { "userId": 1001, "currency": "BTC", "available": 2, "frozen": 0, "seq": 1 },
    { "userId": 1001, "currency": "USDT", "available": 0, "frozen": 0, "seq": 3 }
  ]
}
```

`userId <= 0` 返回 `400 Bad Request` + `USER_ID_INVALID`。余额是内存态，进程重启后清零。

### 币种列表

`GET /api/v1/currencies` 返回启用中的币种及其精度（`pair_currency.scale` /
`pair_currency.raw_scale`），按展示顺序升序。`raw_scale` 是账本原始精度，用于把余额、
冻结、数量、成交金额等最小单位整数换算成真实值；`scale` 是展示小数上限，
必须 `scale <= raw_scale`：

```bash
curl http://localhost:8080/api/v1/currencies
```

```json
[
  { "id": 1, "code": "BTC", "name": "比特币", "scale": 8, "rawScale": 8, "status": 1, "sortOrder": 1 },
  { "id": 3, "code": "USDT", "name": "泰达币", "scale": 2, "rawScale": 6, "status": 1, "sortOrder": 3 }
]
```

> `pair_seed.sql` 使用 USDT `scale=2 / raw_scale=6`（展示 2 位、账本 6 位）；
> 调整 `raw_scale` 前必须按比例迁移余额、冻结、流水与历史成交金额。

### 管理端充值（模拟登录）

`POST /api/v1/admin/recharges` 接收用户 ID、币种和**展示金额**（按币种单位计的整数，
缺省 1,000,000，即 100 万），按 `pair_currency.raw_scale` 换算成账本最小单位后，
向 `me.account.commands` 投递一条 `DEPOSIT` 命令：

```bash
curl -X POST http://localhost:8080/api/v1/admin/recharges \
  -H "Content-Type: application/json" \
  -d '{"userId":1001,"currency":"USDT","amount":1000000}'
```

成功返回 `202 Accepted`（充值异步生效，余额以账户查询接口为准）：

```json
{
  "success": true,
  "reason": null,
  "requestId": "admin-deposit-921c705c-b06d-4a67-855d-f239e8f6b6e0",
  "userId": 1001,
  "currency": "USDT",
  "amount": 1000000000000,
  "displayAmount": 1000000,
  "scale": 6
}
```

- `amount` 是实际写入账本的最小单位整数；`displayAmount` 是请求里的展示金额；
- `currency` 必须是 `pair_currency` 里启用的币种；
- 错误（400）：`USER_ID_REQUIRED` / `USER_ID_INVALID` / `CURRENCY_REQUIRED` /
  `CURRENCY_INVALID` / `CURRENCY_NOT_FOUND` / `AMOUNT_INVALID` / `AMOUNT_OVERFLOW`；
  Kafka 投递失败返回 503 + `RECHARGE_PUBLISH_FAILED`；
- **演示接口，没有鉴权**，部署到公网前必须加权限控制。

## 已实现：机器人模拟模块（币安行情驱动下单）

`com.me.bot` 是演示用接入层（不是新的业务模块）：启动时为固定机器人用户补齐演示资金，
通过币安 WebSocket 订阅 BTC / ETH 最新价，开启自动交易后按固定间隔持续下单，用于给
订单簿、成交、K 线与资金流水制造持续流量。

- **启动充值**：`ApplicationReadyEvent` 时读取 `app.bot.initial-deposits`（展示单位），
  按「目标余额 -（可用 + 冻结）」差额向 `me.account.commands` 投递 `DEPOSIT` 命令；
  已达到目标则不重复充值，重启不会无限放大余额。默认用户 `9001`，
  默认目标 `1,000,000 USDT / 100 BTC / 1,000 ETH`。
- **行情**：使用 JDK 自带 `java.net.http.WebSocket` 连接币安组合流
  `wss://stream.binance.com:9443/stream?streams=btcusdt@miniTicker/ethusdt@miniTicker`，
  只把最新价保存在内存；断线按 `reconnect-delay-ms` 自动重连。
- **下单**：开启后每个 `order-interval-ms`（默认 500ms）为每个交易对提交一笔限价单：
  价格 = 币安最新价（按交易对 `priceScale` 换算），数量 = `order-notional / 最新价`
  （按 `quantityScale` 向下取整，并再对齐到
  `10^(priceScale + quantityScale - quoteRawScale)` 的整数倍，保证任何成交价下
  `价 × 量` 都能整除成计价币最小单位），买卖方向逐交易对交替。下单复用币币模块的
  `OrderCommandAssembler` + `OrderCommandPublisher`，与 REST 下单走同一条 Kafka 链路。
- **网络测试**：`POST /api/v1/bot/enable` 先调用币安 REST 测试接口
  （`GET https://api.binance.com/api/v3/ping`），不可达返回 `503 BINANCE_UNREACHABLE`，
  前端提示「开启需要配置科学联网币安」。HTTP 测试与 WebSocket 共用代理：
  `app.bot.binance.proxy` 非空时使用指定的 HTTP 代理，留空时使用 JVM 系统代理
  （Windows 读取系统 / IE 代理设置，可用环境变量 `BINANCE_PROXY` 覆盖）。
- **状态**：自动交易开关只保存在内存，进程重启后默认关闭，需要重新点击开启。

### 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/bot/status` | 模块开关、自动交易状态、币安连接 / 行情快照、下单统计、最近错误 |
| `POST` | `/api/v1/bot/enable` | 先测币安接口，通过后开启自动交易；失败返回 `reason` |
| `POST` | `/api/v1/bot/disable` | 停止下单并断开币安行情连接 |

### 配置

```yaml
app:
  bot:
    enabled: true            # false = 不充值、不允许开启
    user-id: 9001            # 机器人默认用户
    symbols: [BTC-USDT, ETH-USDT]
    order-interval-ms: 500   # 每个交易对每 500ms 下一单
    order-notional: 100      # 单笔名义金额（USDT）
    initial-deposits:        # 启动时补齐到的目标余额（展示单位）
      USDT: 1000000
      BTC: 100
      ETH: 1000
    binance:
      stream-url: "wss://stream.binance.com:9443/stream?streams="
      ping-url: "https://api.binance.com/api/v3/ping"
      proxy: "${BINANCE_PROXY:}"   # 如 http://127.0.0.1:7890；留空用系统代理
      connect-timeout-ms: 8000
      ping-timeout-ms: 5000
      reconnect-delay-ms: 3000
      quote-stale-ms: 60000
```

> 本地常见代理端口为 `7890`（Clash）等；若开启返回 `BINANCE_UNREACHABLE`，先确认
> 代理 / VPN 可访问 `api.binance.com`，再通过 `BINANCE_PROXY` 或配置文件指定代理。

## 演示前端 `web/`

`web/` 是一个 React 19 + TypeScript + Vite 的单页应用，顶栏并排「币币交易 / 后台管理」
两个栏目；交易图表使用 [lightweight-charts](https://github.com/tradingview/lightweight-charts)：

| 区域 | 对接接口 | 刷新 |
|---|---|---|
| 交易对列表 / 最新价 | `GET /api/v1/pairs` + 每个交易对 `GET /api/v1/marketdata/klines?limit=1` | 30s / 15s |
| K 线历史 | `GET /api/v1/marketdata/klines?symbol=...&interval=...&limit=180` | 5s |
| K 线最新柱 | `WS /ws/orderbook`（随盘口帧下发，`klines` 字段） | 500ms |
| 订单簿 | `WS /ws/orderbook`（订阅 `symbol`，推送 `depth=10`） | 500ms |
| 最新成交 | `WS /ws/orderbook`（随盘口帧下发，`trades` 字段） | 500ms |
| 当前委托 | `GET /api/v1/orders?userId=...&limit=100` | 3s |
| 历史委托 | `GET /api/v1/orders/history?userId=...&limit=50` | 5s |
| 资产余额 | `GET /api/v1/accounts/{userId}/balances` | 5s |
| 币种精度 | `GET /api/v1/currencies` | 60s |
| 下单委托 | `POST /api/v1/currency/orders`（202，异步提交） | 手动 |
| 撤单委托 | `POST /api/v1/currency/orders/cancel`（202，异步提交） | 手动 |
| 模拟登录 / 充值 | `POST /api/v1/admin/recharges` | 手动 |
| 用户历史流水 | `GET /api/v1/currency/funds-flows` | 5s |
| 用户历史成交 | `GET /api/v1/currency/user-trades` | 5s |
| 后台流水管理 | `GET/DELETE /api/v1/admin/funds-flows` | 手动 |
| 后台委托历史 | `GET /api/v1/admin/order-history` | 手动 |
| 后台异常订单 | `GET /api/v1/admin/abnormal-orders` | 手动 |
| 后台成交记录 | `GET /api/v1/admin/user-trades` | 手动 |
| 后台 K 线管理 | `GET/DELETE /api/v1/admin/klines` | 手动 |
| 机器人自动交易 | `GET /api/v1/bot/status` + `POST /api/v1/bot/enable` / `disable` | 3s（状态）/ 手动 |

前端功能：

- **机器人自动交易开关**：顶栏「开启自动交易 / 关闭自动交易」按钮，3 秒轮询状态；
  开启时先由后端调用币安测试接口，失败提示「开启需要配置科学联网币安」；
  按钮圆点绿色 = 运行且币安行情已连接，琥珀色 = 等待行情，灰色 = 已停止；
  鼠标悬停显示机器人用户、下单间隔、币安最新价与下单统计。
- **币币交易**：点击 BTC/USDT 标题旁的弹框搜索 / 切换交易对；下单表单左侧为
  「订单簿 / 最新成交」共享栏目，通过顶部左右标签切换（订单簿通过 WebSocket 每 500ms
  推送，展示价格档位与累计深度条，中间行展示最新成交价、买卖盘上下各半空间，切换交易对
  时自动重新订阅；最新成交展示价格 / 数量 / 时间，随盘口同一帧 WebSocket 推送）；K 线蜡烛图 + 成交量柱
  （周期切换、缩放 / 拖拽、十字光标 OHLC 图例，最新柱随盘口帧 500ms 更新）；图表下方「当前委托 / 历史委托 / 历史成交 / 历史流水」
  面板通过顶部标签切换：当前委托显示方向、价格、数量、已成交、状态与「撤单」操作（3 秒轮询；
  `PAID` / 进行中的 `PARTIALLY_FILLED` 可撤，`ACCEPTED` 等待冻结完成后可撤），历史委托展示当前用户
  已进入终态的委托（含部分成交终态，QuestDB `ord_history`，按终态时间倒序，5 秒轮询），历史成交展示
  当前用户每一笔成交（QuestDB `user_trade`，主动 / 被动、方向、价格、数量、成交额，按成交时间
  倒序，5 秒轮询），历史流水展示当前用户 QuestDB `funds_flow` 记录，按发生时间倒序、最新在前
  （5 秒轮询）；资产余额
  （可用 / 冻结，按币种 raw_scale 换算，展示受 scale 上限约束）；限价 / 市价、
  买入 / 卖出表单（25% / 50% / 75% / 100% 快捷填量，快捷填量会向下对齐最小数量步长；
  提交前校验最小下单量、数量步长与最小金额，
  提交前还用轮询到的余额快照校验冻结金额 / 数量：不足时展示「可用余额不足」及差额，
  并主动刷新余额后让用户重试；最终仍以后端冻结回执为准）；自动生成 `requestId` 仅作命令
  标识，演示版不用于防重。
- **后台管理**：左侧为「交易对 / 流水 / 委托历史 / 异常订单 / 成交记录 / K 线 / 备份」子栏目。流水按用户 /
  币种 / 日志类型查询 QuestDB `funds_flow`，展示金额、余额前后值、原子操作与 `seq`；委托历史按
  用户 / 交易对 / 终态（撮合完成 / 部分成交 / 已撤销）查询 `ord_history`，展示方向、价格、数量、成交量与
  `seq`；异常订单按用户 / 交易对查询 `ord_abnormal`，展示 Kafka 异步投递失败的下单命令与错误信息；
  成交记录按用户 / 交易对 / 角色（主动 / 被动）查询 `user_trade`，展示成交号、委托号、
  对手单号、方向、价格、数量与成交额；K 线按交易对 / 周期查询 `md_kline`，展示 OHLC、
  成交量、成交额与笔数。流水与 K 线子栏目提供「一键删除」，执行前二次确认，使用
  `TRUNCATE TABLE` 清空对应投影；委托历史、异常订单与成交记录只读。
- 「模拟登录 / 充值」弹框：「确认充值」调用 `POST /api/v1/admin/recharges` 为目标用户
  入账并切换为当前用户，弹框保持打开，可继续选择其他币种充值；「登录」只切换用户、
  不充值。资产面板提供「刷新余额」按钮。

### 启动

先启动后端（默认 `8080`，需要 MySQL / Kafka / QuestDB 就绪），再启动前端：

```bash
cd web
npm install
npm run dev
```

打开 <http://localhost:5173>。Vite 把 `/api` 与 `/ws`（WebSocket）代理到
`http://localhost:8080`，可用环境变量 `VITE_PROXY_TARGET` 覆盖后端地址；
盘口推送端点也可用 `VITE_ORDERBOOK_WS_URL` 直接指定完整 `ws://` / `wss://` 地址；生产构建：

```bash
npm run build      # 产物在 web/dist
```

> 余额是内存态，重启后端会清零。本地演示可向 Kafka `me.account.commands` 发送
> `DEPOSIT` 命令充值（见上文「本地验证」），前端 5 秒内会刷新出来。
>
> 价格按交易对 `priceScale`、数量按交易对 `quantityScale` 提交，内部数量按基础币
> `baseRawScale`、余额 / 冻结 / 成交金额按币种 `raw_scale` 的整数口径存储；
> `scale` 只作为展示小数上限。前端负责展示值和小数输入的换算；订单冻结按
> `ceil`、成交按 `floor` 换算成计价币原始最小单位（见
> `com.me.shared.money.Amounts`；`baseRawScale` / `quoteRawScale` 为币种 `raw_scale`，
> amount 展示按 `priceScale`）。
