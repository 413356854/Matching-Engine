# Matching Flash · 交易撮合系统

Matching Flash 是一个基于 **Java 21** 构建的高自主、高性能现货（Spot）交易撮合系统：以 **Aeron** 承载模块间低延迟消息流、**Disruptor** 驱动无锁队列与并行流水线、**SBE** 完成二进制编解码，核心撮合引擎、批次 WAL（`MWBR` v2 / `WCCM` v2）与 2 Order Slot + 2 Account Slot 并行架构均为自研实现，**支持 WAL 备份模式回放与生产模式重启回放恢复**，覆盖下单、冻结、撮合、结算、历史归档、行情 K 线到监控运维全链路；配套 QuestDB 历史库、MySQL、WebSocket 行情推送、Admin 管理后台与 React 币币交易页，支持模块化单体与 13 模块多进程集群两种形态。

在单机 8 逻辑核、`-Xmx3072m` 环境下，主链压测以 **500k/s × 5min（1.5 亿单）** 全部受理、**0 拒绝、0 失败批次**完成，实测 **499,155 TPS**，batch HTTP P50 594.81ms / P99 1,709.36ms，WAL 落盘速率 135.17 MB/s，JFR 每单分配 1.025 KB，全链路 `wal-errors=0`。

压测报告：<a href="test-reports/TEST-REPORT.md" style="color:#0969da;text-decoration:underline;"><u>test-reports/TEST-REPORT.md</u></a>（环境前提、压测口径、六流程耗时埋点、WAL / 队列 / GC 数据与瓶颈结论）。

> 当前状态：核心链路（下单 → 冻结 → 撮合 → 结算 → 历史归档 / 行情 K 线）已全部落地并通过压测，备份模式与生产模式恢复演练均已验证。
>
> 系统形态：**开发默认单体（modular monolith）+ 13 模块多进程集群（可拆分）** —— 当前根 `pom.xml` 把全部模块源码与资源打进同一个可执行 JAR（入口 `com.exchange.SingleApplication`，内嵌 WAL / Aeron MediaDriver / History / Account / Order / MarketData / WebSocket / Gateway / Shadow / Monitor / Admin）；原 13 模块父 POM 保留为 `pom.xml.bak`，用于模块单测与多 JVM 集群。

## 性能结果（500k/s × 5min）

| 指标 | 结果（[TEST-REPORT.md](test-reports/TEST-REPORT.md)） |
| --- | --- |
| 压测目标 / 结果 | 500k/s × 5min = 1.5 亿单；**PASS**（`LOADTEST_BATCH_DONE status=OK`，`success_ratio=1.0000`） |
| 受理 / 拒绝 / 失败批次 | **150,000,000 / 0 / 0**（受理率 100.00%）；批次数 **12,000 / 12,000** |
| achieved_rate | **499,155/s**（driver elapsed 300.508s） |
| batch HTTP 延迟 | P50 **594.81ms** / P90 **949.84ms** / P99 **1,709.36ms** / P99.9 3,949.66ms；mean 621.73ms |
| 六流程驱动窗口 busy | `order.update` **72.80%**、`wal.account` 63.56%、`wal.order` 61.51%、`order.insert` 36.20%、`account.settle` 15.19%、`account.freeze` 11.40% |
| CPU（8 逻辑核） | 单体平均 **555.87% core**（69.48%，5.56 核）；整机平均 **630.27% core**（78.78%）；整机 ≥90% 累计 35.9s（12.0%）、≥99% 累计 0s（0.0%） |
| WAL 落盘 | 841 文件 / **40.658 GB** / **135.17 MB/s**；750,000,052 条记录（2,493,368 记录/s）；271.05 B/单 |
| 队列 | 仅入口 `order-submit-wal-aeron` 满 91/151 次；4 条 Slot ring 与下游队列全程 0 次满；writer pending 峰值 5.08×（无 ≥10×） |
| GC / 内存 | GC 暂停 534 次 / 4,970.23ms（1.652%）；Young 均 9.34ms / 最大 15.09ms；Full GC **0**；Evacuation Failure **0**；无 OOM；0 WARN/ERROR；JFR 每单分配 1.025 KB / 每单回收 1.04 KB |
| 正确性 | `wal-errors=0`；order WAL 300,000,008 条、account WAL 450,000,044 条 `decoded=consumed=distributed=persisted` 全链路闭环 |
| 瓶颈结论 | 全程稳定约 500k/s 节拍；最热单线程为 `order-slot-1-update`（驱动窗口 busy **72.86%**，`order-slot-0-update` 72.74%）；`account-slot-1` 驱动窗口 busy 64.39%（maker 全奇数导致 settle 3:1）；分配最大热点 `orderFragmentHandler:1777` 14.70%、`OrderRecord` 12.07% |

> 完整报告：[`test-reports/TEST-REPORT.md`](test-reports/TEST-REPORT.md)。
> 口径说明：压测入口为 Gateway 本地批量接口 `POST /batchTest`（即 `GatewayOrderHandler.submit` 正式路径，绕过 TCP/SBE 编解码与 Gateway 限流，写入 Order Submit WAL 后即受理；下游余额 / 撮合拒绝不在该接口响应中统计，报告中为 0 拒绝）。

---

## 技术栈

| 类别 | 选型 | 版本 | 说明 |
| --- | --- | --- | --- |
| 语言 / 运行时 | Java（JDK） | **21**（本机 Oracle JDK 21.0.9） | 编译与运行统一 `--release 21`；所有 JVM 统一 G1GC |
| 构建工具 | Maven | **3.9.11** | 当前根 `pom.xml` 为单体开发构建；`pom.xml.bak` 为 13 模块父 POM |
| 应用框架 | Spring Boot | **4.2.0** | 用于 `exchange-admin` 管理后台与 `exchange-monitor` 监控服务 |
| 接入层 | Netty / WebSocket | Netty **4.2.22.Final** | Gateway TCP + SBE 下单 / 撤单 / 当前委托查询；WebSocket `/ws/orderbook` 推送盘口、成交、K 线 |
| 二进制协议 | SBE | **1.42.1** | SBE schema 与 codec 生成（Gateway TCP 帧、批次信封与记录编解码） |
| 模块间传输 | Aeron | **1.54.4**（Agrona 2.7.2） | IPC Stream 拓扑；WAL 服务内嵌 MediaDriver；历史链路走 Aeron Archive |
| 并发队列 | Disruptor | **4.0.0** | Slot Ring、全局 consumed tracker、Gateway 入站等无锁队列 |
| 持久化 / WAL | 自研 WAL | `MWBR` v2 / `WCCM` v2 | 批次记录 + 全局 `consumed.commit`，先落盘再分发；备份模式与生产模式回放恢复 |
| 关系库 | MySQL + Flyway | MySQL 8.0.17 / Connector-J 9.7.0 | 仅 Admin 外围表与 Flyway 迁移（用户、充值、交易对、备份登记、审计） |
| 历史 / 行情库 | QuestDB | **10.1.0** | 委托终态、成交、资金流水、K 线、锚点；ILP 异步写入、HTTP / PG Wire 查询 |
| 鉴权 | JJWT | 0.12.6 | Admin `/api/**` Bearer JWT（HS256） |
| 前端 | React + Vite | — | `web/` 币币交易页（交易对、盘口、下单 / 撤单、多周期 K 线、最新成交） |
| 监控 | Prometheus / JMX | — | 各核心服务 `/metrics`、`/queues`；Admin 实时监控页面；`ops/` 监控资产 |

## 系统形态与方案速览

Java 21 交易撮合系统，阶段 0~8 及后续扩展已全部落地。

**两种运行形态（同一套源码）**

- **单体开发模式（当前根 `pom.xml`）**：把所有模块的 `src/main/java` 与资源打进同一个可执行 JAR（入口 `com.exchange.SingleApplication`），一个 JVM 内启动 WAL（内嵌 Aeron MediaDriver）→ History → Account → Order → MarketData → WebSocket → Gateway → Shadow → Monitor(8082) → Admin(8081)。
- **13 模块多进程集群（`pom.xml.bak` 父 POM）**：WAL / History / Account / MarketData / WebSocket / Order / Gateway / Shadow / Admin / Monitor 各自独立 JVM，经 Aeron IPC 通信；模块单测与 `mvn clean verify` 也需要还原父 POM。

**核心设计要点**

- **下单主链**：Gateway TCP+SBE 受理（请求返回“已写入 WAL 即受理”）→ Order Submit WAL → WAL 服务先落盘再按 Slot 分发 → 2 Order Slot（insert/update 独立线程）+ 2 Account Slot 并行处理；Account 为纯账务余额模型，不保存订单/成交状态。
- **WAL 与恢复**：批次记录格式 `MWBR` v2（一个批次一个序列号，每文件 1000 个批次记录），per-Slot writer 异步 append/flush/force；全局 `consumed.commit`（`WCCM` v2，一份快照包含全部 consumed/applied/distributed，单 tracker 异步批量 force）；重启按最后一条全局 commit 截断未提交尾部，已提交前缀缺失/不一致直接 fail-fast；生产模式启动先恢复备份（或创世状态）并回放到 WAL committed progress（备份序列号与 committed progress 之间的批次从 WAL 文件读取），再开启消费；备份模式按完整 WAL 文件回放生成备份 JSON 并登记 `exchange_backup_record`。
- **历史与行情**：委托终态 `order_history`、撮合成交 `mf_trade`、账户资金流水 `mf_funds_flow` 走三条独立 Aeron 归档链路写入 QuestDB；MarketData 消费 Order update 聚合的行情做多周期 K 线聚合与 QuestDB 持久化；WebSocket 推送盘口、最新成交与最新 K 线；`web/` 为 React 币币交易页。
- **Admin**：8081 端口提供 JWT 登录鉴权、用户/充值/交易对/当前委托/历史委托与成交/账户流水查询、备份与队列监控、机器人自动交易演示，以及内置管理后台页面 `/admin/`。

**主链数据流**

```text
Gateway TCP 9090 / SBE（压测入口 batchTest 9105）
  │ 新单 / 撤单
  ▼
WAL 服务（内嵌 Aeron MediaDriver；Order Submit WAL 3000 先落盘）
  │ 按 slot(pairId) = symbolId mod 2 分发
  ▼
order-insert-slot-N（insert 线程：校验 → FREEZE_PENDING → 发冻结命令）
  │ Account Freeze WAL 3100，按 slot(userId) = userId mod 2 分发
  ▼
account-slot-N（available → frozen，纯账务余额）
  │ 冻结回执 → Order Freeze-Ack WAL 3001 → order-update-slot-N
  ▼
order-update-slot-N（独占订单簿：撮合、结算、终态归档）
  ├─ Account Settle WAL 3101（Release + SettleFill 合批）→ account-slot-N
  ├─ order-slot-N-history-aeron 1300 / order-slot-N-trade-aeron 1400
  │     → History（Aeron Archive 录制 + checkpoint 回放）→ QuestDB
  ├─ marketdata-tick-aeron 1700 → MarketData（1m~1M K 线 → QuestDB）
  └─ orderbook-aeron 1800 → WebSocket（/ws/orderbook 盘口 / 成交 / K 线）
```

## 模块划分

| 模块 | 说明 |
| --- | --- |
| `exchange-common` | 基础类型、API DTO、RPC/批次编解码（SBE 以外的批次信封与记录 codec）、错误码（纯 JDK） |
| `exchange-transport` | SBE schema 与 codec 生成、Aeron Stream 拓扑（`SlotStreamTopology`）、Aeron 封装与空闲策略、Disruptor 封装 |
| `exchange-wal` | 消息 WAL（`MWBR` v2 批次记录读写/启动恢复）、Slot Ring、Slot writer、全局 `consumed.commit` tracker、备份回放、Aeron WAL 服务（内嵌 MediaDriver）与队列指标 |
| `exchange-order` | 委托模块：委托状态机、冻结/结算编排、撮合引擎（ObjectPool/OrderBook/MatchingEngine）、Slot lane 执行、委托终态/成交历史出口、Order 备份回放 |
| `exchange-account` | 账户状态机（纯账务余额、冻结/解冻/结算/入金）、Account Slot 分区、资金流水出口、Account 备份回放 |
| `exchange-shadow` | Order/Account Shadow 重放与对账（独立快照、StateHash、SHA-256 对账、追赶与差异注入） |
| `exchange-gateway` | Netty TCP+SBE 接入（新单/撤单/当前委托查询）、Gateway batchTest 压测接口、Gateway Worker |
| `exchange-marketdata` | 行情消费（`MarketDataTick`）、多周期 K 线聚合/锚点续算/QuestDB 持久化、最新成交内存缓存、K 线 HTTP 查询与 `kline-aeron` 广播 |
| `exchange-websocket` | 盘口快照/成交/K 线消费与 Netty WebSocket `/ws/orderbook` 定时推送 |
| `exchange-history` | 历史库服务：Aeron Archive 录制 + checkpoint 回放消费三条历史流写 QuestDB（ILP）、委托/成交/资金流水 HTTP 查询、K 线存储（PG Wire） |
| `exchange-admin` | Spring Boot 管理服务：MySQL/Flyway、JWT 鉴权、用户/充值/交易对/当前委托/历史查询/队列监控/备份表、币币交易页兼容接口、机器人自动交易、管理后台静态页面 |
| `exchange-monitor` | Spring Boot 监控服务 + Prometheus/JMX 资产 |
| `exchange-bootstrap` | 纯 Java 启动器（`Bootstrap --service=...`）、历史库工具、压测客户端与冒烟工具、分发打包 |

核心 11 个模块（common/transport/wal/order/account/shadow/gateway/marketdata/websocket/history/bootstrap）为纯 JDK 模块，`exchange-admin` / `exchange-monitor` 为 Spring Boot 管理 / 监控服务。

## 文档导航

- 前端交易页说明：[web/README.md](web/README.md)

## 环境要求

| 组件 | 版本 | 本机路径 / 说明 |
| --- | --- | --- |
| JDK | Oracle JDK 21.0.9 | `C:\Java\jdk-21.0.9` |
| Maven | Apache Maven 3.9.11 | `C:\Users\ljf\Documents\apache-maven-3.9.11` |
| 本地仓库 | 自定义仓库 | `C:\Users\ljf\Documents\apache-maven-3.6.0\repository`（由 `~/.m2/settings.xml` 固定） |
| MySQL | 8.0.17（开发用） | `localhost:3306`，库 `db_matching_flash` / `db_matching_flash_test`，开发账号见下文 MySQL 节 |
| QuestDB | 10.1.0（发行包自带 JRE 25） | `C:\Users\ljf\tools\questdb\questdb-10.1.0-rt-windows-x86-64`；本项目专用实例：HTTP 19000 / PG 18812 / ILP 19009，数据目录 `data/questdb` |

统一环境（每个新终端执行一次）：

```powershell
. .\scripts\env.ps1
java -version      # 期望：21.0.9
mvn -version       # 期望：Apache Maven 3.9.11 + Java 21.0.9
```

`env.ps1` 同时为 Maven 设置限堆与 G1GC（本机内存紧张时避免提交内存不足）。

## 快速开始

### 单体开发模式（当前根 pom.xml）

当前根 `pom.xml` 是开发用单体构建：把所有模块的 `src/main/java` 与资源打进同一个可执行 JAR（入口 `com.exchange.SingleApplication`），一个 JVM 内启动 WAL（内嵌 Aeron MediaDriver）→ History → Account → Order → MarketData → WebSocket → Gateway → Shadow → Monitor(8082) → Admin(8081)。原 13 模块父 POM 保留为 `pom.xml.bak`。

```powershell
# 构建并启动单体（默认先构建 -DskipTests，Admin 就绪后打开 http://127.0.0.1:8081/admin/）
.\scripts\start-monolith.ps1
# 无桌面/CI：.\scripts\start-monolith.ps1 -SkipOpenMonitor
# 不重新构建直接启动：.\scripts\start-monolith.ps1 -SkipBuild

# 仅构建：产物 target\exchange-monolith-1.0.0-SNAPSHOT.jar
mvn -B -ntp clean package -DskipTests

# 等价的手工启动
java --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED `
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED `
    --add-opens=java.base/java.lang=ALL-UNNAMED `
    --add-opens=java.base/java.util.zip=ALL-UNNAMED `
    -Xms64m -Xmx768m -XX:+UseG1GC `
    -jar target\exchange-monolith-1.0.0-SNAPSHOT.jar
```

- 端口不变：Gateway 9090、Admin 8081、Monitor 8082、WebSocket 9108（metrics 9109）、Gateway metrics 9101、Order 9102、Account 9103、WAL 9104、History 9106、MarketData 9107。
- 单体 JVM 默认堆由脚本 `-MaxHeapMb` 控制（默认 768MB）；`AdminApplication` 继续使用 `exchange-admin` 的 `application.yml`，`MonitorApplication` 配置复制到 `classpath:/monitor-config/application.yml`，并排除 admin 专属的 DataSource/Flyway 自动配置。
- 旧 WAL 数据较多时启动扫描较慢；开发冒烟前可先停止服务并用 `.\scripts\clean-business-data.ps1 -WhatIf` 预览清理，或用 `-JvmArg '-Dwal.dir=./data/wal-dev'` 指定空目录。

### 微服务模块构建（多模块父 POM）

模块单测与多进程集群需要父 POM：

```powershell
# 恢复多模块构建：先备份当前单体 pom，再还原父 POM
Move-Item pom.xml pom.monolith.xml
Move-Item pom.xml.bak pom.xml

# 全量构建 + 测试（父 POM + 13 模块 = 14 reactor）
mvn clean verify
mvn -pl exchange-admin -am package

# 启动集群（WAL → History → Account → MarketData → WebSocket → Order → Gateway 各自独立 JVM）
.\scripts\start-cluster.ps1 -Build
.\scripts\start-admin.ps1          # Admin 8081，就绪后自动打开监控中心

# 恢复单体构建：反向改名即可
Move-Item pom.xml pom.parent.xml
Move-Item pom.monolith.xml pom.xml
Move-Item pom.parent.xml pom.xml.bak
```

- 多进程服务通过 `exchange-bootstrap/target/classes + target/dist/lib/*` 的 classpath 启动（`start-service.ps1 -Service wal|history|account|order|gateway|shadow|marketdata|websocket|dev`）。
- `scripts/e2e-order-flow.ps1` 拉起 WAL/Account/Order/Gateway/Admin（5 个 JVM），自动完成“新增用户 → 充值 → BTC-USDT/ETH-USDT 下单成交”冒烟；默认关闭 JWT 便于免登录调用，`-KeepRunning` 保留现场，`-SkipStart` 复用已启动集群。
- `scripts/clean-business-data.ps1` 清理本地业务数据（`data/wal`、`data/order`、`data/shadow`、`data/aeron/publications`；`-WhatIf` 预演，`-IncludeQuestDb` 同时清理 QuestDB 数据目录）。
- 历史库：`.\scripts\start-questdb.ps1` → `.\scripts\questdb-init.ps1`（幂等建 `mf_*` 表、`order_history`、`mf_kline_1m` 视图）→ 可用 `GET http://127.0.0.1:9106/api/history/...` 查询；外部工具可直连 `jdbc:postgresql://localhost:18812/qdb_matching_flash`（admin/quest）。
- 管理后台「实时监控」：`http://localhost:8081/admin/`（`/` 自动跳转）。

> 注意：admin 启动会对 `db_matching_flash` 执行 Flyway 迁移（`V1__init.sql` 初始化全部外围表与内置币种/交易对，`V2` 增加充值类型，`V3`/`V4` 写入内置登录账号，`V5` 创建 `exchange_backup_record` 备份表）。自动化测试使用独立库 `db_matching_flash_test`。

### 前端交易页

```powershell
cd web
npm install
npm run dev          # http://localhost:5173，Vite 代理各后端服务
npm run build        # 类型检查 + 构建到 web/dist
```

交易页通过 Admin 兼容接口 `POST /api/trade/orders` / `POST /api/trade/orders/cancel`（转 Gateway TCP 9090 SBE 帧）下单/撤单，盘口、最新成交、最新 K 线通过 `exchange-websocket` 的 `/ws/orderbook` 推送；登录使用内置账号 `dev007 / Aa123456`（`POST /api/auth/login`）。接口映射与口径见 [web/README.md](web/README.md)。

## 交易对与币种账户

交易对/币种账户由 `config/market.properties` 一处注册，Account/Order/Gateway 等启动器共用：

```properties
market.accounts=BTC,USDT,ETH      # accountId = 下标（0=BTC, 1=USDT, 2=ETH）
market.symbols=BTC-USDT,ETH-USDT # symbolId = 下标 + 1（1=BTC-USDT, 2=ETH-USDT）
```

- `symbolId` 与 admin 表 `exchange_symbol.id`、`history.properties` 的 `history.symbols` 对齐；`accountId` 与 `history.accounts` 对齐。
- 币种账户按 `(userId, accountId)` 定位；Order 只携带 `userId`，按交易对映射出 base/quote 的 `accountId`。
- 新增交易对：按顺序追加 `market.symbols`（并补齐 `market.accounts`），在 admin 建同 id 的交易对（或新增 Flyway 迁移），重启相关服务。
- 演示用户（`account.demo-seed=true`）：101 买方（USDT 账户）、202 BTC 卖方、303 ETH 卖方。

## 下单链路与并行架构（2 Order Slot + 2 Account Slot）

| 环节 | 路由 | Stream（默认） |
| --- | --- | --- |
| Gateway → Order（新单/撤单） | 写 Order Submit WAL，按 `slot(pairId) = symbolId mod 2` 分发 | WAL 入口 `3000` → Order insert `1000+slot` / update `1200+slot`，结果流 `1100+slot` |
| Account → Order（冻结回执） | 写 Order Freeze-Ack WAL，按 `slot(pairId)` 分发 | WAL 入口 `3001` → Order update `1200+slot` |
| Order → Account（冻结命令） | 写 Account Freeze WAL，按 `slot(userId) = userId mod 2` 分发 | WAL 入口 `3100` → Account 命令队列 `2000+slot` |
| Order → Account（解冻 Release + 结算 SettleFill 合批） | 写 Account Settle WAL，按 `slot(userId)` 分发 | WAL 入口 `3101` → Account 命令队列 `2000+slot` |
| Order → WAL（settle ack 控制流） | 仅推进 consumed，不写 WAL、不路由下游 | `order.settle-ack-stream=3102` |
| Admin → Account（充值） | 写 Account Settle WAL，回执 `2100+slot` | `3101` |
| 当前委托查询 | 独立 Aeron 请求/应答，不走 WAL | `1500` / `1501` |
| WAL 重启控制 | consumed 查询、restart complete 通知 | `1510/1511`、`1512/1513` |

- **WAL 服务**（`--service=wal`，内嵌 Aeron MediaDriver）消费四条入口队列：`wal-order-consumer` 每轮先从 3001 取最多 10,000 个 fragment、再从 3000 取最多 10,000 个 fragment，按目标 Order Slot + lane 聚批（满 1000 条立即投递；未满批按 上一批记录数/100 ms 自适应等待，上限 `wal.order-batch-max-wait-ms` 10ms，无消息时等待置 0 立即刷新），为每批取一个批次序列号，写入 per-Slot Disruptor Ring 并以 `OrderSlotBatchCodec` v3 投递到 `order-insert-slot-N` / `order-update-slot-N`；`wal-account-consumer` 先处理 3101、再按水位从 3100 取批（`wal.batch-records=1000`，`wal.batch-max-wait-ms=1`），以 `SlotWalEnvelope` v3 投递 `2000+slot`。
- **WAL 文件**：每批次整批写为一帧 `MWBR` v2，序列号按批次分配；每文件默认 1000 个批次记录（`wal.batch-records-per-file=1000`），文件名为 `order/<slot>/order-<slot>-wal-<from>-<to>.bin`、`account/<slot>/account-<slot>-wal-<from>-<to>.bin`。Slot writer 负责 append/flush/force，待提交记录达到 `wal.force-batch-records=8192` 或等待达到 `wal.commit-interval-ms=30` 时 `force(false)`。读取端兼容旧单条帧（`LEGACY_MESSAGE`）。
- **全局 consumed 提交**：唯一提交证明为 `<walRoot>/consumed.commit`（`WCCM` v2 全量快照，包含各通道 consumed、各 Slot applied、`orderDistributed`/`accountDistributed`）；`wal-consumed-tracker` 单线程消费多生产者 Disruptor（容量 16384），追加记录并复用同一 `FileChannel`，force 与 WAL writer 共用 `wal.force-batch-records`/`wal.commit-interval-ms`。`commitProgress`、`record*Distributed` 异步入队成功即返回。Account 输入批次扇出多个 Account Slot 时同一条全局 commit 一次提交后才分发。旧的 per-slot `*.consumed` / `consumed.latest` 运行时已不再写入，仅首次升级时只读建立基线。
- **重启与恢复**：WAL 启动时先按全局 commit 截断各 Slot WAL 的未提交尾部再打开 writer；已提交前缀缺失/断号/CRC 或类型不一致直接 fail-fast。生产模式（`service.mode=production`，默认）下 Order/Account 先创建 Aeron 资源但不启动消费线程，等 Admin 备份接口可用（`backup.admin-wait-ms` 30000，重启查询超时 `wal.restart-query-timeout-ms` 15000）后，经 `WalRestartStartup` 对全部 Slot 申请重启，以 `min(applied, distributed, walCommittedSeq)` 为安全上界取最新备份（无备份则创世状态）恢复内存，回放到 WAL committed progress 边界（备份序列号与 committed progress 之间的批次从 WAL 文件读取），清空入口旧队列、通知 WAL 完成并写回暂存的 Aeron 出站，全部成功后启动消费线程。备份模式（`--service=order|account --mode=backup`）独立回放完整 WAL 文件生成明文 JSON 备份到 `data/backup`，并登记到 Admin 备份表 `exchange_backup_record`（`V5`），服务重启/滚动时不阻塞生产。
- **水位平衡**：`wal.freeze-ack-watermark=25000`、`wal.freeze-watermark=40000`、`wal.settle-watermark=25000`；WAL 消费入口按 10,000 条粒度原子占位，Order/Account 批次在入口流尾部附加 `FBRC`/`FARC`/`SBRC` 水位回补批次记录，按实际消费条数返还；回放产出的控制记录 `consumedCount=0` 不回补水位。
- **Order Slot 线程模型**：每个 Order Slot 两条固定线程：`order-slot-N-insert` 只处理 newOrder（校验、落 `FREEZE_PENDING`、发冻结命令），`order-slot-N-update` 独占订单簿处理 freezeAck/cancelOrder、撮合、结算与终态归档；同 Slot update 串行、跨 Slot 并行。入站批次执行完按“结果批（`OrderResultBatchCodec`）→ 历史批 → 冻结批/结算批（`AccountCommandBatchCodec`）”发送。
- **Order 状态与语义**：`FREEZE_PENDING → READY/OPEN/FILLED/CANCELED/REJECTED`；所有终态统一从活动 `orders` 移除；Order 不保存 `results` 结果表，不做 orderId 幂等/重复判断；冻结不设超时补偿；成交按买卖双方拆两条 `SETTLE_FILL` 分别发往账户所属 Slot 并行结算；Gateway 在写入 WAL 后即返回 `ORDER_ACCEPTED`。Gateway 不再生成系统 orderId：同步 `ORDER_ACCEPTED` 的 orderId 固定为 0 占位并原样回传用户 `clientOrderId`，系统 orderId 由 WAL 消费线程随 WAL 序列自增分配并随 WAL 持久化（重启从已提交前缀最大 orderId 续号）；订单状态变更经委托通知（`orderNotification`，同时携带 orderId 与 clientOrderId）推送。
- **Account 纯账务**：只维护每账户每资产的 `available/frozen`（纯账务，无冻结记录/幂等集合/订单状态），冻结结果只有 `OK`/`INSUFFICIENT_FUNDS`；`RELEASE`/`SETTLE_FILL` 由 Order 传入计算好的 `assetId` 与金额；Order 自身维护每笔委托的剩余冻结额并在撤单、冻结拒绝、成交（含价格改善剩余）时显式释放。
- **历史链路边界**：`exchange-order`/`exchange-account` 禁止直接写数据库。委托终态走 `order-slot-N-history-aeron`（`order.history-stream-base=1300`），每次成交走 `order-slot-N-trade-aeron`（`order.trade-stream-base=1400`），账户资金流水走 `account-funds-flow-aeron`（`account.funds-stream=1600`）；三条流由 history 服务经 Aeron Archive 录制并按 checkpoint 回放写 QuestDB。压测开关 `loadtest.mainchain.enabled=true` 只让 history 跳过 QuestDB insert（仍消费排空三条队列），业务代码不按压测模式分支。
- **行情与盘口**：Order update 线程按交易对把本批成交聚合为 `MarketDataTick` 发 `marketdata-tick-aeron`（1700）；MarketData 聚合 1m/5m/15m/30m/1h/4h/12h/1d/1M K 线，写 QuestDB `mf_kline`/`mf_kline_anchor`，并经 `kline-aeron`（1900）广播最新 K 线；Order update 批末为盘口版本变化的交易对发送深度快照 `orderbook-aeron`（1800，默认 20 档）；WebSocket 模块消费盘口/成交/K 线，按 `websocket.push-interval-ms=200` 推送 `/ws/orderbook` 帧（含 `bids`/`asks`/`trades`/`klines`）。
- **HTTP 观测端点**：WAL 9104 `/queues`、`/order-wal-stats`、`/account-wal-stats`、`/health`；Order 9102 `/order-lanes`、`/flow-stats`、`/queues`；Account 9103 `/flow-stats`、`/queues`、`/api/account/balances?userId=`；Gateway 9101 `/queues`；MarketData 9107 `/marketdata`、`/marketdata/klines`、`/api/marketdata/klines`、`/api/marketdata/klines/latest`、`/api/marketdata/trades`、`/api/admin/klines`；WebSocket 9109 `/websocket`；History 9106 `/api/history/{orders,trades,funds-flow}/{user,admin}`；各核心服务 `/metrics` 提供 Prometheus 指标。

## 历史库与查询

- QuestDB 为独立专用实例（HTTP 19000 / PG 18812 / ILP 19009，数据目录 `data/questdb`），建表由 `scripts/questdb-init.ps1` 幂等完成（`mf_trade`、`mf_order`、`order_history`、`mf_reject`、`mf_funds_flow`、`mf_kline`、`mf_kline_anchor`、`mf_kline_1m` 视图）。
- 写入：委托终态 `order_history`、成交 `mf_trade`、资金流水 `mf_funds_flow` 由 `history` 服务经 Aeron Archive 录制 + `aeron_checkpoint` 回放后以 ILP 批量写入（队列满丢弃计数、退避重连、`DEDUP UPSERT` 幂等）。
- 查询：history 服务 HTTP 9106 提供只读接口（`/api/history/orders/user|admin`、`/api/history/trades/user|admin`、`/api/history/funds-flow/user|admin`），Admin 8081 转发并渲染管理后台历史页面。
- 行情 K 线：`GET http://127.0.0.1:9107/api/marketdata/klines?symbol=BTCUSDT&interval=1m&limit=100`、`GET /api/marketdata/klines/latest?symbol=BTCUSDT`；管理端 `GET/DELETE /api/admin/klines`；最新成交 `GET /api/marketdata/trades?symbol=&limit=`。

## 队列资源与监控

WAL 模块提供 `QueueMetrics` / `QueueMetricsRegistry`，每个核心服务的 metrics 端口暴露 `/queues`；admin 聚合接口：

```powershell
curl.exe http://127.0.0.1:9104/queues   # WAL
curl.exe http://127.0.0.1:9101/queues   # Gateway
curl.exe http://127.0.0.1:9102/queues   # Order
curl.exe http://127.0.0.1:9103/queues   # Account
curl.exe http://127.0.0.1:8081/api/admin/queues   # 聚合（别名 /api/admin/monitor/queues）
```

- 队列项为 `{"name","records","capacity","utilization"}`，不可达服务返回 `reachable=false` 与 `error`；`capacity<=0` 为在途/无界指标或水位线（显示“剩余”）。
- 主要指标：`order-submit-wal-aeron`、`order-freeze-ack-wal-aeron`、`account-freeze-wal-aeron`、`account-settle-wal-aeron`、`order-insert-slot-N-aeron`、`order-update-slot-N-aeron`、`account-slot-N-aeron`、`order-result-N-aeron`、`order-slot-N-history-aeron`、`order-slot-N-trade-aeron`、`account-funds-flow-aeron`、`marketdata-tick-aeron`、`orderbook-snapshot-aeron`（Aeron 传输队列按字节展示未消费字节/流控窗口）；`wal-order-slot-N-records`、`wal-account-slot-N-records`、`wal-order-slot-N-ring`、`wal-account-slot-N-ring`、`wal-order-slot-N-writer-pending-records`（capacity 取 `wal.force-batch-records` 软阈值）、`wal-freeze-ack-watermark-records`、`wal-freeze-watermark-records`、`wal-settle-watermark-records`、`wal-consumed-progress-queue`、`wal-errors`；`order-slot-N-freeze-pending`、`order-slot-N-consumed-records`、`account-slot-N-consumed-records`、`gateway-batch-http-active/queue`、`history-questdb` 等。

### 管理后台「实时监控」

admin 内置静态管理后台（无需 Node 构建）：访问 `http://localhost:8081/` 自动跳转 `/admin/`。

- 页面：实时监控（`/admin/`）、用户管理（`/admin/users/`）、用户账户（`/admin/user-accounts/`，必选币种默认 USDT，支持 userId 精准搜索与系统充值）、历史委托（`/admin/history-orders/`）、撮合成交（`/admin/history-trades/`）、账户流水（`/admin/funds-flow/`）。
- 实时监控按主链流程顺序展示全部队列的定义大小/使用大小/占用比例，可按 WAL/Gateway/Order/Account 筛选，累计计数独立成列表；Aeron 传输队列按字节展示，未检测到发布/订阅端显示“未连接”；默认每 5 秒刷新，支持暂停/继续/立即刷新；返回 401 自动弹出登录框。
- 静态资源位于 `exchange-admin/src/main/resources/static/admin/`，页面入口由 `AdminPageController` 提供。

## Admin 登录鉴权（JWT）

admin 默认开启登录鉴权（`exchange.admin.security-enabled=true`）：除 `POST /api/auth/login` 与 `/api/admin/health` 外，所有 `/api/**` 请求必须携带 `Authorization: Bearer <JWT>`，否则返回 401。

| 接口 | 说明 |
| --- | --- |
| `POST /api/auth/login` | 登录：`{"username":"admin","password":"admin"}` → `{"token","tokenType":"Bearer","expiresIn","userId","username","displayName"}`；按 `sys_user.password_hash`（BCrypt）校验，密码错误/用户禁用/用户不存在统一返回 401 |
| `GET /api/auth/me` | 当前登录用户信息（需 Bearer Token） |

- 内置账号：Flyway `V3`/`V4` 写入管理后台账号 `admin / admin`（V4 覆盖 V3 初始密码）与交易页账号 `dev007 / Aa123456`；管理后台登录框默认填充 `admin / admin`，交易页登录框默认填充 `dev007 / Aa123456`。首次登录后请在 `/admin/users/` 重置密码。
- Token 为标准 HS256 JWT（`iss`、`sub`=用户名、`uid`=userId、`displayName`、`iat`、`exp`），默认有效期 120 分钟；配置项 `exchange.admin.jwt.secret`（至少 32 字节，生产用环境变量 `EXCHANGE_ADMIN_JWT_SECRET` 覆盖）、`expire-minutes`、`issuer`。
- 管理后台各页面与交易页右上角「登录」都使用该接口；JWT 保存在浏览器 `localStorage`（`matchingFlash.adminToken` / `mf.token`），401 时自动清空登录态并弹出登录框。
- 本地免登陆调试可设 `exchange.admin.security-enabled=false`；`e2e-order-flow.ps1` 与两个压测脚本启动时自动传入该开关。
- 范围：当前 JWT 保护 admin 提供的 `/api/**`；account/history/marketdata 服务端口与 Gateway TCP 尚未校验 JWT。

## Admin 接口

用户/充值/交易对/查询接口如下（除登录与 health 外均需 Bearer JWT）：

| 接口 | 说明 |
| --- | --- |
| `POST /api/admin/users` | 新增用户（BCrypt），返回 `userId` |
| `GET /api/admin/users?page=&size=` | 分页查询交易用户（按 id 倒序） |
| `POST /api/admin/users/{userId}/reset-password` | 重置密码（8~72 位，BCrypt 写回 `sys_user`） |
| `POST /api/admin/users/{userId}/deposit` | 充值：`{"accountId":1,"amount":1000000,"requestId":"可选幂等键"}`（0=BTC、1=USDT、2=ETH）；经 Aeron 写入 Account Settle WAL（3101），同时落 `account_deposit` 流水（`deposit_type=SYSTEM_RECHARGE`） |
| `GET /api/admin/users/{userId}/deposits` | 充值流水分页查询 |
| `GET /api/admin/user-accounts/currencies` | 币种选项集（`exchange_currency`，`id` 即 `accountId`） |
| `GET /api/admin/user-accounts?currencyId=&userId=&page=&size=` | 用户账户列表：以 `sys_user` 为用户列表，按必选 `currencyId` 查询 Account 服务实时余额；Account 不可达时返回 `balancesAvailable=false` |
| `GET /api/admin/symbols` / `POST /api/admin/symbols` | 交易对查询/新增（`BTC/USDT`、`btc-usdt` 归一化为 `BTC-USDT`） |
| `GET /api/admin/orders/live` | 实时当前委托分页查询（Order 服务内存索引；`symbol`/`userId`/`status` 可空，`status=ACTIVE` 表示全部活动状态） |
| `GET /api/admin/history/orders` | 历史委托（QuestDB `order_history`，经 history 9106） |
| `GET /api/admin/history/trades` | 撮合成交（QuestDB `mf_trade`，经 history 9106） |
| `GET /api/admin/history/funds-flow` | 账户资金流水（QuestDB `mf_funds_flow`，经 history 9106） |
| `GET /api/admin/queues` / `GET /api/admin/monitor/queues` | 聚合 WAL/Gateway/Order/Account 队列指标 |
| `GET /api/admin/shadow/status` | Shadow 对账状态 |
| `GET /api/admin/orders`、`/trades`、`/audit-logs` | 历史审计查询（MySQL） |
| `GET/POST /api/admin/api-keys` | API Key 管理 |
| `GET /internal/backup/latest`、`/internal/backup/records`、`POST /internal/backup/records` | Order/Account 备份模式与生产恢复使用的内部备份登记接口 |
| `POST /api/trade/orders`、`/api/trade/orders/cancel`、`/api/trade/recharges` | 币币交易页兼容接口（经 Gateway TCP 9090 / Account Aeron） |

> 充值的余额权威是 Account 服务内存状态，必须运行 WAL（内嵌 Aeron driver）+ Account；`userId` 与 Order/Account 下单用户 ID 一致，`accountId` 是币种账户编号。

## 机器人自动交易演示（Admin → Gateway TCP）

`exchange-admin` 的 `com.exchange.admin.bot` 是演示用接入层：启动时为固定机器人用户补齐演示资金，通过币安 WebSocket 订阅 BTC/ETH 最新价，开启后按固定间隔持续下单，用于给订单簿、成交、K 线与资金流水制造持续流量。

- **下单出口**：复用 `GatewayTcpClient`，把委托编码为 `[length:int][type:short][SBE NewOrder]` 帧发往 Gateway TCP（默认 `127.0.0.1:9090`），与交易页下单走同一 TCP/SBE 链路。
- **启动充值**：读取 `app.bot.initial-deposits`（展示单位），经 `AccountBalancePort`（Account HTTP 9103）读取实时余额，按差额调用 `AccountRpcPort#deposit`（Aeron → Account Settle WAL）补齐；已达目标不重复充值。
- **行情**：JDK `java.net.http.WebSocket` 连接币安组合流（`btcusdt@miniTicker/ethusdt@miniTicker`），最新价只存内存；断线自动重连，超过 `quote-stale-ms` 未更新的行情不下单。
- **下单规则**：每个 `order-interval-ms`（默认 500ms）为每个交易对提交一笔限价单：价格=币安最新价（按 `priceScale` 换算），数量=`order-notional / 最新价`（按 `quantityScale` 向下取整），买卖方向逐交易对交替。
- **Token 身份授权**：`POST /api/v1/bot/enable` 需在请求体传登录 JWT（`{"token":"<JWT>"}`，缺省回退 `Authorization: Bearer`），校验签名/签发方/过期时间后以 Token 的 `uid` 作为下单用户并调用币安 REST 测试接口；网络不可达返回 `503 BINANCE_UNREACHABLE`，Token 无效返回 401。HTTP 测试与 WebSocket 共用 `app.binance.proxy`（或 `BINANCE_PROXY` 环境变量），留空使用 JVM 系统代理；运行期间每个调度周期重新校验 Token，失效即中止。
- **异常中止**：下单抛出运行时异常（Gateway 不可达/超时/协议异常等）立即中止自动交易并写入 `lastError`；业务拒绝（如余额不足）只累计拒绝次数。自动交易开关只保存在内存，重启后默认关闭。
- **压测隔离**：两个压测脚本启动单体时传入 `-Dapp.bot.enabled=false`，启动充值被跳过。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/v1/bot/status` | 模块开关、自动交易状态、当前交易用户（来自 Token）、币安连接/行情快照、下单统计、最近错误 |
| `POST` | `/api/v1/bot/enable` | 校验 Token 并测币安接口，通过后以 Token 用户身份开启自动交易 |
| `POST` | `/api/v1/bot/disable` | 停止下单、清除授权并断开币安行情连接 |

配置位于 `exchange-admin/src/main/resources/application.yml` 的 `app.bot.*`（默认用户 `9001`，目标余额 `1,000,000 USDT / 100 BTC / 1000 ETH`，交易对 `BTC-USDT, ETH-USDT`）。

## JVM GC 参数

项目启动的所有 JVM 统一使用 **G1GC**（`-XX:+UseG1GC`）：各启动脚本、`MAVEN_OPTS` 与 surefire `argLine` 均已内置；`start-service.ps1` 与压测脚本的 `-Gc` 默认值为 `g1`（`serial|parallel` 仅保留用于显式对照）。除 `-XX:+UseG1GC` 外未启用额外 G1 调优参数。需要采集 GC 日志时：

```text
# 可选 GC 日志示例
-Xlog:gc*:file=logs/monolith-gc.log:time,uptime,level,tags
```

```powershell
# 为 Order 开启 GC 日志
.\scripts\start-service.ps1 -Service order -MaxHeapMb 1024 `
  -JvmArg '-Xlog:gc*:file=logs/order-gc.log:time,uptime,level,tags'
```

## 压测与性能结果（方法与明细）

### Gateway batchTest 接口

仅用于本地/压测环境模拟多个 Gateway 向 Order 下单，**默认关闭、仅绑定 127.0.0.1**（`gateway.batch-test.enabled=false`）。接口内部循环调用正式路径 `GatewayOrderHandler.submit(...)`，不走 TCP/SBE 编解码、不经过 Gateway 限流。返回 `accepted` 表示成功写入 Order Submit WAL 队列（不代表已撮合/成交），`trades=0`；只统计 Gateway→Aeron 入队失败（如 `QUEUE_FULL`）。

```powershell
# 启动 gateway 时开启
.\scripts\start-service.ps1 -Service gateway `
  -JvmArg @('-Dgateway.batch-test.enabled=true','-Dgateway.batch-test.port=9105')

# 调用：orders、userId、symbol/symbolId、side、price、quantity、可选 clientOrderIdPrefix
curl.exe -X POST "http://127.0.0.1:9105/batchTest?orders=10000&userId=51&symbol=BTC-USDT&side=SELL&price=1000000&quantity=1"
```

### 压测脚本（仅本地保留）

`scripts/loadtest-batchtest.ps1` 与 `scripts/loadtest-mainchain.ps1` 已写入 `.gitignore`，仅本地使用。两个脚本都按单体模式启动 1 个 `exchange-monolith` JVM，默认先清理旧业务数据为空白基线，强制传入 `-Dloadtest.mainchain.enabled=true -Dhistory.enabled=false -Dapp.bot.enabled=false -Dexchange.admin.security-enabled=false`，Admin 就绪后默认打开监控中心（无桌面/CI 传 `-SkipOpenMonitor`）。默认计划来自 `config/loadtest.properties`（batchTest：100,000/s × 120s，8 用户）；命令行参数可覆盖。

```powershell
. .\scripts\env.ps1
.\scripts\loadtest-batchtest.ps1 -TargetRate 500000 -DurationSeconds 300 -QueueGuard -GcLog
.\scripts\loadtest-mainchain.ps1      # 默认 10,000 orders/s × 100s，64 连接
```

- `-QueueGuard` 每 2s 采样 `GET /api/admin/queues` 并写 `<日志前缀>-queues.log`（只记录，不中止压测）；`-GcLog` 写带压测前缀的 GC 日志；`-JvmDiagnostics` 启动 `scripts/monitor-jvm.ps1` 采样 CPU/jstack；`-Trace` 开启 Gateway/WAL 的 `/trace` 分层耗时；`-SkipCleanup` 保留旧数据（`-SkipStart` 复用时必须同时指定）。
- 采集的常开观测数据：Order `/order-lanes`、`/flow-stats`，Account `/flow-stats`，WAL `/order-wal-stats`、`/account-wal-stats`、`/queues`；脚本结束时自动保存对应 JSON。
- `MainchainLoadTestMain` 读到 `ORDER_ACCEPTED` 即完成，延迟口径为“提交 → Gateway 入队受理”。

### 压测报告

完整报告：[test-reports/TEST-REPORT.md](test-reports/TEST-REPORT.md)，结论摘要见上文「性能结果（500k/s × 5min）」：500k/s × 5min = 1.5 亿单 **PASS**，受理/拒绝/失败批次 150,000,000 / 0 / 0，`achieved_rate=499,155/s`，batch HTTP P50/P90/P99 = 594.81 / 949.84 / 1,709.36ms，WAL 841 文件 / 40.658 GB / 135.17 MB/s。

### 备份与生产恢复验证

- 备份模式（`--mode=backup`）对 300k/s 基线压测数据回放生成 494 个备份 JSON / 1.527 GB，登记 `exchange_backup_record` 494 行；按设计备份只覆盖完整 WAL 文件（不包含当前最新文件尾部）。
- 生产模式启动：WAL 加载 `consumed.commit` 并校验 24.4 GB WAL 前缀（约 60s），Order/Account 4 个 Slot 均从备份表最新记录恢复再回放到 `distributed`（ORDER/0 例：备份 seq 90000，回放 438 批到 90438；ACCOUNT/1：备份 112000，回放 704 批到 112704），`bufferedOutputs=flushedOutputs=0`，Account 余额抽查与备份/回放一致。

## 测试与验证基线

- 模块单测（还原多模块父 POM 后执行 `mvn clean verify`）：13 个模块中除 `exchange-monitor` 外共 12 个模块、621 个 JUnit 用例——common 112 / transport 18 / wal 134 / order 77 / account 25 / shadow 6 / gateway 12 / marketdata 28 / websocket 11 / history 81 / admin 92 / bootstrap 25；含父 POM 的 JDK/Maven 版本校验与构建期依赖规则检查。
- 覆盖范围：SBE v1 codec round-trip 与批次编解码（`OrderSlotBatchCodec`/`SlotWalEnvelope`/各历史与行情 codec）；撮合引擎随机对拍（10 种子 × 10,000 操作与参考实现 0 差异）；账户纯账务守恒与并发；WAL 批次记录/全局 consumed.commit/损坏截断/重启恢复/备份回放；Shadow 重放与差异检测；Gateway 协议、Admin JWT/充值/查询/机器人、QuestDB ILP/查询、K 线聚合；端到端异步队列链路与并行 Slot 管线测试。
- 真实联调验证：MySQL/Admin 联调、QuestDB 历史落库与查询、端到端下单冒烟（`e2e-order-flow.ps1`）、500k/s × 5min 主链压测、备份模式与生产模式恢复演练（见上文）。

## MySQL

开发连接（固化在 `exchange-admin/src/main/resources/application.yml`，仅限本机开发）：

```
jdbc:mysql://localhost:3306/db_matching_flash?useUnicode=true&characterEncoding=utf8&connectionTimeZone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false
用户名/密码：admin / admin
```

- Flyway 迁移：admin 启动时自动执行 `V1`~`V5` 迁移脚本（启动脚本均以项目根为工作目录；测试库 `db_matching_flash_test`）。
- 迁移：`V1__init.sql`（外围表 + 内置币种 BTC/USDT/ETH、交易对 BTC-USDT/ETH-USDT）、`V2__account_deposit_type.sql`（`account_deposit.deposit_type`）、`V3__seed_admin_user.sql` / `V4__seed_login_accounts.sql`（内置登录账号）、`V5__exchange_backup_record.sql`（Order/Account 备份记录表）。后续表结构变更按 `V6__*.sql` 追加。
- 生产环境建议使用 MySQL 8.4 LTS、TLS、低权限账号与凭据外置。

## 目录

```
.
├── pom.xml                     # 当前：单体开发构建（原 13 模块父 POM 见 pom.xml.bak）
├── pom.xml.bak                 # 13 模块父 POM（多模块构建/模块测试时还原为 pom.xml）
├── mvnw / mvnw.cmd / .mvn/     # Maven Wrapper 3.9.11
├── src/main/java/              # 单体入口 com.exchange.SingleApplication
├── config/                     # 服务/Aeron/QuestDB/交易对配置（market.properties 等）
├── docs                        # MySQL 迁移脚本与内部资料
├── ops/                        # Prometheus/Grafana/JMX Exporter 配置
├── scripts/                    # env/build/启停/清理/端到端/QuestDB/监控脚本（两个 loadtest 脚本本地保留）
├── exchange-*/                 # 13 个 Maven 模块
├── web/                        # React + Vite 币币交易页（frontend source，dist/node_modules 不入库）
├── test-reports/               # 本地压测与验证报告
└── AGENT.md                    # 模块数据库写入边界与启动/压测脚本规则
```

`.gitignore` 已忽略：构建产物（`target/`、`web/dist`、`web/node_modules`）、运行数据（`logs/`、`data/`、`*.log`、`*.hprof`、`*.jfr`）、IDE 配置、本地密钥覆盖文件，以及两个本地压测脚本（`scripts/loadtest-batchtest.ps1`、`scripts/loadtest-mainchain.ps1`，已在 `.gitignore` 中以注释说明）。

## 当前阶段状态

- [x] M0 环境统一（JDK 21.0.9 / Maven 3.9.11 / 本地仓库）、工程骨架、MySQL/Flyway 最小闭环
- [x] M1 撮合引擎（SBE v1、OrderBook/MatchingEngine、对拍与分配基线）
- [x] M2 账户状态机（余额/冻结/四腿结算/守恒与并发；后续已演进为纯账务模型）
- [x] M3 WAL 与恢复（格式/Group Commit/损坏检测/Snapshot/恢复适配器）
- [x] M4 Shadow 重放与对账（独立快照/StateHash/状态机/差异检测）
- [x] M5 Aeron/Gateway/OrderService 接入与三服务拆分
- [x] M6 Admin/MySQL 联调、核心 `/metrics`、监控资产、4 JVM 冒烟与 kill 演练、脚本/Runbook
- [x] M7 历史库 QuestDB（独立实例、ILP 异步写入、委托/成交/被拒/资金流水/分钟 K 线、PG 查询与端到端落库）
- [x] M8 交易对注册、Admin 用户/充值、端到端下单冒烟、Admin JWT 登录鉴权
- [x] 并行下单：2 Order Slot + 2 Account Slot（Slot 隔离 Stream、Order/Account WAL 队列、insert/update 独立线程、账户纯账务）
- [x] WAL 批次记录格式（`MWBR` v2）、全局 `consumed.commit`（`WCCM` v2）与生产启动备份/回放恢复流程
- [x] 行情 K 线聚合与 QuestDB 持久化、WebSocket 盘口/成交/K 线推送、React 币币交易页
- [x] Admin 管理后台（实时监控/用户/用户账户/历史委托/成交/资金流水）、备份表、机器人自动交易演示
