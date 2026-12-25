# 300k/s × 300s 主链压测报告

## 1. 结论摘要

| 指标 | 结论数据 |
| --- | --- |
| 压测目标 | 300,000 单/s × 300s = 90,000,000 单 |
| 压测结果 | **PASS**（`LOADTEST_BATCH_DONE status=OK`，`success_ratio=1.0000`） |
| 受理 / 拒绝 / 失败批次 | **90,000,000 / 0 / 0（受理率 100.00%）** |
| 批次数 | **7,200 / 7,200** |
| 驱动 elapsed | **300.758s** |
| achieved_rate | **299,244/s**（90,000,000 ÷ 300.758s） |
| batch HTTP 延迟 | P50 **503.37ms** / P90 **701.86ms** / P99 **1,613.20ms** / P99.9 2,801.91ms；mean 514.34ms / max 3,741.40ms |
| 六流程驱动窗口 busy | `order.update` **62.06%**、`wal.account` 41.04%、`wal.order` 33.73%、`order.insert` 31.16%、`account.settle` 20.19%、`account.freeze` 18.40% |
| CPU busy 窗口 | 单体平均 **482.46% core（60.31% × 8 逻辑核，4.82 核，1,447.4 core·s）**；整机平均 **554.98% core（69.37% × 8 逻辑核，5.55 核，1,664.9 core·s）**；整机 ≥90% 累计 20s（6.7%）、≥99% 累计 2s（0.7%）；单体峰值 663.91% core（83.0%） |
| WAL 落盘 | 454 文件 / **35.134 GB** / 300.758s = **116.80 MB/s（111.39 MiB/s，1.496M 记录/s）**；390.38 B/单、5 条记录/单 |
| 队列 | 仅 `order-submit-wal-aeron` 满 80/150 次（入口按 300k/s 名义速率压入的正常背压）；`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`account-slot-1-aeron`、`order-update-slot-1-aeron` 等全部 **0 次满**；writer pending 峰值 **15.09×**（123,616 条 @131.7s，软容量 8192） |
| GC | 驱动窗口内暂停 1,381 次 / 8,334.4ms（2.77%）；Young 807 次均 8.77ms / 最大 21.57ms；Full GC **0** |
| 正确性 | `wal-errors=0`；`wal.order` 180,000,008 条、`wal.account` 270,000,028 条均 `decoded=consumed=distributed=persisted` 闭环；无 OOM；单体日志 0 条 WARN/ERROR |
| 瓶颈结论 | 目标全程稳定达成：20s 累计 290k/s、30.1s 达 299,201/s、90.3s 达 300,037/s，此后维持约 300k/s 节拍；无开局积压/追赶段。最热单线程为 **`account-slot-1`（驱动窗口 busy 80.09%）**，源于 maker 种子账户全部为奇数路由到 Account Slot 1，`account.settle` 3:1、account WAL 记录量 2.0 倍；WAL 稳态带宽 116.80 MB/s 相对 300k/s 名义需求 117.11 MB/s 达 99.7%（余量约 0.3%），是继续提升吞吐的结构性限制；CPU 未持续饱和，六流程纯计算余量 1.61×–5.42× |

核心要点：

- 90,000,000 单全部受理、0 拒绝、0 失败批次、7,200/7,200 批完成，`achieved_rate=299,244/s`，batch HTTP P90 701.86ms、P99 1,613.20ms。
- 累计受理速率 10s 为 229,801/s、20s 为 290,015/s、30.1s 达 299,201/s、90.3s 达 300,037/s，此后稳定在约 300k/s（10s 分段速率 270k–330k/s），全程 0 拒绝。
- WAL 消费者显式等待很低：`wal.account` 4.092s（3.3%，其中 `ring_publish.wait` 0s、`offer.wait` 4.092s / 1,928 次），`wal.order` 3.257s；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending 除 131.7s 瞬时 15.09× 外全程低位（均值 0.61–1.19×）。
- 六流程纯计算余量充足：`wal.account` 扣除等待后纯处理 0.442µs/条（755k 单/s，余量 2.51×）；`order.update` handler-only 2.549µs/单（余量 2.62×）；`wal.order` 0.546µs/条（余量 3.05×）；`order.insert` handler-only 1.291µs（余量 5.16×）；`account.freeze` 1.230µs（5.42×）；`account.settle` 0.675µs（4.94×）。
- 最热单线程 `account-slot-1`（驱动窗口 busy **80.09%**）：maker 种子账户 userId 73/79/85/91 均为奇数，全部路由 Account Slot 1，形成 `account.settle` 3:1（slot1 135.0M vs slot0 45.0M）、account WAL 记录 180.0M vs 90.0M（2.0 倍，文件 `account\1` 13.50 GB vs `account\0` 6.57 GB）。

## 2. 前提与环境

### 2.1 压测接口与模拟并发模型

- **压测入口**：Gateway 本地压测接口 `POST http://127.0.0.1:9105/batchTest`（`gateway.batch-test.enabled=true`，`gateway.batch-test.port=9105`，线程池 48：`gateway.batch-test.threads=48`）。接口默认关闭、仅绑定 127.0.0.1；方法内部以 `for` 循环直接调用 Gateway 正式路径 `GatewayOrderHandler.submit(...)`，绕过 TCP/SBE 编解码与 Gateway 限流（不增加 `gateway_requests_total`）。异步受理模式下返回的 `accepted` 表示成功写入 Order WAL 队列（3000），`trades=0`；HTTP 响应只统计 Gateway→Aeron 入队失败（如 `QUEUE_FULL`），下游余额/撮合拒绝不在该响应中统计。
- **并发请求方式**：压测驱动 `BatchTestLoadMain`（独立 driver JVM，`-Xms64m -Xmx512m -XX:+UseG1GC -XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=64m`）先通过 Admin（8081）创建 24 个用户并充值、为 4 个角色各挂一笔大额 maker 种子单形成对手盘，然后启动 **24 个并发 HTTP 用户请求**，每个用户持续以 `POST /batchTest` 提交批次：
  - 每用户速率 12,500 单/s，`batch_size=12,500`（每批 12,500 单，每用户 1 批/s），每用户 300 批 = 3,750,000 单；
  - 24 用户合计 300,000 单/s，总批次 7,200，总目标 90,000,000 单；
  - 分布：BTC-USDT / ETH-USDT 各 50%，两个交易对内 BUY / SELL 各 50%，共 4 种角色 × 每角色 6 用户；
  - 订单参数：`quantity=1`；taker 价格 BTC_BUY 101 / BTC_SELL 99 / ETH_BUY 21 / ETH_SELL 19；maker 种子单价格 BTC_BUY 99 / BTC_SELL 101 / ETH_BUY 19 / ETH_SELL 21；
  - 本次 maker 种子用户 userId=73 / 79 / 85 / 91（均为奇数，全部路由到 Account Slot 1）；四角色受理各 22,500,000 单（各 74,811/s）。

### 2.2 运行方式、参数与独立目录

- **运行形态**：单体 1 JVM `exchange-monolith`（内嵌 WAL、History、Account、Order、Gateway、Shadow、MarketData，以及 Admin 8081 / Monitor 8082）；**2 Order Slot + 2 Account Slot**；无 Trace。构建时间 2026-12-21 22:42:19（`mvn -B -ntp package -DskipTests`，工作树 HEAD `969f804` + 当前未提交改动）。
- **独立非桌面文件夹（避开扫描影响）**：本次压测在**独立非桌面文件夹 `<home>/mf-bench`**（本机 `C:\Users\ljf\mf-bench`）内执行：将同一构建产物的 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`、`target/classes`、`target/dist/lib` 与 `config/`、`scripts/` 复制到该目录，以 `<home>/mf-bench` 为工作目录运行，`logs/`、`data/` 也落在该目录；压测结束后将原始日志、JSON 与 CPU CSV 复制回仓库 `logs/`。原因是仓库位于桌面且受 TortoiseGit（`TGitCache`）与 Explorer 监控，压测写 `logs/`/`data/` 会触发其持续扫描并额外占用约 2–3 核，污染 CPU 与耗时测量；在独立非桌面目录运行期间 `TGitCache` CPU 增量 **0s**、`explorer` 增量 **3.4s/301s（≈0.01 核）**，确认无该扫描干扰。目录仍位于同一 C: NVMe 卷，JDK、主机、配置与构建产物完全一致。
- **JVM 参数**：`--add-opens`（jdk.internal.misc / sun.nio.ch / java.lang / java.util.zip）、`-Xms64m -Xmx3072m -Xss512k -XX:MaxMetaspaceSize=256m`、`-XX:+UseG1GC`、C2 JIT（`-XX:CICompilerCount=2 -XX:ReservedCodeCacheSize=256m`）、`-Xlog:gc*` 写 GC 日志、`-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=logs`。
- **关闭 QuestDB 历史写入的参数**：
  - `-Dloadtest.mainchain.enabled=true`：压测模式开关，history 服务仍消费排空 `order-slot-N-history-aeron`（委托历史）与 `order-slot-N-trade-aeron`（撮合成交历史）两条 Aeron 队列，但**跳过 QuestDB `order_history` 与 `mf_trade` 的 insert**；
  - `-Dhistory.enabled=false`：关闭被拒委托/资金流水等通用历史事件出口；
  - `-Dexchange.kafka.enabled=false`：压测期间关闭 Kafka 相关链路。
- **Gateway/压测参数**：`-Dgateway.worker-threads=4`、`-Dgateway.batch-test.enabled=true`、`-Dgateway.batch-test.port=9105`、`-Dgateway.batch-test.threads=48`。
- **WAL 参数**（`config/wal.properties`）：
  - `wal.commit-interval-ms=30`、`wal.force-batch-records=8192`（启动日志确认 `commitIntervalMs=30 forceBatchRecords=8192`，队列监控 writer-pending 软容量 = 8192）；
  - `wal.messages-per-file=1000000`、`wal.ring-capacity=1024`、`wal.batch-records=1000`、`wal.batch-max-wait-ms=1`、`wal.order-batch-max-wait-ms=50`；
  - 水位：`wal.freeze-ack-watermark=25000`、`wal.freeze-watermark=40000`、`wal.settle-watermark=25000`（启动日志确认 `freezeAckWatermark=25000 freezeWatermark=40000 settleWatermark=25000`；WAL 入口按 10,000 条粒度占位，由 `FBRC`/`SBRC`/`FARC` 批次控制记录按消费条数回补水位）；`aeron.ipc.term.buffer.length=8m`、`wal.dir=./data/wal`；WAL 文件布局保持 4 个独立文件 / 4 条 writer 线程（`order/<slot>`、`account/<slot>`，各 Slot 一个 `MessageWalWriter`）；
  - 其余业务配置：`aeron.dir=./data/aeron`，`aeron.channel=aeron:ipc`，`aeron.dir-delete-on-start=true`。
- **采集方式**：
  - 队列：每 2s 调用 Admin `GET /api/admin/queues`，共 **150 次**有效采样（`-QueueGuard` 仅记录、不中止压测）；
  - CPU：`scripts/monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 每 2s 记录整机系统与单体进程的 `cpu_core_pct`（核当量 %）、`cpu_total_pct`（占 8 逻辑核 %）、`working_set_mb`，仅采集 CPU、不执行 jstack；
  - 驱动日志、六流程埋点 JSON（`/flow-stats`、`/order-wal-stats`、`/account-wal-stats`）、`/order-lanes`、GC 日志由压测脚本自动保存，原始数据位于 `logs/`（见第 8 节）。

### 2.3 宿主机与磁盘前提

| 项目 | 前提数据 |
| --- | --- |
| CPU | Intel i7-8550U，4 物理核 / 8 逻辑核，15W |
| 内存 | 8 GB |
| 操作系统 | Windows 10（64 位） |
| JDK | Oracle JDK 21.0.9 |
| 压测盘 | HFS256GD9TNG-62A0A NVMe SSD，容量约 238.5 GiB，物理扇区 4096 B / 逻辑扇区 512 B |
| 卷 | C: NTFS（分配单元 4096 B）；WAL 与系统/压测驱动同卷 |
| 压测前磁盘余留 | 运行前 `data/wal`、`data/aeron/publications` 已清空（空白基线冷启动），C: 剩余约 **83.81 GB（78.05 GiB）** |
| 压测后磁盘余留（清理前） | 本次写入 454 个 WAL 文件 / **35.134 GB（32.721 GiB）**，C: 剩余约 **47.81 GB（44.53 GiB）**（高于 SSD 持续写退化阈值约 30 GiB）；压测完成后已清理本次生成的 WAL/Aeron 测试数据 |
| 其他常驻 | MySQL80 服务（3306，Admin 使用）；QuestDB 常驻（端口 9000/8812/9003/9009，不参与压测链路，历史写入已关闭，压测期间实测约 0.01 核） |
| 数据基线 | 从空白 WAL/Order/Shadow/Aeron publications 状态冷启动；Admin 就绪后监控页面规则本次为无桌面自动化场景显式跳过（`-SkipOpenMonitor`） |

## 3. 压测结果数据

### 3.1 驱动结论指标

| 指标 | 数值 |
| --- | ---: |
| target / requested / accepted | 90,000,000 / 90,000,000 / **90,000,000** |
| success_ratio | **1.0000** |
| verdict | **PASS**（`status=OK`） |
| achieved_rate | **299,244/s** |
| rejected / failed_batches | **0 / 0** |
| batches | **7,200 / 7,200** |
| elapsed_s | **300.758** |

### 3.2 batch HTTP 延迟

| 分位 | 延迟（ms） |
| --- | ---: |
| P50 | **503.37** |
| P90 | **701.86** |
| P99 | **1,613.20** |
| P99.9 | 2,801.91 |
| mean | 514.34 |
| max | 3,741.40 |

### 3.3 驱动进度采样（`LOADTEST_BATCH_PROGRESS`，响应受理口径）

| elapsed_s | accepted | achieved（累计平均）/s | batches | rejected |
| ---: | ---: | ---: | ---: | ---: |
| 10.0 | 2,300,000 | **229,801** | 184 | 0 |
| 20.0 | 5,812,500 | **290,015** | 465 | 0 |
| 30.1 | 9,000,000 | **299,201** | 720 | 0 |
| 40.1 | 12,000,000 | 299,059 | 960 | 0 |
| 60.3 | 18,025,000 | 299,144 | 1,442 | 0 |
| 90.3 | 27,100,000 | **300,037** | 2,168 | 0 |
| 120.4 | 36,137,500 | 300,124 | 2,891 | 0 |
| 150.5 | 45,150,000 | 299,995 | 3,612 | 0 |
| 180.6 | 54,187,500 | 300,120 | 4,335 | 0 |
| 210.6 | 63,275,000 | 300,476 | 5,062 | 0 |
| 240.6 | 72,300,000 | 300,448 | 5,784 | 0 |
| 270.7 | 81,000,000 | 299,214 | 6,480 | 0 |
| 300.8 | **90,000,000** | 299,250 | **7,200** | 0 |

- 进度特征：10s 后进入稳定节拍，20s 累计 290k/s、30.1s 达 299,201/s、90.3s 达 300,037/s；稳态 10s 分段速率在 270k–330k/s 之间（250–260s 附近一次 270k/s 小低谷，270–280s 以 330k/s 补回）；全程 0 拒绝、0 失败批次。

## 4. 六流程大模块埋点耗时

### 4.1 六流程总表（驱动窗口 300.800s）

| flow | threads | count | total_s | avg_us/条 | busy（服务窗口） | 驱动窗口 busy | capacity events/s | capacity 单/s | required@300k | 名义余量 | task_s | idle_s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`order.update`** | 2 | 90,000,004 | **373.382** | **4.149** | 59.76% | **62.06%** | 482,080 | 482,080 | 62.23% | **1.61×** | 359.192 | 251.220 |
| **`wal.account`** | 1 | 270,000,028 | **123.446** | **0.457** | 39.51% | **41.04%** | 2,187,187 | 729,062 | 41.15% | **2.43×** | — | 188.208 |
| `wal.order` | 1 | 180,000,008 | 101.457 | 0.564 | 32.47% | 33.73% | 1,774,144 | 887,072 | 33.82% | 2.96× | — | 209.815 |
| `order.insert` | 2 | 90,000,004 | 187.479 | 2.083 | 30.01% | 31.16% | 960,110 | 960,110 | 31.25% | 3.20× | 152.799 | 436.996 |
| `account.settle` | 2 | 180,000,000 | 121.493 | 0.675 | 19.44% | 20.19% | 2,963,144 | 1,481,572 | 20.25% | 4.94× | — | — |
| `account.freeze` | 2 | 90,000,004 | 110.716 | 1.230 | 17.72% | 18.40% | 1,625,780 | 1,625,780 | 18.45% | 5.42× | — | — |

- 六流程忙碌墙钟合计 **1,017.973s = 3.38 个线程当量**（占驱动窗口 300.800s）。
- 口径：`totalMs/avgUs` 为线程墙钟耗时（含阻塞/背压等待），不等于 CPU 时间；服务窗口 elapsed：order 312,403.5ms、account 312,476.2ms、wal.order 312,418.2ms、wal.account 312,422.0ms（含启动与排空）；`busy（服务窗口）`为接口原始 `busyPct`，驱动窗口 busy = `totalMs / (300.800s × threads)`；`capacityEventsPerSec = threads × 1e6 / avgUs`；每单事件数：`wal.order` 2、`wal.account` 3、`account.settle` 2，其余 1。

### 4.2 等待拆解与纯处理能力

| flow | 粗粒度 total_s | 显式等待项 | 等待_s | 等待占比 | 非等待_s | 非等待 avg_us/条 | 纯处理容量（单/s） | 300k 需忙 | 纯处理余量 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wal.account` | 123.446 | `ring_publish.wait` **0s（0 次）** + `offer.wait` 4.092s（1,928 次，均 2.122ms） | **4.092** | **3.3%** | 119.354 | **0.442** | **754,057**（1.973M 记录/s ÷3） | 39.79% | **2.51×** |
| `order.update` | 373.382 | handler 229.368；剩余 144.014s 为批次解码/出站 encode/offer 及下游背压等待（无子埋点，不细分） | 含在剩余 144.014s 内 | — | handler 229.368 | **2.549**（handler-only） | **784,621**（2 线程 handler-only） | 38.24% | **2.62×** |
| `wal.order` | 101.457 | `offer.wait` 2.063s（insert，986 次）+ 1.194s（update，504 次）；`ring_publish.wait` 0 | **3.257** | **3.2%** | 98.200 | **0.546** | **916,498**（1.833M 记录/s ÷2） | 32.73% | **3.05×** |
| `order.insert` | 187.479 | 无显式等待计数（task 152.799s） | — | — | handler 116.174 | **1.291**（newOrder） | **1,549,186**（handler-only） | 19.37% | **5.16×** |
| `account.freeze` | 110.716 | 含回执 offer 背压（无单独计数） | — | — | — | **1.230** | **1,625,780** | 18.45% | **5.42×** |
| `account.settle` | 121.493 | — | — | — | — | **0.675** | **1,481,572** | 20.25% | **4.94×** |

### 4.3 逐消息 handler 耗时

| flow | count | total_s | avg_us/条 | max_ms |
| --- | ---: | ---: | ---: | ---: |
| `order.insert.newOrder` | 90,000,004 | 116.174 | 1.291 | 39.52 |
| `order.update.freezeAck` | 90,000,004 | 229.368 | 2.549 | 303.96 |
| `order.update.cancel` | 0 | 0 | 0 | 0 |
| `account.freeze` | 90,000,004 | 110.716 | 1.230 | 34.42 |
| `account.settle` | 180,000,000 | 121.493 | 0.675 | 37.22 |
| `account.release` | 0 | 0 | 0 | 0 |
| `account.deposit` | 24 | 0.010 | 约 408.5 | 7.68 |

### 4.4 Order 固定线程与 lane

| 线程 | records | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `order-slot-0-insert` | 45,000,002 | 92.513 | 219.731 | 29.61% | 30.76% |
| `order-slot-0-update` | 45,000,002 | **184.707** | 127.613 | 59.12% | **61.41%** |
| `order-slot-1-insert` | 45,000,002 | 94.965 | 217.265 | 30.40% | 31.57% |
| `order-slot-1-update` | 45,000,002 | **188.675** | 123.607 | 60.39% | **62.73%** |

| lane | executions | records | total_s | avg_ms | max_ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| insert | 90,469 | 90,000,004 | 152.799 | 1.689 | 60.65 |
| update | 90,045 | 90,000,004 | **359.192** | 3.989 | **312.77** |

- 两个 Order Slot 记录数完全均衡（各 45,000,002 条）；update lane 最大单批 312.77ms（slot0 312.77ms / slot1 278.54ms），insert lane 最大单批 60.65ms。

### 4.5 Account 线程与 Slot 失衡

| 线程 | handled 命令数 | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `account-slot-0` | 90,000,012 | 139.731 | 172.529 | 44.72% | 46.46% |
| `account-slot-1` | **180,000,016** | **240.885** | 71.448 | 77.09% | **80.09%** |

| 流程 / Slot | count | total_s | avg_us/条 |
| --- | ---: | ---: | ---: |
| `account.freeze` slot0 | 45,000,000 | 55.350 | 1.230 |
| `account.freeze` slot1 | 45,000,004 | 55.366 | 1.230 |
| `account.settle` slot0 | 45,000,000 | 32.025 | 0.712 |
| `account.settle` slot1 | **135,000,000** | **89.467** | **0.663** |
| `account.deposit` slot0 / slot1 | 12 / 12 | 0.010 | 约 408.5 / 733.5 |
| `account.release` slot0 / slot1 | 0 / 0 | 0 | — |

- `account-slot-1` 是全部线程中驱动窗口 busy 最高的单线程（**80.09%**）。失衡原因：4 个 maker 种子账户（userId 73/79/85/91）均为奇数，全部路由到 Account Slot 1；被动方（maker）腿占全部订单量 50% 全部落 slot1，叠加 taker 自身腿形成命令量 180.0M vs 90.0M、`account.settle` 3:1、account WAL 记录量 180.0M vs 90.0M（2.0 倍）的分布。
- Account 线程 busy（139.731+240.885=380.616s）高于 `account.freeze`+`account.settle` handler 合计（110.716+121.493=232.209s），差额约 148.4s 为每入站批次 `FARC` 控制记录发送、`flushFundsFlow`、信封解码与轮询框架开销。

## 5. CPU busy 窗口采集

采样子集：`monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 在驱动窗口 300.741s（22:56:09.662 – 23:01:10.403）内取得 **150 个有效区间**（有效加权时长约 300.0s）。`avg_core_pct = Σ(cpu_core_pct × dt)/Σdt`（100% = 1 个逻辑核满载，8 逻辑核上限 = 800%）；`busy_core_s = Σ(cpu_core_pct/100 × dt)`。

### 5.1 驱动窗口 CPU 汇总

| 范围 | 有效采样 | 平均核当量%（占 8 逻辑核） | busy core·s | 占 8 核满载忙时 | p50 / p90 / p99 / max（占 8 核） |
| --- | ---: | ---: | ---: | ---: | --- |
| 单体 JVM `exchange-monolith` | 150 | **482.46%（60.31%，4.82 核）** | **1,447.4** | 180.9s（满 8 核等效） | 58.9% / 67.1% / **81.9%** / **83.0%**（峰值 **663.91%** core） |
| 整机系统 `_Total` | 150 | **554.98%（69.37%，5.55 核）** | **1,664.9** | 208.1s（满 8 核等效） | **65.9% / 88.0% / 95.9% / 100.0%** |

整机系统 CPU 时长分布：

| 阈值（占 8 逻辑核） | 累计时长 | 占驱动窗口 |
| --- | ---: | ---: |
| ≥70% | 84s | 28.0% |
| ≥80% | 48s | 16.0% |
| **≥90%** | **20s** | **6.7%** |
| ≥95% | 10s | 3.3% |
| **≥99%** | **2s** | **0.7%** |

- 单体进程达到核当量阈值时长：≥375% core（47% × 8 核）**300s（100.0%）**、≥450% core（56%）**256s（85.3%）**、≥525% core（66%）**36s（12.0%）**、≥600% core（75%）**10s（3.3%）**。
- 平均 CPU 分布：单体 **4.82 核** + 其余 **0.73 核**（压测驱动 JVM、OS、Admin/QueueGuard、CPU 采样与窗口监控等）= 整机 **5.55 核（69.37%）**；平均剩余 2.45 个逻辑核空闲，整机未长时间饱和。峰值时段单体最高 663.91% core（83.0% × 8 核）。
- 单体进程工作集峰值 **3,415 MB**；无 OOM。独立非桌面目录运行期间 `TGitCache` CPU 增量 0s、`explorer` 增量 3.4s/301s，未对 CPU 采样造成扫描干扰。

### 5.2 每 30s CPU 时序

| 窗口（驱动 elapsed） | 单体平均 core%（核当量） | 单体 busy core·s | 系统平均 core%（占 8 核） | 系统 busy core·s |
| --- | ---: | ---: | ---: | ---: |
| 0–30s | 570.1% | 171.0 | 652.0%（81.5%） | 195.6 |
| 30–60s | 468.5% | 140.6 | 521.1%（65.1%） | 156.4 |
| 60–90s | 453.8% | 136.1 | 500.7%（62.6%） | 150.1 |
| 90–120s | 480.1% | 144.0 | 534.8%（66.9%） | 160.4 |
| 120–150s | 477.8% | 143.3 | 528.0%（66.0%） | 158.4 |
| 150–180s | 472.5% | 141.8 | 539.4%（67.4%） | 161.8 |
| 180–210s | 467.4% | 140.3 | 525.1%（65.6%） | 157.6 |
| 210–240s | 464.1% | 139.2 | 519.7%（65.0%） | 155.8 |
| 240–270s | 475.8% | 142.7 | 617.0%（77.1%） | 185.1 |
| 270–300s | 494.6% | 148.4 | 612.1%（76.5%） | 183.6 |

- CPU 与吞吐阶段对应：0–30s 单体 570.1% 对应冷启动 JIT/堆增长；30–240s 单体稳定在 464%–480% core 左右，同时保持约 300k/s 累计节拍；240–300s 单体 476%–495%，整机回升到 612%–617%（其余进程约 1.2–1.4 核），均未达到 8 核满载。

### 5.3 CPU 预算口径说明

- 单体进程 CPU busy **1,447.4 core·s**；六流程粗粒度墙钟忙碌合计 **1,017.973 thread·s**；Account 两线程 busy 合计 380.616s 中超出 `account.freeze`/`account.settle` handler 计时的部分约 **148.4 thread·s**（不计入六流程 coarse）；其余单体线程（4 个 WAL writer、Aeron driver、Gateway batch HTTP/结果消费、Admin、History、MarketData、GC/JIT 等）约 **281 core·s**。
- 六流程墙钟 busy 为线程墙钟（含阻塞等待），与 OS 进程 CPU 时间口径不同，仅作量级参照。

## 6. WAL 落盘、队列与 GC

### 6.1 WAL 落盘吞吐

| 指标 | 数值 |
| --- | ---: |
| WAL 文件数 / 总字节 | **454 个 / 35,133,891,211 B（35.134 GB / 32.721 GiB）** |
| 驱动窗口平均写入带宽 | **116.80 MB/s（111.39 MiB/s）** |
| WAL 记录数（`wal.order` 180,000,008 + `wal.account` 270,000,028） | **450,000,036 条** |
| 记录写入速率 | **1,496,011 条/s** |
| 每单字节 / 记录数 | **390.38 B/单**、**5 条记录/单** |
| 300k/s 名义需求 | 1,500,000 记录/s、**117.11 MB/s（111.7 MiB/s）** |
| 实测 / 名义需求 | **99.7%（余量约 0.3%）** |

| WAL 目录 | 文件数 | 字节数 |
| --- | ---: | ---: |
| `order\0` | 91 | 7,531,953,218 B（7.532 GB） |
| `order\1` | 91 | 7,531,936,349 B（7.532 GB） |
| `account\0` | 91 | 6,570,000,684 B（6.570 GB） |
| `account\1` | 181 | 13,500,000,960 B（13.500 GB） |
| **合计** | **454** | **35,133,891,211 B（35.134 GB）** |

- 4 个并发写入线程模型：4 个 Slot（order-0/1、account-0/1）各 1 个 `MessageWalWriter`；每文件滚动 1,000,000 条；`writeBuffer` 64 KiB 合并 `channel.write`；`forceIfDue` 在待提交 ≥8,192 条（`wal.force-batch-records=8192`）或首条待提交等待 ≥30ms（`wal.commit-interval-ms=30`）时执行 `flush + channel.force(false)`。

### 6.2 WAL Slot writer 待提交记录（`writer-pending-records`，软容量 8192）

| 队列 | 平均 / 容量 | 峰值 / 容量 | 峰值记录数（时刻） | 首次 ≥10× | 首次 ≥100× |
| --- | ---: | ---: | ---: | ---: | ---: |
| `wal-account-slot-1-writer-pending-records` | **1.19×** | **15.09×** | **123,616 @131.7s** | 131.7s | — |
| `wal-account-slot-0-writer-pending-records` | 0.61× | 2.18× | 17,892 @139.9s | — | — |
| `wal-order-slot-0-writer-pending-records` | 0.63× | 2.81× | 23,000 @37.3s | — | — |
| `wal-order-slot-1-writer-pending-records` | 0.67× | 2.81× | 23,000 @297.5s | — | — |

- `wal-account-slot-1` pending 时序：60s 4.3× → 91s 0.7× → 119s 1.7× → 150s 0.4× → 210s 1.1× → 240s 1.1× → 271s 1.0× → 300s 3.2×；仅 131.7s 出现一次 15.09× 瞬时峰值，其余时间基本贴近容量。
- 其余三个 writer 全程 ≤2.81×；WAL writer 落盘持续跟上 300k/s 写入，无持续积压。

### 6.3 队列占用（150 次采样，每 2s 一次）

| 队列 | mean | max | max records | 满采样 | 首次满 / 末次满（elapsed） |
| --- | ---: | ---: | ---: | ---: | --- |
| `order-submit-wal-aeron` | 0.6495 | 1.0000 | 4,194,560 | **80/150** | 6.2s / 295.5s |
| `account-freeze-wal-aeron` | 0.2287 | 0.4540 | 1,799,616 | 0/150 | — |
| `account-settle-wal-aeron` | **0.0125** | **0.1424** | 543,104 | **0/150** | — |
| `account-funds-flow-aeron` | 0.0280 | 0.3181 | 1,197,952 | 0/150 | — |
| `account-slot-1-aeron` | 0.1460 | 0.3771 | 1,581,664 | **0/150** | — |
| `account-slot-0-aeron` | 0.0181 | 0.1353 | 556,928 | 0/150 | — |
| `order-update-slot-1-aeron` | 0.0542 | 0.2233 | 936,448 | 0/150 | — |
| `order-update-slot-0-aeron` | 0.0487 | 0.2507 | 962,304 | 0/150 | — |
| `order-insert-slot-0-aeron` | 0.0153 | 0.3193 | 1,225,632 | 0/150 | — |
| `order-insert-slot-1-aeron` | 0.0159 | 0.2492 | 1,039,552 | 0/150 | — |
| `order-freeze-ack-wal-aeron` | 0.0129 | 0.1421 | 596,000 | 0/150 | — |
| `order-result-0-aeron` | 0.0029 | 0.0578 | 221,184 | 0/150 | — |
| `order-result-1-aeron` | 0.0032 | 0.0385 | 147,456 | 0/150 | — |
| `order-slot-0-history-aeron` | 0.0012 | 0.0194 | 71,648 | 0/150 | — |
| `order-slot-0-trade-aeron` | 0.0012 | 0.0457 | 187,392 | 0/150 | — |
| `order-slot-1-history-aeron` | 0.0010 | 0.0360 | 143,296 | 0/150 | — |
| `order-slot-1-trade-aeron` | 0.0007 | 0.0307 | 124,928 | 0/150 | — |
| `wal-account-slot-1-ring` | **0.0061** | **0.1387** | **142** | **0/150** | — |
| `wal-account-slot-0-ring` | 0.0013 | 0.0205 | 21 | 0/150 | — |
| `wal-order-slot-0-ring` | 0.0013 | 0.0244 | 25 | 0/150 | — |
| `wal-order-slot-1-ring` | 0.0015 | 0.0225 | 23 | 0/150 | — |
| `gateway-batch-http-active` | 0.2269 | 0.5000 | 24 | 0/150 | — |

- 新增/其他队列：`marketdata-tick-aeron` 在驱动 2s 采样中最大 128 条（管理员 2s 采样均为 0，未进入均/峰值表）；驱动端 `/queues` 采样记录 `wal-freeze-watermark-records` max=40,000、`wal-freeze-ack-watermark-records` max=25,000、`wal-settle-watermark-records` max=25,000（均未越过初值）；水位计数在管理员接口中 capacity=0，被 QueueGuard 过滤。
- `gateway-batch-http-active` 为 48 线程池，最大 24 个并发 `/batchTest` 请求（24 个压测用户）。
- 队列结论：仅入口队列 `order-submit-wal-aeron` 出现满载（80/150 次），对应 Gateway 以 300k/s 名义速率持续压入 Order Submit WAL 的正常入口背压；WAL Slot ring（4 条）、`account-settle-wal-aeron`、`order-update-slot-1-aeron`、`account-slot-1-aeron` 等下游队列均未满，`account-settle-wal-aeron` 平均占用仅 1.25%、峰值 14.24%。

### 6.4 WAL consumer 计数与子阶段

**`wal.order`（1 线程，驱动窗口 busy 33.73%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（newOrder 90,000,004 + freezeAck 90,000,004 + cancel 0） | **180,000,008** |
| 粗粒度 total / avg / idle | **101.457s / 0.564µs/条 / 209.815s** |
| `loop.poll.freeze-ack` / `poll.submit` / `flush-due` | 46.746s / 54.059s / 0.300s |
| `loop.busy` 最大值 | 78.39ms |
| insert `ingress.total` / `flush.total` | 24.080s / 0.268µs；19.479s（90,469 批） |
| insert `flush.encode` / `flush.offer`（含 `offer.wait`） | 11.504s；5.988s（2.063s / 986 次） |
| update `ingress.total` / `flush.total` | 24.287s / 0.270µs；12.141s（90,045 批） |
| update `flush.encode` / `flush.offer`（含 `offer.wait`） | 6.482s；3.503s（1.194s / 504 次） |
| `ring_publish.wait` insert / update | 0 / 0 |
| 轮询轮次 / submit 水位跳过轮次 | 865,266 / 586,199（67.75%） |
| `freezeAckPollSkippedRounds` / `submitSettlePollSkippedRounds` | 13,230 / 14,026 |
| 零分片轮次 | 108,201 |
| `decoded=consumed=distributed=persisted` / `errors` | **180,000,008 / 0** |
| FARC 批次记录 / 回补记录数 | 282,925 条 / 270,000,028 条（`freezeAckBatchRecords` / `freezeAckBatchRestoredRecords`） |
| 快照水位 | freeze 40,000 / freezeAck 25,000 / settle 25,000 |

**`wal.account`（1 线程，驱动窗口 busy 41.04%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（freeze 90,000,004 + settle 180,000,000 + release 0 + deposit 24） | **270,000,028** |
| 粗粒度 total / avg / idle | **123.446s / 0.457µs/条 / 188.208s** |
| `loop.poll.settle` / `poll.freeze` / `flush-due` | 80.890s / 39.008s / 3.061s |
| 轮询轮次 / 批次 / 平均批大小 | 162,007 / 282,925 / 954.3 条/批 |
| `ingress` | 37.060s / 0.137µs/条 |
| `flush.total` | 36.066s / 127.5µs/批（0.134µs/条） |
| ├ `flush.ring_publish`（含 `ring_publish.wait`） | 2.048s；`wait` **0s / 0 次** |
| ├ `flush.envelope_encode` | 22.259s / 78.67µs/批 |
| ├ `flush.offer`（含 `offer.wait`） | 11.400s；`offer.wait` 4.092s / 1,928 次，均 2.122ms |
| └ `flush.assign` | 0.035s |
| `freezePollSkippedRounds` | 97,519 / 162,007（60.19%） |
| `settlePollSkippedRounds` | 0 |
| `batch.decode` / `message.dispatch` | 14.416s（270,539 次）/ 103.067s（451,053 次） |
| SBRC 批次记录 / 回补记录数 | 90,045 条 / 90,000,004 条（`settleBatchRecords` / `settleBatchRestoredRecords`） |
| FBRC 批次记录 / 回补记录数 | 90,469 条 / 90,000,004 条（`freezeBatchRecords` / `freezeBatchRestoredRecords`） |
| `zeroFragmentRounds` | 98,078 |
| `decoded=consumed=distributed=persisted` / `errors` | **270,000,028 / 0** |

- 水位跳过轮次（`submitPollSkippedRounds` 67.75%、`freezePollSkippedRounds` 60.19%）是水位/批次控制逻辑的主动限流：在途配额满时跳过本轮 poll、由 `FBRC`/`SBRC`/`FARC` 批次控制记录按 `consumedCount` 批量回补；`settlePollSkippedRounds=0`（settle 入口不受门控）；队列与 writer pending 保持低位、吞吐全程 300k/s，属于有效流控而非饥饿。

### 6.5 GC 与内存

| 指标 | 数值 |
| --- | ---: |
| GC / 堆 | G1GC，`-Xmx3072m` |
| 驱动窗口内暂停总次数 / 总耗时 | **1,381 次 / 8,334.4 ms（占驱动窗口 2.77%）** |
| Young GC | 807 次，7,076.9 ms，均 **8.77 ms**，最大 21.57 ms |
| Remark | 287 次，1,203.8 ms，均 4.20 ms，最大 9.54 ms |
| Cleanup | 287 次，53.6 ms，均 0.19 ms，最大 0.88 ms |
| Full GC | **0 次** |
| GC 后存活堆（30s 桶最大） | 0–30s 205M、30–60s 702M、60–90s 822M、90–120s 828M、120–150s 833M、150–180s **1,263M（全程最大）**、180–210s 1,199M、210–240s 1,219M、240–270s 1,185M、270–300s 1,196M |
| 单体进程工作集最大 | 3,415 MB |

## 7. 瓶颈结论与优化建议

### 7.1 瓶颈结论

1. **压测目标达成**：90,000,000 单全部受理（100%）、0 拒绝、0 失败批次、7,200/7,200 批；`achieved_rate=299,244/s`（elapsed 300.758s），batch HTTP P50/P90/P99 = 503.37 / 701.86 / 1,613.20ms。
2. **稳态吞吐稳定在 300k/s 节拍**：20s 累计 290k/s、30.1s 达 299,201/s、90.3s 达 300,037/s；10s 分段速率 270k–330k/s，无开局积压与追赶段。
3. **WAL 侧阻塞与积压保持低位**：`wal.account` 显式等待 4.092s（3.3%，`ring_publish.wait` 0 次、`offer.wait` 1,928 次），`wal.order` 显式等待 3.257s；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending 除 131.7s 一次 15.09× 瞬时峰值（123,616 条）外，均值 0.61–1.19×、峰值 2.18–2.81×。
4. **最热单线程为 `account-slot-1`（80.09% 驱动窗口 busy）**：逐命令 handler 已很快（freeze 1.230µs、settle 0.675µs），但每入站批次的 FARC 控制记录、`flushFundsFlow`、信封解码等线程级开销约 148.4s 不计入 handler 计时；同时 maker 种子账户全部为奇数路由到 Slot 1，形成 `account.settle` 3:1 与 account WAL 记录量 2.0 倍。
5. **CPU 未持续饱和**：单体平均 4.82 核（60.31% × 8），峰值 663.91% core（83.0%）；整机平均 5.55 核（69.37% × 8），≥90% 累计 20s（6.7%）、≥99% 累计 2s（0.7%）；其余进程平均 0.73 核（压测驱动/OS/Admin/监控，独立非桌面目录运行无桌面扫描干扰）。
6. **六流程纯计算余量充足**：`order.update` 最低 coarse 余量 1.61×（handler-only 2.62×）；`wal.account` 纯处理 0.442µs/条（余量 2.51×）；`wal.order` 0.546µs/条（3.05×）；`order.insert` handler-only 1.291µs（5.16×）；`account.freeze` 1.230µs（5.42×）；`account.settle` 0.675µs（4.94×）。
7. **WAL 带宽是继续提升吞吐的结构性限制**：实测 116.80 MB/s vs 名义 117.11 MB/s（99.7%），每单 390.38 B、5 条记录；写 454 文件 / 35.134 GB，C: 压测后（清理前）剩余 47.81 GB（44.53 GiB），高于约 30 GiB 的 SSD 持续写退化阈值。
8. **GC 与内存**：暂停 1,381 次 / 8,334.4ms（2.77%），Young 均 8.77ms / 最大 21.57ms，Full GC 0；GC 后存活堆峰值 1,263MB，进程工作集峰值 3,415MB。

### 7.2 配置与优化建议

1. **保持当前配置**：`wal.force-batch-records=8192` + `wal.commit-interval-ms=30` 已稳定支撑 300k/s × 300s；如需更高吞吐，先评估 `16384 条 / 60ms`（单次 force 延迟约 30–60ms、故障未落盘窗口更大）。
2. **Account Slot 均衡（高优先级）**：把 4 个 maker 种子账户按 userId 奇偶/负载均衡分布到 2 个 Account Slot；均衡后每槽约 1.5 条 account WAL 记录/单（约 135M 条），可显著降低 `account-slot-1` 的 80.09% 单线程 busy 与 account WAL 写量。
3. **降低 Account 线程级开销**：关注每批次 FARC 控制记录 + `flushFundsFlow` + 信封解码开销（Account 线程 busy 380.6s 中约 148.4s 不在 handler 计时内）；可评估多批次合并回补 FARC、减少每批 offer 次数。
4. **WAL 结构性降带宽**：批次化 WAL 记录或压缩 payload，降低 5 条记录/单与每条固定 28 B 头部开销（140 B/单，约占 36%），为 300k/s 以上留出带宽余量；WAL 应与系统盘分离、保持 ≥100 GiB 或 ≥40% 剩余空间。
5. **压测环境要求**：压测应在**独立非桌面文件夹 `<home>/mf-bench`**（例如 `C:\Users\ljf\mf-bench`）运行，避开桌面仓库目录被 TortoiseGit（`TGitCache`）/Explorer 扫描造成的额外 CPU 占用（约 2–3 核）；或将桌面监控/扫描进程排除。运行前清理旧业务数据与 Aeron publications，冷启动基线一致。
6. **持续观测项**：`writer-pending-records`（容量 8192，是否持续 >10×）、`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`order-submit-wal-aeron`、三个水位计数（`wal-freeze-watermark-records` / `wal-freeze-ack-watermark-records` / `wal-settle-watermark-records`）、六流程驱动窗口 busy 与 skip 轮次、整机/单体 CPU 窗口忙时与 GC 暂停占比。

