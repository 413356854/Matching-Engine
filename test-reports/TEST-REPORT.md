# 500k/s × 300s 主链压测报告

driver 窗口 300.798s；driver elapsed 300.508s

## 1. 结论摘要

| 指标 | 结论数据 |
| --- | --- |
| 压测目标 | 500,000 单/s × 300s（5min） = 150,000,000 单 |
| 压测结果 | **PASS**（`LOADTEST_BATCH_DONE status=OK`，`success_ratio=1.0000`） |
| 受理 / 拒绝 / 失败批次 | **150,000,000 / 0 / 0（受理率 100.00%）** |
| 批次数 | **12,000 / 12,000** |
| 驱动 elapsed | **300.508s** |
| achieved_rate | **499,155/s**（150,000,000 ÷ 300.508s） |
| batch HTTP 延迟 | P50 **594.81ms** / P90 **949.84ms** / P99 **1,709.36ms** / P99.9 3,949.66ms；mean 621.73ms / max 5,504.84ms |
| 六流程驱动窗口 busy | `order.update` **72.80%**、`wal.account` **63.56%**、`wal.order` 61.51%、`order.insert` 36.20%、`account.settle` 15.19%、`account.freeze` 11.40% |
| CPU busy 窗口 | 单体平均 **555.87% core（69.48% × 8 逻辑核，5.559 核，1,667.17 core·s，11.114 µs·core/单）**；整机平均 **630.27% core（78.78% × 8 逻辑核，6.303 核，1,890.32 core·s）**；整机 ≥90% 累计 35.9s（12.0%）、≥99% 累计 0s（0.0%）；单体峰值 724.71% core（90.59%） |
| WAL 落盘 | 841 文件 / **40.6575 GB** / 300.798s = **135.17 MB/s（128.90 MiB/s，2.493M 记录/s）**；271.05 B/单、5 条记录/单 |
| 队列 | 仅 `order-submit-wal-aeron` 满 91/151 次（入口 500k/s 名义速率压入的正常背压）；4 条 WAL Slot ring、`account-settle-wal-aeron` 及下游队列全部 **0 次满**；writer pending 峰值 **5.08×**（41,594 条 @149.8s，软容量 8192），无 ≥10×；`wal-errors=0` |
| GC | 驱动窗口内暂停 534 次 / **4,970.23ms（1.652%）**；Young 528 次均 **9.34ms** / 最大 15.09ms；Remark 3 次 / Cleanup 3 次；Full GC **0**；Evacuation Failure **0**；堆 after_max **180 MB**；进程工作集峰值 2,271.9 MB |
| JFR 分配采样 | 每单分配 **1.025 KB**（153.79 GB / 150M 单；服务端 excl-bench 125.86 GB / 839.1 B·单）；GC 每单回收约 1.04 KB；类 `byte[]` 30.81%、栈顶 `orderFragmentHandler:1777` 14.70%、`OrderRecord` 12.07% |
| 正确性 | `wal-errors=0`；`wal.order` 300,000,008 条、`wal.account` 450,000,044 条均 `decoded=consumed=distributed=persisted` 闭环；无 OOM；单体日志无业务 WARN/ERROR |
| 瓶颈结论 | 目标全程稳定达成：10s 累计 300,466/s、20s 386,241/s、30s 433,077/s、60s 487,105/s、80.2s 达 499,486/s，此后维持约 499k/s 节拍；最热单线程为 `order-slot-1-update`（驱动窗口 busy **72.86%**）与 `order-slot-0-update`（72.74%）；最热流程为 `order.update`（coarse 余量 **1.37×**、handler-only 余量 **1.95×**）；`account-slot-1` busy 64.39%（maker 全奇数导致 settle 3:1），非首要瓶颈；CPU 未持续饱和，WAL 135.17 MB/s 与 300s 名义需求一致，分配以 `byte[]`（30.81%）与 `OrderRecord` 等对象为主，GC 停顿占比 1.652% |

核心要点：

- 150,000,000 单全部受理、0 拒绝、0 失败批次、12,000/12,000 批完成，`achieved_rate=499,155/s`，batch HTTP P90 949.84ms、P99 1,709.36ms、mean 621.73ms。
- 累计受理速率 10s 为 300,466/s、20s 为 386,241/s、30s 为 433,077/s、60s 为 487,105/s、70.2s 为 497,480/s、80.2s 达 499,486/s，此后稳定在约 499k/s，全程 0 拒绝；前 60~80s 含 JIT/类加载冷启动爬坡，无持续积压/追赶段。
- WAL 消费者显式等待较低：`wal.account` `offer.wait` 6.281s（3.29%，2,774 次，均 2.264ms；`ring_publish.wait` 0s/0 次），`wal.order` `offer.wait` 4.902s（insert 3.242s/1,504 次 + update 1.660s/697 次）；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending（Admin 2s 采样）均值 0.70–1.07×、峰值 5.08×（41,594 @149.8s），无 ≥10×；驱动直采 `/queues` 的 writer pending 峰值 1.08–3.17×，同样无 ≥10×。
- 六流程纯计算余量：`wal.account` 扣除等待后纯处理 0.411µs/条（811,235 单/s，余量 1.62×）；`order.update` handler-only 2.055µs/单（973,236 单/s，余量 1.95×；coarse 余量 1.37×）；`wal.order` 0.600µs/条（832,743 单/s，1.67×）；`order.insert` handler-only 0.918µs（2,178,649 单/s，4.36×）；`account.freeze` 0.457µs（4,376,368 单/s，8.75×）；`account.settle` 0.305µs（3,278,689 单/s，6.56×）。
- 最热单线程为 `order-slot-1-update`（驱动窗口 busy **72.86%**；slot0 72.74%）；`account-slot-1` 驱动窗口 busy 64.39%、slot0 35.78%。maker 种子账户 userId **1221 / 1231 / 1241 / 1251** 均为奇数，全部路由 Account Slot 1，形成 `account.settle` 3:1（slot1 225.0M vs slot0 75.0M）、account WAL 记录/字节约 2.0/2.08 倍（`account/1` 15.317 GB vs `account/0` 7.360 GB）。
- JFR 分配采样（`ObjectAllocationSample` 300/s + 栈）：95,750 样本 / 153.79 GB / 约 308.2s（约 0.499 GB/s），每单分配 **1.025 KB**（服务端 excl-bench 125.86 GB / 839.1 B·单），GC 日志每单回收约 **1.04 KB**（约 155.95 GB，GC/JFR≈1.014）；最大类 `byte[]` 30.81%，最大栈顶 `orderFragmentHandler:1777` 14.70%，`OrderRecord` 12.07%。
- 单体进程工作集峰值 2,271.9 MB；无 OOM；GC 后存活堆最高 180 MB；末尾 Young 后 Old 54 regions、Humongous 2 regions（OrderIndex 去墓碑后无大数组常驻），G1 在 300s 长跑下 Eden 扩至约 145 regions；Full GC 0、Evacuation Failure 0。

## 2. 前提与环境

### 2.1 压测接口与模拟并发模型

- **压测入口**：Gateway 本地压测接口 `POST http://127.0.0.1:9105/batchTest`（`gateway.batch-test.enabled=true`，`gateway.batch-test.port=9105`，线程池 80：`gateway.batch-test.threads=80`）。接口默认关闭、仅绑定 127.0.0.1；方法内部以 `for` 循环直接调用 Gateway 正式路径 `GatewayOrderHandler.submit(...)`，绕过 TCP/SBE 编解码与 Gateway 限流（不增加 `gateway_requests_total`）。异步受理模式下返回的 `accepted` 表示成功写入 Order WAL 队列（3000），`trades=0`；HTTP 响应只统计 Gateway→Aeron 入队失败（如 `QUEUE_FULL`），下游余额/撮合拒绝不在该响应中统计。
- **并发请求方式**：压测驱动 `BatchTestLoadMain`（独立 driver JVM，`-Xms64m -Xmx512m -XX:+UseG1GC -XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=64m`）先通过 Admin（8081）创建 40 个用户并充值、为 4 个角色各挂一笔大额 maker 种子单形成对手盘，然后启动 **40 个并发 HTTP 用户请求**，每个用户持续以 `POST /batchTest` 提交批次：
  - 每用户速率 12,500 单/s，`batch_size=12,500`（每批 12,500 单，每用户 1 批/s），每用户 300 批 = 3,750,000 单；
  - 40 用户合计 500,000 单/s，总批次 12,000，总目标 150,000,000 单；
  - 分布：BTC-USDT / ETH-USDT 各 50%，两个交易对内 BUY / SELL 各 50%，共 4 种角色 × 每角色 10 用户；
  - 订单参数：`quantity=1`；taker 价格 BTC_BUY 101 / BTC_SELL 99 / ETH_BUY 21 / ETH_SELL 19；maker 种子单价格 BTC_BUY 99 / BTC_SELL 101 / ETH_BUY 19 / ETH_SELL 21；
  - maker 种子用户 userId=**1221 / 1231 / 1241 / 1251**（均为奇数，全部路由到 Account Slot 1）；四角色受理各 37,500,000 单（各 124,789/s）；压测用户范围 **1221~1260**。

### 2.2 运行方式、参数与独立目录

- **运行形态**：单体 1 JVM `exchange-monolith`（内嵌 WAL、History、Account、Order、Gateway、Shadow、MarketData，以及 Admin 8081 / Monitor 8082）；**2 Order Slot + 2 Account Slot**；无 Trace、无业务埋点。构建命令（`mvn -B -ntp clean package -DskipTests`），产物 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`，SHA-256 `7170a99d2dd969259b5bce063c9244ef12e0b265957196ac55c6c56e80778138`（66,394,432 B）；全非 admin 测试 161 容器 / 585 测试 0 失败。
- **独立非桌面文件夹（避开扫描影响）**：压测在独立非桌面文件夹 `<home>/mf-bench`（本机 `C:\Users\ljf\mf-bench`）执行，将同一构建产物的 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`、`target/classes`、`target/dist/lib` 与 `config/`、`scripts/` 放在该目录，以该目录为工作目录运行，`logs/`、`data/` 也落在该目录。仓库位于桌面且受 TortoiseGit（`TGitCache`）与 Explorer 监控，压测写 `logs/`、`data/` 会触发其持续扫描并额外占用约 2~3 核；独立目录运行期间 `TGitCache` CPU 增量 0s、`explorer` 增量约 2.3s/300s（≈0.008 核），无桌面扫描干扰。目录仍位于同一 C: NVMe 卷，JDK、主机、配置与构建产物完全一致。
- **JVM 参数**：`--add-opens`（jdk.internal.misc / sun.nio.ch / java.lang / java.util.zip）、`-Xms64m -Xmx3072m -Xss512k -XX:MaxMetaspaceSize=256m`、`-XX:+UseG1GC`、C2 JIT（`-XX:CICompilerCount=2 -XX:ReservedCodeCacheSize=256m`）、`-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints`、`-Xlog:gc*` 写 GC 日志、`-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=logs`。
- **关闭 QuestDB 历史写入的参数**：
  - `-Dloadtest.mainchain.enabled=true`：压测模式开关，history 服务仍消费排空 `order-slot-N-history-aeron`（委托历史）与 `order-slot-N-trade-aeron`（撮合成交历史）两条 Aeron 队列，但跳过 QuestDB `order_history` 与 `mf_trade` 的 insert；
  - `-Dhistory.enabled=false`：关闭被拒委托/资金流水等通用历史事件出口；
  - `-Dexchange.kafka.enabled=false`：压测期间关闭 Kafka 相关链路。
- **Gateway/压测参数**：`-Dgateway.worker-threads=4`、`-Dgateway.batch-test.enabled=true`、`-Dgateway.batch-test.port=9105`、`-Dgateway.batch-test.threads=80`。
- **WAL 参数**（`config/wal.properties`，启动日志确认）：
  - `wal.commit-interval-ms=30`、`wal.force-batch-records=8192`（启动日志 `commitIntervalMs=30 forceBatchRecords=8192`，队列监控 writer-pending 软容量 = 8192）；
  - `wal.batch-records-per-file=1000`、`wal.ring-capacity=1024`、`wal.batch-records=1000`、`wal.batch-max-wait-ms=1`、`wal.order-batch-max-wait-ms=10`；
  - 水位：`wal.freeze-ack-watermark=25000`、`wal.freeze-watermark=40000`、`wal.settle-watermark=25000`（启动日志 `freezeAckWatermark=25000 freezeWatermark=40000 settleWatermark=25000`；WAL 入口按 10,000 条粒度占位，由 `FBRC`/`SBRC`/`FARC` 批次控制记录按消费条数回补水位）；`aeron.ipc.term.buffer.length=8m`、`wal.dir=./data/wal`；`gateway.properties` 对 `order-submit-wal` 单独使用 `order.submit-wal-term-length=16m`（发布窗口 8 MiB），其余流保持 8m；WAL 文件布局保持 4 个独立文件 / 4 条 writer 线程（`order/<slot>`、`account/<slot>`，各 Slot 一个 `MessageWalWriter`）；
  - 其余业务配置：`aeron.dir=./data/aeron`，`aeron.channel=aeron:ipc`，`aeron.dir-delete-on-start=true`。
- **JFR 分配采样参数**（仅采样、不修改业务行为）：
  - 最小 profile：仅启用 `jdk.ObjectAllocationSample`（`throttle=300/s`、`stackTrace=true`）+ GC 元数据事件 `jdk.GarbageCollection`（threshold 0 ms）、`jdk.GCHeapSummary`、`jdk.G1HeapSummary`、`jdk.GCPhasePause`（threshold 0 ms），不启用其他 JFR 事件；
  - 启动/停止：单体 `exchange monolith started` 后、driver START 前约 7.4s 对单体 PID 执行 `jcmd <pid> JFR.start name=alloc settings=alloc-sample-only.jfc duration=420s`，`LOADTEST_BATCH_DONE` 后执行 `jcmd <pid> JFR.stop name=alloc`；实际录制约 308.2s，`duration=420s` 仅作兜底；
  - 采集结果：JFR 文件 2.70 MB，95,750 个分配样本 / 加权 **153.79 GB**（约 0.499 GB/s；JFR 内部 span 340.898s，本机 JFR 时间戳相对墙钟线性拉伸约 +10.6%，仅用于对象构成/权重分析，不做时间分段）；排除压测客户端线程 `gateway-batch-test` 后 125.86 GB / 30,963 样本；实测采样开销低，不影响目标达成；
  - 聚合工具：使用 JFR `RecordingFile` API，按类/线程/栈顶/类栈/8 段聚合。
- **采集方式**：
  - 队列：每 2s 调用 Admin `GET /api/admin/queues`，共 **151 次**有效采样（`-QueueGuard` 仅记录、不中止压测）；驱动同时每 2s 直采单体 `/queues`（`LOADTEST_QUEUE` 151 次，elapsed 0.2~300.0s），用于交叉核对瞬时峰值与水位；
  - CPU：`scripts/monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 每 2s 记录整机系统与单体进程的 `cpu_core_pct`（核当量 %）、`cpu_total_pct`（占 8 逻辑核 %）、`working_set_mb`，仅采集 CPU、不执行 jstack；
  - 驱动统计、六流程埋点 JSON（`/flow-stats`、`/order-wal-stats`、`/account-wal-stats`）、`/order-lanes`、GC 日志由压测脚本自动保存。

### 2.3 宿主机与磁盘前提

| 项目 | 前提数据 |
| --- | --- |
| CPU | Intel i7-8550U，4 物理核 / 8 逻辑核，15W |
| 内存 | 8 GB |
| 操作系统 | Windows 10（64 位） |
| JDK | Oracle JDK 21.0.9 |
| 压测盘 | HFS256GD9TNG-62A0A NVMe SSD，容量约 238.5 GiB，物理扇区 4096 B / 逻辑扇区 512 B |
| 卷 | C: NTFS（分配单元 4096 B）；WAL 与系统/压测驱动同卷 |
| 压测前磁盘余留 | 运行前执行清理：删除旧 `data/wal` **847 文件 / 38,817.3 MiB**、旧 `data/aeron/publications` **26 文件 / 648.1 MiB**，共释放 **39,465.4 MiB**；清理后 `data/` 为空白状态冷启动（启动日志 `applied=0`），C: 剩余约 **84 GiB** |
| 压测后磁盘余留 | 本次写入 **841 个 WAL 文件 / 40,657,519,140 B（40.6575 GB / 37.865 GiB）**，`data/aeron` 约 526 MB；C: 剩余约 **45 GiB**（高于 SSD 持续写退化阈值约 30 GiB）；本次生成的 WAL/Aeron 测试数据保留于 `data/` |
| 其他常驻 | MySQL80 服务（3306，Admin 使用，`SPRING_DATASOURCE_URL` 指向隔离测试库 `db_matching_flash_latency`，压测用户 id 1221~1260）；QuestDB 常驻（端口 9000/8812/9003/9009，不参与压测链路，历史写入关闭，压测期间约 0.01 核） |
| 数据起点 | 从空白 WAL/Order/Shadow/Aeron publications 状态冷启动；Admin 就绪后监控页面规则本次为无桌面自动化场景显式跳过（`-SkipOpenMonitor`） |

## 3. 压测结果数据

### 3.1 驱动结论指标

| 指标 | 数值 |
| --- | ---: |
| target / requested / accepted | 150,000,000 / 150,000,000 / **150,000,000** |
| success_ratio | **1.0000** |
| verdict | **PASS**（`status=OK`） |
| achieved_rate | **499,155/s** |
| rejected / failed_batches | **0 / 0** |
| batches | **12,000 / 12,000** |
| elapsed_s | **300.508** |

### 3.2 batch HTTP 延迟

| 分位 | 延迟（ms） |
| --- | ---: |
| P50 | **594.81** |
| P90 | **949.84** |
| P99 | **1,709.36** |
| P99.9 | 3,949.66 |
| mean | 621.73 |
| max | 5,504.84 |

### 3.3 驱动进度采样（`LOADTEST_BATCH_PROGRESS`，响应受理口径）

| elapsed_s | accepted | achieved（累计平均）/s | batches | rejected |
| ---: | ---: | ---: | ---: | ---: |
| 10.0 | 3,012,500 | **300,466** | 241 | 0 |
| 20.0 | 7,737,500 | **386,241** | 619 | 0 |
| 30.0 | 13,012,500 | **433,077** | 1,041 | 0 |
| 40.1 | 18,400,000 | 459,344 | 1,472 | 0 |
| 50.1 | 23,875,000 | 476,350 | 1,910 | 0 |
| 60.1 | 29,287,500 | 487,105 | 2,343 | 0 |
| 70.2 | 34,912,500 | 497,480 | 2,793 | 0 |
| 80.2 | 40,050,000 | **499,486** | 3,204 | 0 |
| 90.2 | 45,000,000 | 498,960 | 3,600 | 0 |
| 100.3 | 50,100,000 | 499,691 | 4,008 | 0 |
| 120.3 | 60,050,000 | 499,055 | 4,804 | 0 |
| 150.4 | 75,100,000 | 499,486 | 6,008 | 0 |
| 180.4 | 90,100,000 | 499,495 | 7,208 | 0 |
| 210.4 | 105,137,500 | 499,692 | 8,411 | 0 |
| 240.4 | 120,125,000 | 499,632 | 9,610 | 0 |
| 270.5 | 135,187,500 | 499,793 | 10,815 | 0 |
| 300.5 | **150,000,000** | 499,165 | **12,000** | 0 |

- 进度特征：前 70s 为 JIT/类加载与冷启动爬坡（10s 累计 300,466/s、20s 386,241/s、30s 433,077/s、60s 487,105/s），70.2s 达 497,480/s、80.2s 达 499,486/s 后稳定在约 499k/s；30s 后 10s 分段速率约 497k–500k/s，全程 0 拒绝、0 失败批次。

## 4. 六流程大模块埋点耗时

### 4.1 六流程总表（驱动窗口 300.798s）

| flow | threads | count | total_s | avg_us/条 | busy（服务窗口） | 驱动窗口 busy | capacity events/s | capacity 单/s | required@500k | 名义余量 | task_s | idle_s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`order.update`** | 2 | 150,000,004 | **437.959** | **2.920** | 69.45% | **72.80%** | 684,932 | 684,932 | 73.00% | **1.37×** | 417.313 | 180.244 |
| **`wal.account`** | 1 | 450,000,044 | **191.184** | **0.425** | 60.62% | **63.56%** | 2,352,941 | 784,314 | 63.75% | **1.57×** | — | 122.066 |
| **`wal.order`** | 1 | 300,000,008 | **185.029** | **0.617** | 58.67% | 61.51% | 1,620,746 | 810,373 | 61.70% | 1.62× | — | 128.671 |
| `order.insert` | 2 | 150,000,004 | 217.803 | 1.452 | 34.54% | 36.20% | 1,377,410 | 1,377,410 | 36.30% | 2.75× | 170.746 | 400.158 |
| `account.settle` | 2 | 300,000,000 | 91.356 | 0.305 | 14.48% | 15.19% | 6,557,377 | 3,278,689 | 15.25% | 6.56× | — | — |
| `account.freeze` | 2 | 150,000,004 | 68.569 | 0.457 | 10.87% | 11.40% | 4,376,368 | 4,376,368 | 11.42% | 8.75× | — | — |

- 六流程忙碌墙钟合计 **1,191.901s = 3.9625 个线程当量**（占驱动窗口 300.798s），折合每受理单约 7.946µs。
- 口径：`totalMs/avgUs` 为线程墙钟耗时（含阻塞/背压等待），不等于 CPU 时间；`busy（服务窗口）`为接口原始 `busyPct`，驱动窗口 busy = `totalMs / (300.798s × threads)`；`capacityEventsPerSec = threads × 1e6 / avgUs`；`capacity 单/s` 按每单事件数换算（`wal.order` 2 条、`wal.account` 3 条、`account.settle` 2 条，其余 1 条）。

### 4.2 等待拆解与纯处理能力

| flow | 粗粒度 total_s | 显式等待项 | 等待_s | 等待占比 | 非等待_s | 非等待 avg_us/条 | 纯处理容量（单/s） | 500k 需忙 | 纯处理余量 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wal.account` | 191.184 | `ring_publish.wait` **0s（0 次）** + `offer.wait` 6.281s（2,774 次，均 2.264ms，max 21.02ms） | **6.281** | **3.29%** | 184.903 | **0.411**（记录） | **811,235**（2.4337M 记录/s ÷3） | 61.63% | **1.62×** |
| `order.update` | 437.959 | handler 308.260；剩余 129.699s 为批次解码/出站 encode/offer 及下游背压等待（无子埋点，不细分；task 417.313s 中 handler 外余 109.053s） | 含在剩余 129.699s 内 | — | handler 308.260 | **2.055**（handler-only） | **973,236**（2 线程 handler-only） | 51.38% | **1.95×** |
| `wal.order` | 185.029 | `offer.wait` 3.242s（insert，1,504 次，均 2.156ms）+ 1.660s（update，697 次，均 2.381ms）；`ring_publish.wait` 0 | **4.902** | **2.65%** | 180.128 | **0.600**（记录） | **832,743**（1.6655M 记录/s ÷2） | 60.04% | **1.67×** |
| `order.insert` | 217.803 | 无显式等待计数（task 170.746s） | — | — | handler 137.696 | **0.918**（newOrder） | **2,178,649**（handler-only） | 22.95% | **4.36×** |
| `account.freeze` | 68.569 | 含回执 offer 背压（无单独计数） | — | — | — | **0.457** | **4,376,368** | 11.42% | **8.75×** |
| `account.settle` | 91.356 | — | — | — | — | **0.305** | **3,278,689**（6.5574M 事件/s ÷2） | 15.25% | **6.56×** |

### 4.3 逐消息 handler 耗时

| flow | count | total_s | avg_us/条 | max_ms |
| --- | ---: | ---: | ---: | ---: |
| `order.insert.newOrder` | 150,000,004 | 137.696 | **0.918** | 53.20 |
| `order.update.freezeAck` | 150,000,004 | 308.260 | **2.055** | 63.40 |
| `order.update.cancel` | 0 | 0 | 0 | 0 |
| `account.freeze` | 150,000,004 | 68.569 | **0.457** | 61.33 |
| `account.settle` | 300,000,000 | 91.356 | **0.305** | 41.63 |
| `account.release` | 0 | 0 | 0 | 0 |
| `account.deposit` | 40 | 0.015 | 385.9 | 11.58 |

### 4.4 Order 固定线程与 lane

| 线程 | records | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `order-slot-0-insert` | 75,000,002 | 110.703 | 198.295 | 35.11% | 36.80% |
| `order-slot-0-update` | 75,000,002 | **218.807** | 90.301 | 69.39% | **72.74%** |
| `order-slot-1-insert` | 75,000,002 | 107.099 | 201.863 | 33.96% | 35.61% |
| `order-slot-1-update` | 75,000,002 | **219.152** | 89.943 | 69.50% | **72.86%** |

| lane | executions | records | total_s | avg_ms | max_ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| insert | 159,351 | 150,000,004 | 170.746 | **1.0715** | 86.10 |
| update | 160,734 | 150,000,004 | **417.313** | **2.5963** | 102.38 |

- 两个 Order Slot 记录数完全均衡（各 75,000,002 条）；update lane 最大单批 102.38ms（slot0 102.38ms / slot1 51.37ms），insert lane 最大单批 86.10ms（slot0 86.10ms / slot1 81.38ms）；自适应凑批等待（`wal.order-batch-max-wait-ms=10`）下平均批大小约 933 条（update，160,734 批）/ 941 条（insert，159,351 批）。

### 4.5 Account 线程与 Slot 失衡

| 线程 | handled 命令数 | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `account-slot-0` | 150,000,020 | 107.635 | 201.350 | 34.12% | **35.78%** |
| `account-slot-1` | **300,000,024** | **193.678** | 115.330 | 61.40% | **64.39%** |

| 流程 / Slot | count | total_s | avg_us/条 |
| --- | ---: | ---: | ---: |
| `account.freeze` slot0 | 75,000,000 | 34.654 | 0.462 |
| `account.freeze` slot1 | 75,000,004 | 33.915 | 0.452 |
| `account.settle` slot0 | 75,000,000 | 24.410 | 0.325 |
| `account.settle` slot1 | **225,000,000** | **66.947** | **0.298** |
| `account.deposit` slot0 / slot1 | 20 / 20 | 0.002 / 0.013 | 111.5 / 660.3 |
| `account.release` slot0 / slot1 | 0 / 0 | 0 | — |

- `account-slot-1` 驱动窗口 busy **64.39%**、`account-slot-0` **35.78%**，均低于 Order update 线程（72.74%~72.86%）。失衡原因：4 个 maker 种子账户（userId 1221/1231/1241/1251）均为奇数，全部路由到 Account Slot 1；被动方（maker）腿占全部订单量的 50% 全部落 slot1，叠加 taker 自身腿形成命令量 300.0M vs 150.0M、`account.settle` 3:1（slot1 225.0M vs slot0 75.0M）、account WAL 记录量与字节量约 2.0/2.08 倍（`account/1` 15.317 GB / 335 文件 vs `account/0` 7.360 GB / 185 文件）。
- Account 两线程 busy（107.635+193.678=301.314s）高于 `account.freeze`+`account.settle` handler 合计（68.569+91.356=159.925s），差额约 141.389s 为每入站批次 `FARC` 控制记录发送、`flushFundsFlow`、信封解码与轮询框架开销。

## 5. CPU busy 窗口采集

采样子集：`monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 在驱动窗口 300.798s 内取得 **150 个有效加权区间**（有效加权时长 299.923s）。`avg_core_pct = Σ(cpu_core_pct × dt)/Σdt`（100% = 1 个逻辑核满载，8 逻辑核上限 = 800%）；`busy_core_s = Σ(cpu_core_pct/100 × dt)`。

### 5.1 驱动窗口 CPU 汇总

| 范围 | 有效采样 | 平均核当量%（占 8 逻辑核） | busy core·s | 占 8 核满载忙时 | p50 / p90 / p99 / max（占 8 核） |
| --- | ---: | ---: | ---: | ---: | --- |
| 单体 JVM `exchange-monolith` | 150 | **555.87%（69.48%，5.559 核）** | **1,667.17** | 208.4s（满 8 核等效） | 66.75% / 80.08% / 86.14% / **90.59%**（峰值 **724.71%** core） |
| 整机系统 `_Total` | 150 | **630.27%（78.78%，6.303 核）** | **1,890.32** | 236.3s（满 8 核等效） | **75.55% / 90.54% / 96.68% / 97.16%** |

整机系统 CPU 时长分布：

| 阈值（占 8 逻辑核） | 累计时长 | 占驱动窗口 |
| --- | ---: | ---: |
| ≥70% | 289.946s | 96.4% |
| ≥80% | 85.928s | 28.6% |
| **≥90%** | **35.945s** | **12.0%** |
| ≥95% | 7.975s | 2.7% |
| **≥99%** | **0s** | **0.0%** |

- 单体进程达到核当量阈值时长：≥375% core（47% × 8 核）**299.923s（100%）**、≥450% core（56%）**299.923s（100%）**、≥525% core（66%）**205.990s（68.6%）**、≥600% core（75%）**73.930s（24.6%）**。
- 平均 CPU 分布：单体 **5.559 核** + 其余 **0.744 核**（压测驱动 JVM、OS、Taskmgr/终端、Admin/QueueGuard、CPU 采样等）= 整机 **6.303 核（78.78%）**；平均剩余约 1.70 个逻辑核空闲，整机未持续饱和。峰值时段单体最高 724.71% core（90.59% × 8 核）。
- 单体进程工作集峰值 **2,271.9 MB**；无 OOM。独立非桌面目录运行期间 `TGitCache` CPU 增量 0s、`explorer` 增量约 2.3s，未对 CPU 采样造成扫描干扰。

### 5.2 每 30s CPU 时序

| 窗口（驱动 elapsed） | 单体平均 core%（核当量） | 单体 busy core·s | 系统平均 core%（占 8 核） | 系统 busy core·s |
| --- | ---: | ---: | ---: | ---: |
| 0–30s | 653.77% | 195.63 | 744.86%（93.11%） | 222.88 |
| 30–60s | 627.21% | 188.21 | 713.35%（89.17%） | 214.06 |
| 60–90s | 581.86% | 174.62 | 663.64%（82.96%） | 199.17 |
| 90–120s | 537.55% | 161.24 | 615.17%（76.90%） | 184.52 |
| 120–150s | 541.63% | 162.47 | 606.49%（75.81%） | 181.92 |
| 150–180s | 518.66% | 155.61 | 596.94%（74.62%） | 179.09 |
| 180–210s | 534.40% | 160.27 | 597.69%（74.71%） | 179.25 |
| 210–240s | 534.00% | 160.20 | 605.74%（75.72%） | 181.72 |
| 240–270s | 517.47% | 155.28 | 580.26%（72.53%） | 174.13 |
| 270–300s | 512.34% | 153.66 | 578.79%（72.35%） | 173.58 |

- CPU 与吞吐阶段对应：0–60s 单体 627%–654% 对应冷启动 JIT/类加载与堆增长（整机 713%–745%）；60–270s 单体稳定在 512%–582% core 左右，同时保持约 499k/s 累计节拍；270–300s 单体 512.34%，整机 578.79%（其余进程约 0.66 核），均未达到 8 核满载。

### 5.3 CPU 预算口径说明

- 单体进程 CPU busy **1,667.17 core·s**；六流程粗粒度墙钟忙碌合计 **1,191.901 thread·s**；Account 两线程 busy 合计 301.314s 中超出 `account.freeze`/`account.settle` handler 计时的部分约 **141.389 thread·s**（不计入六流程 coarse）；其余单体线程（4 个 WAL writer、Aeron driver、Gateway batch HTTP/结果消费、Admin、History、MarketData、GC/JIT 等）约 **333.884 core·s**。
- 六流程墙钟 busy 为线程墙钟（含阻塞等待），与 OS 进程 CPU 时间口径不同，仅作量级参照；每受理单 CPU 约 **11.114 µs·core/单**。

## 6. WAL 落盘、队列与 GC

### 6.1 WAL 落盘吞吐

| 指标 | 数值 |
| --- | ---: |
| WAL 文件数 / 总字节 | **841 个 / 40,657,519,140 B（40.6575 GB / 37.865 GiB）** |
| 驱动窗口平均写入带宽 | **135.17 MB/s（128.90 MiB/s）** |
| WAL 记录数（`wal.order` 300,000,008 + `wal.account` 450,000,044） | **750,000,052 条** |
| 记录写入速率 | **2,493,368 条/s** |
| 每单字节 / 记录数 | **271.05 B/单**、**5 条记录/单** |
| 500k/s 名义需求 | 2,500,000 记录/s、**135.53 MB/s（129.24 MiB/s）** |
| 实测 / 名义需求 | **99.7%**（与 achieved_rate 499,155/s 一致） |

| WAL 目录 | 文件数 | 字节数 |
| --- | ---: | ---: |
| `order\0` | 162 | 8,990,516,061 B（8.9905 GB） |
| `order\1` | 159 | 8,990,017,739 B（8.9900 GB） |
| `account\0` | 185 | 7,359,578,124 B（7.3596 GB） |
| `account\1` | 335 | 15,317,407,216 B（15.3174 GB） |
| **合计** | **841** | **40,657,519,140 B（40.6575 GB）** |

- 4 个并发写入线程模型：4 个 Slot（order-0/1、account-0/1）各 1 个 `MessageWalWriter`；每文件滚动 1,000 个批次（`wal.batch-records-per-file=1000`）；`writeBuffer` 64 KiB 合并 `channel.write`；`forceIfDue` 在待提交 ≥8,192 条（`wal.force-batch-records=8192`）或首条待提交等待 ≥30ms（`wal.commit-interval-ms=30`）时执行 `flush + channel.force(false)`。

### 6.2 WAL Slot writer 待提交记录（`writer-pending-records`，软容量 8192）

Admin `/api/admin/queues` 每 2s 采样（151 次）：

| 队列 | 平均 / 容量 | 峰值 / 容量 | 峰值记录数（时刻） | 首次 ≥10× | 首次 ≥100× |
| --- | ---: | ---: | ---: | ---: | ---: |
| `wal-account-slot-1-writer-pending-records` | **1.0737×** | **5.0774×** | **41,594 @149.8s** | — | — |
| `wal-account-slot-0-writer-pending-records` | 0.7039× | 1.6321× | 13,370 @207.1s | — | — |
| `wal-order-slot-0-writer-pending-records` | 0.7109× | 2.2422× | 18,368 @266.1s | — | — |
| `wal-order-slot-1-writer-pending-records` | 0.7076× | 1.7849× | 14,622 @53.4s | — | — |

- 软容量 8192 条；≥1×（≥8192 条）的采样次数分别为 account-slot-1 **93/151**、account-slot-0 55/151、order-slot-0 56/151、order-slot-1 54/151；全部 4 个 writer 全程无 ≥10× 时刻，均值 0.70–1.07×。
- 驱动侧每 2s 直采单体 `/queues`（151 次，与 Admin 聚合请求存在亚秒相位差）捕捉到：`wal-account-slot-1` 峰值 14,680（1.79× @46.0s）、`wal-account-slot-0` 8,874（1.08× @54.0s）、`wal-order-slot-0` 15,903（1.94× @110.0s）、`wal-order-slot-1` **26,000（3.17× @210.0s）**；驱动直采峰值均 <5×、无 ≥10×。

### 6.3 队列占用（151 次采样，每 2s 一次）

| 队列 | mean | max | max records | 满采样 | 首次满 / 末次满（elapsed） |
| --- | ---: | ---: | ---: | ---: | --- |
| `order-submit-wal-aeron` | 0.7310 | 1.0000 | 8,388,736 | **91/151** | 8.1s / 292.7s |
| `account-freeze-wal-aeron` | 0.2205 | 0.4465 | 1,872,864 | 0/151 | — |
| `account-settle-wal-aeron` | 0.0226 | 0.1566 | 597,376 | **0/151** | — |
| `account-funds-flow-aeron` | 0.0361 | 0.7427 | 2,852,448 | 0/151 | — |
| `account-slot-0-aeron` | 0.0145 | 0.1713 | 660,832 | 0/151 | — |
| `account-slot-1-aeron` | 0.0518 | 0.1933 | 780,032 | **0/151** | — |
| `order-update-slot-0-aeron` | 0.0542 | 0.2026 | 777,792 | 0/151 | — |
| `order-update-slot-1-aeron` | 0.0538 | 0.1892 | 793,376 | **0/151** | — |
| `order-insert-slot-0-aeron` | 0.0191 | 0.2487 | 846,752 | 0/151 | — |
| `order-insert-slot-1-aeron` | 0.0162 | 0.1917 | 752,864 | 0/151 | — |
| `order-freeze-ack-wal-aeron` | 0.0425 | 0.3568 | 1,309,824 | 0/151 | — |
| `order-notification-aeron` | 0.0051 | 0.0573 | 215,520 | 0/151 | — |
| `order-slot-0-history-aeron` | 0.0042 | 0.0579 | 214,944 | 0/151 | — |
| `order-slot-0-trade-aeron` | 0.0061 | 0.0454 | 187,392 | 0/151 | — |
| `order-slot-1-history-aeron` | 0.0047 | 0.0733 | 286,592 | 0/151 | — |
| `order-slot-1-trade-aeron` | 0.0058 | 0.0502 | 187,392 | 0/151 | — |
| `wal-account-slot-0-ring` | 0.0022 | 0.0244 | 25 | **0/151** | — |
| `wal-account-slot-1-ring` | 0.0050 | 0.0605 | 62 | **0/151** | — |
| `wal-order-slot-0-ring` | 0.0017 | 0.0146 | 15 | **0/151** | — |
| `wal-order-slot-1-ring` | 0.0015 | 0.0234 | 24 | **0/151** | — |
| `gateway-batch-http-active` | 0.2845 | 0.5000 | 40 | 0/151 | — |
| `wal-consumed-progress-queue` | 0.0003 | 0.0052 | 85 | 0/151 | — |

- 其他队列：`marketdata-tick-aeron` 最大 384 条、`orderbook-snapshot-aeron` 最大 256 条，均 0 满。`gateway-batch-http-active` 为 80 线程池，最大 40 个并发 `/batchTest` 请求（40 个压测用户）。
- 驱动直采 `/queues`（151 次）交叉核对：`account-freeze-wal-aeron` 最大 0.4172、`account-funds-flow-aeron` 最大 0.8404、`account-settle-wal-aeron` 0.1452、`account-slot-1-aeron` 0.2628、`order-insert-slot-0/1` 0.4241/0.4073、`order-update-slot-0/1` 0.1898/0.1584，均未满；水位计数 `wal-freeze-watermark-records` 最低 2,928、峰值 40,000（初值），`wal-freeze-ack-watermark-records` 最低 0、峰值 25,000，`wal-settle-watermark-records` 最低 1,682、峰值 25,000，均未越过初值。
- 队列结论：仅入口队列 `order-submit-wal-aeron` 出现满载（91/151 次），对应 Gateway 以 500k/s 名义速率持续压入 Order Submit WAL 的正常入口背压；WAL Slot ring（4 条）、`account-settle-wal-aeron`、`order-update-slot-1-aeron`、`account-slot-1-aeron` 等下游队列均未满；`account-funds-flow-aeron` 最大 0.7427、0 满；`order-submit-wal-aeron` 峰值记录数 8,388,736 条。

### 6.4 WAL consumer 计数与子阶段

**`wal.order`（1 线程，驱动窗口 busy 61.51%，接口 busy 58.67%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（newOrder 150,000,004 + freezeAck 150,000,004 + cancel 0） | **300,000,008** |
| 粗粒度 total / avg / idle | **185.029s / 0.617µs/条 / 128.671s** |
| `loop.poll.freeze-ack` / `poll.submit` / `flush-due` | 89.135s / 90.692s / 4.539s |
| `loop.busy` 最大值 | 109.05ms |
| insert `ingress.total` / `flush.total` | 43.233s / 0.288µs；28.765s（159,351 批，180.51µs/批） |
| insert `flush.encode` / `flush.offer`（含 `offer.wait`） | 10.254s；9.769s（`offer.wait` 3.242s / 1,504 次，均 2.156ms） |
| update `ingress.total` / `flush.total` | 47.656s / 0.318µs；19.595s（160,734 批，121.91µs/批） |
| update `flush.encode` / `flush.offer`（含 `offer.wait`） | 6.595s；5.259s（`offer.wait` 1.660s / 697 次，均 2.381ms） |
| `ring_publish.wait` insert / update | 0 / 0 |
| 轮询轮次 / submit 水位跳过轮次 | 117,208 / 48,589（41.46%） |
| `freezeAckPollSkippedRounds` / `submitSettlePollSkippedRounds` | 13,515 / 17,650 |
| 零分片轮次 | 64,240 |
| `decoded=consumed=distributed=persisted` / `errors` | **300,000,008 / 0** |
| FARC 批次记录 / 回补记录数 | 518,920 条 / 450,000,044 条（`freezeAckBatchRecords` / `freezeAckBatchRestoredRecords`） |
| 快照水位 | freeze 40,000 / freezeAck 25,000 / settle 25,000 |

**`wal.account`（1 线程，驱动窗口 busy 63.56%，接口 busy 60.62%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（freeze 150,000,004 + settle 300,000,000 + release 0 + deposit 40） | **450,000,044** |
| 粗粒度 total / avg / idle | **191.184s / 0.425µs/条 / 122.066s** |
| `loop.poll.settle` / `poll.freeze` / `flush-due` | 97.624s / 48.440s / 44.422s |
| 轮询轮次 / 批次 / 平均批大小 | 133,004 / 518,920 / 867.2 条/批 |
| `ingress` | 77.772s / 0.173µs/条 |
| `flush.total` | 4.807s / 9.263µs/批 |
| ├ `flush.ring_publish`（含 `ring_publish.wait`） | 3.949s；`wait` **0s / 0 次** |
| ├ `flush.envelope_encode` | 23.855s / 45.97µs/批（注：`flush.total` 与子项 `envelope_encode` 存在已知口径差异） |
| ├ `flush.offer`（含 `offer.wait`） | 17.179s；`offer.wait` 6.281s / 2,774 次，均 2.264ms |
| └ `flush.assign` | 0.037s |
| `freezePollSkippedRounds` | 67,839 / 133,004（51.0%） |
| `settlePollSkippedRounds` | 0 |
| `batch.decode` / `message.dispatch` / `message.copy` | 4.839s（470,171 次）/ 125.375s（790,256 次）/ 3.556s（790,256 次） |
| SBRC 批次记录 / 回补记录数 | 160,734 条 / 150,000,004 条（`settleBatchRecords` / `settleBatchRestoredRecords`） |
| FBRC 批次记录 / 回补记录数 | 159,351 条 / 150,000,004 条（`freezeBatchRecords` / `freezeBatchRestoredRecords`） |
| `zeroFragmentRounds` | 54,908 |
| `decoded=consumed=distributed=persisted` / `errors` | **450,000,044 / 0** |

- 水位跳过轮次（`submitPollSkippedRounds` 48,589 次，占 loop 117,208 轮 41.46%；`freezePollSkippedRounds` 67,839/133,004=51.0%）是水位/批次控制逻辑的主动限流：在途配额满时跳过该轮 poll、由 `FBRC`/`SBRC`/`FARC` 批次控制记录按 `consumedCount` 批量回补；`settlePollSkippedRounds=0`（settle 入口不受门控）；队列与 writer pending 保持低位、吞吐全程目标达成，属于有效流控而非饥饿。

### 6.5 GC 与内存

| 指标 | 数值 |
| --- | --- |
| GC / 堆 | G1GC，`-Xmx3072m` |
| 驱动窗口内暂停总次数 / 总耗时 | **534 次 / 4,970.23 ms（占驱动窗口 1.652%）** |
| Young GC | 528 次，4,931.86 ms，均 **9.34 ms**，最大 **15.09 ms** |
| Remark | 3 次，37.54 ms，均 12.51 ms，最大 21.49 ms |
| Cleanup | 3 次，0.834 ms，均 0.278 ms，最大 0.444 ms |
| Full GC | **0 次** |
| Evacuation Failure | **0 次** |
| GC 后存活堆（30s 桶最大） | 0–30s **180M**，30–60s 127M，60–90s 127M，90–120s 127M，120–150s 132M，150–180s 129M，180–210s 129M，210–240s 131M，240–270s 132M，270–300s 130M |
| 单体进程工作集最大 | **2,271.9 MB** |
| 末次 Young 后堆构成 | `416M->129M(510M)`，11.003ms；Eden 145→0(144)、Survivor 8→9(20)、Old **54→54**、Humongous **2→2** |
| GC 窗口实际回收 | Young 合计约 148,725 MB（≈155.95 GB / 1.04 KB·单）；GC/JFR≈1.014 |

- 300s 长跑下 G1 自适应调整 Eden（末尾约 145 regions），Young 频率约 1.76 次/s，总 STW 占比 1.652%；Full GC 0、Evacuation Failure 0；每单 GC 回收约 1.04 KB 与 JFR 每单分配 1.025 KB 一致。
- 留存堆以低 Old/Humongous 为主：GC 后存活堆峰值 180 MB（30s 桶最大 180 MB），末尾 Old 54 regions、Humongous 2 regions，无 OrderIndex 大数组常驻；进程工作集峰值 2,271.9 MB。

### 6.6 JFR 对象分配采样

- **参数与录制**：仅启用 `jdk.ObjectAllocationSample`（throttle **300/s**、stackTrace true）+ `jdk.GarbageCollection`（threshold 0 ms）/ `jdk.GCHeapSummary` / `jdk.G1HeapSummary` / `jdk.GCPhasePause`（threshold 0 ms）；driver START 前约 7.4s 启动，`LOADTEST_BATCH_DONE` 后停止；实际录制约 308.2s；JFR 文件 2.70 MB，**95,750 样本 / 153.79 GB**（JFR span 340.898s，本机时间戳拉伸约 +10.6%，不用于时间分段）；排除压测客户端线程 `gateway-batch-test` 后 **125.86 GB / 30,963 样本**。
- **每单分配**：全 JVM **1.025 KB/单**（153.79 GB / 150M）；服务端 excl-bench **839.1 B/单（0.839 KB）**；GC 日志每单回收约 1.04 KB，两口径一致（GC/JFR≈1.014）。客户端线程 `gateway-batch-test` 27.93 GB（18.16%，64,787 样本），为进程内压测客户端，服务端不可消除。

按类 Top 15（全 JVM）：

| # | 类 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `byte[]` | 30.81% | 47.39 GB | 23,524 |
| 2 | `com.exchange.common.entity.OrderRecord` | 12.07% | 18.56 GB | 976 |
| 3 | `java.util.concurrent.ConcurrentHashMap$Node` | 11.32% | 17.41 GB | 880 |
| 4 | `com.exchange.common.api.OrderResult` | 8.67% | 13.34 GB | 32,369 |
| 5 | `com.exchange.common.api.OrderRequest` | 7.24% | 11.13 GB | 610 |
| 6 | `com.exchange.common.rpc.AccountCommandCodec$Freeze` | 5.39% | 8.28 GB | 2,276 |
| 7 | `java.lang.Long` | 5.02% | 7.72 GB | 1,137 |
| 8 | `com.exchange.common.rpc.OrderIngressCodec$FreezeAck` | 4.44% | 6.83 GB | 1,280 |
| 9 | `java.lang.Object[]` | 4.17% | 6.41 GB | 1,346 |
| 10 | `org.agrona.concurrent.UnsafeBuffer` | 2.95% | 4.54 GB | 11,056 |
| 11 | `java.lang.String` | 2.01% | 3.09 GB | 7,816 |
| 12 | `com.exchange.common.rpc.OrderIngressCodec$NewOrder` | 1.80% | 2.77 GB | 162 |
| 13 | `long[]` | 1.37% | 2.10 GB | 2,902 |
| 14 | `int[]` | 0.41% | 0.63 GB | 1,393 |
| 15 | `java.util.ArrayList` | 0.38% | 0.59 GB | 502 |

- Top5 **70.11%** / Top10 **92.08%** / Top20 **98.94%** / Top30 **99.50%**；服务端 excl-bench 类 Top：`byte[]` **43.00 GB（34.17%）**、`OrderRecord` **18.56 GB（14.75%）**、`CHM$Node` **17.41 GB（13.83%）**、`OrderRequest` **11.13 GB（8.85%）**、`Freeze` **8.28 GB（6.58%）**、`Long` **7.72 GB（6.13%）**、`FreezeAck` **6.83 GB（5.43%）**、`Object[]` **6.40 GB（5.09%）**、`NewOrder` **2.77 GB（2.20%）**、`int[]` 0.62（0.49%）、`ArrayList` 0.58（0.46%）、`Matcher` 0.29（0.23%）。`OrderResult` 在 excl-bench 中为 0（全在客户端）；`FundsFlowRecord`、`TradeHistoryRecord`、`OrderHistoryRecord`、`SettleFill` 等历史/流水记录类保持 0 样本。

按栈顶分配点 Top 15（全 JVM）：

| # | 栈顶分配点 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `WalService$QueueConsumer.lambda$orderFragmentHandler$0:1777` | 14.70% | 22.61 GB | 1,359 |
| 2 | `OrderServiceImpl.newRecord:945` | 12.07% | 18.56 GB | 976 |
| 3 | `ConcurrentHashMap.putVal:1019` | 10.94% | 16.83 GB | 837 |
| 4 | `OrderIngressCodec.decodeNewOrder:410` | 9.04% | 13.90 GB | 744 |
| 5 | `AeronOrderHandler.accepted:276`（客户端） | 8.67% | 13.34 GB | 32,369 |
| 6 | `OrderHistoryConsumer.onBatch:106` | 6.83% | 10.50 GB | 3,922 |
| 7 | `TradeHistoryConsumer.onBatch:106` | 5.95% | 9.15 GB | 3,970 |
| 8 | `AccountCommandCodec.decode:557`（Freeze 解码） | 5.39% | 8.28 GB | 2,276 |
| 9 | `Long.valueOf:1206` | 5.02% | 7.72 GB | 1,137 |
| 10 | `OrderIngressCodec.decodeFreezeAck:451` | 4.44% | 6.83 GB | 1,280 |
| 11 | `AeronOrderHandler.offer:290`（客户端） | 2.93% | 4.50 GB | 10,894 |
| 12 | `Unsafe.allocateUninitializedArray:1380` | 2.76% | 4.24 GB | 10,216 |
| 13 | `StringConcatHelper.newString:400` | 1.96% | 3.01 GB | 7,412 |
| 14 | `Arrays.copyOf:3482` | 1.78% | 2.73 GB | 445 |
| 15 | `ImmutableCollections.listFromArray:190` | 1.55% | 2.38 GB | 234 |

- 其他栈顶：`GatewayBatchTester.measuredBatchTest:48` 2.06 GB（1.34%，客户端）、`ArrayList.<init>:156` 1.26GB（0.82%）、`ServerImpl$Exchange.run:692` 0.56GB（0.36%，HTTP 管理/队列采样）、`SlotWalEnvelope$DecodedView.decode:195` 0.15GB（0.10%）；`Unsafe.allocateUninitializedArray:1380` 4.24GB 样本的上级为 `StringConcatHelper.newArray:511`（客户端字符串拼接等）。
- `[B` 分配栈：`orderFragmentHandler:1777` 两段 13.68GB+8.93GB=**22.61GB**（占 excl `byte[]` 52.6%）、`OrderHistoryConsumer.onBatch:106` 10.50GB、`TradeHistoryConsumer.onBatch:106` 9.15GB、`StringConcatHelper.newArray` 4.24GB；Order WAL 入站逐条 payload 分配仍是最大单项分配源。
- `CHM$Node` 17.41GB 构成：`OrderServiceImpl.indexOrder:780` 7.00GB（4.55%）、`indexOrder:785` 5.05GB（3.28%）、`submitAsync:242`（`orders.put`）4.78GB（3.11%）、`putVal:1047` 0.54GB（0.35%）；对应订单三索引（`orders`、`ordersByUser`、`ordersBySymbol`）仍是最大对象分配源。
- `Long` 7.72GB 构成：`newRecord:948` 3.91GB（2.54%，orderIdKey 等）、`onFreezeAck:274` 3.68GB（2.39%，查询 key 装箱），其余 <0.04GB。

按线程 Top 10（全 JVM）：

| # | 线程 | 占比 | 估算量 |
|---:|---|---:|---:|
| 1 | `gateway-batch-test`（压测客户端） | 18.16% | 27.93 GB |
| 2 | `order-slot-1-insert` | 18.16% | 27.92 GB |
| 3 | `order-slot-0-insert` | 18.14% | 27.90 GB |
| 4 | `wal-order-consumer` | 16.62% | 25.56 GB |
| 5 | `history-order-consumer` | 6.83% | 10.50 GB |
| 6 | `history-trade-consumer` | 5.95% | 9.15 GB |
| 7 | `order-slot-0-update` | 4.17% | 6.41 GB |
| 8 | `order-slot-1-update` | 4.17% | 6.41 GB |
| 9 | `account-slot-1` | 2.83% | 4.35 GB |
| 10 | `account-slot-0` | 2.78% | 4.28 GB |

- 其余服务端线程：`wal-consumed-tracker` 1.00GB（0.65%）、`wal-account-consumer` 0.26GB（0.17%）、`marketdata-tick-consumer` 0.20GB（0.13%）、`wal-settle-ack-consumer` 0.12GB、`orderbook-snapshot-consumer` 0.07GB；`gateway-order-results` 与 `marketdata-trade-consumer` 无采样（线程删除/复用后无写路径分配）。
- 8 段样本序号均分构成稳定（`byte[]` 29.76%–31.72%，各段 Top 类一致）；类/线程级权重存在采样估算波动，评估以总量（153.79GB）、每单分配（1.025KB）、excl（839B）与具体热点对象/栈为准。

## 7. 瓶颈结论与优化建议

### 7.1 瓶颈结论

1. **压测目标达成**：150,000,000 单全部受理（100%）、0 拒绝、0 失败批次、12,000/12,000 批；`achieved_rate=499,155/s`（elapsed 300.508s），batch HTTP P50/P90/P99 = 594.81 / 949.84 / 1,709.36ms，mean 621.73ms。
2. **稳态吞吐达成 500k/s 节拍**：10s 累计 300,466/s、20s 386,241/s、30s 433,077/s、60s 487,105/s、70.2s 497,480/s，80.2s 达 499,486/s；此后稳定在约 499k/s，无持续积压/追赶段（前 60~80s 为 JIT/类加载冷启动爬坡）。
3. **最热单线程为 `order-slot-1-update`（72.86% 驱动窗口 busy）与 `order-slot-0-update`（72.74%）**：`order.update.freezeAck` handler 2.055µs/单、coarse 2.920µs/单；名义 500k 下 coarse 余量 **1.37×**（容量 684,932 单/s）、handler-only 余量 **1.95×**（973,236 单/s）；`order.insert.newOrder` 0.918µs/单、coarse 余量 2.75×（handler 4.36×）。Order Slot 记录数完全均衡（各 75,000,002 条）。
4. **Account Slot 1 失衡但低于 update**：maker 用户 1221/1231/1241/1251 全奇数 → slot1；`account.settle` 3:1（slot1 225.0M vs slot0 75.0M）、account WAL 记录约 2.0 倍；`account-slot-1` 驱动 busy 64.39%（服务 busy 61.40%）、`account-slot-0` 35.78%；两 Account 线程非 handler 开销约 141.39 thread·s（FARC/flushFundsFlow/信封解码/轮询）。
5. **CPU 未持续饱和**：单体平均 5.559 核（69.48% × 8，1,667.17 core·s，11.114 µs·core/单）；整机 6.303 核（78.78%），≥90% 累计 35.9s（12.0%）、≥95% 7.98s（2.7%）、≥99% 0s；单体峰值 724.71% core（90.59%）；平均剩余约 1.70 个逻辑核空闲。
6. **六流程纯处理余量**：`order.update` coarse 1.37×（handler 1.95×）、`wal.account` 1.62×、`wal.order` 1.67×、`order.insert` handler 4.36×、`account.freeze` 8.75×、`account.settle` 6.56×；纯处理最紧仍是 `order.update`，其次为 WAL 消费线程 `wal.account`/`wal.order`。
7. **WAL/队列/磁盘**：WAL 135.17 MB/s vs 500k 名义需求 135.53 MB/s（99.7%），841 文件 / 40.6575GB / 271.05 B·单 / 5 条记录；仅 `order-submit-wal-aeron` 满 91/151（入口背压），4 条 WAL ring 0 满；writer pending 峰值 5.08×（41,594 @149.8s，account-slot-1）无 ≥10×；`wal-freeze-watermark` 等均未越过初值；C: 剩余 45 GiB（>30 GiB 持续写退化阈值）。
8. **GC 与内存健康**：534 次暂停 / 4,970.23ms（1.652%），Young 均 9.34ms/最大 15.09ms，Full GC 0、Evacuation Failure 0；after_max 180MB、Old 54、Humongous 2、工作集峰值 2,271.9MB；GC 每单回收约 1.04 KB（≈155.95GB），JFR 分配 1.025KB/单、GC/JFR≈1.014；无 OOM、无 WAL 错误。
9. **分配构成**：`byte[]` 全 JVM 47.39GB（30.81%；excl 43.00GB/34.17%）居首，最大栈顶 `orderFragmentHandler:1777` 22.61GB（14.70%，Order WAL 入站 payload 拷贝）+ history-order 10.50GB + history-trade 9.15GB；对象侧 `OrderRecord` 18.56GB（12.07%）、`CHM$Node` 17.41GB（11.32%）、`OrderRequest` 11.13GB（7.24%，服务端 8.85% excl）、`Freeze` 8.28GB（5.39%）、`Long` 7.72GB（5.02%）、`FreezeAck` 6.83GB（4.44%）；客户端 `gateway-batch-test` 27.93GB（18.16%，含 `OrderResult` 13.34GB、`UnsafeBuffer` 4.54GB 等）。

### 7.2 配置与优化建议

1. **保持当前配置**：`wal.force-batch-records=8192` + `wal.commit-interval-ms=30` 已稳定支撑 500k/s × 300s；`order-submit-wal-term-length=16m` 下入口背压正常；`order-submit-wal-aeron` 满载 91/151 但 WAL ring 0 满、writer pending 峰值 <10×，未转化为端到端停顿。
2. **Account Slot 均衡（高优先级）**：4 个 maker 种子账户 1221/1231/1241/1251 仍全部奇数→Slot 1，导致 `account-settle` 3:1、`account-slot-1` 驱动 busy 64.39%（slot0 35.78%）、account WAL 2.08 倍（15.317 vs 7.360GB）。建议 maker userId 偶数/奇数交错（2 个落 slot0、2 个落 slot1）或在创建用户时按 4 个角色各选 2 偶 2 奇；均衡后 account-slot-1 busy/WAL 量可显著下降，并为 500k 以上或环境波动留余量。
3. **`order.update` 仍是首要吞吐瓶颈**：coarse 余量仅 1.37×、update 线程驱动 busy 72.7%–72.9%；下一步继续优化 `onFreezeAck`（`orders.get` + `Long` 装箱 3.68GB）、`onTrade`、`MatchingEngine.submit`、`removeOrder`（3 处 CHM 操作）与 `OrderPool.acquire`。
4. **继续降低线性分配热点（按收益排序）**：
   - **订单索引 CHM/Long**：`CHM$Node` 17.41GB（indexOrder 780/785 共 12.05GB + orders.put 4.78GB）、`Long` 7.72GB（newRecord 3.91GB + onFreezeAck 3.68GB）；建议 `orders`/`ordersByUser`/`ordersBySymbol` 改 primitive long 索引或侵入式链表，消除 `Long.valueOf` 与 CHM Node/替换节点分配。
   - **`OrderRecord` 18.56GB**：单条记录对象仍是第二大对象分配（`newRecord:945`）；如要复用/池化，须处理查询/回调/归档读者安全（跨线程池化需验证耗时回归，可采用单线程或有界线程本地方案）。
   - **`OrderRequest`/`NewOrder`/`Freeze`/`FreezeAck`**：合计约 29.0GB（11.13+2.77+8.28+6.83），入站解码对象化；`OrderRequest` 可在 Order Slot 解码路径复用；`Freeze`/`FreezeAck`/`NewOrder` 可 `decodeInto` 或池化。
   - **WAL/History `byte[]`**：`orderFragmentHandler:1777` 22.61GB（Order 入站逐条 `new byte[length]`）与 history-order/trade 19.65GB 的 payload 拷贝；可复用连续缓冲/切片视图，减少最大单项分配源。
   - **客户端进程内分配**：`gateway-batch-test` 27.93GB（`OrderResult` 13.34GB、`UnsafeBuffer` 4.54GB、`String`/`StringConcatHelper` 等）属压测客户端；若客户端也要优化可复用 OrderResult/避免每次 `new UnsafeBuffer`，但不影响服务端。
5. **WAL 刷盘观察项**：writer pending 均值 0.70–1.07×、峰值 5.08×，仍建议持续监控 `wal-account-slot-1-writer-pending-records` 与 4 条 ring；C: 45 GiB 余量足够本轮，但每轮 40.66GB WAL 需压测前清理。
6. **压测环境要求**：保持独立非桌面文件夹 `<home>/mf-bench`；清空旧 WAL/Aeron 后冷启动；JFR 仅分配采样 300/s 且在 driver START 前启动；如需 jstack/CPU JFR 诊断，应与性能轮分开，避免 attach 扰动 P99/P99.9；连续压测注意同 jar 的宿主机频率/热漂移，A/B 比较可做环境归一或穿插对照。
7. **持续观测项**：`writer-pending-records`（软容量 8192，是否持续 >10× 或 ring 满）、`order-submit-wal-aeron`、`account-funds-flow-aeron`、3 个水位计数、六流程驱动窗口 busy/余量、`order.update` handler 与 coarse 耗时、整机/单体 CPU 阈值时长、GC Young/Remark 最大停顿与 Evac Failure、JFR 每单字节与 `[B`/CHM/Long/OrderRecord 占比。
