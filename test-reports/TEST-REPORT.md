# 400k/s × 300s 主链压测报告

driver 窗口 301.036s；driver elapsed 300.634s

## 1. 结论摘要

| 指标 | 结论数据 |
| --- | --- |
| 压测目标 | 400,000 单/s × 300s = 120,000,000 单 |
| 压测结果 | **PASS**（`LOADTEST_BATCH_DONE status=OK`，`success_ratio=1.0000`） |
| 受理 / 拒绝 / 失败批次 | **120,000,000 / 0 / 0（受理率 100.00%）** |
| 批次数 | **9,600 / 9,600** |
| 驱动 elapsed | **300.634s** |
| achieved_rate | **399,156/s**（120,000,000 ÷ 300.634s） |
| batch HTTP 延迟 | P50 **488.33ms** / P90 **634.71ms** / P99 **1,749.80ms** / P99.9 3,362.33ms；mean 497.32ms / max 4,891.53ms |
| 六流程驱动窗口 busy | `order.update` **64.65%**、`wal.account` 43.04%、`wal.order` 41.20%、`order.insert` 40.37%、`account.settle` 11.95%、`account.freeze` 8.49% |
| CPU busy 窗口 | 单体平均 **421.24% core（52.65% × 8 逻辑核，4.21 核，1,264.96 core·s）**；整机平均 **477.15% core（59.64% × 8 逻辑核，4.77 核，1,432.85 core·s）**；整机 ≥90% 累计 18.0s（6.0%）、≥99% 累计 0s（0.0%）；单体峰值 659.63% core（82.45%） |
| WAL 落盘 | 681 文件 / **32.504 GB** / 301.036s = **107.97 MB/s（102.97 MiB/s，1.993M 记录/s）**；270.87 B/单、5 条记录/单 |
| 队列 | 仅 `order-submit-wal-aeron` 满 83/151 次（入口按 400k/s 名义速率压入的正常背压）；`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`account-slot-1-aeron`、`order-update-slot-1-aeron` 等全部 **0 次满**；writer pending 峰值 **2.86×**（23,461 条 @235.3s，软容量 8192；驱动直采 `/queues` 峰值 3.80×/31,166 条 @242.1s，无 ≥10×） |
| GC | 驱动窗口内暂停 553 次 / **2,745.13ms（0.912%）**；Young 299 次均 **7.61ms** / 最大 21.03ms；Full GC **0**；Evacuation Failure **1 次**（GC(409) @247.57s，OrderIndex 扩容） |
| JFR 分配采样 | 每单分配 **1.40 KB**（167.85 GB / 120M 单；服务端 excl-bench 145.34 GB / 1.211 KB·单）；GC 每单回收 1.40 KB；JFR 窗口 STW **0.909%**；类 `byte[]` 34.77%、栈顶 `orderFragmentHandler:1777` 10.57%、`OrderRecord` 9.06% |
| 正确性 | `wal-errors=0`；`wal.order` 240,000,008 条、`wal.account` 360,000,036 条均 `decoded=consumed=distributed=persisted` 闭环；无 OOM；单体日志 0 条 WARN/ERROR |
| 瓶颈结论 | 目标全程稳定达成：10s 累计 266,237/s、20s 343,081/s、30.2s 达 397,143/s，此后维持约 400k/s 节拍（10s 分段 392k–410k/s）；无持续积压/追赶段。最热单线程为 **`order-slot-1-update`（驱动窗口 busy 65.05%）** 与 `order-slot-0-update`（64.25%），最热流程为 `order.update`（驱动窗口 busy 64.65%，coarse 名义余量 1.54×、handler-only 余量 2.14×）；`account-slot-1` busy 46.74%（settle 3:1、account WAL 记录 2.0 倍），非瓶颈；CPU 稳态 374%–415% core、整机 ≥90% 累计 18.0s；WAL 107.97 MB/s 与 400k/s 名义需求 108.35 MB/s 一致（99.6%），writer pending 峰值 2.86×、无持续积压；分配以 `byte[]`（34.77%）与 `OrderRequest`/`OrderRecord`/`Freeze` 等对象为主，GC 停顿占比 0.91% |

核心要点：

- 120,000,000 单全部受理、0 拒绝、0 失败批次、9,600/9,600 批完成，`achieved_rate=399,156/s`，batch HTTP P90 634.71ms、P99 1,749.80ms、mean 497.32ms。
- 累计受理速率 10s 为 266,237/s、20s 为 343,081/s、30.2s 达 397,143/s，此后稳定在约 400k/s（30s 后 10s 分段速率 392k–410k/s），全程 0 拒绝；冷启动前 20–30s 含 JIT/类加载爬坡。
- WAL 消费者显式等待很低：`wal.account` `offer.wait` 4.735s（3.7%，2,219 次，均 2.134ms；`ring_publish.wait` 0s/0 次），`wal.order` `offer.wait` 4.020s（insert 2.816s/1,200 次 + update 1.204s/558 次）；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending（Admin 2s 采样）均值 0.57–0.77×、峰值 2.03–2.86×（驱动直采 2s 采样峰值 2.05–3.80×），均无 ≥10×。
- 六流程纯计算余量：`wal.account` 扣除等待后纯处理 0.347µs/条（961,389 单/s，余量 2.40×）；`order.update` handler-only 2.337µs/单（余量 2.14×；coarse 1.54×）；`wal.order` 0.500µs/条（2.50×）；`order.insert` handler-only 1.341µs（3.73×）；`account.freeze` 0.426µs（11.74×）；`account.settle` 0.300µs（8.34×）。
- 最热单线程为 `order-slot-1-update`（驱动窗口 busy **65.05%**；slot0 64.25%）；`account-slot-1` 驱动窗口 busy 46.74%、slot0 24.74%，低于 Order update 线程。maker 种子账户 userId **829 / 837 / 845 / 853** 均为奇数，全部路由 Account Slot 1，形成 `account.settle` 3:1（slot1 180.0M vs slot0 60.0M）、account WAL 记录 240.0M vs 120.0M（2.0 倍，文件 `account\1` 12.254 GB vs `account\0` 5.888 GB）。
- JFR 分配采样（`ObjectAllocationSample` 300/s + 栈）：89,828 样本 / 167.85 GB / 307.42s（约 0.546 GB/s），每单分配 **1.399 KB**（服务端 excl-bench 145.34 GB / 1.211 KB），GC 日志每单回收 **1.395 KB**（167.41 GB，两口径一致，GC/JFR=0.997）；最大类 `byte[]` 34.77%，最大栈顶 `orderFragmentHandler:1777` 10.57%，`OrderRecord` 9.06%。
- 单体进程工作集峰值 4,756.0 MB；无 OOM；GC 后存活堆峰值 2,435 MB；末次 Young 后 Humongous 772 regions（1,536 MB，`OrderIndex` 2^26 常驻）、Old 38 regions，300s 长跑下 G1 Eden 扩至约 632–640 regions（单次 Young 回收约 534 MB）；249s 附近 `OrderIndex` 2^26 扩容同刻 1 次 Evacuation Failure（21.03ms）。

## 2. 前提与环境

### 2.1 压测接口与模拟并发模型

- **压测入口**：Gateway 本地压测接口 `POST http://127.0.0.1:9105/batchTest`（`gateway.batch-test.enabled=true`，`gateway.batch-test.port=9105`，线程池 64：`gateway.batch-test.threads=64`）。接口默认关闭、仅绑定 127.0.0.1；方法内部以 `for` 循环直接调用 Gateway 正式路径 `GatewayOrderHandler.submit(...)`，绕过 TCP/SBE 编解码与 Gateway 限流（不增加 `gateway_requests_total`）。异步受理模式下返回的 `accepted` 表示成功写入 Order WAL 队列（3000），`trades=0`；HTTP 响应只统计 Gateway→Aeron 入队失败（如 `QUEUE_FULL`），下游余额/撮合拒绝不在该响应中统计。
- **并发请求方式**：压测驱动 `BatchTestLoadMain`（独立 driver JVM，`-Xms64m -Xmx512m -XX:+UseG1GC -XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=64m`）先通过 Admin（8081）创建 32 个用户并充值、为 4 个角色各挂一笔大额 maker 种子单形成对手盘，然后启动 **32 个并发 HTTP 用户请求**，每个用户持续以 `POST /batchTest` 提交批次：
  - 每用户速率 12,500 单/s，`batch_size=12,500`（每批 12,500 单，每用户 1 批/s），每用户 300 批 = 3,750,000 单；
  - 32 用户合计 400,000 单/s，总批次 9,600，总目标 120,000,000 单；
  - 分布：BTC-USDT / ETH-USDT 各 50%，两个交易对内 BUY / SELL 各 50%，共 4 种角色 × 每角色 8 用户；
  - 订单参数：`quantity=1`；taker 价格 BTC_BUY 101 / BTC_SELL 99 / ETH_BUY 21 / ETH_SELL 19；maker 种子单价格 BTC_BUY 99 / BTC_SELL 101 / ETH_BUY 19 / ETH_SELL 21；
  - 本次 maker 种子用户 userId=**829 / 837 / 845 / 853**（均为奇数，全部路由到 Account Slot 1）；四角色受理各 30,000,000 单（各 99,789/s）。

### 2.2 运行方式、参数与独立目录

- **运行形态**：单体 1 JVM `exchange-monolith`（内嵌 WAL、History、Account、Order、Gateway、Shadow、MarketData，以及 Admin 8081 / Monitor 8082）；**2 Order Slot + 2 Account Slot**；无 Trace。构建命令（`mvn -B -ntp clean package -DskipTests`，工作树 HEAD `0ae21a6` + 当前未提交改动），产物 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`，SHA-256 `e8d45aea8c03410c242c2fdd1cace2dd15a373a56eb1e1090ddd7867c1ffd4c3`（66,384,544 B）；7 模块非 admin 测试 574 项全部通过。
- **独立非桌面文件夹（避开扫描影响）**：本次压测在**独立非桌面文件夹 `<home>/mf-bench`**（本机 `C:\Users\ljf\mf-bench`）内执行：将同一构建产物的 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`、`target/classes`、`target/dist/lib` 与 `config/`、`scripts/` 复制到该目录，以 `<home>/mf-bench` 为工作目录运行，`logs/`、`data/` 也落在该目录；压测结束后将原始日志、JSON 与 CPU CSV 复制回仓库 `logs/`。原因是仓库位于桌面且受 TortoiseGit（`TGitCache`）与 Explorer 监控，压测写 `logs/`/`data/` 会触发其持续扫描并额外占用约 2–3 核，污染 CPU 与耗时测量；在独立非桌面目录运行期间 `TGitCache` CPU 增量 **0s**、`explorer` 增量 **1.0s/301s（≈0.003 核）**，确认无该扫描干扰。目录仍位于同一 C: NVMe 卷，JDK、主机、配置与构建产物完全一致。
- **JVM 参数**：`--add-opens`（jdk.internal.misc / sun.nio.ch / java.lang / java.util.zip）、`-Xms64m -Xmx3072m -Xss512k -XX:MaxMetaspaceSize=256m`、`-XX:+UseG1GC`、C2 JIT（`-XX:CICompilerCount=2 -XX:ReservedCodeCacheSize=256m`）、`-Xlog:gc*` 写 GC 日志、`-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=logs`。
- **关闭 QuestDB 历史写入的参数**：
  - `-Dloadtest.mainchain.enabled=true`：压测模式开关，history 服务仍消费排空 `order-slot-N-history-aeron`（委托历史）与 `order-slot-N-trade-aeron`（撮合成交历史）两条 Aeron 队列，但**跳过 QuestDB `order_history` 与 `mf_trade` 的 insert**；
  - `-Dhistory.enabled=false`：关闭被拒委托/资金流水等通用历史事件出口；
  - `-Dexchange.kafka.enabled=false`：压测期间关闭 Kafka 相关链路。
- **Gateway/压测参数**：`-Dgateway.worker-threads=4`、`-Dgateway.batch-test.enabled=true`、`-Dgateway.batch-test.port=9105`、`-Dgateway.batch-test.threads=64`。
- **WAL 参数**（`config/wal.properties`，启动日志确认）：
  - `wal.commit-interval-ms=30`、`wal.force-batch-records=8192`（启动日志 `commitIntervalMs=30 forceBatchRecords=8192`，队列监控 writer-pending 软容量 = 8192）；
  - `wal.batch-records-per-file=1000`、`wal.ring-capacity=1024`、`wal.batch-records=1000`、`wal.batch-max-wait-ms=1`、`wal.order-batch-max-wait-ms=10`；
  - 水位：`wal.freeze-ack-watermark=25000`、`wal.freeze-watermark=40000`、`wal.settle-watermark=25000`（启动日志 `freezeAckWatermark=25000 freezeWatermark=40000 settleWatermark=25000`；WAL 入口按 10,000 条粒度占位，由 `FBRC`/`SBRC`/`FARC` 批次控制记录按消费条数回补水位）；`aeron.ipc.term.buffer.length=8m`、`wal.dir=./data/wal`；WAL 文件布局保持 4 个独立文件 / 4 条 writer 线程（`order/<slot>`、`account/<slot>`，各 Slot 一个 `MessageWalWriter`）；
  - 其余业务配置：`aeron.dir=./data/aeron`，`aeron.channel=aeron:ipc`，`aeron.dir-delete-on-start=true`。
- **JFR 分配采样参数**（仅采样、不修改业务行为）：
  - 配置文件：`logs/alloc-sample-only.jfc`（最小 profile：仅启用 `jdk.ObjectAllocationSample`，`throttle=300/s`、`stackTrace=true`；另启用 GC 元数据事件 `jdk.GarbageCollection`（threshold 0 ms）、`jdk.GCHeapSummary`、`jdk.G1HeapSummary`、`jdk.GCPhasePause`（threshold 0 ms），不启用其他 JFR 事件）；
  - 启动/停止：单体 `exchange monolith started` 后、driver START 前 6.39s 对单体 PID 执行 `jcmd <pid> JFR.start name=alloc settings=logs/alloc-sample-only.jfc duration=420s filename=logs/alloc-run-20261229-0001-400k-reuse2.jfr`，`LOADTEST_BATCH_DONE` 后执行 `jcmd <pid> JFR.stop name=alloc filename=...`；实际录制 **307.42s**，`duration=420s` 仅作兜底（提前启动避免 `jcmd` attach 与压测开局重合）；
  - 采集结果：JFR 文件 `alloc-run-20261229-0001-400k-reuse2.jfr`（2,630,208 B / 2.63 MB），89,828 个分配样本 / 加权 **167.85 GB**（约 0.546 GB/s；JFR 内部 span 340.136s，本机 JFR 时间戳相对墙钟线性拉伸约 +10.6%，仅用于对象构成/权重分析，不做时间分段）；排除压测客户端线程 `gateway-batch-test` 后 145.34 GB / 31,423 样本；实测采样开销 ≤0.3% CPU；
  - 聚合工具：`AllocAgg`（`jdk.jfr.consumer.RecordingFile` API，按类/线程/栈顶/类栈/8 段聚合），输出 `logs/alloc-run-20261229-0001-400k-reuse2-agg.json`。
- **采集方式**：
  - 队列：每 2s 调用 Admin `GET /api/admin/queues`，共 **151 次**有效采样（`-QueueGuard` 仅记录、不中止压测）；驱动同时每 2s 直采单体 `/queues`（`LOADTEST_QUEUE` 151 次），用于交叉核对瞬时峰值；
  - CPU：`scripts/monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 每 2s 记录整机系统与单体进程的 `cpu_core_pct`（核当量 %）、`cpu_total_pct`（占 8 逻辑核 %）、`working_set_mb`，仅采集 CPU、不执行 jstack；
  - 驱动日志、六流程埋点 JSON（`/flow-stats`、`/order-wal-stats`、`/account-wal-stats`）、`/order-lanes`、GC 日志由压测脚本自动保存，原始数据位于 `logs/`。

### 2.3 宿主机与磁盘前提

| 项目 | 前提数据 |
| --- | --- |
| CPU | Intel i7-8550U，4 物理核 / 8 逻辑核，15W |
| 内存 | 8 GB |
| 操作系统 | Windows 10（64 位） |
| JDK | Oracle JDK 21.0.9 |
| 压测盘 | HFS256GD9TNG-62A0A NVMe SSD，容量约 238.5 GiB，物理扇区 4096 B / 逻辑扇区 512 B |
| 卷 | C: NTFS（分配单元 4096 B）；WAL 与系统/压测驱动同卷 |
| 压测前磁盘余留 | 运行前执行 `clean-business-data.ps1`：删除旧 `data/wal` 683 文件 / **31,042.3 MiB**、旧 `data/aeron/publications` 26 文件 / **624.1 MiB**，共释放 **31,666.4 MiB**；清理后 `data/` 为空白状态冷启动（启动回放 `applied=0`），C: 剩余约 **84 GiB** |
| 压测后磁盘余留 | 本次写入 681 个 WAL 文件 / **32.504 GB（30.272 GiB）**，`data/aeron` 约 489 MB；C: 剩余约 **53 GiB**（高于 SSD 持续写退化阈值约 30 GiB）；本次生成的 WAL/Aeron 测试数据保留于 `data/` |
| 其他常驻 | MySQL80 服务（3306，Admin 使用，`SPRING_DATASOURCE_URL` 指向隔离测试库 `db_matching_flash_latency`，压测用户 id 829~860）；QuestDB 常驻（端口 9000/8812/9003/9009，不参与压测链路，历史写入已关闭，压测期间实测约 0.01 核） |
| 数据起点 | 从空白 WAL/Order/Shadow/Aeron publications 状态冷启动；Admin 就绪后监控页面规则本次为无桌面自动化场景显式跳过（`-SkipOpenMonitor`） |

## 3. 压测结果数据

### 3.1 驱动结论指标

| 指标 | 数值 |
| --- | ---: |
| target / requested / accepted | 120,000,000 / 120,000,000 / **120,000,000** |
| success_ratio | **1.0000** |
| verdict | **PASS**（`status=OK`） |
| achieved_rate | **399,156/s** |
| rejected / failed_batches | **0 / 0** |
| batches | **9,600 / 9,600** |
| elapsed_s | **300.634** |

### 3.2 batch HTTP 延迟

| 分位 | 延迟（ms） |
| --- | ---: |
| P50 | **488.33** |
| P90 | **634.71** |
| P99 | **1,749.80** |
| P99.9 | 3,362.33 |
| mean | 497.32 |
| max | 4,891.53 |

### 3.3 驱动进度采样（`LOADTEST_BATCH_PROGRESS`，响应受理口径）

| elapsed_s | accepted | achieved（累计平均）/s | batches | rejected |
| ---: | ---: | ---: | ---: | ---: |
| 10.1 | 2,700,000 | **266,237** | 216 | 0 |
| 20.1 | 6,912,500 | **343,081** | 553 | 0 |
| 30.2 | 11,975,000 | **397,143** | 958 | 0 |
| 40.2 | 16,000,000 | 398,382 | 1,280 | 0 |
| 60.2 | 24,000,000 | 398,828 | 1,920 | 0 |
| 90.3 | 36,062,500 | 399,276 | 2,885 | 0 |
| 120.4 | 48,125,000 | 399,766 | 3,850 | 0 |
| 150.4 | 60,162,500 | 399,998 | 4,813 | 0 |
| 180.5 | 72,262,500 | 400,263 | 5,781 | 0 |
| 210.6 | 84,400,000 | 400,784 | 6,752 | 0 |
| 240.6 | 96,400,000 | 400,664 | 7,712 | 0 |
| 270.6 | 108,400,000 | 400,567 | 8,672 | 0 |
| 300.6 | **120,000,000** | 399,163 | **9,600** | 0 |

- 进度特征：冷启动前 20–30s 含 JIT/类加载爬坡（10s 累计 266,237/s、20s 343,081/s），30.2s 达 397,143/s 后进入稳定 400k/s 节拍，90.3s 达 399,276/s；30s 后 10s 分段速率在 392k–410k/s 之间（末段 290.6–300.6s 含压测结束排空 360k/s）；全程 0 拒绝、0 失败批次。

## 4. 六流程大模块埋点耗时

### 4.1 六流程总表（驱动窗口 301.036s）

| flow | threads | count | total_s | avg_us/条 | busy（服务窗口） | 驱动窗口 busy | capacity events/s | capacity 单/s | required@400k | 名义余量 | task_s | idle_s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`order.update`** | 2 | 120,000,004 | **389.252** | **3.244** | 61.81% | **64.65%** | 616,567 | 616,567 | 64.88% | **1.54×** | 375.471 | 227.215 |
| **`wal.account`** | 1 | 360,000,036 | **129.554** | **0.360** | 41.14% | **43.04%** | 2,778,757 | 926,252 | 43.18% | **2.32×** | — | 183.498 |
| `wal.order` | 1 | 240,000,008 | 124.032 | 0.517 | 39.38% | 41.20% | 1,934,983 | 967,492 | 41.34% | 2.42× | — | 189.266 |
| `order.insert` | 2 | 120,000,004 | 243.068 | 2.026 | 38.59% | 40.37% | 987,379 | 987,379 | 40.51% | 2.47× | 202.539 | 373.313 |
| `account.settle` | 2 | 240,000,000 | 71.957 | 0.300 | 11.42% | 11.95% | 6,670,632 | 3,335,316 | 11.99% | 8.34× | — | — |
| `account.freeze` | 2 | 120,000,004 | 51.129 | 0.426 | 8.12% | 8.49% | 4,693,990 | 4,693,990 | 8.52% | 11.74× | — | — |

- 六流程忙碌墙钟合计 **1,008.993s = 3.35 个线程当量**（占驱动窗口 301.036s）。
- 口径：`totalMs/avgUs` 为线程墙钟耗时（含阻塞/背压等待），不等于 CPU 时间；服务窗口 elapsed：order 314,900.3ms、account 315,024.7ms、wal.order 314,923.7ms、wal.account 314,929.3ms（含启动与排空）；`busy（服务窗口）`为接口原始 `busyPct`，驱动窗口 busy = `totalMs / (301.036s × threads)`；`capacityEventsPerSec = threads × 1e6 / avgUs`；每单事件数：`wal.order` 2、`wal.account` 3、`account.settle` 2，其余 1。

### 4.2 等待拆解与纯处理能力

| flow | 粗粒度 total_s | 显式等待项 | 等待_s | 等待占比 | 非等待_s | 非等待 avg_us/条 | 纯处理容量（单/s） | 400k 需忙 | 纯处理余量 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wal.account` | 129.554 | `ring_publish.wait` **0s（0 次）** + `offer.wait` 4.735s（2,219 次，均 2.134ms） | **4.735** | **3.7%** | 124.819 | **0.347** | **961,389**（2.884M 记录/s ÷3） | 41.61% | **2.40×** |
| `order.update` | 389.252 | handler 280.381；剩余 108.871s 为批次解码/出站 encode/offer 及下游背压等待（无子埋点，不细分） | 含在剩余 108.871s 内 | — | handler 280.381 | **2.337**（handler-only） | **855,979**（2 线程 handler-only） | 46.74% | **2.14×** |
| `wal.order` | 124.032 | `offer.wait` 2.816s（insert，1,200 次）+ 1.204s（update，558 次）；`ring_publish.wait` 0 | **4.020** | **3.2%** | 120.012 | **0.500** | **999,901**（1.999M 记录/s ÷2） | 40.00% | **2.50×** |
| `order.insert` | 243.068 | 无显式等待计数（task 202.539s） | — | — | handler 160.913 | **1.341**（newOrder） | **1,491,487**（handler-only） | 26.82% | **3.73×** |
| `account.freeze` | 51.129 | 含回执 offer 背压（无单独计数） | — | — | — | **0.426** | **4,693,990** | 8.52% | **11.74×** |
| `account.settle` | 71.957 | — | — | — | — | **0.300** | **3,335,316** | 11.99% | **8.34×** |

### 4.3 逐消息 handler 耗时

| flow | count | total_s | avg_us/条 | max_ms |
| --- | ---: | ---: | ---: | ---: |
| `order.insert.newOrder` | 120,000,004 | 160.913 | 1.341 | 73.90 |
| `order.update.freezeAck` | 120,000,004 | 280.381 | 2.337 | 700.40 |
| `order.update.cancel` | 0 | 0 | 0 | 0 |
| `account.freeze` | 120,000,004 | 51.129 | 0.426 | 33.43 |
| `account.settle` | 240,000,000 | 71.957 | 0.300 | 73.90 |
| `account.release` | 0 | 0 | 0 | 0 |
| `account.deposit` | 32 | 0.019 | 589.1 | 15.11 |

### 4.4 Order 固定线程与 lane

| 线程 | records | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `order-slot-0-insert` | 60,000,002 | 121.417 | 186.769 | 38.56% | 40.33% |
| `order-slot-0-update` | 60,000,002 | **193.412** | 114.820 | 61.42% | **64.25%** |
| `order-slot-1-insert` | 60,000,002 | 121.651 | 186.545 | 38.63% | 40.41% |
| `order-slot-1-update` | 60,000,002 | **195.840** | 112.395 | 62.19% | **65.05%** |

| lane | executions | records | total_s | avg_ms | max_ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| insert | 125,051 | 120,000,004 | 202.539 | **1.620** | 76.54 |
| update | 129,585 | 120,000,004 | **375.471** | **2.897** | 702.31 |

- 两个 Order Slot 记录数完全均衡（各 60,000,002 条）；update lane 最大单批 702.31ms（slot0 702.31ms / slot1 683.26ms），insert lane 最大单批 76.54ms（slot0 69.75ms / slot1 76.54ms）；自适应凑批等待（`wal.order-batch-max-wait-ms=10`）下平均批大小约 926 条（update，129,585 批）/ 960 条（insert，125,051 批）。

### 4.5 Account 线程与 Slot 失衡

| 线程 | handled 命令数 | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `account-slot-0` | 120,000,016 | 74.490 | 233.661 | 23.65% | **24.74%** |
| `account-slot-1` | **240,000,020** | **140.709** | 167.462 | 44.67% | **46.74%** |

| 流程 / Slot | count | total_s | avg_us/条 |
| --- | ---: | ---: | ---: |
| `account.freeze` slot0 | 60,000,000 | 25.339 | 0.422 |
| `account.freeze` slot1 | 60,000,004 | 25.791 | 0.430 |
| `account.settle` slot0 | 60,000,000 | 17.742 | 0.296 |
| `account.settle` slot1 | **180,000,000** | **54.215** | **0.301** |
| `account.deposit` slot0 / slot1 | 16 / 16 | 0.002 / 0.016 | 154.5 / 1,023.8 |
| `account.release` slot0 / slot1 | 0 / 0 | 0 | — |

- `account-slot-1` 驱动窗口 busy **46.74%**、`account-slot-0` **24.74%**，低于 Order update lane（64.25%–65.05%）。失衡原因：4 个 maker 种子账户（userId 829/837/845/853）均为奇数，全部路由到 Account Slot 1；被动方（maker）腿占全部订单量 50% 全部落 slot1，叠加 taker 自身腿形成命令量 240.0M vs 120.0M、`account.settle` 3:1、account WAL 记录量 240.0M vs 120.0M（2.0 倍）的分布。
- Account 线程 busy（74.490+140.709=215.199s）高于 `account.freeze`+`account.settle` handler 合计（51.129+71.957=123.086s），差额约 92.1s 为每入站批次 `FARC` 控制记录发送、`flushFundsFlow`、信封解码与轮询框架开销。

## 5. CPU busy 窗口采集

采样子集：`monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 在驱动窗口 301.036s 内取得 **151 个有效区间**（有效加权时长 300.30s）。`avg_core_pct = Σ(cpu_core_pct × dt)/Σdt`（100% = 1 个逻辑核满载，8 逻辑核上限 = 800%）；`busy_core_s = Σ(cpu_core_pct/100 × dt)`。

### 5.1 驱动窗口 CPU 汇总

| 范围 | 有效采样 | 平均核当量%（占 8 逻辑核） | busy core·s | 占 8 核满载忙时 | p50 / p90 / p99 / max（占 8 核） |
| --- | ---: | ---: | ---: | ---: | --- |
| 单体 JVM `exchange-monolith` | 151 | **421.24%（52.65%，4.21 核）** | **1,264.96** | 158.1s（满 8 核等效） | 49.99% / 70.08% / **81.25%** / **82.45%**（峰值 **659.63%** core） |
| 整机系统 `_Total` | 151 | **477.15%（59.64%，4.77 核）** | **1,432.85** | 179.1s（满 8 核等效） | **55.69% / 82.89% / 97.16% / 98.92%** |

整机系统 CPU 时长分布：

| 阈值（占 8 逻辑核） | 累计时长 | 占驱动窗口 |
| --- | ---: | ---: |
| ≥70% | 38.0s | 12.6% |
| ≥80% | 32.0s | 10.6% |
| **≥90%** | **18.0s** | **6.0%** |
| ≥95% | 10.0s | 3.3% |
| **≥99%** | **0s** | **0.0%** |

- 单体进程达到核当量阈值时长：≥375% core（47% × 8 核）**268.0s（89.0%）**、≥450% core（56%）**40.0s（13.3%）**、≥525% core（66%）**32.0s（10.6%）**、≥600% core（75%）**22.0s（7.3%，集中在 0–30s 启动阶段）**。
- 平均 CPU 分布：单体 **4.21 核** + 其余 **0.56 核**（压测驱动 JVM、OS、Taskmgr/终端、Admin/QueueGuard、CPU 采样等）= 整机 **4.77 核（59.64%）**；平均剩余约 3.23 个逻辑核空闲，整机未饱和。峰值时段单体最高 659.63% core（82.45% × 8 核）。
- 单体进程工作集峰值 **4,756.0 MB**；无 OOM。独立非桌面目录运行期间 `TGitCache` CPU 增量 0s、`explorer` 增量 1.0s/301s，未对 CPU 采样造成扫描干扰。

### 5.2 每 30s CPU 时序

| 窗口（驱动 elapsed） | 单体平均 core%（核当量） | 单体 busy core·s | 系统平均 core%（占 8 核） | 系统 busy core·s |
| --- | ---: | ---: | ---: | ---: |
| 0–30s | 612.1% | 185.5 | 720.1%（90.0%） | 218.2 |
| 30–60s | 422.7% | 126.8 | 474.7%（59.3%） | 142.4 |
| 60–90s | 403.9% | 121.3 | 448.3%（56.0%） | 134.6 |
| 90–120s | 414.5% | 124.2 | 468.8%（58.6%） | 140.5 |
| 120–150s | 397.9% | 119.3 | 441.3%（55.2%） | 132.4 |
| 150–180s | 388.7% | 116.6 | 430.5%（53.8%） | 129.2 |
| 180–210s | 398.6% | 119.6 | 442.4%（55.3%） | 132.7 |
| 210–240s | 406.8% | 122.1 | 481.3%（60.2%） | 144.4 |
| 240–270s | 391.0% | 117.3 | 445.9%（55.7%） | 133.8 |
| 270–300s | 374.3% | 112.3 | 415.9%（52.0%） | 124.7 |

- CPU 与吞吐阶段对应：0–30s 单体 612.1% 对应冷启动 JIT/堆增长（整机 720.1%）；30–270s 单体稳定在 374%–423% core 左右，同时保持约 400k/s 累计节拍；270–300s 单体 374.3%，整机 415.9%（其余进程约 0.42 核），均远未达到 8 核满载。

### 5.3 CPU 预算口径说明

- 单体进程 CPU busy **1,264.96 core·s**；六流程粗粒度墙钟忙碌合计 **1,008.993 thread·s**；Account 两线程 busy 合计 215.199s 中超出 `account.freeze`/`account.settle` handler 计时的部分约 **92.1 thread·s**（不计入六流程 coarse）；其余单体线程（4 个 WAL writer、Aeron driver、Gateway batch HTTP/结果消费、Admin、History、MarketData、GC/JIT 等）约 **163.9 core·s**。
- 六流程墙钟 busy 为线程墙钟（含阻塞等待），与 OS 进程 CPU 时间口径不同，仅作量级参照。

## 6. WAL 落盘、队列与 GC

### 6.1 WAL 落盘吞吐

| 指标 | 数值 |
| --- | ---: |
| WAL 文件数 / 总字节 | **681 个 / 32,504,236,784 B（32.504 GB / 30.272 GiB）** |
| 驱动窗口平均写入带宽 | **107.97 MB/s（102.97 MiB/s）** |
| WAL 记录数（`wal.order` 240,000,008 + `wal.account` 360,000,036） | **600,000,044 条** |
| 记录写入速率 | **1,993,117 条/s** |
| 每单字节 / 记录数 | **270.87 B/单**、**5 条记录/单** |
| 400k/s 名义需求 | 2,000,000 记录/s、**108.35 MB/s（103.33 MiB/s）** |
| 实测 / 名义需求 | **99.6%**（与 achieved_rate 399,156/s 一致） |

| WAL 目录 | 文件数 | 字节数 |
| --- | ---: | ---: |
| `order\0` | 128 | 7,181,181,432 B（7.181 GB） |
| `order\1` | 127 | 7,180,949,020 B（7.181 GB） |
| `account\0` | 153 | 5,887,911,444 B（5.888 GB） |
| `account\1` | 273 | 12,254,194,888 B（12.254 GB） |
| **合计** | **681** | **32,504,236,784 B（32.504 GB）** |

- 4 个并发写入线程模型：4 个 Slot（order-0/1、account-0/1）各 1 个 `MessageWalWriter`；每文件滚动 1,000 个批次（`wal.batch-records-per-file=1000`）；`writeBuffer` 64 KiB 合并 `channel.write`；`forceIfDue` 在待提交 ≥8,192 条（`wal.force-batch-records=8192`）或首条待提交等待 ≥30ms（`wal.commit-interval-ms=30`）时执行 `flush + channel.force(false)`。

### 6.2 WAL Slot writer 待提交记录（`writer-pending-records`，软容量 8192）

Admin `/api/admin/queues` 每 2s 采样（151 次）：

| 队列 | 平均 / 容量 | 峰值 / 容量 | 峰值记录数（时刻） | 首次 ≥10× | 首次 ≥100× |
| --- | ---: | ---: | ---: | ---: | ---: |
| `wal-account-slot-1-writer-pending-records` | **0.77×** | **2.86×** | **23,461 @235.3s** | — | — |
| `wal-account-slot-0-writer-pending-records` | 0.59× | 2.13× | 17,448 @104.6s | — | — |
| `wal-order-slot-0-writer-pending-records` | 0.57× | 2.56× | 21,000 @131.2s | — | — |
| `wal-order-slot-1-writer-pending-records` | 0.60× | 2.03× | 16,623 @178.2s | — | — |

- 软容量 8192 条；≥1×（≥8192 条）的采样次数分别为 account-slot-1 **60/151**、account-slot-0 43/151、order-slot-0 40/151、order-slot-1 39/151；全部 4 个 writer 全程无 ≥10× 时刻，均值 0.57–0.77×。
- 驱动侧每 2s 直采单体 `/queues`（151 次，与 Admin 聚合请求存在亚秒相位差）捕捉到更高瞬时峰值：`wal-account-slot-1-writer-pending-records` **31,166（3.80× @242.1s）**、`wal-account-slot-0` 22,036（2.69× @152.1s）、`wal-order-slot-1` 21,000（2.56× @152.1s）、`wal-order-slot-0` 16,789（2.05× @214.1s），同样全程无 ≥10×；说明 pending 短时抖动（毫秒级）存在但幅度可控（均 <4×，软容量 8192）。

### 6.3 队列占用（151 次采样，每 2s 一次）

| 队列 | mean | max | max records | 满采样 | 首次满 / 末次满（elapsed） |
| --- | ---: | ---: | ---: | ---: | --- |
| `order-submit-wal-aeron` | 0.6724 | 1.0000 | 4,194,688 | **83/151** | 8.2s / 302.6s |
| `account-freeze-wal-aeron` | 0.0554 | 0.4299 | 1,516,992 | 0/151 | — |
| `account-settle-wal-aeron` | 0.0102 | 0.1172 | 434,432 | **0/151** | — |
| `account-funds-flow-aeron` | 0.0248 | 0.4033 | 1,691,584 | 0/151 | — |
| `account-slot-0-aeron` | 0.0067 | 0.1006 | 406,336 | 0/151 | — |
| `account-slot-1-aeron` | 0.0275 | 0.1880 | 647,968 | **0/151** | — |
| `order-update-slot-0-aeron` | 0.0652 | 0.2388 | 916,576 | 0/151 | — |
| `order-update-slot-1-aeron` | 0.0643 | 0.2577 | 989,152 | **0/151** | — |
| `order-insert-slot-0-aeron` | 0.0428 | 0.3342 | 1,282,496 | 0/151 | — |
| `order-insert-slot-1-aeron` | 0.0540 | 0.3960 | 1,518,784 | 0/151 | — |
| `order-freeze-ack-wal-aeron` | 0.0301 | 0.2392 | 1,003,232 | 0/151 | — |
| `order-notification-aeron` | 0.0030 | 0.0754 | 287,232 | 0/151 | — |
| `order-slot-0-history-aeron` | 0.0017 | 0.0387 | 143,296 | 0/151 | — |
| `order-slot-0-trade-aeron` | 0.0029 | 0.0334 | 124,928 | 0/151 | — |
| `order-slot-1-history-aeron` | 0.0014 | 0.0348 | 143,296 | 0/151 | — |
| `order-slot-1-trade-aeron` | 0.0029 | 0.0338 | 124,928 | 0/151 | — |
| `wal-account-slot-1-ring` | 0.0027 | 0.0225 | 23 | **0/151** | — |
| `wal-account-slot-0-ring` | 0.0012 | 0.0166 | 17 | 0/151 | — |
| `wal-order-slot-0-ring` | 0.0010 | 0.0137 | 14 | 0/151 | — |
| `wal-order-slot-1-ring` | 0.0011 | 0.0146 | 15 | 0/151 | — |
| `gateway-batch-http-active` | 0.2601 | 0.5000 | 32 | 0/151 | — |
| `wal-consumed-progress-queue` | 0.0003 | 0.0035 | 58 | 0/151 | — |

- 其他队列：`marketdata-tick-aeron` 最大 384 条（驱动直采 256 条）、`orderbook-snapshot-aeron` 最大 256 条，均 0 满；Admin 接口中水位计数 capacity=0 被 QueueGuard 过滤，驱动端 `/queues` 采样记录 `wal-freeze-watermark-records` max=40,000、`wal-freeze-ack-watermark-records` max=25,000、`wal-settle-watermark-records` max=25,000（均未越过初值）。
- `gateway-batch-http-active` 为 64 线程池，最大 32 个并发 `/batchTest` 请求（32 个压测用户）。
- 队列结论：仅入口队列 `order-submit-wal-aeron` 出现满载（83/151 次），对应 Gateway 以 400k/s 名义速率持续压入 Order Submit WAL 的正常入口背压；WAL Slot ring（4 条）、`account-settle-wal-aeron`、`order-update-slot-1-aeron`、`account-slot-1-aeron` 等下游队列均未满，`account-settle-wal-aeron` 平均占用仅 1.02%、峰值 11.72%；`account-slot-1-aeron` 平均占用 2.75%、峰值 18.80%；`order-submit-wal-aeron` 峰值时刻 182.3s 达 4,194,688 条。

### 6.4 WAL consumer 计数与子阶段

**`wal.order`（1 线程，驱动窗口 busy 41.20%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（newOrder 120,000,004 + freezeAck 120,000,004 + cancel 0） | **240,000,008** |
| 粗粒度 total / avg / idle | **124.032s / 0.517µs/条 / 189.266s** |
| `loop.poll.freeze-ack` / `poll.submit` / `flush-due` | 55.723s / 65.171s / 2.558s |
| `loop.busy` 最大值 | 77.25ms |
| insert `ingress.total` / `flush.total` | 31.321s / 0.261µs；19.947s（125,051 批，159.51µs/批） |
| insert `flush.encode` / `flush.offer`（含 `offer.wait`） | 6.634s；7.213s（2.816s / 1,200 次） |
| update `ingress.total` / `flush.total` | 30.645s / 0.255µs；12.170s（129,585 批，93.91µs/批） |
| update `flush.encode` / `flush.offer`（含 `offer.wait`） | 4.032s；3.294s（1.204s / 558 次） |
| `ring_publish.wait` insert / update | 0 / 0 |
| 轮询轮次 / submit 水位跳过轮次 | 138,800 / 10,282（7.41%） |
| `freezeAckPollSkippedRounds` / `submitSettlePollSkippedRounds` | 39,727 / 51,669 |
| 零分片轮次 | 102,769 |
| `decoded=consumed=distributed=persisted` / `errors` | **240,000,008 / 0** |
| FARC 批次记录 / 回补记录数 | 425,098 条 / 360,000,036 条（`freezeAckBatchRecords` / `freezeAckBatchRestoredRecords`） |
| 快照水位 | freeze 40,000 / freezeAck 25,000 / settle 25,000 |

**`wal.account`（1 线程，驱动窗口 busy 43.04%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（freeze 120,000,004 + settle 240,000,000 + release 0 + deposit 32） | **360,000,036** |
| 粗粒度 total / avg / idle | **129.554s / 0.360µs/条 / 183.498s** |
| `loop.poll.settle` / `poll.freeze` / `flush-due` | 64.871s / 34.148s / 30.022s |
| 轮询轮次 / 批次 / 平均批大小 | 175,146 / 425,098 / 846.9 条/批 |
| `ingress` | 54.535s / 0.151µs/条 |
| `flush.total` | 2.836s / 6.672µs/批 |
| ├ `flush.ring_publish`（含 `ring_publish.wait`） | 2.297s；`wait` **0s / 0 次** |
| ├ `flush.envelope_encode` | 15.895s / 37.39µs/批（注：`flush.total` 与子项计时存在已知口径差异） |
| ├ `flush.offer`（含 `offer.wait`） | 11.877s；`offer.wait` 4.735s / 2,219 次，均 2.134ms |
| └ `flush.assign` | 0.039s |
| `freezePollSkippedRounds` | 61,820 / 175,146（35.30%） |
| `settlePollSkippedRounds` | 0 |
| `batch.decode` / `message.dispatch` / `message.copy` | 3.183s（374,653 次）/ 86.247s（629,289 次）/ 2.160s（629,289 次） |
| SBRC 批次记录 / 回补记录数 | 129,585 条 / 120,000,004 条（`settleBatchRecords` / `settleBatchRestoredRecords`） |
| FBRC 批次记录 / 回补记录数 | 125,051 条 / 120,000,004 条（`freezeBatchRecords` / `freezeBatchRestoredRecords`） |
| `zeroFragmentRounds` | 98,567 |
| `decoded=consumed=distributed=persisted` / `errors` | **360,000,036 / 0** |

- 水位跳过轮次（`submitPollSkippedRounds` 7.41%、`freezePollSkippedRounds` 35.30%）是水位/批次控制逻辑的主动限流：在途配额满时跳过该轮 poll、由 `FBRC`/`SBRC`/`FARC` 批次控制记录按 `consumedCount` 批量回补；`settlePollSkippedRounds=0`（settle 入口不受门控）；队列与 writer pending 保持低位、吞吐全程 400k/s，属于有效流控而非饥饿。

### 6.5 GC 与内存

| 指标 | 数值 |
| --- | ---: |
| GC / 堆 | G1GC，`-Xmx3072m` |
| 驱动窗口内暂停总次数 / 总耗时 | **553 次 / 2,745.13 ms（占驱动窗口 0.912%）** |
| Young GC | 299 次，2,275.63 ms，均 **7.61 ms**，最大 21.03 ms |
| Remark | 127 次，443.42 ms，均 3.49 ms，最大 18.20 ms |
| Cleanup | 127 次，26.08 ms，均 0.21 ms，最大 0.66 ms |
| Full GC | **0 次** |
| Evacuation Failure | **1 次**：GC(409) @247.567s，3069M→2028M(3072M)，21.031 ms（Humongous 1160→772，Old 37→242；`OrderIndex` 2^26 扩容同刻） |
| GC 后存活堆（30s 桶最大） | 0–30s 374M、30–60s 672M、60–90s 581M、90–120s 1,287M、120–150s 963M、150–180s 964M、180–210s 966M、210–240s **2,435M（全程最大）**、240–270s 1,758M、270–300s 1,733M |
| 单体进程工作集最大 | 4,756.0 MB |
| JFR 覆盖窗口（307.42s） | Young 303 次（2,303.48 ms，均 7.60 / 最大 21.03 ms）；Remark 128 次 / 463.44 ms；Cleanup 128 次 / 26.25 ms；总 STW 2,793.17 ms / **0.909%**；实际回收 156.01 GiB = 167.50 GB / 0.545 GB/s（每单 1.396 KB）；Full GC 0 |
| 末次 Young 后堆构成 | Eden 640→0（632 regions）、Survivor 4→8（81）、Old 38、Humongous **772 regions（1,536 MB）** → 1,634 MB / cap 3,072 MB |

- 300s 长跑下 G1 自适应扩大 Eden（约 632–640 regions），单次 Young 回收平均约 533.9 MB，Young 频率 0.99 次/s，总 STW 占比 0.91%–0.92%；每单 GC 回收 1.395 KB 与 JFR 每单分配 1.399 KB 一致（JFR 估算 167.85 GB vs GC 实际回收 167.41 GB，差 0.3%，GC/JFR=0.997）。
- 留存堆以 Humongous 区（772 regions = 1,536 MB）为主，来自 `OrderIndex` 每引擎 2^26 扩容（`long[67,108,864]` 512 MB + `int[67,108,864]` 256 MB × 2 引擎）；Old 仅 38 regions；扩容约在 247.6s 与 Young GC 重合时触发 1 次 Evacuation Failure（21.03ms，旧 2^25 数组回收后 Humongous 由 1160 回落至 772 regions）。

### 6.6 JFR 对象分配采样

- **参数与录制**：`logs/alloc-sample-only.jfc`，仅 `jdk.ObjectAllocationSample`（throttle **300/s**、stackTrace true）+ `jdk.GarbageCollection`（threshold 0 ms）/ `jdk.GCHeapSummary` / `jdk.G1HeapSummary` / `jdk.GCPhasePause`（threshold 0 ms）；`jcmd <pid> JFR.start name=alloc settings=logs/alloc-sample-only.jfc duration=420s filename=logs/alloc-run-20261229-0001-400k-reuse2.jfr`（driver START 前 6.39s）→ `jcmd <pid> JFR.stop name=alloc`（DONE 后）；实际 **307.42s**；JFR 文件 2,630,208 B（2.63 MB），**89,828 样本 / 167.85 GB**（实际速率 0.546 GB/s；JFR span 340.136s，本机时间戳拉伸 +10.6%，不用于时间分段）；排除压测客户端线程 `gateway-batch-test` 后 145.34 GB / 31,423 样本。
- **每单分配**：全 JVM **1.399 KB/单**（167.85 GB / 120M 单；服务端 excl-bench 1.211 KB/单）；与 GC 窗口每单回收 **1.395 KB** 一致。客户端线程 `gateway-batch-test` 22.51 GB（13.41%，58,405 样本），为进程内压测客户端，服务端不可消除。

按类 Top 15（全 JVM）：

| # | 类 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `byte[]` | 34.77% | 58.36 GB | 28,384 |
| 2 | `com.exchange.common.api.OrderRequest` | 11.76% | 19.73 GB | 24,546 |
| 3 | `com.exchange.common.entity.OrderRecord` | 9.06% | 15.20 GB | 1,308 |
| 4 | `com.exchange.common.rpc.AccountCommandCodec$Freeze` | 7.55% | 12.68 GB | 2,242 |
| 5 | `java.util.concurrent.ConcurrentHashMap$Node` | 7.07% | 11.87 GB | 984 |
| 6 | `java.lang.Long` | 5.80% | 9.74 GB | 1,223 |
| 7 | `com.exchange.common.rpc.OrderIngressCodec$FreezeAck` | 4.61% | 7.74 GB | 1,015 |
| 8 | `java.lang.Object[]` | 3.70% | 6.21 GB | 1,344 |
| 9 | `java.lang.String` | 3.21% | 5.39 GB | 5,754 |
| 10 | `long[]` | 2.93% | 4.92 GB | 4,053 |
| 11 | `com.exchange.common.rpc.OrderIngressCodec$NewOrder` | 2.26% | 3.80 GB | 315 |
| 12 | `org.agrona.concurrent.UnsafeBuffer` | 1.67% | 2.80 GB | 8,498 |
| 13 | `OrderServiceImpl$$Lambda`（#1） | 1.09% | 1.84 GB | 153 |
| 14 | `OrderServiceImpl$$Lambda`（#2） | 0.98% | 1.64 GB | 134 |
| 15 | `int[]` | 0.89% | 1.50 GB | 1,374 |

- Top5 **70.21%** / Top10 **90.46%** / Top20 **98.79%** / Top30 99.39%；服务端 excl-bench 类 Top：`byte[]` 52.69 GB（36.25%）、`OrderRecord` 15.20（10.46%）、`Freeze` 12.68（8.72%）、`CHM$Node` 11.87（8.17%）、`OrderRequest` 11.34（7.81%）、`Long` 9.74（6.70%）、`FreezeAck` 7.74（5.33%）、`Object[]` 6.20（4.27%）、`NewOrder` 3.80（2.62%）、`String` 3.59（2.47%）、`long[]` 2.28（1.57%）、`int[]` 1.49（1.03%）。`FundsFlowRecord`、`TradeHistoryRecord`、`OrderHistoryRecord`、`AccountCommandCodec$SettleFill`、`TradeRecord`、`OrderResult`（服务端）、`TradeFill`、`DataInputStream`、`HashMap$Node` 等均 0 样本。

按栈顶分配点 Top 15（全 JVM）：

| # | 栈顶分配点 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `WalService$QueueConsumer.lambda$orderFragmentHandler$0:1777` | 10.57% | 17.75 GB | 1,603 |
| 2 | `OrderServiceImpl.newRecord:896` | 9.06% | 15.20 GB | 1,308 |
| 3 | `OrderIngressCodec.decodeNewOrder:385` | 9.02% | 15.14 GB | 1,244 |
| 4 | `AeronOrderServer$SlotAgent.lambda$runLane$3:1331` | 7.49% | 12.56 GB | 1,069 |
| 5 | `java.util.concurrent.ConcurrentHashMap.putVal:1019` | 5.82% | 9.76 GB | 825 |
| 6 | `java.lang.Long.valueOf:1206` | 5.80% | 9.74 GB | 1,223 |
| 7 | `com.exchange.history.OrderHistoryConsumer.onBatch:106` | 5.01% | 8.40 GB | 3,076 |
| 8 | `AeronOrderHandler.assignOrderId:172`（客户端） | 4.97% | 8.34 GB | 23,455 |
| 9 | `OrderIngressCodec.decodeFreezeAck:426` | 4.61% | 7.74 GB | 1,015 |
| 10 | `com.exchange.history.TradeHistoryConsumer.onBatch:106` | 4.36% | 7.32 GB | 2,984 |
| 11 | `AccountCommandCodec.decode:443`（Freeze 解码，未池化） | 3.98% | 6.67 GB | 1,720 |
| 12 | `AeronOrderServer$SlotAgent.freeze:1881`（Freeze 产出） | 3.58% | 6.01 GB | 522 |
| 13 | `java.util.Arrays.copyOfRangeByte:3863` | 3.54% | 5.94 GB | 587 |
| 14 | `jdk.internal.misc.Unsafe.allocateUninitializedArray:1380` | 3.30% | 5.55 GB | 15,369 |
| 15 | `OrderIngressCodec.decodeModifiedUtf8:461` | 2.08% | 3.50 GB | 300 |
| — | `DirectMethodHandle.allocateInstance:501` | 2.07% | 3.47 GB | 390 |
| — | `AeronOrderHandler.offer:228` | 1.64% | 2.76 GB | 8,393 |
| — | `GatewayBatchTester.measuredBatchTest:47`（客户端） | 1.58% | 2.65 GB | 3,879 |
| — | `OrderIndex.allocate:27 / :28`（2^26 扩容） | 1.33% / 0.59% | 2.23 / 0.99 GB | 15 / 13 |
| — | `java.util.Arrays.copyOf:3482` | 1.43% | 2.40 GB | 453 |

按线程 Top 8（全 JVM）：

| # | 线程 | 占比（GB） |
|---:|---|---:|
| 1 | `order-slot-1-insert` | 23.00%（38.61） |
| 2 | `order-slot-0-insert` | 23.00%（38.60） |
| 3 | `gateway-batch-test`（压测客户端） | 13.41%（22.51） |
| 4 | `wal-order-consumer` | 12.80%（21.48） |
| 5 | `order-slot-1-update` | 6.26%（10.50） |
| 6 | `order-slot-0-update` | 6.25%（10.49） |
| 7 | `history-order-consumer` | 5.01%（8.40） |
| 8 | `history-trade-consumer` | 4.36%（7.32） |

- 其余服务端线程：`account-slot-1` 3.48 GB（2.07%）、`account-slot-0` 3.43 GB（2.04%）、`wal-consumed-tracker` 0.81 GB（0.48%）、`wal-account-consumer` 0.22 GB（0.13%）、`marketdata-tick-consumer` 0.15 GB（0.09%）；`gateway-order-results` 与 `marketdata-trade-consumer` 已无采样（线程删除/复用后无写路径分配）。
- 8 段样本序号均分构成稳定（`byte[]` 32.66%–37.35%、`OrderRequest` 9.24%–13.93%、`OrderRecord` 7.44%–11.28%，各段 Top 类一致）；类/线程级权重存在采样估算波动，评估以总量（167.85 GB）、每单分配（1.399 KB）、GC 每单回收（1.395 KB）与具体热点对象/栈为准。

## 7. 瓶颈结论与优化建议

### 7.1 瓶颈结论

1. **压测目标达成**：120,000,000 单全部受理（100%）、0 拒绝、0 失败批次、9,600/9,600 批；`achieved_rate=399,156/s`（elapsed 300.634s），batch HTTP P50/P90/P99 = 488.33 / 634.71 / 1,749.80ms，mean 497.32ms。
2. **稳态吞吐稳定在 400k/s 节拍**：10s 累计 266,237/s、20s 343,081/s、30.2s 达 397,143/s、90.3s 达 399,276/s；30s 后 10s 分段速率 392k–410k/s，无开局积压与追赶段（前 20–30s 为 JIT/类加载冷启动爬坡）。
3. **WAL 侧阻塞与积压保持低位**：`wal.account` 显式等待 4.735s（3.7%，`ring_publish.wait` 0 次、`offer.wait` 2,219 次），`wal.order` 显式等待 4.020s；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending（Admin 2s 采样）均值 0.57–0.77×、峰值 2.03–2.86×，无 ≥10×；驱动直采峰值 2.05–3.80×（均为毫秒级瞬时抖动）；WAL 写入 107.97 MB/s、32.504 GB（270.87 B/单、5 条记录/单），C: 压测后剩余 53 GB。
4. **最热单线程为 `order-slot-1-update`（65.05% 驱动窗口 busy）**：`order-slot-0-update` 64.25%，两 Order Slot 记录数完全均衡（各 60,000,002 条）；`order.update.freezeAck` handler 2.337µs/单、`order.insert.newOrder` 1.341µs/单；`account-slot-1` 驱动窗口 busy 46.74%（settle 3:1 失衡：slot1 180.0M vs slot0 60.0M、account WAL 记录 2.0 倍），低于 Order update 线程（slot0 24.74%）。
5. **CPU 未持续饱和**：单体平均 4.21 核（52.65% × 8），30s 后稳态 374%–423% core（峰值 659.63% core / 82.45% 出现在启动阶段）；整机平均 4.77 核（59.64% × 8），≥90% 累计 18.0s（6.0%）、≥99% 累计 0s；其余进程平均 0.56 核（压测驱动/OS/Admin/监控等，独立非桌面目录运行无桌面扫描干扰）。
6. **六流程纯计算余量充足**：`order.update` 最低 coarse 余量 1.54×（handler-only 2.14×）；`wal.account` 纯处理 0.347µs/条（余量 2.40×）；`wal.order` 0.500µs/条（2.50×）；`order.insert` handler-only 1.341µs（3.73×）；`account.freeze` 0.426µs（11.74×）；`account.settle` 0.300µs（8.34×）。
7. **WAL 带宽与磁盘**：实测 107.97 MB/s vs 400k/s 名义需求 108.35 MB/s（99.6%，与 achieved_rate 一致）；每单 270.87 B、5 条记录；写 681 文件 / 32.504 GB，C: 剩余 53 GB（高于约 30 GiB 的 SSD 持续写退化阈值）；WAL 写量与文件数主要由 `wal.order`/`wal.account` 每单 5 条记录与 account 2:1 负载分布决定。
8. **GC 与内存**：暂停 553 次 / 2,745.13ms（0.912%），Young 均 7.61ms / 最大 21.03ms，Full GC 0，Evacuation Failure 1 次（21.03ms，OrderIndex 2^26 扩容同刻）；GC 后存活堆峰值 2,435MB，进程工作集峰值 4,756.0MB；JFR 窗口 STW 0.91%，每单分配 1.399 KB、回收 1.395 KB；末次 Young 后 Humongous 772 regions（1,536 MB）、Old 38 regions，G1 在 300s 长跑下将 Eden 扩至约 640 regions。
9. **分配构成**：`byte[]` 34.77% 居首，最大栈顶为 `orderFragmentHandler:1777` 10.57%（17.75 GB，Order 入站 payload 拷贝）；对象侧 `OrderRequest` 11.76%（含客户端；服务端 7.81%）、`OrderRecord` 9.06%（服务端 10.46%）、`Freeze` 7.55%、`CHM$Node` 7.07%、`Long` 5.80%；`order-slot-0/1-insert` 合计 77.21 GB 为最大线程组，其次 `wal-order-consumer` 21.48 GB、`order-slot-0/1-update` 20.99 GB、`history-order/trade-consumer` 15.72 GB。

### 7.2 配置与优化建议

1. **保持当前配置**：`wal.force-batch-records=8192` + `wal.commit-interval-ms=30` 已稳定支撑 400k/s × 300s；如需更高吞吐，先评估 `16384 条 / 60ms`（单次 force 延迟约 30–60ms、故障未落盘窗口更大）。
2. **Account Slot 均衡（高优先级）**：把 4 个 maker 种子账户按 userId 奇偶/负载均衡分布到 2 个 Account Slot；均衡后每槽约 1.5 条 account WAL 记录/单（约 180M 条），可降低 `account-slot-1` 的 46.74% 驱动窗口 busy 与 account WAL 写量/文件体积（当前 account\1 12.254 GB vs account\0 5.888 GB）。
3. **降低 Account 线程级开销**：Account 线程 busy 合计 215.2s 中约 92.1s 不在 handler 计时内（每批次 FARC 控制记录 + `flushFundsFlow` + 信封解码等）；可评估多批次合并回补 FARC、减少每批 offer 次数。
4. **继续降低剩余分配热点**（按收益排序）：
   - `wal-order-consumer` **`orderFragmentHandler:1777` 10.57%（17.75 GB）**：Order 入站仍逐条 `new byte[length]` payload 拷贝，可复用连续缓冲/切片视图；
   - `order-slot-0/1-insert`（合计 77.21 GB）：`OrderRecord` **9.06%（15.20 GB，`newRecord:896`）**、`OrderRequest`/`NewOrder`（`decodeNewOrder:385` 9.02% 15.14 GB）、`Freeze` **7.55%（12.68 GB：`AccountCommandCodec.decode:443` 6.67 + `SlotAgent.freeze:1881` 6.01）**、`FreezeAck` 4.61%（7.74 GB）、`SlotAgent.runLane:1331` 7.49%（12.56 GB）、索引 `CHM$Node` 7.07%（11.87 GB）与 `Long` 5.80%（9.74 GB，`CHM.putVal` 9.76 + `Long.valueOf` 9.74）；可优先对 Freeze/OrderRecord/FreezeAck/NewOrder 做池化或 `decodeInto` 复用，索引侧改原始类型/侵入式链表；
   - `history-order-consumer` / `history-trade-consumer` `onBatch:106` 合计 **9.37%（15.72 GB）**：payload 拷贝复用；
   - `order-slot-0/1-update` 20.99 GB 中剩余 `OrderRecord`/`Long`/correlated 等对象与 `Arrays.copyOfRangeByte`；客户端 `gateway-batch-test` 22.51 GB 属压测进程内客户端，服务端不可消除。
5. **WAL 结构性降带宽**：可选批次化 WAL 记录或压缩 payload，降低 5 条记录/单与每条固定头部开销；WAL 应与系统盘分离、保持 ≥100 GiB 或 ≥40% 剩余空间。
6. **压测环境要求**：压测应在**独立非桌面文件夹 `<home>/mf-bench`**（例如 `C:\Users\ljf\mf-bench`）运行，避开桌面仓库目录被 TortoiseGit（`TGitCache`）/Explorer 扫描造成的额外 CPU 占用（约 2–3 核）；运行前清理旧业务数据与 Aeron publications，保持冷启动状态一致；JFR 采样仅启用最小事件集（`ObjectAllocationSample` 300/s + GC 事件），并在 driver START 前启动（避免 `jcmd` attach 与开局背压超时冲突），避免影响延迟测量。
7. **持续观测项**：`writer-pending-records`（容量 8192，是否持续 >10×）、`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`order-submit-wal-aeron`、三个水位计数（`wal-freeze-watermark-records` / `wal-freeze-ack-watermark-records` / `wal-settle-watermark-records`）、六流程驱动窗口 busy 与 skip 轮次、整机/单体 CPU 窗口忙时与 GC 暂停占比、JFR 分配每单字节与 Top 类/栈帧。
8. **OrderIndex / Humongous 观察项（Evacuation Failure 风险）**：`OrderIndex` 墓碑删除且只扩容不缩容，每引擎 60M 单下在 ~247s 从 2^25 扩容到 2^26（`long[67,108,864]` 512 MB + `int[67,108,864]` 256 MB × 2 引擎 = 1,536 MB 常驻，Humongous 772 regions），扩容与 Young GC 重合触发 1 次 Evacuation Failure（21.03ms）；建议后续评估墓碑压缩/周期缩容或替代索引结构。

---

## 8. 原始数据与产物

- 驱动/统计：仓库 `logs/loadtest-batchtest-20261229-000117.log`、`...-order-flow-stats.json`、`...-account-flow-stats.json`、`...-order-lanes.json`、`...-wal-order-stats.json`、`...-wal-account-stats.json`、`...-queues.log`、`...-monolith-gc.log`、`...log.err`。
- 编排/CPU/分析：`logs/run-20261229-0001-400k-reuse2-orchestrator.out`、`logs/run-20261229-0001-400k-reuse2-cpu/cpu.csv`、`logs/run-20261229-0001-400k-reuse2-analysis.json`、`logs/run-20261229-0001-400k-reuse2-summary.txt`、`logs/run-20261229-0001-400k-reuse2-driver-window.txt`、`logs/run-20261229-0001-400k-reuse2-console.log`、`logs/run-20261229-0001-400k-reuse2-gcalloc.txt`。
- JFR：`logs/alloc-run-20261229-0001-400k-reuse2.jfr`（2.63 MB）、`logs/alloc-run-20261229-0001-400k-reuse2-agg.json`、配置文件 `C:\Users\ljf\mf-bench\logs\alloc-sample-only.jfc`、聚合器 `C:\Users\ljf\mf-bench\AllocAgg.java`；编排脚本 `_orch-run-20261229-0001-400k-reuse2.ps1`。
- 单体日志：`logs/monolith-400k-20261229-0001-reuse2.out.log` / `.err.log`（0 条 WARN/ERROR）。
- 原始压测目录：`C:\Users\ljf\mf-bench\logs\`（同名文件）；本次 WAL 数据保留于 `C:\Users\ljf\mf-bench\data\wal`（681 文件 / 32.504 GB）。
