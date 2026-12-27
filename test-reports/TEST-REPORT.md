# 300k/s × 300s 主链压测报告

driver 窗口 300.938s；driver elapsed 300.688s

## 1. 结论摘要

| 指标 | 结论数据 |
| --- | --- |
| 压测目标 | 300,000 单/s × 300s = 90,000,000 单 |
| 压测结果 | **PASS**（`LOADTEST_BATCH_DONE status=OK`，`success_ratio=1.0000`） |
| 受理 / 拒绝 / 失败批次 | **90,000,000 / 0 / 0（受理率 100.00%）** |
| 批次数 | **7,200 / 7,200** |
| 驱动 elapsed | **300.688s** |
| achieved_rate | **299,313/s**（90,000,000 ÷ 300.688s） |
| batch HTTP 延迟 | P50 **371.67ms** / P90 **525.47ms** / P99 **1,744.24ms** / P99.9 4,708.72ms；mean 391.32ms / max 5,910.18ms |
| 六流程驱动窗口 busy | `order.update` **57.40%**、`wal.account` 37.83%、`wal.order` 30.91%、`order.insert` 28.75%、`account.settle` 8.28%、`account.freeze` 6.01% |
| CPU busy 窗口 | 单体平均 **372.42% core（46.55% × 8 逻辑核，3.72 核，1,119.1 core·s）**；整机平均 **404.61% core（50.58% × 8 逻辑核，4.05 核，1,215.8 core·s）**；整机 ≥90% 累计 4s（1.3%）、≥99% 累计 0s（0.0%）；单体峰值 673.34% core（84.17%） |
| WAL 落盘 | 514 文件 / **24.360 GB** / 300.938s = **80.95 MB/s（77.20 MiB/s，1.495M 记录/s）**；270.67 B/单、5 条记录/单 |
| 队列 | 仅 `order-submit-wal-aeron` 满 67/149 次（入口按 300k/s 名义速率压入的正常背压）；`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`account-slot-1-aeron`、`order-update-slot-1-aeron` 等全部 **0 次满**；writer pending 峰值 **2.57×**（21,023 条 @172.6s，软容量 8192；驱动直采 `/queues` 峰值 7.35×/60,188 条 @234.2s，无 ≥10×） |
| GC | 驱动窗口内暂停 766 次 / **3,576.5ms（1.19%）**；Young 430 次均 **7.20ms** / 最大 14.07ms；Full GC **0** |
| JFR 分配采样 | 每单分配 **3.49 KB**（312.01 GB / 89.51M 单）；GC 每单回收 3.26 KB；JFR 窗口 STW **1.18%**；类 `byte[]` 48.74%、栈顶 `AccountCommandBatchCodec.decodeBatch:375` 7.25%、`AccountCommandCodec$Freeze` 2.75% |
| 正确性 | `wal-errors=0`；`wal.order` 180,000,008 条、`wal.account` 270,000,028 条均 `decoded=consumed=distributed=persisted` 闭环；无 OOM；单体日志 0 条 WARN/ERROR |
| 瓶颈结论 | 目标全程稳定达成：10s 累计 113,971/s、20s 253,094/s、30.2s 达 300,497/s、90.3s 达 301,080/s，此后维持约 300k/s 节拍；无持续积压/追赶段。最热单线程为 **`order-slot-1-update`（驱动窗口 busy 57.61%）** 与 `order-slot-0-update`（57.20%），最热流程为 `order.update`（驱动窗口 busy 57.40%，coarse 名义余量 1.74×、handler-only 余量 2.57×）；`account-slot-1` busy 35.97%（settle 3:1、account WAL 记录 2.0 倍）但已非瓶颈；CPU 稳态 327%–370% core、整机 ≥90% 仅 4s；WAL 80.95 MB/s 与 300k/s 名义需求 81.20 MB/s 一致（99.7%），writer pending 峰值 2.57×、无持续积压；分配以 `byte[]`（48.74%）与 `OrderRequest`/`OrderResult`/`TradeRecord` 等对象为主，GC 停顿占比 1.19% |

核心要点：

- 90,000,000 单全部受理、0 拒绝、0 失败批次、7,200/7,200 批完成，`achieved_rate=299,313/s`，batch HTTP P90 525.47ms、P99 1,744.24ms、mean 391.32ms。
- 累计受理速率 10s 为 113,971/s、20s 为 253,094/s、30.2s 达 300,497/s、90.3s 达 301,080/s，此后稳定在约 300k/s（10s 分段速率 292k–310k/s），全程 0 拒绝；冷启动前 20s 含 JIT/类加载爬坡。
- WAL 消费者显式等待很低：`wal.account` `offer.wait` 3.507s（3.1%，1,664 次；`ring_publish.wait` 0s/0 次），`wal.order` `offer.wait` 2.813s（insert 1.988s/898 次 + update 0.824s/418 次）；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending（Admin 2s 采样）均值 0.49–0.63×、峰值 1.56–2.57×（驱动直采 2s 采样峰值 2.88–7.35×），均无 ≥10×。
- 六流程纯计算余量充足：`wal.account` 扣除等待后纯处理 0.409µs/条（815,600 单/s，余量 2.72×）；`order.update` handler-only 2.596µs/单（余量 2.57×；coarse 余量 1.74×）；`wal.order` 0.501µs/条（余量 3.33×）；`order.insert` handler-only 1.244µs（余量 5.36×）；`account.freeze` 0.402µs（余量 16.58×）；`account.settle` 0.277µs（余量 12.03×）。
- 最热单线程为 `order-slot-1-update`（驱动窗口 busy **57.61%**；slot0 57.20%）；`account-slot-1` 驱动窗口 busy 35.97%、slot0 19.80%，已非最热线程。maker 种子账户 userId **389 / 395 / 401 / 407** 均为奇数，全部路由 Account Slot 1，形成 `account.settle` 3:1（slot1 135.0M vs slot0 45.0M）、account WAL 记录 180.0M vs 90.0M（2.0 倍，文件 `account\1` 9.19 GB vs `account\0` 4.42 GB）。
- JFR 分配采样（`ObjectAllocationSample` 300/s + 栈）：86,543 样本 / 312.01 GB / 299.06s（约 1.043 GB/s），每单分配 **3.49 KB**，GC 日志每单回收 **3.26 KB**（291.78 GB，两口径一致）；最大类 `byte[]` 48.74%，最大栈顶 `AccountCommandBatchCodec.decodeBatch:375` 7.25%，`AccountCommandCodec$Freeze` 2.75%（池化优化未覆盖该命令）；已消除的分配热点 `FundsFlowRecord`、`TradeHistoryRecord`、`OrderHistoryRecord`、`SettleFill` 等均 0 样本。
- 单体进程工作集峰值 3,939.8 MB；无 OOM；GC 后存活堆峰值 1,290 MB；末次 Young 后 Humongous 388 regions（776 MB）、Old 33 regions，300s 长跑下 G1 Eden 扩至约 590 regions（单次 Young 回收约 705 MB）。

## 2. 前提与环境

### 2.1 压测接口与模拟并发模型

- **压测入口**：Gateway 本地压测接口 `POST http://127.0.0.1:9105/batchTest`（`gateway.batch-test.enabled=true`，`gateway.batch-test.port=9105`，线程池 48：`gateway.batch-test.threads=48`）。接口默认关闭、仅绑定 127.0.0.1；方法内部以 `for` 循环直接调用 Gateway 正式路径 `GatewayOrderHandler.submit(...)`，绕过 TCP/SBE 编解码与 Gateway 限流（不增加 `gateway_requests_total`）。异步受理模式下返回的 `accepted` 表示成功写入 Order WAL 队列（3000），`trades=0`；HTTP 响应只统计 Gateway→Aeron 入队失败（如 `QUEUE_FULL`），下游余额/撮合拒绝不在该响应中统计。
- **并发请求方式**：压测驱动 `BatchTestLoadMain`（独立 driver JVM，`-Xms64m -Xmx512m -XX:+UseG1GC -XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=64m`）先通过 Admin（8081）创建 24 个用户并充值、为 4 个角色各挂一笔大额 maker 种子单形成对手盘，然后启动 **24 个并发 HTTP 用户请求**，每个用户持续以 `POST /batchTest` 提交批次：
  - 每用户速率 12,500 单/s，`batch_size=12,500`（每批 12,500 单，每用户 1 批/s），每用户 300 批 = 3,750,000 单；
  - 24 用户合计 300,000 单/s，总批次 7,200，总目标 90,000,000 单；
  - 分布：BTC-USDT / ETH-USDT 各 50%，两个交易对内 BUY / SELL 各 50%，共 4 种角色 × 每角色 6 用户；
  - 订单参数：`quantity=1`；taker 价格 BTC_BUY 101 / BTC_SELL 99 / ETH_BUY 21 / ETH_SELL 19；maker 种子单价格 BTC_BUY 99 / BTC_SELL 101 / ETH_BUY 19 / ETH_SELL 21；
  - 本次 maker 种子用户 userId=**389 / 395 / 401 / 407**（均为奇数，全部路由到 Account Slot 1）；四角色受理各 22,500,000 单（各 74,828/s）。

### 2.2 运行方式、参数与独立目录

- **运行形态**：单体 1 JVM `exchange-monolith`（内嵌 WAL、History、Account、Order、Gateway、Shadow、MarketData，以及 Admin 8081 / Monitor 8082）；**2 Order Slot + 2 Account Slot**；无 Trace。构建命令（`mvn -B -ntp clean package -DskipTests`，工作树 HEAD `956f921` + 当前未提交改动），产物 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`，SHA-256 `f65091032b36c86e81887d046dd5e533a66295914fcb09b4f0de9598268bd43c`；7 模块单测 143 个测试容器 / 511 个测试全部通过。
- **独立非桌面文件夹（避开扫描影响）**：本次压测在**独立非桌面文件夹 `<home>/mf-bench`**（本机 `C:\Users\ljf\mf-bench`）内执行：将同一构建产物的 `target/exchange-monolith-1.0.0-SNAPSHOT.jar`、`target/classes`、`target/dist/lib` 与 `config/`、`scripts/` 复制到该目录，以 `<home>/mf-bench` 为工作目录运行，`logs/`、`data/` 也落在该目录；压测结束后将原始日志、JSON 与 CPU CSV 复制回仓库 `logs/`。原因是仓库位于桌面且受 TortoiseGit（`TGitCache`）与 Explorer 监控，压测写 `logs/`/`data/` 会触发其持续扫描并额外占用约 2–3 核，污染 CPU 与耗时测量；在独立非桌面目录运行期间 `TGitCache` CPU 增量 **0s**、`explorer` 增量 **1.8s/301s（≈0.006 核）**，确认无该扫描干扰。目录仍位于同一 C: NVMe 卷，JDK、主机、配置与构建产物完全一致。
- **JVM 参数**：`--add-opens`（jdk.internal.misc / sun.nio.ch / java.lang / java.util.zip）、`-Xms64m -Xmx3072m -Xss512k -XX:MaxMetaspaceSize=256m`、`-XX:+UseG1GC`、C2 JIT（`-XX:CICompilerCount=2 -XX:ReservedCodeCacheSize=256m`）、`-Xlog:gc*` 写 GC 日志、`-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=logs`。
- **关闭 QuestDB 历史写入的参数**：
  - `-Dloadtest.mainchain.enabled=true`：压测模式开关，history 服务仍消费排空 `order-slot-N-history-aeron`（委托历史）与 `order-slot-N-trade-aeron`（撮合成交历史）两条 Aeron 队列，但**跳过 QuestDB `order_history` 与 `mf_trade` 的 insert**；
  - `-Dhistory.enabled=false`：关闭被拒委托/资金流水等通用历史事件出口；
  - `-Dexchange.kafka.enabled=false`：压测期间关闭 Kafka 相关链路。
- **Gateway/压测参数**：`-Dgateway.worker-threads=4`、`-Dgateway.batch-test.enabled=true`、`-Dgateway.batch-test.port=9105`、`-Dgateway.batch-test.threads=48`。
- **WAL 参数**（`config/wal.properties`，启动日志确认）：
  - `wal.commit-interval-ms=30`、`wal.force-batch-records=8192`（启动日志 `commitIntervalMs=30 forceBatchRecords=8192`，队列监控 writer-pending 软容量 = 8192）；
  - `wal.batch-records-per-file=1000`、`wal.ring-capacity=1024`、`wal.batch-records=1000`、`wal.batch-max-wait-ms=1`、`wal.order-batch-max-wait-ms=10`；
  - 水位：`wal.freeze-ack-watermark=25000`、`wal.freeze-watermark=40000`、`wal.settle-watermark=25000`（启动日志 `freezeAckWatermark=25000 freezeWatermark=40000 settleWatermark=25000`；WAL 入口按 10,000 条粒度占位，由 `FBRC`/`SBRC`/`FARC` 批次控制记录按消费条数回补水位）；`aeron.ipc.term.buffer.length=8m`、`wal.dir=./data/wal`；WAL 文件布局保持 4 个独立文件 / 4 条 writer 线程（`order/<slot>`、`account/<slot>`，各 Slot 一个 `MessageWalWriter`）；
  - 其余业务配置：`aeron.dir=./data/aeron`，`aeron.channel=aeron:ipc`，`aeron.dir-delete-on-start=true`。
- **JFR 分配采样参数**（仅采样、不修改业务行为）：
  - 配置文件：`logs/alloc-sample-only.jfc`（最小 profile：仅启用 `jdk.ObjectAllocationSample`，`throttle=300/s`、`stackTrace=true`；另启用 GC 元数据事件 `jdk.GarbageCollection`（threshold 0 ms）、`jdk.GCHeapSummary`、`jdk.G1HeapSummary`、`jdk.GCPhasePause`（threshold 0 ms），不启用其他 JFR 事件）；
  - 启动/停止：driver 日志出现 `LOADTEST_BATCH_START` 后对单体 PID 执行 `jcmd <pid> JFR.start name=alloc settings=logs/alloc-sample-only.jfc duration=320s filename=logs/alloc-run-20261228-0058-300k.jfr`（driver 启动后约 1.86s），`LOADTEST_BATCH_DONE` 后执行 `jcmd <pid> JFR.stop name=alloc filename=logs/alloc-run-20261228-0058-300k.jfr`；实际录制 **299.06s**，`duration=320s` 仅作兜底；
  - 采集结果：JFR 文件 `alloc-run-20261228-0058-300k.jfr`（2,239,039 B / 2.24 MB），86,543 个分配样本 / 加权 **312.01 GB**（约 1.043 GB/s；JFR 内部 span 331.24s，本机 JFR 时间戳相对墙钟线性拉伸约 +10.8%，仅用于对象构成/权重分析，不做时间分段）；排除压测客户端线程 `gateway-batch-test` 后 282.34 GB / 40,446 样本；历史实测采样开销 ≤0.3% CPU；
  - 聚合工具：`AllocAgg`（`jdk.jfr.consumer.RecordingFile` API，按类/线程/栈顶/类栈/8 段聚合），输出 `logs/alloc-run-20261228-0058-300k-agg.json`。
- **采集方式**：
  - 队列：每 2s 调用 Admin `GET /api/admin/queues`，共 **149 次**有效采样（`-QueueGuard` 仅记录、不中止压测）；驱动同时每 2s 直采单体 `/queues`（`LOADTEST_QUEUE` 151 次），用于交叉核对瞬时峰值；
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
| 压测前磁盘余留 | 运行前执行 `clean-business-data.ps1`：删除旧 `data/wal` 209 文件 / **9,302.6 MiB**、旧 `data/aeron/publications` 28 文件 / **672.1 MiB**，共释放 **9,974.7 MiB**；清理后 `data/` 为空白状态冷启动，C: 剩余约 **85 GB** |
| 压测后磁盘余留 | 本次写入 514 个 WAL 文件 / **24.360 GB（22.687 GiB）**，`data/aeron` 约 524 MB；C: 剩余约 **61 GB**（高于 SSD 持续写退化阈值约 30 GiB）；本次生成的 WAL/Aeron 测试数据保留于 `data/` |
| 其他常驻 | MySQL80 服务（3306，Admin 使用，`SPRING_DATASOURCE_URL` 指向隔离测试库 `db_matching_flash_latency`，本轮压测用户 id 389~412）；QuestDB 常驻（端口 9000/8812/9003/9009，不参与压测链路，历史写入已关闭，压测期间实测约 0.01 核） |
| 数据起点 | 从空白 WAL/Order/Shadow/Aeron publications 状态冷启动；Admin 就绪后监控页面规则本次为无桌面自动化场景显式跳过（`-SkipOpenMonitor`） |

## 3. 压测结果数据

### 3.1 驱动结论指标

| 指标 | 数值 |
| --- | ---: |
| target / requested / accepted | 90,000,000 / 90,000,000 / **90,000,000** |
| success_ratio | **1.0000** |
| verdict | **PASS**（`status=OK`） |
| achieved_rate | **299,313/s** |
| rejected / failed_batches | **0 / 0** |
| batches | **7,200 / 7,200** |
| elapsed_s | **300.688** |

### 3.2 batch HTTP 延迟

| 分位 | 延迟（ms） |
| --- | ---: |
| P50 | **371.67** |
| P90 | **525.47** |
| P99 | **1,744.24** |
| P99.9 | 4,708.72 |
| mean | 391.32 |
| max | 5,910.18 |

### 3.3 驱动进度采样（`LOADTEST_BATCH_PROGRESS`，响应受理口径）

| elapsed_s | accepted | achieved（累计平均）/s | batches | rejected |
| ---: | ---: | ---: | ---: | ---: |
| 10.2 | 1,162,500 | **113,971** | 93 | 0 |
| 20.2 | 5,112,500 | **253,094** | 409 | 0 |
| 30.2 | 9,075,000 | **300,497** | 726 | 0 |
| 40.2 | 12,125,000 | 301,617 | 970 | 0 |
| 60.3 | 18,100,000 | 300,166 | 1,448 | 0 |
| 90.3 | 27,187,500 | **301,080** | 2,175 | 0 |
| 120.4 | 36,200,000 | 300,664 | 2,896 | 0 |
| 150.5 | 45,200,000 | 300,332 | 3,616 | 0 |
| 180.5 | 54,300,000 | 300,831 | 4,344 | 0 |
| 210.6 | 63,300,000 | 300,570 | 5,064 | 0 |
| 240.6 | 72,300,000 | 300,499 | 5,784 | 0 |
| 270.7 | 81,300,000 | 300,370 | 6,504 | 0 |
| 300.7 | **90,000,000** | 299,302 | **7,200** | 0 |

- 进度特征：冷启动前 20s 含 JIT/类加载爬坡（10s 累计 113,971/s、20s 253,094/s），30.2s 达 300,497/s 后进入稳定 300k/s 节拍，90.3s 达 301,080/s；稳态 10s 分段速率在 292k–310k/s 之间；全程 0 拒绝、0 失败批次。

## 4. 六流程大模块埋点耗时

### 4.1 六流程总表（驱动窗口 300.938s）

| flow | threads | count | total_s | avg_us/条 | busy（服务窗口） | 驱动窗口 busy | capacity events/s | capacity 单/s | required@300k | 名义余量 | task_s | idle_s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`order.update`** | 2 | 90,000,004 | **345.495** | **3.839** | 55.27% | **57.40%** | 520,969 | 520,969 | 57.59% | **1.74×** | 335.033 | 267.244 |
| **`wal.account`** | 1 | 270,000,028 | **113.842** | **0.422** | 36.43% | **37.83%** | 2,369,668 | 789,889 | 37.98% | **2.63×** | — | 196.929 |
| `wal.order` | 1 | 180,000,008 | 93.025 | 0.517 | 29.77% | 30.91% | 1,934,236 | 967,118 | 31.02% | 3.22× | — | 217.373 |
| `order.insert` | 2 | 90,000,004 | 173.060 | 1.923 | 27.68% | 28.75% | 1,040,042 | 1,040,042 | 28.84% | 3.47× | 142.325 | 439.518 |
| `account.settle` | 2 | 180,000,000 | 49.842 | 0.277 | 7.97% | 8.28% | 7,220,217 | 3,610,108 | 8.31% | 12.03× | — | — |
| `account.freeze` | 2 | 90,000,004 | 36.179 | 0.402 | 5.79% | 6.01% | 4,975,124 | 4,975,124 | 6.03% | 16.58× | — | — |

- 六流程忙碌墙钟合计 **811.444s = 2.70 个线程当量**（占驱动窗口 300.938s）。
- 口径：`totalMs/avgUs` 为线程墙钟耗时（含阻塞/背压等待），不等于 CPU 时间；服务窗口 elapsed：order 312,570.4ms、account 312,642.9ms、wal.order 312,518.4ms、wal.account 312,522.2ms（含启动与排空）；`busy（服务窗口）`为接口原始 `busyPct`，驱动窗口 busy = `totalMs / (300.938s × threads)`；`capacityEventsPerSec = threads × 1e6 / avgUs`；每单事件数：`wal.order` 2、`wal.account` 3、`account.settle` 2，其余 1。

### 4.2 等待拆解与纯处理能力

| flow | 粗粒度 total_s | 显式等待项 | 等待_s | 等待占比 | 非等待_s | 非等待 avg_us/条 | 纯处理容量（单/s） | 300k 需忙 | 纯处理余量 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wal.account` | 113.842 | `ring_publish.wait` **0s（0 次）** + `offer.wait` 3.507s（1,664 次，均 2.107ms） | **3.507** | **3.1%** | 110.335 | **0.409** | **815,600**（2.447M 记录/s ÷3） | 36.78% | **2.72×** |
| `order.update` | 345.495 | handler 233.657；剩余 111.838s 为批次解码/出站 encode/offer 及下游背压等待（无子埋点，不细分） | 含在剩余 111.838s 内 | — | handler 233.657 | **2.596**（handler-only） | **770,416**（2 线程 handler-only） | 38.94% | **2.57×** |
| `wal.order` | 93.025 | `offer.wait` 1.988s（insert，898 次）+ 0.824s（update，418 次）；`ring_publish.wait` 0 | **2.813** | **3.0%** | 90.212 | **0.501** | **997,600**（1.996M 记录/s ÷2） | 30.07% | **3.33×** |
| `order.insert` | 173.060 | 无显式等待计数（task 142.325s） | — | — | handler 112.005 | **1.244**（newOrder） | **1,607,717**（handler-only） | 18.66% | **5.36×** |
| `account.freeze` | 36.179 | 含回执 offer 背压（无单独计数） | — | — | — | **0.402** | **4,975,124** | 6.03% | **16.58×** |
| `account.settle` | 49.842 | — | — | — | — | **0.277** | **3,610,108** | 8.31% | **12.03×** |

### 4.3 逐消息 handler 耗时

| flow | count | total_s | avg_us/条 | max_ms |
| --- | ---: | ---: | ---: | ---: |
| `order.insert.newOrder` | 90,000,004 | 112.005 | 1.244 | 58.48 |
| `order.update.freezeAck` | 90,000,004 | 233.657 | 2.596 | 257.52 |
| `order.update.cancel` | 0 | 0 | 0 | 0 |
| `account.freeze` | 90,000,004 | 36.179 | 0.402 | 48.32 |
| `account.settle` | 180,000,000 | 49.842 | 0.277 | 72.15 |
| `account.release` | 0 | 0 | 0 | 0 |
| `account.deposit` | 24 | 0.011 | 457.0 | 9.03 |

### 4.4 Order 固定线程与 lane

| 线程 | records | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `order-slot-0-insert` | 45,000,002 | 87.218 | 219.065 | 27.90% | 28.98% |
| `order-slot-0-update` | 45,000,002 | **172.139** | 134.232 | 55.07% | **57.20%** |
| `order-slot-1-insert` | 45,000,002 | 85.843 | 220.453 | 27.46% | 28.52% |
| `order-slot-1-update` | 45,000,002 | **173.356** | 133.012 | 55.46% | **57.61%** |

| lane | executions | records | total_s | avg_ms | max_ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| insert | 93,757 | 90,000,004 | 142.325 | **1.518** | 243.06 |
| update | 98,013 | 90,000,004 | **335.033** | **3.418** | 346.34 |

- 两个 Order Slot 记录数完全均衡（各 45,000,002 条）；update lane 最大单批 346.34ms（slot0 298.65ms / slot1 346.34ms），insert lane 最大单批 243.06ms（slot0 243.06ms / slot1 179.18ms）；自适应凑批等待（`wal.order-batch-max-wait-ms=10`）下平均批大小约 918 条（update）/ 960 条（insert）。

### 4.5 Account 线程与 Slot 失衡

| 线程 | handled 命令数 | busy_s | idle_s | busyPct（服务） | 驱动窗口 busy |
| --- | ---: | ---: | ---: | ---: | ---: |
| `account-slot-0` | 90,000,012 | 59.600 | 246.702 | 19.06% | **19.80%** |
| `account-slot-1` | **180,000,016** | **108.253** | 198.030 | 34.63% | **35.97%** |

| 流程 / Slot | count | total_s | avg_us/条 |
| --- | ---: | ---: | ---: |
| `account.freeze` slot0 | 45,000,000 | 18.311 | 0.407 |
| `account.freeze` slot1 | 45,000,004 | 17.868 | 0.397 |
| `account.settle` slot0 | 45,000,000 | 12.738 | 0.283 |
| `account.settle` slot1 | **135,000,000** | **37.104** | **0.275** |
| `account.deposit` slot0 / slot1 | 12 / 12 | 0.001 / 0.010 | 78.4 / 835.6 |
| `account.release` slot0 / slot1 | 0 / 0 | 0 | — |

- `account-slot-1` 驱动窗口 busy **35.97%**、`account-slot-0` **19.80%**，已低于 Order update lane（57.20%–57.61%）。失衡原因不变：4 个 maker 种子账户（userId 389/395/401/407）均为奇数，全部路由到 Account Slot 1；被动方（maker）腿占全部订单量 50% 全部落 slot1，叠加 taker 自身腿形成命令量 180.0M vs 90.0M、`account.settle` 3:1、account WAL 记录量 180.0M vs 90.0M（2.0 倍）的分布。
- Account 线程 busy（59.600+108.253=167.853s）高于 `account.freeze`+`account.settle` handler 合计（36.179+49.842=86.021s），差额约 81.8s 为每入站批次 `FARC` 控制记录发送、`flushFundsFlow`、信封解码与轮询框架开销。

## 5. CPU busy 窗口采集

采样子集：`monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -Services monolith` 在驱动窗口 300.938s 内取得 **151 个有效区间**（有效加权时长 300.49s）。`avg_core_pct = Σ(cpu_core_pct × dt)/Σdt`（100% = 1 个逻辑核满载，8 逻辑核上限 = 800%）；`busy_core_s = Σ(cpu_core_pct/100 × dt)`。

### 5.1 驱动窗口 CPU 汇总

| 范围 | 有效采样 | 平均核当量%（占 8 逻辑核） | busy core·s | 占 8 核满载忙时 | p50 / p90 / p99 / max（占 8 核） |
| --- | ---: | ---: | ---: | ---: | --- |
| 单体 JVM `exchange-monolith` | 151 | **372.42%（46.55%，3.72 核）** | **1,119.1** | 139.9s（满 8 核等效） | 44.0% / 52.1% / **82.97%** / **84.17%**（峰值 **673.34%** core） |
| 整机系统 `_Total` | 151 | **404.61%（50.58%，4.05 核）** | **1,215.8** | 152.0s（满 8 核等效） | **47.15% / 60.6% / 89.9% / 96.77%** |

整机系统 CPU 时长分布：

| 阈值（占 8 逻辑核） | 累计时长 | 占驱动窗口 |
| --- | ---: | ---: |
| ≥70% | 30.0s | 10.0% |
| ≥80% | 21.9s | 7.3% |
| **≥90%** | **4.0s** | **1.3%** |
| ≥95% | 2.0s | 0.7% |
| **≥99%** | **0s** | **0.0%** |

- 单体进程达到核当量阈值时长：≥375% core（47% × 8 核）**58.0s（19.3%）**、≥450% core（56%）**26.0s（8.6%）**、≥525% core（66%）**24.0s（8.0%）**、≥600% core（75%）**19.9s（6.6%，集中在 0–30s 启动阶段）**。
- 平均 CPU 分布：单体 **3.72 核** + 其余 **0.32 核**（压测驱动 JVM、OS、Admin/QueueGuard、CPU 采样与窗口监控等）= 整机 **4.05 核（50.58%）**；平均剩余约 3.95 个逻辑核空闲，整机未饱和。峰值时段单体最高 673.34% core（84.17% × 8 核）。
- 单体进程工作集峰值 **3,939.8 MB**；无 OOM。独立非桌面目录运行期间 `TGitCache` CPU 增量 0s、`explorer` 增量 1.8s/301s，未对 CPU 采样造成扫描干扰。

### 5.2 每 30s CPU 时序

| 窗口（驱动 elapsed） | 单体平均 core%（核当量） | 单体 busy core·s | 系统平均 core%（占 8 核） | 系统 busy core·s |
| --- | ---: | ---: | ---: | ---: |
| 0–30s | 586.0% | 178.8 | 639.0%（79.9%） | 194.9 |
| 30–60s | 358.1% | 107.4 | 386.6%（48.3%） | 116.0 |
| 60–90s | 360.4% | 108.1 | 384.1%（48.0%） | 115.2 |
| 90–120s | 362.0% | 108.6 | 385.8%（48.2%） | 115.7 |
| 120–150s | 370.4% | 111.1 | 433.3%（54.2%） | 130.0 |
| 150–180s | 343.3% | 103.0 | 369.3%（46.2%） | 110.8 |
| 180–210s | 333.5% | 100.1 | 358.2%（44.8%） | 107.5 |
| 210–240s | 344.1% | 103.2 | 370.7%（46.3%） | 111.2 |
| 240–270s | 335.2% | 100.6 | 363.3%（45.4%） | 109.0 |
| 270–300s | 327.5% | 98.2 | 352.0%（44.0%） | 105.6 |

- CPU 与吞吐阶段对应：0–30s 单体 586.0% 对应冷启动 JIT/堆增长；30–240s 单体稳定在 333%–370% core 左右，同时保持约 300k/s 累计节拍；240–300s 单体 327%–335%，整机 352%–363%（其余进程约 0.24–0.62 核），均远未达到 8 核满载。

### 5.3 CPU 预算口径说明

- 单体进程 CPU busy **1,119.1 core·s**；六流程粗粒度墙钟忙碌合计 **811.444 thread·s**；Account 两线程 busy 合计 167.853s 中超出 `account.freeze`/`account.settle` handler 计时的部分约 **81.8 thread·s**（不计入六流程 coarse）；其余单体线程（4 个 WAL writer、Aeron driver、Gateway batch HTTP/结果消费、Admin、History、MarketData、GC/JIT 等）约 **225.8 core·s**。
- 六流程墙钟 busy 为线程墙钟（含阻塞等待），与 OS 进程 CPU 时间口径不同，仅作量级参照。

## 6. WAL 落盘、队列与 GC

### 6.1 WAL 落盘吞吐

| 指标 | 数值 |
| --- | ---: |
| WAL 文件数 / 总字节 | **514 个 / 24,360,481,899 B（24.360 GB / 22.687 GiB）** |
| 驱动窗口平均写入带宽 | **80.95 MB/s（77.20 MiB/s）** |
| WAL 记录数（`wal.order` 180,000,008 + `wal.account` 270,000,028） | **450,000,036 条** |
| 记录写入速率 | **1,495,325 条/s** |
| 每单字节 / 记录数 | **270.67 B/单**、**5 条记录/单** |
| 300k/s 名义需求 | 1,500,000 记录/s、**81.20 MB/s（77.44 MiB/s）** |
| 实测 / 名义需求 | **99.7%**（与 achieved_rate 299,313/s 一致） |

| WAL 目录 | 文件数 | 字节数 |
| --- | ---: | ---: |
| `order\0` | 97 | 5,376,958,821 B（5.377 GB） |
| `order\1` | 96 | 5,376,902,594 B（5.377 GB） |
| `account\0` | 115 | 4,415,947,896 B（4.416 GB） |
| `account\1` | 206 | 9,190,672,588 B（9.191 GB） |
| **合计** | **514** | **24,360,481,899 B（24.360 GB）** |

- 4 个并发写入线程模型：4 个 Slot（order-0/1、account-0/1）各 1 个 `MessageWalWriter`；每文件滚动 1,000 个批次（`wal.batch-records-per-file=1000`）；`writeBuffer` 64 KiB 合并 `channel.write`；`forceIfDue` 在待提交 ≥8,192 条（`wal.force-batch-records=8192`）或首条待提交等待 ≥30ms（`wal.commit-interval-ms=30`）时执行 `flush + channel.force(false)`。

### 6.2 WAL Slot writer 待提交记录（`writer-pending-records`，软容量 8192）

Admin `/api/admin/queues` 每 2s 采样（149 次）：

| 队列 | 平均 / 容量 | 峰值 / 容量 | 峰值记录数（时刻） | 首次 ≥10× | 首次 ≥100× |
| --- | ---: | ---: | ---: | ---: | ---: |
| `wal-account-slot-1-writer-pending-records` | **0.63×** | **2.57×** | **21,023 @172.6s** | — | — |
| `wal-account-slot-0-writer-pending-records` | 0.49× | 1.56× | 12,819 @131.7s | — | — |
| `wal-order-slot-0-writer-pending-records` | 0.49× | 1.77× | 14,521 @295.7s | — | — |
| `wal-order-slot-1-writer-pending-records` | 0.49× | 2.44× | 20,000 @199.3s | — | — |

- 软容量 8192 条；≥1×（≥8192 条）的采样次数分别为 account-slot-1 **52/149**、account-slot-0 31/149、order-slot-0 32/149、order-slot-1 26/149；全部 4 个 writer 全程无 ≥10× 时刻，均值 0.49–0.63×。
- 驱动侧每 2s 直采单体 `/queues`（151 次，与 Admin 聚合请求存在亚秒相位差）捕捉到更高瞬时峰值：`wal-account-slot-1-writer-pending-records` **60,188（7.35× @234.2s）**、`wal-order-slot-1` 29,752（3.63× @282.2s）、`wal-account-slot-0` 26,620（3.25× @234.2s）、`wal-order-slot-0` 23,630（2.88× @282.2s），同样全程无 ≥10×；说明 pending 短时抖动（毫秒级）存在但幅度可控（均 <8×，软容量 8192）。

### 6.3 队列占用（149 次采样，每 2s 一次）

| 队列 | mean | max | max records | 满采样 | 首次满 / 末次满（elapsed） |
| --- | ---: | ---: | ---: | ---: | --- |
| `order-submit-wal-aeron` | 0.5637 | 1.0000 | 4,194,560 | **67/149** | 6.2s / 299.7s |
| `account-freeze-wal-aeron` | 0.0619 | 0.3961 | 1,661,504 | 0/149 | — |
| `account-settle-wal-aeron` | 0.0164 | 0.2097 | 879,552 | **0/149** | — |
| `account-funds-flow-aeron` | 0.0369 | 0.4536 | 1,902,464 | 0/149 | — |
| `account-slot-0-aeron` | 0.0079 | 0.1669 | 629,248 | 0/149 | — |
| `account-slot-1-aeron` | 0.0255 | 0.2138 | 866,016 | **0/149** | — |
| `order-update-slot-0-aeron` | 0.0613 | 0.2590 | 994,432 | 0/149 | — |
| `order-update-slot-1-aeron` | 0.0659 | 0.2381 | 913,856 | **0/149** | — |
| `order-insert-slot-0-aeron` | 0.0462 | 0.4624 | 1,939,456 | 0/149 | — |
| `order-insert-slot-1-aeron` | 0.0316 | 0.3343 | 1,249,856 | 0/149 | — |
| `order-freeze-ack-wal-aeron` | 0.0377 | 0.2985 | 1,252,096 | 0/149 | — |
| `order-notification-aeron` | 0.0041 | 0.1791 | 725,664 | 0/149 | — |
| `order-result-0-aeron` | 0.0042 | 0.1091 | 417,664 | 0/149 | — |
| `order-result-1-aeron` | 0.0075 | 0.1193 | 474,208 | 0/149 | — |
| `order-slot-0-history-aeron` | 0.0013 | 0.0199 | 73,984 | 0/149 | — |
| `order-slot-0-trade-aeron` | 0.0046 | 0.0763 | 291,360 | 0/149 | — |
| `order-slot-1-history-aeron` | 0.0016 | 0.0194 | 71,648 | 0/149 | — |
| `order-slot-1-trade-aeron` | 0.0061 | 0.1041 | 397,696 | 0/149 | — |
| `wal-account-slot-1-ring` | 0.0021 | 0.0254 | 26 | **0/149** | — |
| `wal-account-slot-0-ring` | 0.0006 | 0.0146 | 15 | 0/149 | — |
| `wal-order-slot-0-ring` | 0.0011 | 0.0156 | 16 | 0/149 | — |
| `wal-order-slot-1-ring` | 0.0013 | 0.0195 | 20 | 0/149 | — |
| `gateway-batch-http-active` | 0.1957 | 0.5000 | 24 | 0/149 | — |

- 其他队列：`marketdata-tick-aeron` 最大 256 条、`orderbook-snapshot-aeron` 最大 256 条、`wal-consumed-progress-queue` 最大 136 条，均 0 满；Admin 接口中水位计数 capacity=0 被 QueueGuard 过滤，驱动端 `/queues` 采样记录 `wal-freeze-watermark-records` max=40,000、`wal-freeze-ack-watermark-records` max=25,000、`wal-settle-watermark-records` max=25,000（均未越过初值）。
- `gateway-batch-http-active` 为 48 线程池，最大 24 个并发 `/batchTest` 请求（24 个压测用户）。
- 队列结论：仅入口队列 `order-submit-wal-aeron` 出现满载（67/149 次），对应 Gateway 以 300k/s 名义速率持续压入 Order Submit WAL 的正常入口背压；WAL Slot ring（4 条）、`account-settle-wal-aeron`、`order-update-slot-1-aeron`、`account-slot-1-aeron` 等下游队列均未满，`account-settle-wal-aeron` 平均占用仅 1.64%、峰值 20.97%；`account-slot-1-aeron` 平均占用 2.55%、峰值 21.38%。

### 6.4 WAL consumer 计数与子阶段

**`wal.order`（1 线程，驱动窗口 busy 30.91%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（newOrder 90,000,004 + freezeAck 90,000,004 + cancel 0） | **180,000,008** |
| 粗粒度 total / avg / idle | **93.025s / 0.517µs/条 / 217.373s** |
| `loop.poll.freeze-ack` / `poll.submit` / `flush-due` | 41.483s / 48.916s / 2.095s |
| `loop.busy` 最大值 | 245.42ms |
| insert `ingress.total` / `flush.total` | 24.470s / 0.272µs；14.545s（93,757 批） |
| insert `flush.encode` / `flush.offer`（含 `offer.wait`） | 4.912s；5.517s（1.988s / 898 次） |
| update `ingress.total` / `flush.total` | 22.956s / 0.255µs；9.053s（98,013 批） |
| update `flush.encode` / `flush.offer`（含 `offer.wait`） | 2.844s；2.604s（0.824s / 418 次） |
| `ring_publish.wait` insert / update | 0 / 0 |
| 轮询轮次 / submit 水位跳过轮次 | 153,723 / 9,063（5.90%） |
| `freezeAckPollSkippedRounds` / `submitSettlePollSkippedRounds` | 43,818 / 52,998 |
| 零分片轮次 | 123,547 |
| `decoded=consumed=distributed=persisted` / `errors` | **180,000,008 / 0** |
| FARC 批次记录 / 回补记录数 | 319,606 条 / 270,000,028 条（`freezeAckBatchRecords` / `freezeAckBatchRestoredRecords`） |
| 快照水位 | freeze 40,000 / freezeAck 25,000 / settle 25,000 |

**`wal.account`（1 线程，驱动窗口 busy 37.83%）**

| 指标 / 阶段 | 数值 |
| --- | ---: |
| 记录总数（freeze 90,000,004 + settle 180,000,000 + release 0 + deposit 24） | **270,000,028** |
| 粗粒度 total / avg / idle | **113.842s / 0.422µs/条 / 196.929s** |
| `loop.poll.settle` / `poll.freeze` / `flush-due` | 57.044s / 30.568s / 25.764s |
| 轮询轮次 / 批次 / 平均批大小 | 174,237 / 319,606 / 844.8 条/批 |
| `ingress` | 34.034s / 0.126µs/条 |
| `flush.total` | 7.837s / 24.52µs/批 |
| ├ `flush.ring_publish`（含 `ring_publish.wait`） | 2.825s；`wait` **0s / 0 次** |
| ├ `flush.envelope_encode` | 13.565s / 42.44µs/批（注：`flush.total` 与子项计时存在已知口径差异） |
| ├ `flush.offer`（含 `offer.wait`） | 9.514s；`offer.wait` 3.507s / 1,664 次，均 2.107ms |
| └ `flush.assign` | 0.024s |
| `freezePollSkippedRounds` | 51,181 / 174,237（29.37%） |
| `settlePollSkippedRounds` | 0 |
| `batch.decode` / `message.dispatch` | 15.617s（281,775 次）/ 72.363s（473,545 次） |
| SBRC 批次记录 / 回补记录数 | 98,013 条 / 90,000,004 条（`settleBatchRecords` / `settleBatchRestoredRecords`） |
| FBRC 批次记录 / 回补记录数 | 93,757 条 / 90,000,004 条（`freezeBatchRecords` / `freezeBatchRestoredRecords`） |
| `zeroFragmentRounds` | 112,538 |
| `decoded=consumed=distributed=persisted` / `errors` | **270,000,028 / 0** |

- 水位跳过轮次（`submitPollSkippedRounds` 5.90%、`freezePollSkippedRounds` 29.37%）是水位/批次控制逻辑的主动限流：在途配额满时跳过本轮 poll、由 `FBRC`/`SBRC`/`FARC` 批次控制记录按 `consumedCount` 批量回补；`settlePollSkippedRounds=0`（settle 入口不受门控）；队列与 writer pending 保持低位、吞吐全程 300k/s，属于有效流控而非饥饿。

### 6.5 GC 与内存

| 指标 | 数值 |
| --- | ---: |
| GC / 堆 | G1GC，`-Xmx3072m` |
| 驱动窗口内暂停总次数 / 总耗时 | **766 次 / 3,576.5 ms（占驱动窗口 1.19%）** |
| Young GC | 430 次，3,096.0 ms，均 **7.20 ms**，最大 14.07 ms |
| Remark | 168 次，448.4 ms，均 2.67 ms，最大 16.30 ms |
| Cleanup | 168 次，32.2 ms，均 0.19 ms，最大 0.32 ms |
| Full GC | **0 次** |
| GC 后存活堆（30s 桶最大） | 0–30s 205M、30–60s 525M、60–90s 671M、90–120s 698M、120–150s 691M、150–180s **1,290M（全程最大）**、180–210s 1,086M、210–240s 1,064M、240–270s 1,092M、270–300s 1,075M |
| 单体进程工作集最大 | 3,939.8 MB |
| JFR 覆盖窗口（299.06s） | Young 424 次（3,055.4 ms，均 7.21 / P50 7.05 / P90 9.59 / 最大 14.07 ms）；Remark 167 次 / 438.1 ms；Cleanup 167 次 / 32.0 ms；总 STW 3,525.5 ms / **1.179%**；实际回收 291.78 GB / 0.976 GB/s（每单 3.26 KB）；Full GC 0 |
| 末次 Young 后堆构成 | Eden 593→0（589 regions）、Survivor 4→6（75）、Old 33、Humongous **388 regions（776 MB）** → 852 MB / cap 2,154 MB |

- 300s 长跑下 G1 自适应扩大 Eden（约 590 regions），单次 Young 回收平均约 705 MB，Young 频率 1.42 次/s，总 STW 占比 1.18%–1.19%；每单 GC 回收 3.26 KB 与 JFR 每单分配 3.49 KB 同量级（JFR 估算 312.01 GB vs GC 实际回收 291.78 GB，差约 6.5%）。
- 留存堆以 Humongous 区（388 regions = 776 MB）为主，Old 仅 33 regions（66 MB）；Humongous 随运行时长增长，来源待单独排查（未在压测中执行 class histogram 以避免 Full GC/全堆扫描）。

### 6.6 JFR 对象分配采样

- **参数与录制**：`logs/alloc-sample-only.jfc`，仅 `jdk.ObjectAllocationSample`（throttle **300/s**、stackTrace true）+ `jdk.GarbageCollection`（threshold 0 ms）/ `jdk.GCHeapSummary` / `jdk.G1HeapSummary` / `jdk.GCPhasePause`（threshold 0 ms）；`jcmd <pid> JFR.start name=alloc settings=logs/alloc-sample-only.jfc duration=320s filename=logs/alloc-run-20261228-0058-300k.jfr`（driver START 后）→ `jcmd <pid> JFR.stop name=alloc`（DONE 后）；实际 **299.06s**；JFR 文件 2,239,039 B（2.24 MB），**86,543 样本 / 312.01 GB**（实际速率 1.043 GB/s；JFR span 331.24s，本机时间戳拉伸 +10.8%，不用于时间分段）；排除压测客户端线程 `gateway-batch-test` 后 282.34 GB / 40,446 样本。
- **每单分配**：录音窗口内单量按 elapsed 比例 89.51M（90M × 299.06/300.688），**3.49 KB/单**；与 GC 窗口每单回收 **3.26 KB** 一致。

按类 Top 15：

| # | 类 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `byte[]` | 48.74% | 152.09 GB | 24,279 |
| 2 | `com.exchange.common.api.OrderRequest` | 6.15% | 19.18 GB | 18,910 |
| 3 | `com.exchange.common.api.OrderResult` | 5.66% | 17.67 GB | 12,113 |
| 4 | `java.lang.Object[]` | 5.18% | 16.16 GB | 1,764 |
| 5 | `com.exchange.marketdata.trade.TradeRecord` | 4.77% | 14.87 GB | 1,212 |
| 6 | `java.lang.Long` | 4.23% | 13.19 GB | 1,219 |
| 7 | `com.exchange.common.entity.OrderRecord` | 3.62% | 11.29 GB | 774 |
| 8 | `com.exchange.common.rpc.AccountCommandCodec$Freeze` | 2.75% | 8.58 GB | 2,251 |
| 9 | `com.exchange.common.rpc.OrderIngressCodec$FreezeAck` | 2.73% | 8.52 GB | 936 |
| 10 | `java.util.concurrent.ConcurrentHashMap$Node` | 2.58% | 8.04 GB | 575 |
| 11 | `java.util.HashMap$Node` | 1.70% | 5.29 GB | 757 |
| 12 | `java.lang.String` | 1.51% | 4.71 GB | 3,563 |
| 13 | `long[]` | 1.29% | 4.01 GB | 2,419 |
| 14 | `com.exchange.common.api.TradeFill` | 1.13% | 3.54 GB | 368 |
| 15 | `java.io.DataInputStream` | 1.13% | 3.53 GB | 213 |

- Top5 **70.50%** / Top10 **86.41%** / Top20 **96.99%** / Top30 99.52%；`FundsFlowRecord`、`TradeHistoryRecord`、`OrderHistoryRecord`、`AccountCommandCodec$SettleFill` 等已池化/视图化对象均 0 样本。

按栈顶分配点 Top 15：

| # | 栈顶分配点 | 占比 | 估算量 | 样本数 |
|---:|---|---:|---:|---:|
| 1 | `AccountCommandBatchCodec.decodeBatch:375` | 7.25% | 22.63 GB | 1,573 |
| 2 | `RecentTradeCache.add:54` | 4.77% | 14.87 GB | 1,212 |
| 3 | `WalService$QueueConsumer.lambda$orderFragmentHandler$0:1767` | 4.42% | 13.80 GB | 1,149 |
| 4 | `AeronOrderServer$SlotAgent.lambda$runLane$3:1248` | 4.38% | 13.68 GB | 888 |
| 5 | `java.lang.Long.valueOf:1206` | 4.23% | 13.19 GB | 1,219 |
| 6 | `AccountCommandBatchCodec.encodeSettleCommands:205` | 3.78% | 11.79 GB | 975 |
| 7 | `OrderIngressCodec.decodeNewOrder:385` | 3.78% | 11.78 GB | 844 |
| 8 | `java.util.Arrays.copyOfRangeByte:3863` | 3.75% | 11.70 GB | 854 |
| 9 | `OrderServiceImpl.newRecord:876` | 3.62% | 11.29 GB | 774 |
| 10 | `OrderResultBatchCodec.decode:140` | 3.55% | 11.07 GB | 751 |
| 11 | `TradeHistoryBatchCodec.encode:61` | 3.06% | 9.54 GB | 834 |
| 12 | `TradeStreamConsumer.onBatch:111` | 2.91% | 9.07 GB | 669 |
| 13 | `OrderHistoryBatchCodec.encode:62` | 2.81% | 8.76 GB | 672 |
| 14 | `OrderIngressCodec.decodeFreezeAck:426` | 2.73% | 8.52 GB | 936 |
| 15 | `java.util.Arrays.copyOf:3482` | 2.60% | 8.12 GB | 856 |
| — | `AccountCommandCodec.decode:443`（Freeze 解码，未池化） | 1.57% | 4.89 GB | 1,965 |
| — | `AeronOrderServer$SlotAgent.freeze:1802`（Freeze 产出，未池化） | 1.18% | 3.69 GB | 286 |

按线程 Top 8：

| # | 线程 | 占比（GB） |
|---:|---|---:|
| 1 | `marketdata-trade-consumer` | 12.69%（39.60） |
| 2 | `wal-account-consumer` | 12.58%（39.24） |
| 3 | `gateway-order-results` | 12.35%（38.53） |
| 4 | `order-slot-0-update` | 10.79%（33.66） |
| 5 | `order-slot-1-update` | 10.78%（33.64） |
| 6 | `order-slot-0-insert` | 9.91%（30.93） |
| 7 | `order-slot-1-insert` | 9.90%（30.89） |
| 8 | `gateway-batch-test`（压测客户端） | 9.51%（29.67） |

- 8 段样本序号均分构成稳定（`byte[]` 46.5%–49.8%，各段 Top 类一致）；类/线程级权重存在采样估算波动，评估以总量（312.01 GB）、每单分配（3.49 KB）、GC 每单回收（3.26 KB）与具体热点对象/栈为准。

## 7. 瓶颈结论与优化建议

### 7.1 瓶颈结论

1. **压测目标达成**：90,000,000 单全部受理（100%）、0 拒绝、0 失败批次、7,200/7,200 批；`achieved_rate=299,313/s`（elapsed 300.688s），batch HTTP P50/P90/P99 = 371.67 / 525.47 / 1,744.24ms，mean 391.32ms。
2. **稳态吞吐稳定在 300k/s 节拍**：10s 累计 113,971/s、20s 253,094/s、30.2s 达 300,497/s、90.3s 达 301,080/s；10s 分段速率 292k–310k/s，无开局积压与追赶段（前 20s 为 JIT/类加载冷启动爬坡）。
3. **WAL 侧阻塞与积压保持低位**：`wal.account` 显式等待 3.507s（3.1%，`ring_publish.wait` 0 次、`offer.wait` 1,664 次），`wal.order` 显式等待 2.813s；四个 Slot ring 与 `account-settle-wal-aeron` 全程 0 次满；writer pending（Admin 2s 采样）均值 0.49–0.63×、峰值 1.56–2.57×，无 ≥10×；驱动直采峰值 2.88–7.35×（均为毫秒级瞬时抖动）；WAL 写入 80.95 MB/s、24.360 GB（270.67 B/单、5 条记录/单），C: 压测后剩余 61 GB。
4. **最热单线程为 `order-slot-1-update`（57.61% 驱动窗口 busy）**：`order-slot-0-update` 57.20%，两 Order Slot 记录数完全均衡（各 45,000,002 条）；`order.update.freezeAck` handler 2.596µs/单、`order.insert.newOrder` 1.244µs/单；`account-slot-1` 驱动窗口 busy 35.97%（settle 3:1 失衡仍在：slot1 135.0M vs slot0 45.0M、account WAL 记录 2.0 倍），但已非最热线程（slot0 19.80%）。
5. **CPU 未持续饱和**：单体平均 3.72 核（46.55% × 8），30s 后稳态 327%–370% core（峰值 673.34% core / 84.17% 出现在启动阶段）；整机平均 4.05 核（50.58% × 8），≥90% 累计 4s（1.3%）、≥99% 累计 0s；其余进程平均 0.32 核（压测驱动/OS/Admin/监控等，独立非桌面目录运行无桌面扫描干扰）。
6. **六流程纯计算余量充足**：`order.update` 最低 coarse 余量 1.74×（handler-only 2.57×）；`wal.account` 纯处理 0.409µs/条（余量 2.72×）；`wal.order` 0.501µs/条（3.33×）；`order.insert` handler-only 1.244µs（5.36×）；`account.freeze` 0.402µs（16.58×）；`account.settle` 0.277µs（12.03×）。
7. **WAL 带宽与磁盘**：实测 80.95 MB/s vs 300k/s 名义需求 81.20 MB/s（99.7%，与 achieved_rate 一致）；每单 270.67 B、5 条记录；写 514 文件 / 24.360 GB，C: 剩余 61 GB（高于约 30 GiB 的 SSD 持续写退化阈值）；WAL 写量与文件数主要由 `wal.order`/`wal.account` 每单 5 条记录与 account 2:1 负载分布决定。
8. **GC 与内存**：暂停 766 次 / 3,576.5ms（1.19%），Young 均 7.20ms / 最大 14.07ms，Full GC 0；GC 后存活堆峰值 1,290MB，进程工作集峰值 3,939.8MB；JFR 窗口 STW 1.18%，每单分配 3.49 KB、回收 3.26 KB；末次 Young 后 Humongous 388 regions（776 MB）、Old 33 regions，G1 在 300s 长跑下将 Eden 扩至约 590 regions。
9. **分配构成**：`byte[]` 48.74% 居首，最大栈顶为 `AccountCommandBatchCodec.decodeBatch:375` 7.25%（22.63 GB）；对象侧 `OrderRequest` 6.15%、`OrderResult` 5.66%、`TradeRecord` 4.77%、`Long` 4.23%；`AccountCommandCodec$Freeze` 2.75%（8.58 GB：Account 解码 1.57% + Order 侧产出 1.18%）为最大单对象热点；`FundsFlowRecord` / `TradeHistoryRecord` / `OrderHistoryRecord` / `SettleFill` 等已消除。

### 7.2 配置与优化建议

1. **保持当前配置**：`wal.force-batch-records=8192` + `wal.commit-interval-ms=30` 已稳定支撑 300k/s × 300s；如需更高吞吐，先评估 `16384 条 / 60ms`（单次 force 延迟约 30–60ms、故障未落盘窗口更大）。
2. **Account Slot 均衡（高优先级）**：把 4 个 maker 种子账户按 userId 奇偶/负载均衡分布到 2 个 Account Slot；均衡后每槽约 1.5 条 account WAL 记录/单（约 135M 条），可降低 `account-slot-1` 的 35.97% busy 与 account WAL 写量/文件体积（当前 account\1 9.19 GB vs account\0 4.42 GB）。
3. **降低 Account 线程级开销**：Account 线程 busy 合计 167.9s 中约 81.8s 不在 handler 计时内（每批次 FARC 控制记录 + `flushFundsFlow` + 信封解码等）；可评估多批次合并回补 FARC、减少每批 offer 次数。
4. **继续降低剩余分配热点**（按收益排序）：
   - `AccountCommandBatchCodec.decodeBatch:375` **7.25%（22.63 GB）**：中高风险“offset 视图化”方案（避免逐条解码拷贝），以及外层 `runAccountConsumer$1:1886` 2.26%（7.04 GB）；
   - `AccountCommandCodec$Freeze` **2.75%（8.58 GB）**：`decode:443` 1.57% + `SlotAgent.freeze:1802` 1.18%，可与 `SettleFill` 同款池化（`decodeFreezeInto` + SlotAgent 复用 + Order 侧 FreezePool）；同族 `OrderIngressCodec$FreezeAck` 2.73%（8.52 GB）；
   - 其余 `byte[]`：`RecentTradeCache.add:54` 4.77%、`orderFragmentHandler:1767` 4.42%、`Arrays.copyOfRangeByte:3863` 3.75%、`encodeSettleCommands:205` 3.78%、`decodeNewOrder:385` 3.78%、`TradeHistoryBatchCodec.encode:61` 3.06%、`TradeStreamConsumer.onBatch:111` 2.91%、`OrderHistoryBatchCodec.encode:62` 2.81% 等；对象 `OrderRecord.newRecord:876` 3.62%、`OrderRequest`/`OrderResult`/`TradeRecord`。
5. **WAL 结构性降带宽**：可选批次化 WAL 记录或压缩 payload，降低 5 条记录/单与每条固定头部开销，为 300k/s 以上留出带宽余量；WAL 应与系统盘分离、保持 ≥100 GiB 或 ≥40% 剩余空间。
6. **压测环境要求**：压测应在**独立非桌面文件夹 `<home>/mf-bench`**（例如 `C:\Users\ljf\mf-bench`）运行，避开桌面仓库目录被 TortoiseGit（`TGitCache`）/Explorer 扫描造成的额外 CPU 占用（约 2–3 核）；运行前清理旧业务数据与 Aeron publications，保持冷启动状态一致；JFR 采样仅启用最小事件集（`ObjectAllocationSample` 300/s + GC 事件），避免影响延迟测量。
7. **持续观测项**：`writer-pending-records`（容量 8192，是否持续 >10×）、`wal-account-slot-1-ring`、`account-settle-wal-aeron`、`order-submit-wal-aeron`、三个水位计数（`wal-freeze-watermark-records` / `wal-freeze-ack-watermark-records` / `wal-settle-watermark-records`）、六流程驱动窗口 busy 与 skip 轮次、整机/单体 CPU 窗口忙时与 GC 暂停占比、JFR 分配每单字节与 Top 类/栈帧。
8. **Humongous 观察项**：300s 末次 Young 后 Humongous 388 regions（776 MB）、Old 33 regions，且随运行时长增长；建议在非延迟压测窗口用 `jcmd GC.class_histogram -all` / `jfr view object-statistics` 单独排查大对象来源。

---

## 8. 原始数据与产物

- 驱动/统计：仓库 `logs/loadtest-batchtest-20261228-005640.log`、`...-order-flow-stats.json`、`...-account-flow-stats.json`、`...-order-lanes.json`、`...-wal-order-stats.json`、`...-wal-account-stats.json`、`...-queues.log`、`...-monolith-gc.log`、`...log.err`。
- 编排/CPU/分析：`logs/run-20261228-0058-300k-orchestrator.out`、`logs/run-20261228-0058-300k-cpu/cpu.csv`、`logs/run-20261228-0058-300k-analysis.json`、`logs/run-20261228-0058-300k-summary.txt`、`logs/run-20261228-0058-300k-driver-window.txt`、`logs/run-20261228-0058-300k-console.log`。
- JFR：`logs/alloc-run-20261228-0058-300k.jfr`（2.24 MB）、`logs/alloc-run-20261228-0058-300k-agg.json`、配置文件 `C:\Users\ljf\mf-bench\logs\alloc-sample-only.jfc`、聚合器 `C:\Users\ljf\mf-bench\AllocAgg.java`；编排脚本 `_orch-run-20261228-0058-300k.ps1`。
- 单体日志：`logs/monolith-300k-20261228-0058.out.log` / `.err.log`（0 条 WARN/ERROR）。
- 原始压测目录：`C:\Users\ljf\mf-bench\logs\`（同名文件）；本次 WAL 数据保留于 `C:\Users\ljf\mf-bench\data\wal`（514 文件 / 24.360 GB）。
