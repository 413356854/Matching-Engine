# 撮合引擎压测报告

> 压测对象：当前工作区构建的单体撮合引擎（下单 → 冻结 → 撮合 → 清算 → 行情 / 委托历史归档）。
> 本报告以 HTTP c16 / HTTP c32 端到端压测为主口径；批量入口和 WebSocket 200 连接
> 作为独立入口对比。
> JVM `-Xms2g -Xmx2g -XX:+UseG1GC`。
>
> 统一规格：每轮 **100w 单（1,000,000）**（BTC-USDT 500k + ETH-USDT 500k 交错），预热 10k。

## 1. 测试环境与口径

| 项目 | 配置 |
|---|---|
| 机器 | 单机 4核8G |
| 组件 | Kafka 4.4.0 / MySQL / QuestDB 10.1.0 / 应用同机 |
| JVM | `-Xms2g -Xmx2g -XX:+UseG1GC` |
| 用户 | 200 个用户预充值（HTTP / 批量 1001..1200；WS 200001..200200；每轮重新充值） |
| 订单 | 每轮 1,000,000 单，BTC-USDT 500k + ETH-USDT 500k 交错提交 |
| 预热 | 每轮 10,000 单，预热排空后才开始计时 |
| 隔离 | 每轮重启应用、重置消费组 offset 到 latest、重新充值；WS 每轮重新 `prepare-both` 600 笔 |
| 清场 | 每轮应用停机后 `ClearTopics me.`（9 topic / 72 分区）、`TRUNCATE` QuestDB 6 表、移走 `seq-receiver-wal` |
| 后台噪声 | bot 与自动快照关闭（`--app.bot.enabled=false`、`--app.snapshot.schedule.enabled=false`） |

**入口**

- HTTP：逐单 `POST /api/v1/currency/orders`，客户端并发 16 / 32；请求不携带 orderId，
  由币币模块生成。
- 批量接口：`POST /api/v1/currency/orders/kafka-test-batch`，每 2000 单一个请求，
  服务端逐单生成 orderId 后写入同一个下单 Disruptor。
- WebSocket：`ws://localhost:8080/ws/trade`，SBE 二进制登录 / 下单 / `AckBatch` 批量回执；
  200 条连接对应 200 个用户，每连接在途窗口 100。下单链路为
  WS → Aeron IPC → 币币校验 / 组装 → 下单 Disruptor；ack 只表示命令已写入 ingress ring，
  不等待 Kafka / 冻结 / 撮合。

**压测客户端**

- HTTP 压测使用**最小 HTTP/1.1 keep-alive 客户端**：每个并发一条长连接，手工拼接
  请求并按 `Content-Length` / chunked 编码读取响应，避免通用 HTTP 客户端在高并发下的
  额外开销。
- 批量入口使用 `BatchLoadTest`：c8 × 2000/请求，100w 单，预热 10k。

**TPS 口径**

```
受理 TPS   = accepted / 灌入耗时
端到端 TPS = accepted /（全链路排空时刻 − 首批提交时刻）
```

- HTTP accepted = `202` 笔数。
- 全链路排空：批量 / WS 以 `me.seq-info` 水位稳定（order-command lag 回到阈值内）为准；
  HTTP 以 `order-command` 组 offset 稳定 + `ord_history` 归档行数达到 1,000,000 为准
  （余额校验在排空后立即执行，实际清算已完成）。
- marketdata / funds-flow / order-history 三个 off-path 组单独等待排空。

## 2. 测试结果

### 2.1 HTTP c16 / HTTP c32 / socket ws200

每种 HTTP 并发跑两轮，另加两轮 WebSocket 200 连接（sleeping idle，2G 堆，100w 单）：

| 轮次 | 并发 | 受理 | 失败(4xx/5xx/IO) | 灌入耗时 s | 受理 TPS | 清算排空 s | 总时间 s | 端到端 TPS | p50 ms | p99 ms | 残余挂单 | 余额差 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HTTP c16 #1 | 16 | 1,000,000 | 0/0/0 | 86.594 | 11,548.1 | 1.102 | 87.696 | 11,403.0 | 0.81 | 7.54 | 0 | 0 |
| HTTP c16 #2 | 16 | 1,000,000 | 0/0/0 | 85.470 | 11,700.0 | 0.000 | 85.470 | 11,700.0 | 0.82 | 6.87 | 0 | 0 |
| HTTP c32 #1 | 32 | 1,000,000 | 0/0/0 | 82.061 | 12,186.1 | 0.000 | 82.061 | 12,186.1 | 1.79 | 11.88 | 0 | 0 |
| HTTP c32 #2 | 32 | 1,000,000 | 0/0/0 | 84.247 | 11,869.9 | 0.000 | 84.247 | 11,869.9 | 1.84 | 13.27 | 0 | 0 |
| socket ws200 #1 | 200 | 1,000,000 | 0（补发 15） | 22.928 | 43,614.3 | 7.172 | 30.100 | 33,222.3 | 207.53 | 2,214.76 | — | — |
| socket ws200 #2 | 200 | 1,000,000 | 0（补发 10） | 20.249 | 49,385.2 | 6.947 | 27.196 | 36,770.0 | 236.67 | 1,868.72 | — | — |

均值（HTTP / WebSocket 均为两轮算术平均）：

| 并发 | 受理 TPS | 灌入耗时 s | 端到端 TPS | p50 ms | p99 ms |
|---:|---:|---:|---:|---:|---:|
| HTTP c16 | **11,624.1** | 86.032 | **11,551.5** | 0.82 | 7.21 |
| HTTP c32 | **12,028.0** | 83.154 | **12,028.0** | 1.82 | 12.58 |
| socket ws200 | **46,499.8** | 21.589 | **34,996.2** | 222.1 | 2,041.7 |

> **socket ws200（sleeping，2 轮）**：WebSocket SBE + `AckBatch`，200 条连接对应 200 个
> 用户，BTC-USDT 与 ETH-USDT 逐单交错 1,000,000 单。p50 / p99 为 **ingress ack 延迟**
> （请求 → 写入 ingress ring 后回 ack），不是委托端到端延迟；端到端 TPS 按客户端
> `me.seq-info` 水位排空计（首笔提交 → 最后一批 settlement 水位稳定），总时间
> 27.196~30.100 s。失败列 4xx/5xx/IO 为 0；明确失败 ack 15 / 10 次（ring 满 /
> back-pressure）均用新 requestId 补发成功，两轮 0 ack 超时、0 丢失，应用日志 0 ERROR。
> 另跑 1 轮深对账（#3，sleeping）：受理 41,113.5 TPS、端到端 32,834.6 TPS；
> `ord_history` 1,009,992 + 挂单 8 = 1,010,000（含预热 10k），`user_trade` 1,009,992，
> `funds_flow` 3,030,584（= 3×成交 + 600 充值 + 挂单冻结），BTC / ETH / USDT total
> 与充值总额差值均为 0。三轮灌入 41.1k~49.4k，均 0 ackTimeout、0 ERROR。

表中 HTTP 行 TPS 与 p50 / p99 均取两轮算术平均；HTTP 四轮中 3 轮主链排空低于 50ms
采样分辨率（显示 0.000 s），端到端 TPS 与受理 TPS 相同（偏乐观最多约 1%）。

- off-path 排空：HTTP c16 0.745 / 0.000 s，HTTP c32 0.000 / 0.000 s（含 order-history → QuestDB 归档；HTTP 灌入期间归档已并行追平）；
- HTTP 四轮 `ord_history` 主轮均归档 1,000,000 行（预热 10k 另计），无异步拒单；
- HTTP 四轮结束后 `openOrders=0`，BTC / ETH / USDT 汇总余额变化均为 0；
- HTTP 四轮应用日志均 0 ERROR；
- WS 深对账（#3）挂单 8、三币种 total 守恒差 0；三轮应用日志均 0 ERROR。

### 2.2 批量下单入口压测（1M 单）

应用重启、消费组 offset reset 到 latest、重新充值后执行；测试前清空
Kafka `me.*` topic、`TRUNCATE` QuestDB 归档表、移走 `seq-receiver-wal`。入口
`POST /api/v1/currency/orders/kafka-test-batch`，客户端 c8 keep-alive × 2000 单/请求，
100w 单，预热 10k；JVM `-Xms2g -Xmx2g -XX:+UseG1GC`；bot / 自动快照关闭。

| 指标 | 数值 |
|---|---:|
| 受理 / 拒绝 / 失败批次 | **1,000,000 / 0 / 0** |
| 业务批次 / HTTP 请求 / 重试事件 | 500 / 561 / 122 |
| 503（ring 满）/ IO 断连 | 61 / 61，全部续传成功 |
| 灌入耗时 | **7.766 s** |
| 受理 TPS | **128,767.9** |
| 主链路端到端耗时 / TPS | **17.128 s / 58,383.1** |
| 全链路（含归档）耗时 / TPS | **20.496 s / 48,789.7** |
| HTTP 批次延迟 p50 / p99 | 17.60 ms / 669.10 ms |
| 平均每请求受理 | 1,782.5 单 |
| 预热 10k | 受理 10,000 / 0 拒；灌入 0.238 s（42,096 TPS） |
| 应用 ERROR | 61 条，均为 ring 满 503；无其他异常 |

> 批量入口灌入约 **12.9 万单/s**；端到端吞吐由下游批量消费决定：主链路约
> **5.84 万单/s**，含归档约 **4.88 万单/s**。入口侧 61 次 ring 满重试（全部续传成功）
> 是当前批量入口的主要损耗。

### 2.3 各 topic 堆积与排空

口径：`produced` 为正式轮 latest offset 增量（record 数）；`peakLag` 为采样到的消费组
最大 lag（record）；`consumed` 为消费完成 record 数（同 topic 多消费组时求和）；
`records/s` = produced / 灌入耗时（双消费组 topic 如 `me.match-pair-batch` 按
consumed / 灌入耗时）；`drain@submit` 从首笔提交计时，`drain@end` 从最后
一批 HTTP 响应计时。批量 topic 一条 record 内含多条业务数据。

| 排名 | topic | 消费组 | produced | peakLag | consumed | records/s | drain@submit s | drain@end s |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | `me.funds-batch` | admin-funds-flow | 1,142 | **572** | 1,142 | 147 | **20.496** | 12.730 |
| 2 | `me.match-pair-batch` | marketdata-trade-consumer + admin-user-trade | 567 | 63 | 1,134 | 146 | 17.405 | 9.639 |
| 3 | `me.order.history-batch` | admin-order-history | 591 | 223 | 591 | 76 | 17.165 | 9.399 |
| 4 | `me.order.commands-batch` | order-command-consumer | 575 | 312 | 575 | 74 | 11.876 | 4.110 |
| — | `me.seq-info` | 无消费者（清算水位） | 1,142 | n/a | n/a | 147 | n/a | n/a |
| — | `me.order.offset-seq-batch` | 无消费者（审计序列） | 81 | n/a | n/a | 10 | n/a | n/a |
| — | `me.account.offset-seq-batch` | 无消费者（审计序列） | 0 | n/a | n/a | 0 | n/a | n/a |
| — | `me.account.commands` | account-command-consumer | 0 | 0 | 0 | 0 | 0.000 | 0.000 |
| — | `me.order.cancels-batch` | order-cancel-consumer | 0 | 0 | 0 | 0 | 0.000 | 0.000 |

要点：

- 主链最后排空由 `me.seq-info` 水位决定（BatchLoadTest 主链 17.128 s）；Kafka 入口侧
  `me.order.commands-batch` 在 11.876 s 已消费完。
- 行情 / 资金流水 / 委托历史三个归档 topic 继续运行到 20.496 s，比主链路多约 3.4 s。
- `me.funds-batch` 数据量最大（约 300 万行流水），produced 1,142 条 record、
  peakLag 572 条，是耗时和堆积双第一。
- 下单入口 7.766 s 收下 100 万单（12.9 万 TPS），`me.order.commands-batch` 峰值 lag
  312 条 record，入口侧 61 次 ring 满重试；瓶颈在下游批量消费与归档、以及入口 ring 满。

### 2.4 正确性校验

| 校验项 | 结果 |
|---|---|
| 残余挂单 | **0** |
| BTC / ETH / USDT 汇总余额 | total / available / frozen 差值均为 **0** |
| QuestDB `ord_history` 正式轮增量 | **1,000,000** |
| QuestDB `user_trade` 正式轮增量 | **1,000,000** |
| QuestDB `funds_flow` 正式轮增量 | **3,000,000** |
| QuestDB `md_trade` 正式轮增量 | 4,450（设计如此：每 poll 只归档最后 50 条成交） |
| topic end offsets | `me.account.offset-seq-batch` +0、`me.order.offset-seq-batch` +81、`me.seq-info` +1,142 |

### 2.5 入口对比

- **HTTP 单笔入口仍是吞吐瓶颈**：批量入口受理约 **12.9 万 TPS**、主链路端到端约
  **5.84 万 TPS**，远高于 HTTP 的 1.16 万级；HTTP 侧应优先优化入口 / JSON / 校验，
  而不是继续加并发；或接口模块作集群部署。
- **WebSocket 入口**（SBE + 批量 ack，sleeping，2 轮均值）：受理 **46,500 TPS**、
  主链路端到端 **34,996 TPS**，约为 HTTP c16 / HTTP c32 均值的 4.0 / 3.9 倍（端到端
  3.0 / 2.9 倍）。灌入约为旧隔离上限（108k/s）的 43%，端到端瓶颈仍在冻结 / 撮合 /
  结算 / 归档。

### 2.6 匀速 100k/s × 5min（目标 30M 单，归档关闭）

独立口径（不并入统一 100w 规格）：入口 `POST /api/v1/currency/orders/kafka-test-batch`，
客户端 `BatchLoadTest paced 100000 2000 8`（8 条 keep-alive 连接、2,000 单/请求），
匀速 100,000 单/s 持续 5 分钟，目标 30,000,000 单；
`-Dpaced.maxCatchUpSeconds=2`。

**压测前提**

- 应用为 HEAD `f93c83e` 工作区构建；2G 堆，JDK 参数：
  `-Xms2g -Xmx2g -XX:+UseG1GC -XX:G1ReservePercent=15 -XX:InitiatingHeapOccupancyPercent=35`。
- Kafka broker 与应用、QuestDB 同机，broker JVM `-Xms512M -Xmx1G`
  （`start-kafka.ps1`，默认 G1）；broker 进程设置为 `PriorityClass=High` +
  `ProcessorAffinity=0x3`（逻辑核 0/1），避免应用 GC 抢占 broker CPU。
  该设置是 **OS 级、不在 `kraft-local.properties`**；`rerun-clean` 会重启 Kafka，
  **每轮清场后必须重新设置**。
- 磁盘：压测前 C 盘预留 **≥80G**；本轮主轮 81G→61G
  （Kafka 15G + seq WAL 3.5G + QuestDB）。
- 环境：Defender/Search/TGitCache 已排除；Kafka 为空 topic、QuestDB 7 表
  TRUNCATE、seq WAL 使用新目录、MySQL `tb_offset_seq`/snapshot 清空。

**归档关闭前提**：`--app.questdb.archive.enabled=false`；`funds_flow` /
`ord_history` / `user_trade` 保持 0；**该开关不覆盖 marketdata**，主轮
`md_trade` 仍写入 211,324 行。按归档开启口径上限 1.53KB/单外推，100k 归档开启
约需 45.9G；归档开启的 100k 轮需 QuestDB 独立部署后再测。

| 项目 | 结果 |
|---|---:|
| 目标 / 受理 | 30,000,000 / **30,000,000（100%）** |
| 拒 / 503 / 丢 slot | **0 / 0 / 0** |
| 受理 TPS | **100,009.1**（accepted / 299.973s） |
| 主链排空 / 尾巴 | 末响应 → 队列全空 = **5.4s**（5s 队列采样） |
| 主链 E2E（队列全空口径，估算） | **≈98.2k/s**（30M / (300 + 5.4)s；未开 `paced.fullReport`） |
| HTTP 批次延迟 p50 / p99 | 未采（未开 `paced.fullReport`） |
| 队列最深 | account-committer **75/1024（7.3%）**；freeze-2002 **3,304,608 / ~8.39MB（~39%）**；settle-2004 **717,568（~9%）**；order-ingress-ring **12,011（9.2%）**；seq-2001 **4,137,984（12.3%）**；account-inflight 13/4；order-ack 390/355；slot ≤13；order-committer 5 |
| Kafka 入口 topic depth | `me.order.commands-batch` 峰值 **48 条** |
| 资源 | 应用 **3.19 核均值 / 5.53 峰值**；Kafka **0.62 / 1.03**；QuestDB **0.77 / 1.00**；系统 **74.7%**；GC **21.6%**；jstat YGC 494 / **FGC 0** / GCT 15.95s；heap used 1.36GB / 2G；RSS 3.53GB；主轮磁盘 81→61G；0 ERROR / 0 FatalState |
| WAL flush failed / CRC | 0 ERROR（未单独计数 flush/CRC） |
| 正确性 | openOrders(1001/1002)=0；BTC-USDT 订单簿空；1001/1002 的 BTC/ETH/USDT 余额与充值一致、frozen=0；归档三表 0；`md_trade` 211,324 |

**主链消费能力**：30.000M 单在 299.973s 内全部受理（100,009.1/s），客户端
`paced done` 300.512s；最后响应 → 队列全空 = 5.4s。
全程 **0 次 503、0 丢 slot、0 failed**：账户 inflight 峰值仅 13/4（5%/2%），
account committer 75/1024（7.3%），freeze-2002 39%、settle-2004 9%、
order-ingress 9.2%、seq-2001 12.3%；没有冷启动顶满，主链没有靠堆积换吞吐。

**CPU 抢占（4 物理核 / 8 逻辑核 / 8GB）**：压测窗口整机 74.7%，应用 3.19 核、
Kafka 0.62 核、QuestDB 0.77 核，主链合计约 4.6 核，仍有约 2.5 核余量；GC 21.6%
（jstat FGC=0）。broker `High + 0/1` 是避免“GC→饿死 Kafka”的关键；若清场时
重启 Kafka，必须重新设置优先级/亲和后再开始压测。

**扩展为系统级 100k/s**：本轮已把 100k 跑满（30M/30M、0 failed/0 503、尾 5.4s），
但仍是单机 demo：应用、Kafka、QuestDB、压测客户端同机，归档关闭。生产化时
通过**Kafka/QuestDB 独立部署**（把 CPU/磁盘从应用主机剥离）、**broker 优先级/
cpuset 或独立节点**，以及降低应用 GC/堆压力可保留 100k
主链能力；归档开启的 100k 轮需 QuestDB 独立部署后再测。

## 3. 限制

- 压测客户端与服务端、Kafka、QuestDB 同机竞争 4核8G，数据不能直接外推到多机生产环境；
- Kafka 单节点 RF=1，`acks=all` 语义与多副本不同；
- HTTP 四轮在同一环境状态（每轮清场）下完成；c32 两轮均值略高于 c16，差异含约 ±5%
  的轮间波动；
- socket ws200 为 2 正式轮 + 1 对账轮（sleeping idle，2G 堆）；灌入 46.5k/s 高于下游
  结算 35.0k/s，末笔 ack 后仍有约 7.1s 尾巴。3 轮均 0 ackTimeout；明确失败 ack
  15 / 10 / 8 全部补发成功；同规格轮间灌入 41.1k~49.4k；
- 批量入口本轮为单轮结果；61 次 ring 满 503 全部续传成功；Kafka 仅做 `DeleteRecords`
  （未 fresh format），对比时需保留该不确定性；
- 订单构造为同价同量全成交，匹配成本接近最小值，复杂订单簿形态下吞吐可能不同；
- HTTP 每轮数值存在约 ±5% 的轮间波动；
- 2.6 的 100k×5min 为**归档关闭**结果：0 failed/0 503、尾 5.4s；未开
  `paced.fullReport`，主链排空/E2E 为 5s 队列采样口径（无 seq-info、p50/p99；
  openOrders/余额已手工对账）；主轮 `md_trade` 仍写入 211,324 行；GC 21.6%/
  FGC 0，主机状态敏感；归档开启的 100k 轮尚未验证。
