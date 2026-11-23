# 撮合引擎高吞吐专项复盘（TPS）

> 复盘对象：当前工作区 `matching-engine`（单进程 Spring Boot 单体）。
> 依据：源码 + `loadtest/TEST-REPORT-*.md` 已有实测 + 本文第 8 节的 A/B 实测。
> 口径：只看**每单 CPU 成本**与**每单经过的持久化跳数 / 端到端延迟**，不谈单点微优化。

---

## 1. 设计前提（三条硬约束）

| # | 约束 | 对优化的含义 |
|---|---|---|
| **C1** | 账户模块与委托模块是**独立模块**，跨模块一致性通过 Kafka topic 实现 | 冻结 / 回执 / 结算这 3 跳必须保留，不能改成进程内直调 |
| **C2** | 全局锁存在的理由是**快照恢复时要按固定顺序回放入 Kafka 消息**，否则入账顺序不一致会导致回放异常 | 「一个全序」必须保留：不能取消全局锁，不能按 symbol 拆成多个单写者，提交顺序必须严格等于 seq 顺序 |

由此再推出一条不可妥协的约束：

| # | 约束 | 含义 |
|---|---|---|
| **C3** | **成交记录 / 委托记录与消费 topic 的 offset 一一对应、必须同事务提交** | `funds-flow` / `order-history` / `user-trade` / `market-pair` 等输出链路**不能放弃事务**；这些链路的成本只能靠减少每单元素数、摊薄批次数、分机来降 |

**结论：跨模块边界、全局锁、输出事务都不在优化范围内。** 剩下的空间在「每单 CPU」和「端到端延迟」这两项上。

---

## 2. 吞吐模型

C2 意味着每个模块的状态机是**单线程全序执行**，因此单模块上限只取决于锁内每单 CPU：

```
TPS_max(module) = 1 / (锁内每单 CPU)

TPS_max = min( 1/order_ns , 1/account_ns )
        = min( 1/13µs  , 1/9µs  )
        = min( 77k/s   , 111k/s )  ≈ 77k/s
```

（13µs = `save 4.11` + `freeze-apply 1.34` + `clear 7.62`，来自 `order-command-phase` 埋点；
9µs = 冻结 1 次 + 结算 4~5 次余额变更。）

压测口径还有第二层关系：客户端是**固定并发 × 固定在途窗口**（128 连接 × inflight 100 = 12,800 在途），
按 Little 定律：

```
实测 TPS = 在途数 / 平均端到端延迟
```

所以提升 TPS 只有两条路，且互相独立：

- **(a) 降低锁内每单 CPU** → 抬高 77k 这个上限；
- **(b) 降低端到端延迟** → 在固定在途窗口下直接抬高实测 TPS。

当前实测值：隔离 WS 段 **107,920/s**（接入层上限），全链路 **29,670/s**（1M 单口径），
REST 单笔入口 **9.4k/s**。全链路只用到接入层上限的 27.5%，且距离 77k 的理论上限也还有 2.6 倍——
缺口主要在 (b)，详见 3.4。

---

## 3. 现状与瓶颈归因

### 3.1 三个 TPS 数字

| 口径 | 实测 | 说明 |
|---|---:|---|
| 隔离 WS → ingress ring（`publish-enabled=false`） | 107,920/s | 接入层真实上限 |
| 全链路（下游全开，1M 单） | 29,670/s | 接入层只用了 27.5% |
| REST 单笔 JSON 入口 | 9.4k/s | 最弱入口（c16/c32 都卡在 9~10k） |

### 3.2 每单 CPU 预算（来自已有埋点）

| 阶段 | 每单成本 | 所在线程 | 是否在全局锁内 |
|---|---:|---|---|
| `save`（校验 + CHM put + 索引 merge + ceilAmount + `Instant.now`） | 4.11 µs | order-command | ✅ |
| `freeze apply`（ACCEPTED→PAID + 新 Order 记录 + `toPlacedEvent` + `Instant.now`） | 1.34 µs | freeze-result | ✅ |
| `clear`（成交清算 + 2 条结算命令 + 2 条历史 + 1 条撮合对） | 7.62 µs | freeze-result | ✅ |
| 账户：冻结 1 次 + 结算 4~5 次余额变更 | ~6~10 µs | account-* | ✅ |
| 订单簿 `place`（TreeMap + LinkedHashMap + Iterator + 3 个临时对象） | ~1~2 µs | freeze-result | ✅ 第二把锁 |
| **小计（业务 CPU，单核串行）** | **≈ 20~25 µs** | | |

单核理论吞吐 = 1 / 25µs ≈ **40k/s**（按 13µs 的锁内口径则是 77k/s）。

### 3.3 每单经过的 10 个 topic / 13.5 个元素

一笔限价单全部成交（1 个 maker）实际产生：

| topic | 每单元素数 | 生产方 | 消费方（各自事务） |
|---|---:|---|---|
| `me.order.commands-batch` | 1 | currency(ingress) | order-command |
| `me.account.order-freeze-commands-batch` | 1 | order-command | account-order-freeze |
| `me.funds-batch`（冻结流水） | 1 | account-order-freeze | funds-flow（QuestDB） |
| `me.order.freeze-results-batch` | 1 | account-order-freeze | order-freeze-result |
| `me.match-pair-batch` | 1 | order-freeze-result | marketdata + user-trade（2 个组） |
| `me.account.settlements-batch` | 2 | order-freeze-result | account-settlement |
| `me.funds-batch`（结算流水） | 4~5 | account-settlement | funds-flow |
| `me.order.history-batch` | 2 | order-freeze-result | order-history（QuestDB） |
| `me.account.offset-seq-batch` | ~1/2000 | account-* | 无（只写不读） |
| `me.order.offset-seq-batch` | ~1/2000 | order-* | 无（只写不读） |

**13.5 个业务元素 / 10 个 topic / 6 个带事务的消费 stage / 4 个归档 stage。**
在单进程里，这是一次完整的「序列化 + 反序列化 + 事务 + 网络」税，而模块边界并不存在。

### 3.4 主要缺口：线程超订与空转（本次最大发现）

#### 线程账本

| 来源 | 线程数 | 代码 / 配置 |
|---|---:|---|
| 消费 runner（concurrency 8×7 + 2 + 2 默认） | **60** | `application.yml` L152-173 |
| 每个 KafkaConsumer 的心跳线程 | ~60 | kafka-clients 经典消费组 |
| 审计 stage 各自的事务型 producer（Sender 线程） | **25** | `KafkaConsumerRunner` L305 → `KafkaClientFactory` L50 必设 `transactional.id` + `initTransactions()` |
| 模块 committer（order / account） | 2 | `ModuleCommitPipeline` L189 |
| **Aeron request poller** | **8** | `application.yml` L89 `stream-count: 8` |
| **Aeron ack poller** | **8** | 同上 |
| Aeron media driver conductor / sender | ~3 | `AeronMediaDriver` L43 默认 `DEDICATED` |
| Tomcat | 200（上限） | Spring Boot 默认 |
| REST 幂等 producer 池 | 最多 32 | `KafkaClientFactory` L142（懒建） |
| **合计** | **200+ 线程 / 4 物理核** | |

#### 真正在空转的是 16 个 Aeron poller

```java
// AeronOrderRequestPoller.java L100（TradeAckPoller.java L119 相同）
IdleStrategy idleStrategy = new BackoffIdleStrategy();
...
int fragments = subscription.poll(assembler, FRAGMENT_LIMIT);   // L103
if (fragments > 0) { idleStrategy.reset(); }                    // L105
else { idleStrategy.idle(); }                                   // L107
```

`BackoffIdleStrategy` 默认**先自旋 10000 次 + yield 1000 次，之后才进入 park**；而 `reset()` 会把状态打回自旋段。
30k/s 摊到 8 条 stream ≈ 每 267µs 一条消息 → 每次 poll 都拿到数据 → 每次都 `reset()` →
**16 个 poll 线程长期处于 runnable 状态**。

#### 机制与量化

自旋线程本身消耗的 CPU 并不多（调度器会压制它们），真正的问题是：
它们让一个本来就有 ~200 线程的进程**长期处于时间片竞争**，抬高了每一跳的调度延迟；
而在固定在途窗口下，延迟直接除以吞吐（Little 定律）。

实测数据（第 8 节，500k 单，只改 idle 策略）：

| 指标 | backoff / 8 路 | sleeping / 8 路 |
|---|---:|---:|
| 受理 TPS | 15,449 / 23,928 | **43,694 / 39,123** |
| 平均端到端延迟（在途 ÷ TPS） | 829 / 535 ms | **293 / 327 ms** |
| p50 | 349 / 335 ms | **116 / 156 ms** |
| 单轮应用 CPU 秒 | 121.4 | 116.7 |

同样的 500k 单，**CPU 总预算几乎相同（121.4 vs 116.7 CPU-秒），墙钟减半，p50 降到 1/2~1/3**。
说明瓶颈不是「CPU 不够」（应用全程只用到 1.9~3.8 核，共 8 逻辑核），
而是**空转线程把每跳的调度延迟拉长了**。

同样的道理也适用于另外三个超订来源：60 个 consumer、25 个事务型 producer、200 个 Tomcat 线程。

---

## 4. P0：可做的四件事（按收益排序）

### P0-1 停掉空转与线程超订（不碰 C1/C2/C3，收益最大）

> **✅ 第 1 项已实施并实测：见第 8 节，500k 单从 20.9~32.4s 降到 11.4~12.8s（+64%~183%）。**

1. **Aeron poller 换 idle 策略**（✅ 已实施）
   `AeronOrderRequestPoller` L100、`TradeAckPoller` L119 的 `new BackoffIdleStrategy()`
   → `AeronIdleStrategies.create(properties)`，默认 `new SleepingIdleStrategy(50_000)`（50µs）。
   实现：`com.me.aeron.AeronIdleStrategies` + `app.aeron.idle-strategy` / `idle-sleep-nanos`，
   回滚只需 `--app.aeron.idle-strategy=backoff`。
   代价：空 poll 最多多等 50µs；实测 p50 ack 从 335~349ms 降到 116~156ms。
   **`stream-count` 保持 8**：实测 sleeping 下 8 路（39.1~43.7k/s）是 4 路（21.0k/s）的约 2 倍——
   poller 不再自旋后，多一路就是实打实多一路并行 ingest。
2. **`concurrency` 按真实分区数配**：单 symbol 压测时 `order-command` / `order-cancel` /
   `account-order-freeze` / `account-settlement` / `order-freeze-result` 从 8 / 8 / 8 / 8 / 2 降到 **2**。
   理由：这 6 条链路分属 2 把全局锁（委托 3 条、账户 3 条），每条锁下最终只有 1 个线程在跑；
   多出来的 6 个 consumer 只是多 6 个抢锁线程，按 3.4 的机制会抬高调度延迟。
   保留 **2** 是为了「一个在锁上、另一个能同时 poll 预取」，不是为并行。
3. **Tomcat 线程数**：`server.tomcat.threads.max` 200 → 32~64（或开虚拟线程）。
4. **事务型 producer 数量**：除两个模块 committer 与 `marketdata` 外，其余 24 个审计 runner 各养一个
   事务型 producer。C3 决定了它们的事务不能去掉，但可以**合并 runner**（例如 `funds-flow` 8 路合成 2~4 路、
   每批更大），把 24 个 producer 降到个位数。

### P0-2 缩短持锁区（C2 允许，语义完全不变）

C2 要求的是「状态修改 + seq 分配」在一个全序里，**不要求把纯计算也放进去**。

`OrderOperationServiceImpl#executeCommandsLocked`（L202）在 `orderLock` 内做了 5 件事，其中 3 件可以搬出去：

| 在锁内 | 是否可以搬出 |
|---|---|
| `flattenCommands`（L213，每单 new `PendingOrder`） | ✅ 纯展开 |
| `saveConcurrently`（L216）里的 `configCache.pair()` / 2×`currency()` / `withScales` / `validate` / `Amounts.ceilAmount` | ✅ 纯计算，只读配置 |
| `orderService.apply` 的 `orders.put` + `indexByRequest` | ❌ 状态修改 |
| `offsets(records)`（L219）里的 `orderSeq.incrementAndGet` | ❌ 它就是顺序的定义 |
| `publish` + `enqueue` | ❌ 必须与 seq 同序入队 |

拆成「**锁外准备**（`PendingSave`：symbol meta + scales + freezeAmount + 校验结果）」
→「**锁内只做 put + seq + 包装 + enqueue**」。
一批 2 万单当前持锁 ~260ms，其中至少一半是可搬走的纯计算。

顺带两个零风险项：

- **`fair=true` → 非公平**（`OrderBatchLock` L18、`AccountBatchLock` L18、`OrderEntryLocks` L25/L28、
  `AccountEntryLock` L22）。**公平性与确定性无关**：seq 是在锁内分配的，锁给出什么顺序，seq 就记录什么顺序；
  公平只多一次 `unpark` 唤醒和一次让出。
- **三层 monitor 合成一层**：`OrderMatchingServiceImpl` L64 `synchronized (matchingEngine)`
  + `MatchingEngine#place` L37 `synchronized` + `CollectionOrderBook#place` L99 `synchronized`
  = 每单 3 次监视器进出。全序已由 `orderLock` 保证，这三层是冗余的，只保留最内层即可。

### P0-3 砍锁内每单 CPU：13µs → 5µs（上限 77k → 200k/s）

按 `save`（4.11µs）的实际分配清单逐条抠，全部**不动任何约束**：

| 位置 | 现状 | 改成 |
|---|---|---|
| `OrderServiceImpl` L661-662 + L652 + L215 | `"order-freeze:" + orderId` 字符串拼接，**每单 2 次**（`successOf` 与 `onFreezeResult` 各一次） | 用 `FundsCommand.refId`（本来就是 orderId）比对，零字符串 |
| `OrderServiceImpl` L672 + L188 | `requestId.strip()` 每单 **2 次**（validate + indexByRequest），每次一个新 String | 归一化一次；`requestId` 为空时直接跳过索引 |
| `OrderOperationServiceImpl` L303 | `command.withScales(...)` 每单复制一个 12 字段 record | `OrderCommand` 直接携带 scales（assembler L92 已算好） |
| `OrderServiceImpl` L162 / L645 | `successOf` 构造 `OrderView`（热路径只用 orderId/symbol） | 热路径返回精简结果 |
| `OrderServiceImpl` L117 / L278 | `ParsedSymbol.parse` 每单 2 次，每次 2 个 `substring` | symbol 元数据缓存（`OrderConfigCache` 已有） |
| `OrderServiceImpl` L128 | `ceilAmount` 重算；assembler L175 已为最小金额校验算过金额 | 把 freezeAmount 放进 `OrderCommand` |
| `OrderServiceImpl` L719 | **19 字段不可变 record，每单 4~5 次整条复制** | 可变订单槽 + `long` 键开放寻址表 |
| `OrderServiceImpl` L214/L337/L479 | `compute` + `AtomicReference` 捕获（每单 2~3 个 `AtomicReference`） | 单写者后不需要 |
| 各处 | `Instant.now()` **每单 8~10 次**（L151/L754/L832、`OrderMatchingServiceImpl` L83、`AccountServiceImpl` L122/L196、`AccountOperationServiceImpl` L385） | 批级 `long`，全批复用 |
| `CollectionOrderBook` L447 | `aggregateLevels` 在**订单簿锁内** O(挂单数) 求和，每 500ms 一次 | **增量维护 `levelTotal`**，O(价位数)，< 30 行 |
| `CollectionOrderBook` L190 + L239 | 同一 maker 的 `isDust` 算**两遍**（两遍乘除 + 两遍 `Amounts.validate`） | 复用第一次结果 |
| `Amounts` L186 | 每笔成交都 `validate` + 查 `POW10` | 每单预算一次 `netScale`/`divisor` |
| `OrderOperationServiceImpl` L320 / L403 | `PendingOrder` / `PendingFreeze` 每单一个包装对象（1M 个） | 索引遍历 |

### P0-4 摊薄事务 RPC（提交侧唯一杠杆）

`sendOffsetsToTransaction` 是**按 ConsumerGroupMetadata 一次 RPC，与记录数无关** → 事务越大越划算。

- `batch-max-poll-records` 10 → **20~40**（单事务 4~8 万单）；
- `max-packages-per-transaction` → **8~16**；
- **同时把 `queue-capacity` 从 128 降到 8~16**：一个 package 持有 2~5MB 未序列化对象，
  128 深会在 8 万单/事务下爆堆（当前 `-Xmx1280m`）。这条必须一起改，否则先 OOM 再谈吞吐。
- 减少每单输出元素：**两个 `offset-seq` topic 合并成一条**（只写不读，除恢复外无人消费）；
  `FundsFlowPublisher` L47-63 按 8 个分区散开会把**记录数**放大 8 倍，可改成按 slot 聚合（与结算分区一致）。
- C3 要求输出与 offset 同事务，所以这里只能摊薄**批次数**，不能摊薄**事务性**。

---

## 5. P1：与约束无关的其余优化

| # | 项 | 说明 |
|---|---|---|
| 1 | **订单簿数组化** | `TreeMap<Long, LinkedHashMap<Long, BookOrder>>` → 分页价格梯 + 两级位图 + 侵入式 FIFO + 订单槽，全 O(1)、零迭代器分配。这是 `place` 那 1~2µs 和 `depth` 停顿的根治。 |
| 2 | **分机** | 至少把 Kafka / QuestDB / 4 个归档 stage 挪出热路径所在机器。归档不是 off-path 就免费——25 个线程在抢同一批核。 |
| 3 | **GC** | 当前 `-Xms512m -Xmx1280m -XX:+UseG1GC` 对「每单 30+ 对象」偏紧。分代 ZGC（`-XX:+UseZGC -XX:+ZGenerational`）对大分配率 + 大 `byte[]` 更友好；同时按「单 record ≤ 256KB」把 `BatchOutput.BATCH_CHUNK_SIZE`（L42）从 2000 降到 1000~1500，避免 humongous 分配。 |
| 4 | **HTTP 入口** | REST 卡在 9.4k/s（Jackson 逐单 + 全量校验）。主推 WS 二进制（隔离 108k/s）；HTTP 只留查询，或加 NDJSON 批量入口。 |

---

## 6. 约束的边界：什么时候才值得动 C1/C2

**现在不需要动**，但要清楚价格，避免在错误的方向上花时间。

1. **C1 的价格 = 每单 2~4µs（约占 25µs 的 10~15%）**。
   跨模块边界的真实开销是每单 +2 个元素（约 180B）的序列化/反序列化 + 每批 +2 次事务 RPC。
   所以在 150k/s 以下，边界完全不值得动；**要突破 200k/s 再谈**。
2. **C2 的价格 = 单模块单线程**，即 `TPS_max = 1 / 锁内每单 CPU`。
   真正安全的并行化不是「按 symbol 去锁」，而是**按冲突域分流 seq**：
   - 订单簿按 symbol 一个 seq 流，账户按 userId slot 一个 seq 流；
   - 冻结命令改按 slot 分区、冻结回执改按 symbol 回排；
   - 恢复协议要重做：每流一个 watermark + 跨域一致性切点（现在的「一把锁 + 一个 seq」正好省掉了这一步）。
   代价 2 周以上，风险高，**当前不建议**。
3. **并行 committer 不可行（除非加协议）**：
   Kafka 的 offset 是**分区内累积推进**的。两个事务乱序提交时，后一个事务的 `sendOffsetsToTransaction`
   会把前一个尚未提交批次的输入 offset 一起推过去；重启后那批输入永远不会重放，内存状态就永久少了它的效果。
   **在 C2 的恢复模型下，提交顺序必须严格等于 seq 顺序。**
   若要并行，需要「提交水位」协议（只允许 `seq ≤ watermark` 的事务推进 offset），复杂一个量级，
   只在单 committer 真的成为瓶颈时才值得做。

---

## 7. 验证方法（每一项都能独立证伪）

| 改动 | 验证指标 |
|---|---|
| P0-1 idle 策略 | JFR 火焰图里 `BackoffIdleStrategy.idle` 栈占比；`jcmd Thread.print` 的 RUNNABLE 数；p50 / 平均端到端延迟 |
| P0-1 收敛 concurrency / producer | 可运行线程总数；同 TPS 下的 p99 |
| P0-2 缩短持锁区 | 新增 `order-lock-hold` 埋点：`holdNanos / orderCount` = 锁内 ns/单 |
| P0-3 每单常数 | `order-command-phase` 的 `save` 从 4.11µs → 目标 1.5µs；`clear` 从 7.62 → 目标 3µs |
| P0-4 摊薄事务 | committer 的 `pkgs/txn`、`offsets` 单事务耗时、单事务记录数 |
| 全部 | **`nsPerOrder` 是唯一真正的 TPS 指标**：`TPS_max = 1 / nsPerOrder`，不用看 TPS 猜 |

---

## 8. 实测结果（2026-11-23，只改基础设施，不动业务与事务）

### 8.1 环境与口径

| 项目 | 值 |
|---|---|
| 机器 | 4 物理核 / 8 逻辑核，8 GB；应用 + Kafka + QuestDB + 压测客户端同机 |
| 应用 | 本工作区构建；`-Xms512m -Xmx1280m -XX:+UseG1GC` |
| Kafka | 4.4.0 KRaft 单节点，**全新数据目录**（`data-ab`），8 分区，RF=1 |
| 入口 | `/ws/trade`，SBE 二进制，**128 连接 × inflight 100**，BTC-USDT 限价单 |
| 每轮 | **500,000 单**；每轮重启应用、`RemoveMembers` 踢残留成员、消费组重置到 latest、重新预充值 128 用户 |
| 改动 | 仅 `app.aeron.idle-strategy` 与 `app.aeron.stream-count` 两个配置项（含新增的 idle 策略实现） |
| 复现 | `pwsh -File loadtest/run-ws-ab-round.ps1 -Label C -IdleStrategy sleeping -StreamCount 8` |

复现前置（本次已执行，测完已停掉 Kafka / QuestDB）：

```powershell
# 1) 全新 Kafka 数据目录（每轮 A/B 前建议重做，避免旧事务状态）
#    config/kraft-ab.properties 与 kraft-local.properties 相同，仅 log.dirs=C:/Users/ljf/tools/kafka/data-ab
java -cp "<kafka>/libs/*" kafka.tools.StorageTool format --standalone -t <uuid> -c <kafka>/config/kraft-ab.properties
# 2) 启动 broker（9092）与 QuestDB（9000/8812）
# 3) 每轮脚本自己会：停应用 → RemoveMembers 踢残留成员 → 重置消费组 → 起应用 → 预充值 → 压测
```

### 8.2 结果（2×2）

| 轮次 | idle 策略 | stream-count | 受理 TPS | 耗时 s | 平均延迟 ms | p50 ms | p99 ms | 失败 | 应用 CPU 秒 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | backoff | 8 | 15,449 | 32.36 | 829 | 349 | 5,249 | 0 | — |
| A2 | backoff | 8 | 23,928 | 20.90 | 535 | 335 | 1,386 | 0 | 121.4 |
| B | sleeping | 4 | 21,012 | 23.80 | 609 | 342 | 2,170 | 0 | — |
| C | sleeping | 8 | **43,694** | **11.44** | 293 | 116 | 1,139 | 0 | — |
| C2 | sleeping | 8 | 39,123 | 12.78 | 327 | 156 | 1,889 | 0 | 116.7 |
| D | backoff | 4 | 8,177 | 61.15 | 1,565 | 279 | 1,179 | 0 | 131.6 |

两个边际效应（同一台机器、同一 Kafka、同一应用代码，只改两个配置项）：

| 对比 | backoff → sleeping | 结论 |
|---|---|---|
| stream-count=8 | 15,449 / 23,928 → **43,694 / 39,123** | **+64% ~ +183%**，两组区间不重叠 |
| stream-count=4 | 8,177 → **21,012** | **+157%** |

| 对比 | stream-count 4 → 8 | 结论 |
|---|---|---|
| sleeping | 21,012 → **43,694 / 39,123** | **约 2 倍** |
| backoff | 8,177 → **15,449 / 23,928** | 约 2~2.9 倍 |

### 8.3 结论

1. **idle 策略是主因**：`BackoffIdleStrategy` → `SleepingIdleStrategy(50µs)` 在 8 路下把 500k 单
   从 20.9~32.4s 压到 11.4~12.8s，p50 从 335~349ms 降到 116~156ms。
2. **同一个 CPU 预算，不同的墙钟**：A2 用 121.4 CPU-秒跑完 500k（20.9s），C2 用 116.7 CPU-秒跑完
   同一批（12.8s）——**吞吐 +64%，CPU 还少了 4%**。
   这印证了 3.4 的机制：不是 CPU 不够（应用只用 1.9~3.8 核 / 8 核），而是空转线程抬高了每跳的调度延迟；
   在固定在途窗口下，延迟直接除以吞吐。
3. **`stream-count` 保持 8**：sleeping 下 4 路只有 21.0k/s，8 路是 39.1~43.7k/s；
   backoff 下 4 路更差（8.2k/s，总 CPU 反而升到 131.6 秒）。poller 换 sleeping 后不再自旋，
   多一路就是实打实多一路并行 ingest。
4. **没有牺牲正确性**：6 轮全部 `accepted=500,000`、`failed=0`、`outstanding=0`；
   `settlement` 全部排空；应用日志无真正 ERROR（`Select-String ' ERROR '` 命中的都是
   `Sender` 的 WARN，见 8.4）。
5. **下一层瓶颈已经可见**：39k~44k/s 时应用约 3.8 核，sleeping/8 路已不再有明显的调度浪费
   → 再往上必须减少**每单 CPU**（P0-2 / P0-3：锁内 13µs、每单 8~10 次 `Instant.now()`、
   19 字段 record 复制、`depth()` 的 O(挂单数) 求和）。P0-1 剩余三项与 P0-4 尚未实施。

### 8.4 顺带发现

每轮压测开始约 1 秒内，`order-committer` / `account-committer` 的事务型 producer 会打：

```
Got error produce response ... Error: CONCURRENT_TRANSACTIONS
Got error produce response ... Error: OUT_OF_ORDER_SEQUENCE_NUMBER
```

重试 1~3 秒后自愈，不影响正确性（6 轮 0 失败）。触发条件是**上一轮应用被 `taskkill /F` 硬杀**
——旧 producer 的事务在 coordinator 侧仍处于 Ongoing，新 producer 用同一 `transactional.id`
拿到更高 epoch 后要等它被 abort。生产上对应「pod 被 SIGKILL 后重启」的几秒抖动，
建议把 `transaction.timeout.ms` 与重启探针一起调，或让 committer 启动时先
`initTransactions()` 后等待一个稳定的 abort 窗口。

### 8.5 局限

- 每轮 500k 单（不是 1M），且**轮间同一 Kafka 复用**（数据累积、page cache 变热）；
- backoff 两轮差异达 ±22%（15.4k vs 23.9k），sleeping 两轮 ±6%；
  所以「sleeping 更快」是稳的（区间不重叠），但**具体倍数只能给区间**；
- 平均延迟是按 Little 定律（在途 ÷ TPS）反算的，不是客户端埋点直采；
- CPU 用「压测前后应用进程总 CPU 秒差」估算，窗口包含客户端排空监控阶段，不能直接换算成每单 CPU；
- QuestDB / Kafka / 客户端与服务端同机，绝对 TPS 不能外推。

---

## 9. 一句话总结

在 C1 / C2 / C3 都不动的前提下：**先把空转和线程超订清掉**（已做第一项，+64%~183%），
**再压缩锁内每单 CPU 与事务批次数**（上限 77k → 200k）。
跨模块边界、全局锁、输出事务都不是当前瓶颈，不需要动。
