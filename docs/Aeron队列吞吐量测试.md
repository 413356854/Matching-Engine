# Aeron 队列吞吐量测试：1000 万笔下单入口消息 × 1/2/4/8/16/32 个队列

| 项目 | 内容 |
| --- | --- |
| 测试对象 | Aeron `aeron:ipc` 单向队列；每个队列为独立 Stream，Stream ID = `1000 + slot`（与 Order Slot 入口队列布局一致） |
| 消息样本 | 下单入口帧 `OrderIngressCodec.encodeNewOrder(correlationId, OrderRequest)`，**75 B/笔** |
| 下单参数 | `accountId=100051`、`symbolId=1`（BTC-USDT）、`side=SELL(1)`、`orderType=LIMIT(0)`、`price=1,000,000`、`quantity=1`、`clientOrderId="batch-"+orderId`；12 位 `orderId`/`correlationId` + 毫秒时间戳 |
| 每轮总工作量 | 10,000,000 单 = 750,000,000 B；n 个队列平分，每队列 10,000,000 / n 单 |
| 分组 | n = 1 / 2 / 4 / 8 / 16 / 32；每队列订单数 = 10,000,000 / 5,000,000 / 2,500,000 / 1,250,000 / 625,000 / 312,500 |
| 队列拓扑 | 每个队列 1 个 Producer 线程 + 1 个 Publication，1 个 Subscriber 线程 + 1 个 Subscription；n 个队列并行 |
| Aeron 客户端 | Producer 端和 Consumer 端各 1 个 Aeron client，共享 1 个内嵌 MediaDriver；每个阶段独立启动/停止 MediaDriver |
| 业务线程空闲策略 | 主结果：`busy-spin`（与项目压测脚本一致）；敏感性结果：`yielding`。client conductor 固定 `SleepingIdleStrategy(100)` |
| Aeron 参数 | `aeron:ipc`；fragment limit = 256；默认 term buffer = 67,108,864 B（64 MiB）；driver 使用默认配置 |
| 计时口径 | 所有线程就绪后同步放行，记录从放行到“全部 Producer 发送完成且全部 Subscriber 收到全部消息”的墙钟耗时；消息编码、建立连接、线程创建、driver 启动/停止均不计入 |
| 预热 | 每个 n 先在独立 MediaDriver 上以相同拓扑传 1,000,000 单（总计），预热不计入结果 |
| 运行环境 | Windows 10 / Intel Core i7-8550U（4 核 8 线程）/ 8 GB / Oracle JDK 21.0.9 / Aeron 1.54.4 / Agrona 2.7.2 |
| 运行参数 | C2 JIT（未设置 `TieredStopAtLevel=1`）；`-Xms256m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseG1GC` |
| 基准程序 | `exchange-transport/src/test/java/com/exchange/transport/aeron/AeronQueueThroughputBenchmark.java`（独立 `main`，非 JUnit 用例） |
| 原始日志（busy-spin） | `logs/aeron-queue-throughput-*.log` |
| 原始日志（yielding） | `logs/aeron-queue-throughput-yielding-*.log` |

## 口径说明

- **1000w = 10,000,000**。所有 n 组每轮都传 10,000,000 单；每队列传 `10,000,000 / n` 单，n 均可整除，没有余数。
- **下单入口帧**直接复用生产链路 Gateway → Order 的 `OrderIngressCodec.encodeNewOrder(...)`，不是自造的固定字节数组。75 B 构成为：`type(1) + correlationId(8) + orderId(8) + accountId(8) + symbolId(4) + side(1) + orderType(1) + price(8) + quantity(8) + writeUTF 长度前缀(2) + clientOrderId(18) + timestamp(8) = 75 B`。
- 计时前每个队列预编码 **256 个**模板帧（不同 orderId / clientOrderId / timestamp），发送时循环使用；计时区间只包含 `Publication.offer` 与 `Subscription.poll`，不包含下单参数编码。Consumer 只按 `poll` 返回的 fragment 数计数，不逐帧拷贝、不反序列化、不执行冻结/撮合/结算等业务逻辑；每条下单消息为 1 个 fragment。
- **总耗时**采用墙钟口径：全部发送线程和接收线程就绪 → 同步放行 → 全部消息发送完成且全部被收到。日志中的 `all_sent_ms` 是“全部发送完成”时间，仅作参考；结果表中使用包含接收完成的 `wall_ms`。
- 每个 n 先预热（总计 1,000,000 单，独立 MediaDriver），再测 10,000,000 单。主结果与敏感性结果各独立运行两轮，表中“平均”为两轮算术平均；吞吐、每队列吞吐和相对耗时比均按平均耗时计算。
- 本测试只覆盖 **Gateway → Order 的单向入口队列传输**；不覆盖结果回传、冻结/结算、撮合、WAL、TCP/SBE、HTTP 和数据库。

## 对比结果（主结果：busy-spin）

| n | 每队列订单数 | 第 1 轮耗时 (ms) | 第 2 轮耗时 (ms) | 平均耗时 (ms) | 平均总吞吐 (orders/s) | 每队列平均吞吐 (orders/s) | 等效消息带宽 (MB/s) | 相对 n=1 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10,000,000 | 1,190.20 | 1,295.20 | 1,242.70 | 8,046,994 | 8,046,994 | 603.5 | 1.0000 |
| 2 | 5,000,000 | 984.80 | 924.70 | 954.75 | 10,473,946 | 5,236,973 | 785.5 | 1.3016 |
| 4 | 2,500,000 | 1,351.60 | 1,381.30 | 1,366.45 | 7,318,233 | 1,829,558 | 548.9 | 0.9094 |
| 8 | 1,250,000 | 2,467.90 | 3,220.80 | 2,844.35 | 3,515,742 | 439,468 | 263.7 | 0.4369 |
| 16 | 625,000 | 2,421.80 | 2,697.70 | 2,559.75 | 3,906,632 | 244,164 | 293.0 | 0.4855 |
| 32 | 312,500 | 2,614.00 | 2,751.30 | 2,682.65 | 3,727,657 | 116,489 | 279.6 | 0.4632 |

说明：

- 每队列平均吞吐 = 平均总吞吐 ÷ n；等效消息带宽 = 平均总吞吐 × 75 B（1 MB = 1,000,000 B）。
- “相对 n=1” = n=1 平均耗时 ÷ n 组平均耗时，大于 1 表示比单队列更快。
- 两轮 busy-spin 均满足 **n=2 最快、n≥8 明显慢于 n=1**；n=8/16/32 的差异处于同量级（约 2.4–3.2 s），包含本机调度抖动，不再细分排序。
- 第 2 轮中，n≥4 的 `offer` 负返回（背压/未就绪）重试次数达到 **894 万–3,459 万次**；n=1 为 19 次、n=2 为 39,285 次。该数据只用于解释调度竞争，不是耗时计算项。

对比结论：

- n=2 时平均耗时 **954.75 ms**、总吞吐 **1,047 万 orders/s**（10,473,946 orders/s），相比 n=1 平均耗时下降约 **23.2%**、吞吐提升约 **30.2%**；n=2 是四轮测试（两种策略各两轮）中唯一都优于 n=1 的配置。
- n=4 起总耗时反而高于 n=1：平均 1,366.45 ms，比 n=1 慢约 10.0%；n=8/16/32 平均耗时约为 n=1 的 2.1–2.3 倍，总吞吐只有 n=1 的约 44%–49%。
- 该机只有 **4 个物理核 / 8 个逻辑处理器**，而每个队列占用 1 个发送线程 + 1 个接收线程。n=2 时 4 个 worker 线程加 driver 线程接近 8 个逻辑处理器；n=4 起 8 个 worker 线程已超配，n=32 时达到 64 个 worker 线程（逻辑处理器数的 8 倍）。因此 **拐点在 n=2 是 CPU 线程超配的结果，不能据此推断 Aeron 队列在更多核机器上的扩展上限**。

## 敏感性测试（yielding）

将业务线程空闲策略从 `busy-spin` 换成 `yielding`，其余参数相同：

| n | 每队列订单数 | 第 1 轮耗时 (ms) | 第 2 轮耗时 (ms) | 平均耗时 (ms) | 平均总吞吐 (orders/s) | 每队列平均吞吐 (orders/s) | 等效消息带宽 (MB/s) | 相对 n=1 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10,000,000 | 1,177.80 | 857.30 | 1,017.55 | 9,827,527 | 9,827,527 | 737.1 | 1.0000 |
| 2 | 5,000,000 | 951.20 | 817.60 | 884.40 | 11,307,101 | 5,653,550 | 848.0 | 1.1506 |
| 4 | 2,500,000 | 1,171.00 | 1,236.40 | 1,203.70 | 8,307,718 | 2,076,929 | 623.1 | 0.8454 |
| 8 | 1,250,000 | 1,404.30 | 1,544.90 | 1,474.60 | 6,781,500 | 847,688 | 508.6 | 0.6901 |
| 16 | 625,000 | 1,739.10 | 1,567.70 | 1,653.40 | 6,048,143 | 378,009 | 453.6 | 0.6154 |
| 32 | 312,500 | 1,900.70 | 1,619.80 | 1,760.25 | 5,681,011 | 177,532 | 426.1 | 0.5781 |

- yielding 下仍是 **n=2 最优**：平均 884.40 ms、总吞吐 1,131 万 orders/s，相对 n=1 吞吐提升约 15.1%。
- 与 busy-spin 相比，n=4/8/16/32 的退化明显收窄：平均耗时 1.20–1.76 s，而未出现 busy-spin 下 2.4–2.8 s 的量级。对应的 offer 负返回重试次数也从 busy-spin 的千万级降到约 10.6 万–44.4 万次（n≥4）。
- 但 n>2 仍未超过 n=2；这与 CPU 逻辑处理器数量（8 个）及每队列两条工作线程的模型一致。yielding 只能缓解忙等抢占，不能消除线程数超过逻辑处理器后的竞争。

## 复现

在仓库根目录执行（PowerShell）：

```powershell
. .\scripts\env.ps1
mvn -q -pl exchange-transport -am -DskipTests test-compile
mvn -q -pl exchange-transport "-DincludeScope=test" "-Dmdep.outputFile=target/test-classpath.txt" dependency:build-classpath
$cp = "exchange-transport\target\test-classes;exchange-transport\target\classes;exchange-common\target\classes;" + (Get-Content exchange-transport\target\test-classpath.txt -Raw).Trim()
& "$env:JAVA_HOME\bin\java.exe" --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util.zip=ALL-UNNAMED -Xms256m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseG1GC -cp $cp com.exchange.transport.aeron.AeronQueueThroughputBenchmark --total-orders=10000000 --warmup-orders=1000000
```

- 默认运行 n=1/2/4/8/16/32、busy-spin、每个 n 先预热 100 万单；结果与本报告的两轮运行分别执行上述命令两次得到。
- 敏感性测试在命令末尾追加 `--idle=yielding`。
- 其他可用参数：`--slots=1,2,4`、`--stream-base=1000`、`--fragment-limit=256`、`--timeout-seconds=600`、`--order-id-base=...`、`--dir=...`。未指定的 n 必须能整除 `--total-orders` 和 `--warmup-orders`。
- 基准结束会打印 `BENCH_WARMUP`、`BENCH_RESULT` 与 CSV 格式的 `BENCH_SUMMARY`；本次运行的临时 MediaDriver 目录与空 run 目录自动清理，没有需要保留的数据文件。

## 环境与限制

- 测试主机同时运行 Kafka 与 QuestDB 等后台进程，且为 4 核 8 线程移动处理器；同一配置两轮之间可见明显抖动（尤其 yielding 的 n=1：857.30 与 1,177.80 ms）。绝对耗时只代表本机条件，不代表生产 SLA；上生产前应在目标 Linux 服务器、目标核数与真实部署形态下复测。
- 每个队列使用独立 Producer/Subscriber 线程是本独立用例的拓扑。若实际系统由固定数量的 Gateway 线程向多个队列分发，或 Order 消费线程数少于队列数，吞吐曲线会不同。
- 每队列只有一个 Pub/Sub 对，使用 IPC 而不是 UDP 网络通道；Aeron term buffer 为默认 64 MiB/队列。n=16/32 时每队列数据量（46.9/23.4 MB）小于单队列 term buffer，消息可先落入内存日志，但计时仍等待全部消费完成。
- 该数据是 **纯传输层** 结果，不能替代 Order/Account 业务处理、WAL、冻结/结算、HTTP/TCP 等端到端压测；也不能用 1,047 万 orders/s 推断当前交易链路下的订单处理能力。
