# 阶段 1 验证记录（撮合引擎 / M1）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.3 阶段 1（P1-01 ~ P1-09）
> 结论：**M1 通过**。SBE v1 协议、撮合引擎（委托模块内）、对拍与性能/分配基线均已完成；全量构建 42 个测试通过。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P1-01 SBE 协议 v1 | `exchange-transport/src/main/resources/sbe/exchange-messages.xml`：11 条消息（NewOrder/CancelOrder/ModifyOrder/OrderAccepted/OrderRejected/OrderUpdate/Trade/FreezeRequest/FreezeAck/SettlementRequest/SettlementAck）+ 生成 codec | ✅ |
| P1-02 common 基础类型 | `com.exchange.common.market`：`Side` / `OrderType` / `OrderStatus` / `RejectReason` / `EventType` | ✅ |
| P1-03 OrderPool | 预分配 order slab + int free list，运行期零分配 | ✅ |
| P1-04 OrderBook | 价格档位（bid 降序 / ask 升序）、档内 FIFO、档位增删/成交扣减、深度查询 | ✅ |
| P1-05 OrderIndex | 原始类型开放寻址哈希（long → slot），支持并发? 否、扩容与墓碑 | ✅ |
| P1-06 撮合算法 | 限价单、价格优先/时间优先、部分成交、撤单、改单（改单丢优先级并按 taker 重新撮合） | ✅ |
| P1-07 Disruptor 事件处理 | `OrderEvent` 预分配事件 + `MatchingEventLoop`（单生产者、单消费者线程、队列满返回 false） | ✅ |
| P1-08 对拍与随机化测试 | 参考实现 `ReferenceMatchingEngine` + 10 seeds × 10,000 ops 随机流对拍 | ✅ |
| P1-09 性能/分配基线 | `AllocationBaselineTest` 记录吞吐与每单分配字节数 | ✅ |

## 2. 关键实现约定

- **模块位置**：撮合引擎位于 `exchange-order`（委托模块）内，包 `com.exchange.order.matching.*`；与委托模块同进程（v1.3 架构）。
- **交易规则（MVP）**：仅限价单；价格优先、同价时间优先；成交价为 maker 挂单价；无手续费/自成交控制（列入后续阶段与待确认问题）。
- **改单语义**：先移出订单簿（失去时间优先级），再按 taker 重新撮合；可能立即成交；成功/无效/未知分别返回 `MODIFY_ACCEPTED / MODIFY_INVALID / MODIFY_UNKNOWN_ORDER`。
- **撤单语义**：从订单簿与索引移除并归还对象池；未知订单返回 `CANCEL_UNKNOWN_ORDER`。
- **校验**：orderId/accountId/price/quantity 必须 > 0；side 必须为 BUY/SELL；重复 orderId 拒绝（`SUBMIT_REJECTED_DUPLICATE`）。
- **tradeId**：`(symbolId & 0xFFFF) << 48 | 每 symbol 递增 sequence`，保证单进程内唯一、可按 symbol 定位。
- **容量**：`MatchingEngine(symbolId, orderCapacity, levelCapacity, TradeSink)` 全部存储启动时预分配；订单池/档位耗尽返回明确结果或快速失败。
- **输出**：搓合结果通过 `TradeSink` 原语回调，不在热路径创建对象；订单状态在 `Order` 上维护，后续阶段映射为 SBE 事件。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- 结果：**BUILD SUCCESS**，12 个 reactor 项目（父 + 11 模块），约 **38.2 s**
- 测试：**42 个全部通过**
  - exchange-common：7（ExchangeInfo 1 + KafkaTopics 3 + MarketTypes 3）
  - exchange-transport：11（SBE 11 条消息 round-trip）
  - exchange-order：24（OrderPool 3 / OrderIndex 3 / OrderBook 5 / MatchingEngine 9 / MatchingEventLoop 2 / 差分对拍 1 / 分配基线 1）
- enforcer：工具链 + 核心模块禁 Spring 规则全部通过。

### 3.2 SBE codec round-trip

- 11 条消息全部 encode→decode 字段一致，varData（clientOrderId，含中文）Round-trip 通过。
- 生成产物位于 `exchange-transport/target/generated-sources/sbe`（不提交），schema 为唯一协议来源。

### 3.3 随机对拍（M1 核心验收）

- 参考实现：`TreeMap + ArrayDeque` 的朴素撮合引擎，语义与正式引擎一致。
- 规模：**10 个随机种子 × 10,000 次操作 = 100,000 次操作**，操作混合：60% 新单 / 20% 撤单 / 20% 改单。
- 对拍内容：每步最优买卖价与数量、周期性完整深度（价格/总量/订单数）、最终活动订单数、**完整成交序列**（价格/数量/taker/maker/方向）与 tradeId 唯一性。
- 结果：**0 差异**。

### 3.4 性能与分配基线（本机）

测试环境：i7-8550U 4C/8T、7.9 GB、SATA SSD、Windows 10；测试 JVM 限堆（surefire `-Xmx256m`）。

| 指标 | 结果 |
| --- | --- |
| 撮合提交吞吐 | **约 3.1M orders/s**（80k 活动挂单，无成交；测试 JVM 为 C1-only，生产 C2 下应不低于该值） |
| 每单线程分配 | **0.00 bytes/order**（ThreadMXBean 计数，JIT 预热后） |
| 测试耗时 | 分配基线约 0.5 s；差分对拍约 1.6 s |

> 说明：这是开发机基线，不是生产 SLA；生产目标需在 Linux/目标硬件上用 JFR + 压测客户端复测（计划 §7.5）。
>
> 测试 JVM 适配：本机页面文件紧张，surefire fork 使用 C1-only（`-XX:TieredStopAtLevel=1 -XX:CICompilerCount=1`）+ 限堆以避免 JVM 本地内存崩溃；吞吐数字是在该测试 JVM 下测得，生产/独立压测环境使用 C2 应有更好表现。

## 4. 已知限制（按计划后续阶段处理）

1. 仅限价单；市价单、TIF、手续费、自成交控制未实现（Q6 待确认）。
2. 改单默认“丢优先级 + taker 重新撮合”，未实现“仅减量保留优先级”的变体。
3. 撮合引擎与委托状态机尚未接入 Account 冻结/结算（阶段 2/5），也尚未写 Order WAL（阶段 3）。
4. 尚未接入 SBE 网络协议与 Gateway（阶段 5）；当前 SBE codec 已可供后续使用。
5. 单 symbol 单引擎、单进程；多 symbol 由委托模块按 symbol 分片调度（阶段 5）。
6. 测试 JVM 内存受限，未做长时间 JFR/GC 压测；阶段 3/6 补充。

## 5. 下一步：阶段 2（账户状态机）

Account Slot 单写者、余额/冻结/结算、FreezeId/TradeId 幂等、资金守恒测试；随后阶段 3 将 Order WAL 与 Account WAL 纳入恢复链路。
