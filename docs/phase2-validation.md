# 阶段 2 验证记录（账户状态机 / M2）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.4 阶段 2（P2-01 ~ P2-06）；契约见 `docs/design-account-contract.md`
> 结论：**M2 通过**。多资产余额/冻结/结算、FreezeId 与 TradeId 幂等、按 slot 的 Disruptor 串行消费、多 Slot 并行与随机资金守恒测试均已完成；全量构建 59 个测试通过。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P2-01 Slot 与余额模型 | `AccountBalances`（多资产 available/frozen）、`AccountSlot`、`AccountEngine` 路由（`accountId % slotCount`） | ✅ |
| P2-02 冻结/解冻/结算 | `freeze`/`freezeForOrder`/`releaseOrder`，四腿结算 `settleLeg` + `settleTrade`，结果码 `AccountResult` | ✅ |
| P2-03 幂等 | `freezeId` 去重（`LongHashSet`）、结算 leg 去重键 `(tradeId << 2) | legType`；重复返回 `DUPLICATE` 且状态不变 | ✅ |
| P2-04 Account Disruptor | `AccountEventLoop`：每 slot 一个 Disruptor（**多生产者 / 单消费者**），同 slot 串行、多 slot 并行；队列满返回 false | ✅ |
| P2-05 守恒与并发测试 | 多交易对同账户、同账户多资产、部分成交/释放、随机流资金守恒、Multi-producer 并发 | ✅ |
| P2-06 契约与文档 | `docs/design-account-contract.md`、README、本验证记录 | ✅ |

## 2. 关键实现

- **数据模型**：账户按 `assetId` 维护 `available`/`frozen`；`FreezeRecord` 记录每个未完成委托的冻结资产、金额与剩余冻结。
- **冻结规则**：买单冻结 quote `price × quantity`；卖单冻结 base `quantity`；部分成交只消耗对应冻结，剩余在撤单/终态释放。
- **四腿结算**：`BUY_BASE_CREDIT(0)`、`BUY_QUOTE_DEBIT(1)`、`SELL_BASE_DEBIT(2)`、`SELL_QUOTE_CREDIT(3)`；先借记后贷记，每腿幂等。
- **线程模型**：`slotIndex = accountId % slotCount`；每个 slot 一个 `AccountEventLoop`（Disruptor `ProducerType.MULTI`），消费者线程串行执行该 slot 账户操作。
- **容量**：冻结记录/幂等集合按账户预分配并可扩容；容量耗尽返回 `CAPACITY`（后续结合快照清理，阶段 3/6）。
- **SBE 映射**：`FreezeRequest→freezeForOrder`、`SettlementRequest→settleTrade`，Ack 结果映射见契约 §5（网络编解码在阶段 5 实现）。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor 项目（父 + 11 模块），约 **56.8 s**
- **59 个测试全部通过**：
  - common 7 / transport 11 / order 24 / **account 17**
- enforcer 工具链 + 核心模块禁 Spring 规则通过。

### 3.2 账户模块测试（17）

| 测试类 | 覆盖点 |
| --- | --- |
| `AccountBalancesTest`（2） | 入金/冻结/解冻/扣冻结/贷记；非法参数、越界、溢出 |
| `AccountSlotTest`（6） | 冻结幂等、余额不足、重复冻结不同 freezeId 拒绝、四腿结算、重复 leg 幂等、冻结不足/未知订单/错误资产、部分结算后释放、容量耗尽 |
| `AccountEngineSettlementTest`（4） | 全量成交、重复结算幂等、部分成交+释放余量、冻结不足不产生贷记、多交易对同账户/未知 symbol |
| `AccountEventLoopTest`（4） | 同 slot 冻结/释放、队列满返回 false、**同 slot 多生产者串行**、**多 slot 并行** |
| `AccountConservationRandomTest`（1） | 3 个随机种子 × 2 交易对 × 800 挂单/种子，随机成交（最多 3000 笔），逐资产守恒、冻结清零、不变式 |

### 3.3 守恒与并发结论

- 每个随机种子执行后：各资产 `Σ(available + frozen)` 与初始入金**完全一致**；活动订单释放后 `frozen = 0`；无负余额。
- 同 slot 两线程并发投递 200 个冻结事件：消费者串行处理，两个账户各冻结 1000，状态正确。
- 两个 slot 各 100 个事件并发：互不影响，分别得到预期冻结额。

## 4. 已知限制（按计划后续阶段处理）

1. 账户状态尚未写 **Account WAL**（阶段 3）；当前仅内存状态，重启不可恢复。
2. `settleTrade` 为阶段 2 同步便利接口，跨账户结算仍需调用方保证单写者；阶段 5 改为 leg 事件按 slot 路由 + Ack 汇总。
3. 幂等集合/冻结记录为内存结构，长期运行需要快照+清理策略（阶段 3/6）。
4. 未实现手续费、保证金、借贷等复杂账务（待确认问题 Q6）。
5. SBE 网络编解码与 Aeron 接入在阶段 5 完成。

## 5. 下一步：阶段 3（WAL 与恢复）

实现 Order/Account 各自的 WAL 与 Snapshot（Group Commit、CRC32C、尾部截断恢复、中间损坏 fail-fast），将阶段 1/2 的内存状态机接入恢复链路；随后阶段 4 实现 Shadow 重放与对账。
