# 账户模块契约（阶段 2）

> 模块：`exchange-account`（阶段 2 实现；阶段 5 接入 Aeron/SBE，阶段 3 接入 Account WAL）
> 关联文档：编码开发计划 §4.4.5、§6.4；阶段 2 验证记录 `docs/phase2-validation.md`

## 1. 数据模型

- **资产**：`assetId`（int）表示一种资产；账户余额按资产维度记录 `available`（可用）与 `frozen`（冻结）。
- **交易对 → 资产**：`SymbolAssets` 注册 `symbolId → (baseAssetId, quoteAssetId)`，冻结/结算据此选择资产。
- **AccountSlot**：一个账户的状态机（多资产余额 + 未结冻结记录 + 幂等集合），**单写者**使用。
- **AccountEngine**：账户集合与路由；`accountId % slotCount` 决定逻辑 worker slot。
- **Slot 线程模型**：每个 slot 一个 `AccountEventLoop`（Disruptor：多生产者、单消费者），同一 slot 内所有账户操作串行；不同 slot 并行。

金额单位：最小单位 `long`（定点），禁止 `double`/`BigDecimal`；金额必须 > 0，溢出用 `Math.addExact/multiplyExact` fail-fast。

## 2. 余额与冻结

| 概念 | 说明 |
| --- | --- |
| `available` | 可下新单/可提出余额 |
| `frozen` | 已被未完成委托占用 |
| `FreezeRecord` | 每个未完成委托一条：`orderId / freezeId / assetId / frozenAmount / remainingFrozen` |
| 冻结金额规则 | 买单冻结 quote：`price × quantity`；卖单冻结 base：`quantity`（`freezeForOrder` 自动计算） |
| 部分成交 | 每次结算只扣减成交对应的冻结金额；剩余冻结保留到委托结束/撤单 |
| 释放 | `releaseOrder` 把 `remainingFrozen` 退回 `available`，删除冻结记录 |

恒等式（每个账户、每种资产）：

```
available + frozen = 累计入金 + 累计成交转入 - 累计成交转出
```

全账户汇总（每种资产）：初始总入金 = Σ(available + frozen)，成交只做转移，不创造/销毁资产。

## 3. 账户操作与结果码

所有操作返回 `com.exchange.account.AccountResult` 的 byte 常量（无对象分配）：

| 返回码 | 含义 |
| --- | --- |
| `OK=0` | 成功 |
| `INSUFFICIENT_FUNDS=1` | 可用余额不足，冻结失败 |
| `UNKNOWN_ORDER=2` | 释放/结算引用的委托无冻结记录 |
| `DUPLICATE=3` | 幂等重复（状态未变，语义上视为成功） |
| `INVALID=4` | 参数/资产/状态非法 |
| `INSUFFICIENT_FROZEN=5` | 结算扣冻结金额超过剩余冻结 |
| `CAPACITY=6` | 冻结记录容量耗尽（需扩容或走快照清理） |

### 3.1 冻结 / 释放

| 方法 | 语义 | 幂等键 |
| --- | --- | --- |
| `freeze(accountId, orderId, freezeId, assetId, amount)` | `available → frozen`，记录 `FreezeRecord` | `freezeId`（重复返回 `DUPLICATE`，不重复冻结）；同一 `orderId` 再次冻结但 `freezeId` 不同 → `INVALID` |
| `freezeForOrder(accountId, orderId, freezeId, symbolId, side, price, quantity)` | 按买单/卖单规则计算资产与金额后冻结 | 同上 |
| `releaseOrder(accountId, orderId)` | 把剩余冻结退回 available，删除记录；已无记录 → `UNKNOWN_ORDER` | `orderId`（一次性） |

### 3.2 结算（四腿模型）

一笔成交在账户侧拆成 **4 条腿（leg）**，每条腿只影响一个账户的一种资产，便于按 slot 路由和并行：

| legType | 名称 | 账户 | 资产 | 方向 | 是否消耗冻结 |
| --- | --- | --- | --- | --- | --- |
| 0 | `BUY_BASE_CREDIT` | 买方 | base | `available += qty` | 否 |
| 1 | `BUY_QUOTE_DEBIT` | 买方 | quote | `frozen -= price*qty` | 是（买方订单冻结） |
| 2 | `SELL_BASE_DEBIT` | 卖方 | base | `frozen -= qty` | 是（卖方订单冻结） |
| 3 | `SELL_QUOTE_CREDIT` | 卖方 | quote | `available += price*qty` | 否 |

- `AccountSlot.settleLeg(tradeId, legType, orderId, assetId, amount)` 为原子 leg 操作；重复 `(tradeId, legType)` 返回 `DUPLICATE` 且不改变余额。
- `AccountEngine.settleTrade(...)` 依次执行 **先借记（leg 1、2）后贷记（leg 0、3）**，降低部分失败时的中间状态风险；失败返回结果码，可用同一 `tradeId` 重试（已应用 leg 会自动幂等跳过）。
- 幂等键：`(tradeId << 2) | legType`（每个账户内独立集合；同一账户在一笔成交中最多 2 条腿，键不冲突）。

## 4. 线程模型与跨账户结算

```
Event producers (gateway/order)
        │  publish (multi-producer ring)
        ▼
AccountEventLoop(slot 0)   AccountEventLoop(slot 1)   ...   (one consumer thread each)
  ├─ account 2                ├─ account 1
  ├─ account 4                ├─ account 3
  └─ ...                      └─ ...
```

- 同一账户的所有操作必须由同一 slot 消费者串行执行（`accountId % slotCount` 固定）；不同 slot 并行。
- 阶段 2 的 `AccountEngine.settleTrade` 是同步便利接口：调用方必须保证对两个账户的单写者约束（测试/单线程场景）。**阶段 5** 将由 order 模块把 4 条 leg 作为事件分别投递到对应 slot（或由每个 slot 处理自己账户的腿），再汇总 SettlementAck。
- EventLoop 队列满时 `tryPublish*` 返回 `false`，调用方必须背压/重试，不得丢弃（阶段 5 映射为 Aeron 背压）。

## 5. 与 SBE 消息的映射（阶段 5）

| SBE 消息 | 账户模块入口 | 说明 |
| --- | --- | --- |
| `FreezeRequest(freezeId, orderId, accountId, symbolId, side, price, quantity)` | `freezeForOrder(...)` | 成功→`FreezeAck(accepted=1, reason=NONE)`；余额不足→`accepted=0, INSUFFICIENT_FUNDS` |
| `SettlementRequest(tradeId, symbolId, taker/maker order & account, price, quantity, takerSide)` | `settleTrade(...)` / 拆 4 腿 | 成功→`SettlementAck(accepted=1)`；冻结不足→`INSUFFICIENT_FROZEN` 等 |
| 撤单/终态 | `releaseOrder(...)` | 释放剩余冻结 |

> 阶段 2 尚未实现网络编解码；leg 路由与 Ack 汇总在阶段 5 实现。

## 6. 当前限制与后续

1. 冻结记录与幂等集合为**内存结构**；阶段 3 接入 Account WAL + Snapshot 后作为恢复依据；阶段 6 结合快照清理历史幂等记录。
2. 冻结记录容量按账户预分配，容量耗尽返回 `CAPACITY`；生产需按挂单量规划 / 分片扩容。
3. `settleTrade` 为阶段 2 同步接口；阶段 5 改为 leg 事件 + Ack 汇总，严格保持单写者。
4. 未实现手续费、保证金、借贷等复杂账务（Q6/后续阶段）。

## 7. 代码位置

```
exchange-account/src/main/java/com/exchange/account/
├── AccountResult.java
├── balance/AccountBalances.java
├── idempotency/LongIntMap.java, LongHashSet.java
├── freeze/FreezeRecord.java, OrderFreezeBook.java
├── settlement/LegType.java, SymbolAssets.java
├── partition/AccountSlot.java, AccountEngine.java
└── event/AccountEvent.java, AccountEventLoop.java
```
