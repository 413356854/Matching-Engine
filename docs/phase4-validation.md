# 阶段 4 验证记录（Shadow 重放与对账 / M4）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.6 阶段 4（P4-01 ~ P4-06）
> 结论：**M4 通过**。Shadow 独立状态重放、自身 Snapshot、SHA-256 对账、LAGGING/SYNCED/READY/MISMATCH 状态与 lag/RPO 指标均已完成；全量构建 **86 个测试通过**。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P4-01 Shadow 状态机装配 | `ShadowReplayWorker` + 独立 `OrderStateMachine`/`AccountStateMachine` 实例（测试装配，不与 Primary 共享内存） | ✅ |
| P4-02 Replay Worker | 从 WAL 追尾重放；严格按 sequence 有序；序列缺口抛 `WalCorruptionException`；同一 WAL 重放两次 Hash 相同 | ✅ |
| P4-03 Shadow Snapshot | 独立 `SnapshotStore`，记录 Shadow 自己实际应用到的 sequence/recordCount（禁止复制 Primary sequence） | ✅ |
| P4-04 对账 | `StateHasher`（SHA-256）+ `Reconciler`；同一 sequence 比较 `StateHash`，不一致 → `MISMATCH` | ✅ |
| P4-05 追赶与状态机 | `ShadowStatus`（LAGGING/SYNCED/READY/MISMATCH）、`ShadowMetrics`（lag/RPO/lastReconciled/mismatchCount） | ✅ |
| P4-06 故障演练 | Shadow 延迟（lag）→ 追赶、Shadow 重启从自身快照恢复、注入差异检出 | ✅ |

## 2. 关键实现

```
exchange-shadow/src/main/java/com/exchange/shadow/
├── replay/ShadowReplayWorker.java     # WAL 追尾、序列校验、自身快照
├── reconcile/StateHasher.java         # SHA-256
├── reconcile/Reconciler.java          # primary/shadow state hash 比较
├── replica/ShadowReplica.java         # 编排：catch-up + reconcile + 状态/metrics
├── replica/ShadowMetrics.java         # status/applied/source/lag/RPO/mismatch
└── status/ShadowStatus.java           # LAGGING/SYNCED/READY/MISMATCH
```

- **独立性**：Shadow 使用全新的状态机实例与独立 Snapshot 目录；`ShadowReplayWorker` 只读源 WAL，不修改源文件。
- **重放顺序**：只应用 `sequence == applied + 1` 的记录；缺口立即失败，避免“跳事件”造成静默错误。
- **自身快照**：`SnapshotStore.write(shadowAppliedSequence, shadowAppliedRecords, shadowStatePayload)`；重启后从自身快照恢复再追尾。
- **对账**：`Reconciler.compare(primaryStateSnapshot, shadowStateSnapshot)`，SHA-256 十六进制 Hash 相等即 READY；不等则 MISMATCH 并累计。
- **状态语义**：`lag = max(0, sourceCommitted - shadowApplied)`；lag > 0 → LAGGING；追平且 Hash 一致 → READY；Hash 不一致 → MISMATCH（禁止接管）。
- **测试装配**：`exchange-shadow` 主代码仅依赖 common/transport/wal；Order/Account 状态机以 **test scope** 依赖接入测试，生产装配由 bootstrap 负责（阶段 5/6），保持模块依赖边界。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor，约 **64 s**
- **86 个测试全部通过**：common 7 / transport 11 / wal 19 / order 25 / account 18 / **shadow 6**
- enforcer 工具链 + 核心模块禁 Spring 规则通过（shadow 主代码未引入 Spring，测试依赖仅 order/account）。

### 3.2 Shadow 测试（6）

| 测试类 | 覆盖点 |
| --- | --- |
| `ShadowReplayWorkerTest` | Order WAL 全量重放后状态快照与 Primary 字节一致；同一 WAL 重放两次 StateHash 相同 |
| `ShadowReplicaTest`（2） | 追平后 READY、lag=0；注入状态差异后 refresh 检出 MISMATCH；source 领先时 LAGGING（lag=1、RPO=1），追平后 READY |
| `ShadowRestartTest` | Shadow 自身快照 sequence=3；Primary 推进到 5；重启后从自身快照恢复并追平，状态与 Primary 一致 |
| `ShadowAccountReplayTest` | Account WAL 从入金基线快照开始重放 3 条事件，独立 AccountEngine 状态哈希与 Primary 一致 |
| `ReconcilerTest` | 相同状态 Hash 相等（64 hex）；不同状态 Hash 不等 |

## 4. 已知限制

1. 远程 Aeron 复制流尚未接入（阶段 5）；当前 Shadow 从同机 WAL 目录追尾。
2. MISMATCH 告警仅体现在 `ShadowMetrics.mismatchCount`；Prometheus/告警规则在阶段 6 接入 monitor。
3. `SYNCED` 状态已定义；当前实现追平后立即对账，成功即 READY，未单独停留 SYNCED。
4. Shadow 的独立快照目录/保留策略、快照压缩与 RPO 报表将在阶段 5/6 运维化。
5. 故障演练为进程内场景；真实多进程 kill/延迟将在阶段 5 启动器就绪后补充。

## 5. 下一步：阶段 5（Aeron 进程拆分与接入）

搭建 Aeron 传输与媒体驱动、Gateway TCP+SBE 帧服务、Order/Account 独立进程服务、MarketData Kafka 发布，并完成端到端下单→冻结→撮合→结算→回报集成测试。
