# 阶段 3 验证记录（WAL 与恢复 / M3）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.5 阶段 3（P3-01 ~ P3-08）
> 结论：**M3 通过**。WAL 记录格式/分段/Group Commit/损坏检测、原子 Snapshot、Snapshot+WAL 恢复链路，以及 Order/Account 状态机重启恢复均已完成；全量构建 **80 个测试通过**。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P3-01 记录格式 | `WalFormat`：magic/formatVersion/shardId/sequence/eventType/length + payload + **CRC32C**；固定头 24B，记录开销 28B | ✅ |
| P3-02 分段与滚动 | `WalWriter`：顺序追加、固定段大小（默认 128MB）、写满滚动 `wal-<index>.log`、重开定位到段尾 | ✅ |
| P3-03 Group Commit | 可配置 `batchRecords`（默认 128）/`maxGroupWaitMicros`（默认 1ms）/显式 `commit()`；`force(false)` 批量落盘 | ✅ |
| P3-04 读取与损坏 | `WalReader`：逐段校验 magic/version/shard/length/CRC；**尾部不完整记录可截断**；**中间损坏 fail-fast** | ✅ |
| P3-05 Snapshot | `SnapshotStore`：临时文件 + `force(true)` + 原子替换 + manifest；CRC32C + SHA-256；原子性/中断安全 | ✅ |
| P3-06 恢复流程 | `WalRecovery`：加载 Snapshot → 截断尾部 → 重放 `sequence > snapshotSequence` → READY；序列连续性校验 | ✅ |
| P3-07 崩溃/断电模拟 | 尾部截断、部分记录截断、Snapshot 临时文件中断、中间损坏拒绝；等价 kill 场景的恢复路径 | ✅ |
| P3-08 基线 | Group Commit 吞吐/force 延迟基线 | ✅ |

## 2. 关键实现

### 2.1 WAL 记录格式

```
record := header(24B) + payload(N) + crc32c(4B)
header := magic:int | formatVersion:short | shardId:int | sequence:long | eventType:short | payloadLength:int
```

- 全小端；CRC32C 覆盖 header + payload。
- 段文件：`wal-000000000000.log`、`wal-000000000001.log` …按索引排序读取。
- 段写满自动 `commit` 后滚动到新段；重开已有 WAL 时 `channel.position(size)` 追加，避免覆盖。

### 2.2 损坏处理策略

| 位置/情况 | 行为 |
| --- | --- |
| 最后一段尾部不足一个 header | 视为 torn tail，`validBytes` 截断 |
| 最后一段最后一条记录不完整（长度越界） | 视为 torn tail |
| 最后一段最后一条记录 CRC 不匹配 | 视为 torn tail（断电撕裂），截断 |
| 中间记录 CRC/头损坏 | 抛 `WalCorruptionException`，拒绝启动 |
| 非最后一段任何损坏 | 抛 `WalCorruptionException` |
| Snapshot CRC/SHA-256 不匹配 | 抛 `WalCorruptionException`，拒绝恢复 |

### 2.3 Snapshot

```
header(70B) := magic | version | shardId | sequence | recordCount | createdAtMillis
               | payloadLength | stateHash(SHA-256,32B)
payload     := N bytes
checksum    := crc32c(header + payload)
```

写入流程：`snapshot.dat.tmp.<pid>.<nano>` → 写入 → `force(true)` → 原子 move 到 `snapshot.dat` → 原子更新 `snapshot.manifest`；中断只会留下 tmp，旧快照保持不变。

### 2.4 Order / Account 接入恢复

- **Account**：`AccountStateMachine` 序列化账户余额、冻结记录、FreezeId/leg 幂等集合；快照外再包一层 `lastWalSequence`。WAL 事件：freeze/release/settle-leg/settle-trade。
- **Order**：`MatchingEngine.snapshotPayload()` 按订单簿优先级序列化活动订单（ID/账户/价格/数量/已成交/方向/时间序号）+ `tradeSequence/orderSequence`；`OrderStateMachine` 重放 NewOrder/CancelOrder/ModifyOrder。
- 恢复后验证：盘口/活动订单数/成交计数器一致；重复 orderId 仍拒绝；重复 FreezeId/结算 leg 仍幂等。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor，约 **59.7 s**
- **80 个测试全部通过**：common 7 / transport 11 / **wal 19** / order 25 / account 18
- enforcer 工具链 + 核心模块禁 Spring 规则通过。

### 3.2 WAL 模块测试（19）

| 测试类 | 覆盖点 |
| --- | --- |
| `WalWriterReaderTest`（3） | 追加/提交/读取、段滚动、Group Commit 自动提交、重开已有 WAL 追加 |
| `WalTailAndCorruptionTest`（5） | 尾部垃圾/部分记录截断修复、中间 CRC 损坏、非最后段损坏、magic 损坏拒绝 |
| `SnapshotStoreTest`（5） | 写入/读取、缺失返回 null、临时文件中断保留旧快照、CRC 损坏拒绝、覆盖最新 |
| `WalRecoveryTest`（5） | Snapshot+WAL 重放、尾部修复后继续恢复、中间损坏拒绝、序列不连续拒绝、快照损坏拒绝 |
| `WalGroupCommitBaselineTest`（1） | 5,000 条记录、batch=64 的吞吐/force 基线 |

### 3.3 状态机恢复测试

| 测试 | 结果 |
| --- | --- |
| `AccountWalRecoveryTest` | 快照后重放 2 条事件；余额/冻结与原始状态一致；FreezeId/leg 幂等集合恢复，重复 freeze/settlement 不重复扣款 |
| `OrderWalRecoveryTest` | 快照后重放 cancel/new/modify；盘口为 bid=-1、ask=99×4，活动订单 1；状态快照字节级一致；重复 orderId 仍拒绝 |

### 3.4 性能基线（本机、测试 JVM C1-only）

| 指标 | 结果 |
| --- | --- |
| WAL 追加+Group Commit 吞吐 | **约 1.4 万 records/s**（5,000 条、payload 64B、batch=64） |
| 单次 `force(false)` 延迟（最近一次） | **约 2.3 ms** |
| force 次数 | 79（78 次批量 + 1 次收尾） |

> 说明：这是开发机 SATA SSD + Windows 的基线，不是生产 SLA；生产需在目标 Linux/NVMe 上复测并调优 batch/wait。

## 4. 已知限制

1. 进程级 `kill -9` 的真实验证计划在阶段 5 启动脚本就绪后执行；阶段 3 已用“尾部截断 + Snapshot 临时文件中断”覆盖同一恢复路径。
2. Snapshot 读取目前一次性读入内存（阶段 6 可改 mmap/分块）。
3. WAL Writer 为单线程；一个 shard 一个 WAL 文件序列，shard 间独立。
4. 幂等集合的长期清理/压缩依赖后续快照策略（阶段 6）。
5. 尚未实现 WAL 归档/多副本（后续阶段）。

## 5. 下一步：阶段 4（Shadow 重放与对账）

Shadow 进程订阅 Gateway 原始指令流（2001/2002），以独立状态机重放 Order/Account 逻辑，与主链路逐事件比对；异常时告警并保留差异快照。
