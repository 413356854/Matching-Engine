# 阶段 5 验证记录（Aeron 进程拆分与接入 / M5）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.7 阶段 5（P5-01 ~ P5-07）
> 结论：**核心链路通过（dev 单进程集成），远程 Aeron 请求/应答与服务进程拆分尚未完成**。Aeron IPC 传输、Order 服务编排、Netty Gateway、TCP+SBE 帧协议与端到端下单→冻结→撮合→成交→结算→回报链路已完成；全量构建 **98 个测试通过**。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P5-01 Aeron 传输封装 | `AeronSupport`（连接外部 driver）、`AeronTransport`（publication/subscription、IPC、背压计数、轮询线程）；内嵌 driver IPC round-trip 测试通过 | ✅ |
| P5-02 Media Driver | 测试/开发内嵌 `MediaDriver`；`AeronSupport.connect` 支持外部 driver 目录；surefire 增加 Aeron add-opens | ✅（外部 driver 脚本与多进程共享留待运维化） |
| P5-03 委托模块 | `OrderService`：下单幂等、冻结→撮合→成交→结算编排、撤单/超时释放、结果回报；6 个单测 | ✅（改单在 MVP 中显式拒绝） |
| P5-04 启动器与配置 | `Bootstrap` 分派 + `DevAllMain`（全链路单进程）、`AccountMain`、`ShadowMain`、`MarketDataMain`；`ServiceConfig` + `config/*.properties` + logback | ⚠️ 各组件 Main 存在；Gateway/Order 远程 RPC 进程拆分未完成 |
| P5-05 Gateway | Netty 4.2 `MultiThreadIoEventLoopGroup` + `NioIoHandler`；`[length][type][SBE]` 帧；NewOrder/CancelOrder 解码；OrderAccepted/Rejected/Update/Trade 编码；每连接令牌限流；4 个协议测试（粘包/半包/超长帧/限流） | ✅ |
| P5-06 端到端链路 | Gateway TCP → OrderService → AccountEngine 冻结 → MatchingEngine → Account 四腿结算 → SBE 回报；买卖双方账户余额/资金守恒断言 | ✅ |
| P5-07 故障与背压 | 重复投递幂等（重复下单不重复结算/扣款）；Gateway 队列满/限流拒绝；WAL 重启恢复在阶段 3 验证 | ✅（进程级 kill 未在阶段 5 执行） |

## 2. 关键实现

### 2.1 Aeron

- `AeronTransport.open(aeronDir, "aeron:ipc", streamId)`：一个 publication + 一个 subscription；后台轮询线程；`send` 返回 false 表示背压；`awaitReceived` 用于测试。
- `AeronSupport.connect` 连接已有 driver（内嵌或外部）；测试用 `MediaDriver.launch` + 临时目录，真实 IPC round-trip 1 秒内完成。
- StreamId 常量沿用 `AeronStreams`（1001 Gateway→Order、1002 Order→Account、1003 Account→Order、1004 Order→Account 结算、1005 Account→Order Ack、1006 Order→MarketData、1007 Order→Gateway）。

### 2.2 OrderService

```
submit: 校验 → 幂等检查 → AccountClient.freezeForOrder
        → MatchingEngine.submitLimit
        → TradeSink: 更新委托/对手方成交量 → AccountClient.settleTrade
        → OrderResult(accepted/status/filled/trades)
cancel/expire: MatchingEngine.cancel → AccountClient.releaseOrder → OrderResult(CANCELED)
```

- 幂等：同一 `orderId` 重复提交返回首次结果，不重复冻结/撮合/结算。
- 拒单原因映射：余额不足→`INSUFFICIENT_FUNDS`；重复→`DUPLICATE_ORDER`；队列/容量→`QUEUE_FULL`；非法→`INVALID_ORDER`。
- 改单在阶段 5 MVP 显式拒绝（`INVALID_ORDER`），避免冻结金额调整引入不一致；后续阶段再实现减量/改价。

### 2.3 Gateway

- Netty 4.2 新 API：`MultiThreadIoEventLoopGroup(..., NioIoHandler.newFactory())`、`NioServerSocketChannel`。
- 帧协议：`[length: int][type: short][SBE payload]`，length 含 type；`LengthFieldBasedFrameDecoder` 处理粘包/半包，最大帧 1MB。
- SBE：`NewOrder`/`CancelOrder` 输入；`OrderAccepted`/`OrderRejected`/`OrderUpdate`/`Trade` 输出；同一请求可返回多帧（accepted → trades → update）。
- 每连接令牌限流（默认 1,000 req/s），超限返回 `OrderRejected(QUEUE_FULL)`。

### 2.4 启动器

- `Bootstrap --service=dev`：全链路单进程开发模式（Gateway+Order+Account），seed 两个演示账户，便于手工联调。
- `--service=account|shadow|marketdata`：各组件启动/占位（配置加载、事件循环/日志）。
- `--service=gateway|order`：当前构建未启用远程 RPC，会提示使用 `--service=dev`。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor，约 **60 s**
- **98 个测试全部通过**：common 7 / transport 12 / wal 19 / order 31 / account 18 / shadow 6 / gateway 4 / bootstrap 1
- enforcer 工具链 + 核心模块禁 Spring 规则通过。

### 3.2 阶段 5 测试

| 测试 | 覆盖点 |
| --- | --- |
| `AeronIpcRoundTripTest`（1） | 内嵌 MediaDriver + IPC 发布/订阅 3 条消息顺序/内容一致 |
| `OrderServiceTest`（6） | 挂单+交叉成交结算、重复下单幂等、余额不足拒单、撤单/超时释放、未知撤单、结算失败标记 |
| `GatewayProtocolTest`（4） | 粘包两帧、半包重组、超长帧拒绝、限流拒绝 |
| `GatewayEndToEndTest`（1） | TCP+SBE 下单→卖方挂单→买方吃单→成交→四腿结算→回报；账户余额/守恒；重复请求不重复扣款 |

### 3.3 端到端余额断言

- 初始：买方 quote 1,000,000；卖方 base 100。
- 卖方 101×10 挂单；买方 101×10 吃单，成交价 101（maker 价）。
- 终态：买方 quote 998,990 / base 10；卖方 base 90 / quote 1,010；合计 quote 1,000,000、base 100；重复请求后余额不变。

## 4. 已知限制 / 残留项

1. **远程 Aeron RPC 服务拆分未完成**：Gateway→Order、Order→Account 仍是同一 JVM 内接口调用；独立 `gateway`/`order` 进程启动未接入 Aeron 请求/应答。当前 `--service=dev` 为可运行的全链路开发模式。
2. `OrderService` 尚未写 Order WAL（复用阶段 3 WAL 适配器还需接入服务生命周期）；进程重启经 WAL 恢复的托管服务在阶段 6 补充。
3. 改单未实现；无异步结算批处理；无市场数据发布（阶段 6 Kafka）。
4. 进程级 `kill -9` 验证、外部 MediaDriver 多进程共享、启动脚本未完成。
5. 交易规则仍为 MVP：仅限价单、无手续费/自成交控制（待确认问题 Q6）。

## 5. 下一步：阶段 6（外围服务与监控 + 收尾）

Admin REST/JDBC、Kafka 下游发布与 Admin 消费落库、Monitor/Prometheus、部署脚本、安全基础、运行手册；同时补齐阶段 5 残留的远程 Aeron RPC 进程拆分与启动脚本。
