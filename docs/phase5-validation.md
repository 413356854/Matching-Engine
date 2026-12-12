# 阶段 5 验证记录（Aeron 进程拆分与接入 / M5）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.7 阶段 5（P5-01 ~ P5-07）
> 结论：**M5 通过**。Aeron IPC 传输与请求/应答 RPC、Gateway/Order/Account 三服务分离（独立启动器与共享 media driver）、Netty TCP+SBE、委托服务编排、端到端下单→冻结→撮合→成交→结算→回报链路均已完成；全量构建 **116 个测试通过**。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P5-01 Aeron 传输封装 | `AeronSupport`、`AeronTransport`、`AeronRpcServer`/`AeronRpcClient`（correlation-id 请求/应答、背压重试、超时）；IPC round-trip 测试 | ✅ |
| P5-02 Media Driver | `AeronDriverMain`（独立 driver 进程）；内嵌 driver 测试；外部 driver 目录共享；surefire add-opens | ✅ |
| P5-03 委托模块 | `OrderService`：下单幂等、冻结→撮合→成交→结算编排、撤单/超时释放、结果回报 | ✅（改单仍显式拒绝） |
| P5-04 启动器与配置 | `GatewayMain`/`OrderMain`/`AccountMain`/`AeronDriverMain`/`ShadowMain`/`MarketDataMain`/`DevAllMain`；`ServiceConfig` + `config/*.properties`；独立进程启动脚本 | ✅ |
| P5-05 Gateway | Netty 4.2 `MultiThreadIoEventLoopGroup` + `NioIoHandler`；`[length][type][SBE]` 帧；NewOrder/CancelOrder；OrderAccepted/Rejected/Update/Trade；每连接限流；4 协议测试 | ✅ |
| P5-06 端到端链路 | ① dev 单进程 E2E；② **Aeron RPC 三服务 E2E**（Gateway→Order→Account，独立端点、共享 driver）+ 账户余额/资金守恒断言 | ✅ |
| P5-07 故障与背压 | 重复下单幂等（不重复冻结/结算/扣款）；Gateway 限流拒绝；RPC 超时返回拒单；WAL 恢复在阶段 3 验证 | ✅（多进程 kill 演练待运维环境） |

## 2. 关键实现

### 2.1 Aeron RPC

```
AeronRpcClient.request(payload) -> [correlationId:long][payload] -> request stream
AeronRpcServer poll -> handler -> [correlationId][response] -> reply stream
```

- Stream ID：Gateway→Order `1001`，Order→Gateway `1007`；Order→Account `1002`，Account→Order `1003`。
- `AeronRpcClient` 后台轮询 response stream，按 correlationId 完成 pending future；发送/or应答在背压时自旋重试，带超时。
- `AeronRpcServer` 每服务一个轮询线程；handler 异常记录日志，客户端超时后返回明确拒单（`QUEUE_FULL`）。

### 2.2 服务拆分与启动

| 进程 | 启动器 | 说明 |
| --- | --- | --- |
| Aeron driver | `Bootstrap --service=driver`（`AeronDriverMain`） | 共享 `data/aeron` 目录，独立 JVM |
| Account | `--service=account` | `AccountEngine` + `AeronAccountServer`（1002/1003） |
| Order | `--service=order` | `OrderService`（撮合同进程）+ `AeronOrderServer`（1001/1007）+ `AeronAccountClient` |
| Gateway | `--service=gateway` | Netty TCP+SBE + `AeronOrderHandler`（1001/1007） |
| dev | `--service=dev` | 单进程全链路（联调/冒烟） |

- 脚本：`scripts/start-service.ps1`（任意服务独立启动）、`start-cluster.ps1`（driver→account→order→gateway）、`stop-cluster.ps1`。
- `config/gateway.properties`、`order.properties`、`account.properties`、`aeron.properties` 提供目录/通道/StreamId/超时/容量配置。

### 2.3 委托与 Gateway

- `OrderService`：`AccountClient` 冻结 → `MatchingEngine.submitLimit` → `TradeSink` 更新双方成交量并 `settleTrade` → `OrderResult`；重复 `orderId` 返回首次结果。
- Gateway 帧：`[length:int][type:short][SBE payload]`，最大 1MB；粘包/半包/超长帧/限流测试通过。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor，约 **72 s**
- **116 个测试全部通过**：common 10 / transport 12 / wal 19 / order 31 / account 18 / shadow 6 / gateway 4 / marketdata 3 / admin 10 / bootstrap 3
- enforcer 工具链 + 核心模块禁 Spring 规则通过。

### 3.2 阶段 5 关键测试

| 测试 | 覆盖点 |
| --- | --- |
| `AeronIpcRoundTripTest`（1） | 内嵌 MediaDriver + IPC 发布/订阅消息顺序/内容一致 |
| `RpcCodecTest`（2） | Order/Account RPC 线协议 encode/decode round-trip（含结算字段全量校验） |
| `OrderServiceTest`（6） | 挂单+交叉成交结算、重复下单幂等、余额不足拒单、撤单/超时释放、未知撤单、结算失败标记 |
| `GatewayProtocolTest`（4） | 粘包两帧、半包重组、超长帧拒绝、限流拒绝 |
| `GatewayEndToEndTest`（1） | dev 单进程 TCP+SBE 全链路、余额/守恒、重复请求幂等 |
| **`AeronServicePipelineTest`（1）** | **共享 driver 下 Gateway→Order→Account 三服务 RPC 全链路**：买卖挂单/吃单、成交回报、四腿结算、资金守恒、重复投递幂等 |

### 3.3 端到端余额断言

- 初始：买方 quote 1,000,000；卖方 base 100。
- 卖方 101×10 挂单；买方 101×10 吃单，成交价 101（maker 价）。
- 终态：买方 quote 998,990 / base 10；卖方 base 90 / quote 1,010；合计 quote 1,000,000、base 100；重复请求后余额不变。

## 4. 已知限制

1. 进程级 `kill -9`/多 JVM 冒烟演练未自动化执行；当前用 `AeronServicePipelineTest`（同 JVM 多组件、共享真实 media driver）+ 独立启动脚本覆盖拆分链路。
2. `OrderService` 尚未接入 Order WAL 生命周期；服务重启恢复依赖阶段 3 适配器，需在运维化时接入。
3. 改单未实现（显式拒绝）；无手续费/自成交控制（Q6）。
4. 无异步结算批处理/流水线；RPC 为同步请求/应答（满足 MVP 正确性，延迟优化留待后续）。

## 5. 下一步

阶段 6 外围服务与监控已完成核心交付；残留 Kafka/MySQL 真实联调、核心指标埋点、进程级演练见 `docs/phase6-validation.md` 与 `docs/runbook.md`。
