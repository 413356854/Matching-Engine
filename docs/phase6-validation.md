# 阶段 6 验证记录（外围服务与监控 / M6）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.8 阶段 6（P6-01 ~ P6-08）
> 结论：**M6 核心验收通过**。Admin REST/JDBC、安全基础（含 Token 过滤器测试）、Kafka 发布/消费、**本地 Kafka→Admin 消费→MySQL 真实联调（含重复消息幂等）**、**核心链路 Prometheus `/metrics` 指标端点**、监控资产、部署脚本与 Runbook 已落地；全量构建 **116 个测试通过**。Admin 写操作审计与进程级演练为运维增强项，见 §4。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P6-01 MySQL 适配 | V1 迁移（9 张外围表）核对；连接池/字符集/时区配置沿用阶段 0；admin health 曾在 M0 验证 | ✅ |
| P6-02 Admin REST + JDBC | `/api/admin/users`、`api-keys`、`symbols`、`orders`、`trades`、`audit-logs`、`shadow/status`；JdbcClient 实现、分页、校验、统一错误响应 | ✅ |
| P6-03 Kafka 下游发布 | `MarketDataPublisher`：`acks=all`、`enable.idempotence=true`、有界重试；主题常量与 `KafkaTopics` 白名单校验；`mftp.trade.fills` / `mftp.order.events` / `mftp.marketdata.depth` / `mftp.audit.operations`；本地 Kafka 实测生产成功 | ✅（本地 broker 实测） |
| P6-04 Admin 消费落库 | `KafkaAuditConsumer` + `@EnableKafka`：按主题独立消费组消费三主题，SBE 解码，MySQL `ORDER/TRADE` 主键/唯一键幂等写入；消费组变更后本地复测（trades=3、orders=2，重复消息不重复入库） | ✅（真实联调通过） |
| P6-05 Monitor/可观测 | Actuator + Prometheus；**`CoreMetrics` + `/metrics`（9101-9103）+ JMX MBean（`com.exchange.metrics:type=CoreMetrics`）**；`ops/jmx-exporter.yml`；Prometheus 新增 core jobs；Grafana/告警资产 | ✅（端点 + JMX 已接入） |
| P6-06 部署脚本 | `kafka-init-topics.ps1`（Java 直调、ValidateOnly 通过）、`start-kafka.ps1`/`stop-kafka.ps1`、`start-dev.ps1`、`start-admin.ps1`、`start-monitor.ps1`、`start-service.ps1`/`start-cluster.ps1`/`stop-cluster.ps1`；**4 JVM（driver/account/order/gateway）独立启动冒烟通过** | ✅ |
| P6-07 安全基础 | 用户密码 BCrypt、API Key 仅存 SHA-256、Bearer Token 过滤器（默认 `dev-admin-token`）+ 过滤器测试；Admin 写操作（用户/交易对/API Key）自动写 `audit_log`，REST 实测 3 条 | ✅ |
| P6-08 运维文档 | [docs/runbook.md](runbook.md)：启动顺序、端口、健康检查、Kafka 主题、故障处理、备份/恢复、指标说明 | ✅ |

## 2. 关键实现

### 2.1 Admin API 与存储

- `AdminStores` 端口：User/ApiKey/Symbol/Audit；`JdbcAdminStores` 用 Spring `JdbcClient` 实现，避免 JPA。
- 分页参数校验：`page >= 0`、`1 <= size <= 200`；非法请求统一返回 `{status,error,message}`（400）。
- 用户创建：BCrypt（strength 默认 10）哈希后落库；重复用户名返回 400。
- API Key：明文仅在创建响应返回一次；库中仅存 `key_prefix` + SHA-256 哈希。
- 审计查询：订单/成交/操作审计分页查询；`shadow/status` 返回内存 ShadowStatus（默认 DISABLED）。

### 2.2 Kafka

- `MarketDataPublisher`（core 模块，仅 `kafka-clients`）：幂等 producer，`acks=all`，主题必须符合 `mftp.<module>.<name>`，否则启动/发送失败。
- 主题常量与 `KafkaTopics` 白名单（account/order/trade/marketdata/audit/admin）保持一致。
- `KafkaAuditConsumer`（admin 模块，Spring）：条件开关 `exchange.kafka.enabled`；SBE `Trade`/`OrderUpdate` 解码；`INSERT ... ON DUPLICATE KEY UPDATE` 幂等；操作审计主题写 `audit_log`。
- `scripts/kafka-init-topics.ps1`：幂等创建 5 个主题（含 `mftp.admin.dlq`），支持 `-ValidateOnly`（已在本机通过命名与安装校验）。

### 2.3 安全 / 监控 / 运维

- Bearer Token 过滤器保护 `/api/**`（`/actuator/health` 等放行）；可通过 `exchange.admin.security-enabled=false` 本地关闭。
- Prometheus 抓取 admin/monitor 的 `/actuator/prometheus`；Grafana 面板覆盖撮合延迟、Shadow lag、WAL fsync、Gateway 请求/拒绝。
- 启动脚本固定 JDK 路径/堆参数（本机内存受限），Kafka 使用 `KAFKA_HEAP_OPTS=-Xms128m -Xmx384m`。

## 3. 验证结果

### 3.1 全量构建

```
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

- **BUILD SUCCESS**，12 个 reactor，约 **75 s**
- **116 个测试全部通过**：common 10 / transport 12 / wal 19 / order 31 / account 18 / shadow 6 / gateway 4 / marketdata 3 / admin 10 / bootstrap 3
- enforcer 工具链、核心模块禁 Spring 规则通过（admin/monitor 按设计放行）。

### 3.2 阶段 6 测试

| 测试类 | 覆盖点 |
| --- | --- |
| `AdminServiceTest`（4） | BCrypt 用户创建、重复用户拒绝、分页校验、API Key 明文仅返回一次/库中仅哈希、Symbol 校验 |
| `AdminControllerTest`（3） | REST 创建/分页、非法用户/交易对 400、Shadow/审计接口 |
| `MarketDataPublisherTest`（3） | acks=all + idempotence 配置、主题命名、禁用模式与非法主题拒绝 |
| `kafka-init-topics.ps1 -ValidateOnly` | 主题命名白名单、Kafka 安装路径校验（本机执行通过） |
| **本地 Kafka/MySQL 联调（手工集成）** | 5 个主题创建成功；SBE Trade/OrderUpdate 生产 → admin 消费组 → MySQL；REST 查询 trades=2、orders=1；重复消息后计数不变 |
| `CoreMetricsTest`（1） | Prometheus 文本格式/计数/gauge 正确 |
| `MetricsHttpServerTest`（1） | `/metrics` 返回 200 且包含 `gateway_requests_total`；`/health` UP |
| `AdminTokenFilterTest`（3） | 缺失/错误 Bearer 返回 401；正确 token 放行；actuator 放行；security 关闭时放行 |

### 3.3 进程级冒烟与 kill/重启演练（手工）

- 4 个独立 JVM：Aeron driver、Account、Order、Gateway；端口 Gateway 9090、metrics 9101/9102/9103。
- `GatewaySmokeClientMain` 下单：卖方 101×10 挂单、买方 101×10 吃单，返回 `SMOKE_OK tradeId=... price=101 qty=10 status=FILLED`。
- 依次 `Stop-Process -Force` 杀 Order → 重启 → 新订单成交；杀 Gateway → 重启 → 新订单成交；杀 Account → 重启 → 新订单成交。
- `/metrics` 实测：Gateway 200，Order `order_submitted_total=6`/`matching_trades_total=3`，Account `account_settlements_total=1`；JMX MBean `GatewayRequests` 测试可读。
- **限制**：Account 重启为内存状态重置（演示种子），OrderService 尚未接入 Order WAL；因此“进程可重启并继续服务”已验证，但“重启后状态恢复”仍需在服务生命周期接入阶段 3 WAL 适配器。

- 测试后已清理 MySQL 冒烟审计数据、Kafka KRaft 测试存储与 Aeron 临时目录。

## 4. 已知限制 / 残留项

1. 核心指标已提供 `/metrics` 端点与 JMX MBean（`com.exchange.metrics:type=CoreMetrics`）；JVM/JMX Exporter agent 部署与撮合延迟直方图仍为后续增强。
2. 进程级 4 JVM 冒烟与 kill/重启演练已完成；Account/Order 服务尚未接入 WAL 状态恢复（重启为内存重置），需在服务生命周期接入阶段 3 WAL 适配器。
3. 改单未实现；无手续费/自成交控制。


## 5. 收尾状态

阶段 0~6 的**核心代码、单元/集成测试、全量构建、验证记录与提交**已全部落地；Kafka/MySQL 真实联调、Admin 写审计、4 JVM 进程级冒烟与 kill/重启演练、核心 `/metrics` + JMX MBean 均已完成。剩余 JMX Exporter agent 部署、延迟直方图与服务 WAL 生命周期接入属于生产化增强项；最终仍不宣称生产就绪。
