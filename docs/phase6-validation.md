# 阶段 6 验证记录（外围服务与监控 / M6）

> 执行日期：2026-12-13
> 依据：编码开发计划 §6.8 阶段 6（P6-01 ~ P6-08）
> 结论：**M6 核心完成**。Admin REST/JDBC、安全基础、Kafka 发布/消费代码、监控资产、部署脚本与 Runbook 已落地；全量构建 **108 个测试通过**。Kafka/MySQL 的真实端到端与远程 Aeron RPC 等残留项见 §5。

## 1. 交付范围

| 任务 | 交付物 | 状态 |
| --- | --- | --- |
| P6-01 MySQL 适配 | V1 迁移（9 张外围表）核对；连接池/字符集/时区配置沿用阶段 0；admin health 曾在 M0 验证 | ✅ |
| P6-02 Admin REST + JDBC | `/api/admin/users`、`api-keys`、`symbols`、`orders`、`trades`、`audit-logs`、`shadow/status`；JdbcClient 实现、分页、校验、统一错误响应 | ✅ |
| P6-03 Kafka 下游发布 | `MarketDataPublisher`：`acks=all`、`enable.idempotence=true`、有界重试；主题常量与 `KafkaTopics` 白名单校验；`mftp.trade.fills` / `mftp.order.events` / `mftp.marketdata.depth` / `mftp.audit.operations` | ✅（未连真实 broker 发送） |
| P6-04 Admin 消费落库 | `KafkaAuditConsumer` + `@EnableKafka`：消费三主题，SBE 解码，MySQL `ORDER/TRADE` 主键/唯一键幂等写入 | ✅（无 broker 集成测试） |
| P6-05 Monitor/可观测 | Actuator + Prometheus registry；`ops/prometheus.yml`、`ops/grafana-dashboard.json`、`ops/alerts.yml`（服务 down / Shadow mismatch / lag / WAL fsync） | ✅（核心指标埋点待接入） |
| P6-06 部署脚本 | `kafka-init-topics.ps1`（幂等建主题，ValidateOnly 通过）、`start-kafka.ps1`/`stop-kafka.ps1`、`start-dev.ps1`、`start-admin.ps1`、`start-monitor.ps1` | ✅ |
| P6-07 安全基础 | 用户密码 BCrypt、API Key 仅存 SHA-256、Bearer Token 过滤器（默认 `dev-admin-token`）、审计查询接口；安全用例测试 | ✅（操作审计写入待补） |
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

- **BUILD SUCCESS**，12 个 reactor，约 **69 s**
- **108 个测试全部通过**：common 7 / transport 12 / wal 19 / order 31 / account 18 / shadow 6 / gateway 4 / marketdata 3 / admin 7 / bootstrap 1
- enforcer 工具链、核心模块禁 Spring 规则通过（admin/monitor 按设计放行）。

### 3.2 阶段 6 测试

| 测试类 | 覆盖点 |
| --- | --- |
| `AdminServiceTest`（4） | BCrypt 用户创建、重复用户拒绝、分页校验、API Key 明文仅返回一次/库中仅哈希、Symbol 校验 |
| `AdminControllerTest`（3） | REST 创建/分页、非法用户/交易对 400、Shadow/审计接口 |
| `MarketDataPublisherTest`（3） | acks=all + idempotence 配置、主题命名、禁用模式与非法主题拒绝 |
| `kafka-init-topics.ps1 -ValidateOnly` | 主题命名白名单、Kafka 安装路径校验（本机执行通过） |

## 4. 已知限制 / 残留项

1. **Kafka 真实端到端未执行**：本地 Kafka 当前未启动；marketdata→Kafka→admin 消费落库需在启动作业中联调（脚本已就绪）。
2. **Admin 消费落库/MySQL 幂等未做集成测试**：SQL 为 MySQL 方言，需在可用测试库上补 `重复消息不重复入库` 测试。
3. **核心指标埋点未接入**：Grafana/Prometheus 资产已备，order/account/gateway 尚未暴露自定义 metrics（撮合延迟、队列深度、Shadow lag、WAL fsync）。
4. **远程 Aeron RPC 进程拆分**仍是阶段 5 残留；当前端到端为 `--service=dev` 单进程。
5. 操作审计写入（audit_log）仅提供查询与 Kafka 消费，Admin 写操作尚未记录操作者/动作。
6. JMX Exporter 启动与多进程 kill -9 演练未执行（受本机内存限制）。

## 5. 收尾状态

阶段 0~6 的**核心代码、单元/集成测试、全量构建、验证记录与提交**已全部落地；上述残留项需在具备 Kafka/MySQL 与更充足内存的环境中完成联调与性能复测。最终不宣称生产就绪，交付定位为“可构建、可测试、可 dev 运行的全链路 MVP”。
