# Matching Flash 运维手册（Runbook）

> 适用版本：1.0.0-SNAPSHOT（阶段 0~6 MVP）
> 环境基线：Windows 10、JDK 21.0.9、Maven 3.9.11、MySQL 8.0.17、Kafka 4.4.0（KRaft）
> 相关验证记录：`docs/phase0-validation.md` ~ `docs/phase6-validation.md`

## 1. 端口与服务

| 服务 | 端口 | 启动方式 | 说明 |
| --- | --- | --- | --- |
| dev 全链路（Gateway+Order+Account） | 9090 | `scripts\start-dev.ps1` | 单进程开发模式；Gateway TCP+SBE |
| admin | 8081 | `scripts\start-admin.ps1` | REST、MySQL、Kafka 消费、Prometheus |
| monitor | 8082 | `scripts\start-monitor.ps1` | Actuator/Prometheus |
| Kafka | 9092 | `scripts\start-kafka.ps1` | 本地 KRaft |
| MySQL | 3306 | 系统服务 | 库 `db_matching_flash`（admin/admin） |

## 2. 构建与环境

```powershell
cd "C:\Users\ljf\Desktop\Matching Flash"
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

> 本机内存受限：必须使用 `scripts\env.ps1` 的 `MAVEN_OPTS` 与 surefire 限堆/C1-only 配置，否则 Maven/测试 JVM 可能因页面文件不足崩溃。

## 3. 启动顺序（本地）

1. **MySQL**：确认 `localhost:3306` 可连接，`db_matching_flash` 存在（阶段 0 已创建）。
2. **Kafka**（可选，Kafka 相关功能才需要）：
   ```powershell
   .\scripts\start-kafka.ps1 -FormatIfNeeded   # 首次初始化 KRaft 存储（已格式化可去掉）
   .\scripts\kafka-init-topics.ps1
   .\scripts\kafka-init-topics.ps1 -ValidateOnly   # 仅校验命名/安装
   ```
3. **admin**：`.\scripts\start-admin.ps1`（默认开发 token `dev-admin-token`；手动 java -jar 时必须加 `--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED` 等 Aeron/Agrona 参数，脚本已内置）。
4. **monitor**：`.\scripts\start-monitor.ps1`。
5. **dev 全链路**：`.\scripts\start-dev.ps1`（监听 9090）。
6. **远程 RPC 拆分模式**（可选，替代第 5 步）：
   ```powershell
   .\scripts\start-service.ps1 -Service driver -Build
   .\scripts\start-service.ps1 -Service account
   .\scripts\start-service.ps1 -Service order
   .\scripts\start-service.ps1 -Service gateway
   # 或一键：.\scripts\start-cluster.ps1 -Build
   # 停止：.\scripts\stop-cluster.ps1
   ```
   driver 使用 `data/aeron` 共享目录；Gateway 9090 → Order（Aeron 1001/1007）→ Account（Aeron 1002/1003）。
7. **Prometheus/Grafana**（可选）：用 `ops/prometheus.yml` 启动 Prometheus，导入 `ops/grafana-dashboard.json`；核心服务 `/metrics` 端口 9101（Gateway）/9102（Order）/9103（Account）。
8. **进程级冒烟/kill 演练**：4 JVM 启动后执行 `GatewaySmokeClientMain 127.0.0.1 9090 [baseOrderId]`；可分别 kill/重启 Order/Gateway/Account 后再次执行，验证进程可继续服务。注意：当前 Account/Order 未接入 WAL 生命周期，重启为内存重置。

## 4. 健康检查

```powershell
# admin
curl.exe http://localhost:8081/actuator/health
curl.exe http://localhost:8081/actuator/prometheus

# monitor
curl.exe http://localhost:8082/actuator/health

# Kafka
& "$env:KAFKA_HOME\bin\windows\kafka-topics.bat" --bootstrap-server localhost:9092 --list
```

## 5. Admin API 示例

安全开关：`exchange.admin.security-enabled`（默认 true）；token 配置 `exchange.admin.token`（默认 `dev-admin-token`）。生产必须替换。

```powershell
$h = @{ Authorization = "Bearer dev-admin-token" }

# 创建用户
curl.exe -H "Authorization: Bearer dev-admin-token" -H "Content-Type: application/json" `
  -d '{"username":"alice","password":"correct-horse","displayName":"Alice"}' `
  http://localhost:8081/api/admin/users

# 创建交易对
curl.exe -H "Authorization: Bearer dev-admin-token" -H "Content-Type: application/json" `
  -d '{"symbol":"BTC-USDT","baseAsset":"BTC","quoteAsset":"USDT","priceScale":2,"qtyScale":8,"tickSize":1,"lotSize":1}' `
  http://localhost:8081/api/admin/symbols

# 查询审计
curl.exe -H "Authorization: Bearer dev-admin-token" "http://localhost:8081/api/admin/orders?page=0&size=20"
curl.exe -H "Authorization: Bearer dev-admin-token" "http://localhost:8081/api/admin/trades?page=0&size=20"
curl.exe -H "Authorization: Bearer dev-admin-token" "http://localhost:8081/api/admin/shadow/status"
```

## 6. Kafka 主题

统一命名 `mftp.<module>.<name>`，模块白名单：account/order/trade/marketdata/audit/admin。

| 主题 | 生产者 | 消费者 | 用途 |
| --- | --- | --- | --- |
| `mftp.trade.fills` | marketdata | admin 审计消费组 | 成交审计 |
| `mftp.order.events` | marketdata | admin 审计消费组 | 订单状态审计 |
| `mftp.marketdata.depth` | marketdata | 下游行情 | 深度 |
| `mftp.audit.operations` | 各服务 | admin 审计消费组 | 操作审计 |
| `mftp.admin.dlq` | admin | 人工处理 | 死信 |

- 创建：`scripts\kafka-init-topics.ps1`（直接调用 Kafka TopicCommand，幂等 `--if-not-exists`；本机 Windows 批处理在长 classpath 下不可用，脚本已改为 Java 直调）。
- admin 消费者：按主题使用独立消费组 `mftp.admin.audit.trade.v1` / `.order.v1` / `.ops.v1`，MySQL 主键/唯一键幂等（`ON DUPLICATE KEY UPDATE`）；已验证重复消息不重复入库。

## 7. 故障处理

### 7.1 WAL 尾部损坏 / 重启恢复
- 启动日志出现 `tailTruncated`/`WalCorruptionException`：
  - **尾部不完整记录**：`WalReader` 识别后自动截断到最后一条完整记录，继续恢复。
  - **中间损坏 / 非最后段损坏**：拒绝启动并打印 segment/position/reason；从备份恢复 WAL + Snapshot，不得跳过。
- 恢复流程：加载 Snapshot → 重放 `sequence > snapshotSequence` → READY；详见阶段 3 验证记录。

### 7.2 Shadow MISMATCH
- `ShadowMetrics.status=MISMATCH` 或告警 `ShadowMismatch`：
  1. 记录 `appliedSequence`、`primaryHash`、`shadowHash`、`mismatchCount`；
  2. Shadow **不得接管**；保留 Shadow 独立快照；
  3. 从 Primary 的可靠快照 + WAL 重建 Shadow，再逐条对账；
  4. 定位差异事件（按 sequence），修复后重新追平至 READY。

### 7.3 Kafka 不可用
- marketdata 发布失败只记录错误，不得阻塞委托/撮合主链路；admin 消费者自动重试。
- 恢复 Kafka 后检查：主题存在、消费组 offset、重复消息是否被幂等键吞掉。

### 7.4 MySQL 不可用
- admin 启动失败或 health DOWN；核心撮合/账户不依赖 MySQL，不受影响。
- 恢复 MySQL 后重启 admin；Flyway 自动校验迁移。

### 7.5 进程崩溃恢复
- 核心状态由 WAL + Snapshot 恢复；阶段 3 已用尾部截断/快照中断覆盖等价路径。
- 真实多进程 kill -9 演练：在阶段 5 远程 RPC 就绪后执行（当前 dev 单进程模式）。

## 8. 备份与恢复

- **MySQL**：每日 `mysqldump db_matching_flash`；恢复前停止 admin 写入。
- **WAL/Snapshot**：按 shard 目录整体备份（order/account）；恢复时保证 Snapshot 与 WAL 同源、sequence 连续。
- **配置**：`config/*.properties`、`application.yml`、脚本与 Grafana/Prometheus 资产纳入版本管理。

## 9. 可观测性

- Prometheus：`ops/prometheus.yml` 抓取 admin/monitor actuator，以及核心服务 `/metrics`（gateway 9101 / order 9102 / account 9103）；告警规则 `ops/alerts.yml`。
- Grafana：`ops/grafana-dashboard.json`（撮合延迟、Shadow lag、WAL fsync、Gateway 请求/拒绝）。
- 核心指标：`com.exchange.common.metrics.CoreMetrics` 暴露 gateway/order/account/shadow 计数与 lag；bootstrap 服务在 `metrics.port` 启 HTTP `/metrics`，并注册 JMX MBean `com.exchange.metrics:type=CoreMetrics`；`ops/jmx-exporter.yml` 为 Prometheus JMX Exporter 样例配置。JVM agent 与延迟直方图为后续增强。
- JFR：需在目标 JDK 上用 `-XX:StartFlightRecording` 启动核心进程（本机内存受限，未纳入默认脚本）。

## 10. 已知限制（MVP）

1. 远程 Aeron RPC 三服务拆分已实现并通过共享 driver 的自动化链路测试；多 JVM 独立进程的 kill/重启演练仍待运维环境执行。
2. Kafka/MySQL 真实联调已在本机验证（Trade/OrderUpdate → admin 消费组 → MySQL，重复消息不重复入库）；核心 metrics 已暴露 `/metrics`；Admin 写操作审计与 JVM/JMX Exporter 仍待增强。
3. 下单仅限价单；改单未实现；无手续费/自成交控制。
4. 本机资源受限，生产性能基线需在 Linux/NVMe 目标硬件上用 JFR + 压测客户端复测。
