# Matching Flash 交易撮合系统

基于《技术方案文档.md》的 Java 21 交易撮合系统。当前进度：**阶段 0（M0）~ 阶段 6（M6）核心全部落地**；Gateway/Order/Account 三服务 Aeron RPC、Kafka→Admin→MySQL 真实联调与重复消息幂等、核心 Prometheus `/metrics`、4 JVM 冒烟与 kill/重启演练均已验证；JMX/JVM Exporter 与服务 WAL 生命周期接入为生产化增强项（详见验证记录与 Runbook）。

- 架构与设计依据：[技术方案文档.md](技术方案文档.md)
- 编码开发计划（版本基线、模块划分、阶段排期、验收标准）：[编码开发计划.md](编码开发计划.md)
- 阶段 0 验证记录：[docs/phase0-validation.md](docs/phase0-validation.md)
- 阶段 1 验证记录（撮合引擎/对拍/基线）：[docs/phase1-validation.md](docs/phase1-validation.md)
- 阶段 2 验证记录（账户状态机）：[docs/phase2-validation.md](docs/phase2-validation.md)
- 账户模块契约（冻结/结算/四腿/幂等）：[docs/design-account-contract.md](docs/design-account-contract.md)
- 阶段 3 验证记录（WAL/Snapshot/恢复）：[docs/phase3-validation.md](docs/phase3-validation.md)
- 阶段 4 验证记录（Shadow 重放/对账）：[docs/phase4-validation.md](docs/phase4-validation.md)
- 阶段 5 验证记录（Aeron/Gateway/OrderService/端到端）：[docs/phase5-validation.md](docs/phase5-validation.md)
- 阶段 6 验证记录（Admin/Kafka/监控/脚本）：[docs/phase6-validation.md](docs/phase6-validation.md)
- 运维手册（启动顺序/健康检查/故障处理/备份）：[docs/runbook.md](docs/runbook.md)

## 环境要求

| 组件 | 版本 | 本机路径 / 说明 |
| --- | --- | --- |
| JDK | Oracle JDK 21.0.9 | `C:\Java\jdk-21.0.9` |
| Maven | Apache Maven 3.9.11 | `C:\Users\ljf\Documents\apache-maven-3.9.11` |
| 本地仓库 | 自定义仓库（约 2.7 GB） | `C:\Users\ljf\Documents\apache-maven-3.6.0\repository`（由 `~/.m2/settings.xml` 固定） |
| MySQL | 8.0.17（开发用） | `localhost:3306`，库 `db_matching_flash` / `db_matching_flash_test`，账号见开发计划 §5 |
| Kafka（阶段 6 使用） | 4.4.0（KRaft 单节点） | `C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0`，`localhost:9092` |

统一环境（当前会话）：

```powershell
. .\scripts\env.ps1
java -version      # 期望：21.0.9
mvn -version       # 期望：Apache Maven 3.9.11 + Java 21.0.9
```

## 快速开始

```powershell
# 1. 统一环境（每个新终端执行一次）
. .\scripts\env.ps1

# 2. 全量构建 + 测试（父 POM + 12 模块，含 enforcer 规则）
mvn clean verify
# 或使用 Wrapper（首次会自动下载 Maven 3.9.11）
.\mvnw.cmd clean verify

# 3. 只构建某模块及其依赖
mvn -pl exchange-admin -am package

# 4. 启动 admin（阶段 0 用于验证 MySQL/Flyway；阶段 6 才提供完整 REST）
#    本机内存紧张，启动时建议限堆（实测默认堆可能因页面文件不足崩溃）
java -Xms64m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:+UseSerialGC -jar exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar
# 健康检查： http://localhost:8081/actuator/health
```

> 注意：admin 启动会对 `db_matching_flash` 执行 Flyway `V1__init.sql`（创建 9 张外围表）；这是预期行为。
> 自动化测试使用独立的 `db_matching_flash_test`，不会写开发库。
> 本机构建/测试需先执行 `. .\scripts\env.ps1`：其中包含 `MAVEN_OPTS` 限堆（否则 Maven 自身或 surefire fork JVM 会因页面文件不足崩溃，详见 `docs/phase0-validation.md`）。

## 模块划分

| 模块 | 阶段 | 说明 |
| --- | --- | --- |
| `exchange-common` | 0/1 | 基础类型、Kafka 主题命名规范（`KafkaTopics`）、错误码等（纯 JDK） |
| `exchange-transport` | 0/1 | SBE schema 与 codec 生成、Aeron Stream ID、Disruptor 封装 |
| `exchange-wal` | 0/3 | WAL/Snapshot 格式与实现（阶段 3） |
| `exchange-order` | 0/1/5 | **委托模块**：委托生成、冻结/结算编排、**撮合引擎（同进程）**、Order WAL |
| `exchange-account` | 0/2 | 账户状态机（阶段 2） |
| `exchange-shadow` | 0/4 | Order/Account Shadow 重放、对账（阶段 4） |
| `exchange-gateway` | 0/5 | Netty 接入（阶段 5） |
| `exchange-marketdata` | 0/6 | WAL 事件 → Kafka `mftp.<module>.*`（阶段 6） |
| `exchange-admin` | 0/6 | Spring Boot 管理服务 + MySQL + Flyway |
| `exchange-monitor` | 0/6 | Spring Boot 监控服务 + Prometheus |
| `exchange-bootstrap` | 0/5 | 纯 Java 启动器与分发打包 |

核心 9 个模块（common/transport/wal/order/account/shadow/gateway/marketdata/bootstrap）**禁止依赖 Spring**，由父 POM 的 `maven-enforcer-plugin` 在构建期强制；Spring 只允许出现在 admin/monitor。

> **v1.3 架构**：委托模块 `exchange-order` 在同一进程内完成“订单生成 → 冻结编排 → 撮合 → 结算调度”；原 `exchange-coordinator` / `exchange-matching` 已删除（12 → 11 模块）。下单流程见开发计划 §4.1/§4.4.4。

## 测试与性能基线

- `mvn clean verify`：**116 个测试全部通过**（common 10 / transport 12 / wal 19 / order 31 / account 18 / shadow 6 / gateway 4 / marketdata 3 / admin 10 / bootstrap 3），含 enforcer 门禁。
- SBE v1：11 条消息 encode→decode round-trip 全部通过。
- 撮合引擎：10 个随机种子 × 10,000 次操作与参考实现对拍 **0 差异**；本机测试 JVM（C1-only）基线约 **3.1M orders/s、0.00 bytes/order**。
- 账户状态机：FreezeId/TradeId 幂等、四腿结算、3 个随机种子资金守恒、同 slot 多生产者/多 slot 并发通过。
- WAL/恢复：Segment 滚动、Group Commit、尾部截断修复、中间损坏 fail-fast、原子 Snapshot、Order/Account 重启恢复；本机基线约 1.4 万 records/s、单次 force 约 2.3 ms。
- Shadow：独立状态重放、自身 Snapshot、SHA-256 对账、LAGGING/SYNCED/READY/MISMATCH 状态与 lag/RPO；注入差异可检出。
- 接入链路：Aeron IPC round-trip 与请求/应答 RPC、Netty TCP+SBE Gateway（粘包/半包/超长帧/限流）、OrderService 幂等/冻结/撮合/结算、端到端下单→成交→回报与资金守恒。
- 进程拆分：独立 driver/account/order/gateway 启动器与脚本；`AeronServicePipelineTest` 覆盖 Gateway→Order→Account 三服务 RPC 链路。
- 外围：Admin REST/JDBC（用户/API Key/交易对/审计查询）、BCrypt/SHA-256/Bearer、Admin 写操作审计、Kafka 幂等 publisher 与审计 consumer（本地 Kafka→MySQL 实测、重复消息幂等）、核心 `/metrics` + JMX MBean、Prometheus/Grafana 资产、启停/建主题/集群脚本、Runbook。
- 详见 `docs/phase1-validation.md` ~ `docs/phase6-validation.md`、`docs/runbook.md`。

## MySQL

开发连接（原样固化在 `exchange-admin/src/main/resources/application.yml`）：

```
jdbc:mysql://localhost:3306/db_matching_flash?useUnicode=true&characterEncoding=utf8&connectionTimeZone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false
用户名/密码：admin / admin（仅限本机开发，生产须替换）
```

- Flyway 迁移目录：`exchange-admin/src/main/resources/db/migration/`（V1 为 9 张外围表）
- 测试库：`db_matching_flash_test`（阶段 0 已创建）
- 生产整改（MySQL 8.4 LTS、TLS、低权限账号、凭据外置）见开发计划 §5.8

## Kafka 主题命名（阶段 6 使用，阶段 0 仅占位）

统一规范：**`mftp.<module>.<name>[.<qualifier>]`**，例如 `mftp.account.funds`、`mftp.trade.fills`。

- 模块白名单：`account` / `order` / `trade` / `marketdata` / `audit` / `admin`
- 根前缀配置：`exchange.kafka.topic-prefix=mftp.`；代码统一通过 `com.exchange.common.kafka.KafkaTopics` 生成/校验
- 消费组：`mftp.<module>.<purpose>.v<n>`，如 `mftp.admin.audit.v1`
- 阶段 0 **不创建任何 Kafka 主题**；`config/marketdata.properties` 仅为配置占位（`exchange.kafka.enabled=false`）
- 详见开发计划 §4.8

## 目录

```
.
├── pom.xml                     # exchange-parent
├── mvnw / mvnw.cmd / .mvn/     # Maven Wrapper 3.9.11
├── config/                     # 服务/Aeron/Kafka 运行配置
├── docs/                       # 阶段验证记录
├── scripts/                    # env.ps1 / build.ps1
├── exchange-*/                 # 11 个 Maven 模块（委托模块含撮合）
├── 技术方案文档.md
└── 编码开发计划.md
```

## 当前阶段状态

- [x] M0-1 环境统一（JDK 21.0.9 / Maven 3.9.11 / 用户级 settings.xml / 本地仓库）
- [x] M0-2 父 POM + 11 模块骨架（v1.3：委托模块含撮合）+ 核心模块禁 Spring 门禁
- [x] M0-3 Maven Wrapper 3.9.11 + 构建/环境脚本 + `mvn clean verify`
- [x] M0-4 测试库创建；admin 连接 MySQL + Flyway V1 + `/actuator/health`
- [x] M0-5 阶段 0 验证记录（`docs/phase0-validation.md`）
- [x] 阶段 1：撮合引擎（SBE v1、OrderPool/OrderBook/OrderIndex、MatchingEngine、Disruptor 事件循环、对拍与分配基线）
- [x] 阶段 2：账户状态机（多资产余额/冻结、四腿结算、幂等、Account Disruptor、守恒与并发）
- [x] 阶段 3：WAL 与恢复（格式/分段/Group Commit/损坏检测、原子 Snapshot、Order/Account 恢复适配器）
- [x] 阶段 4：Shadow 重放与对账（独立状态/自身快照/SHA-256 对账/lag+RPO/状态机）
- [x] 阶段 5：Aeron/Gateway 接入（Aeron RPC 三服务拆分 + dev 单进程全链路）
- [x] 阶段 6：外围服务与监控（Admin/Kafka/MySQL 联调、核心 metrics 端点、安全过滤器测试、4 JVM 冒烟与 kill/重启演练、脚本/Runbook）
