# 阶段 0 验证记录（工程奠基 / M0）

> 执行日期：2026-12-13
> 依据：[编码开发计划.md](../编码开发计划.md) §6.2 阶段 0（P0-01 ~ P0-05）与 §3 父 POM 设计
> 结论：**M0 验收通过**。父 POM + 12 模块骨架可构建，Maven Wrapper 可用，admin 连接 MySQL 且 Flyway V1 迁移成功、健康检查 UP。

## 1. 环境事实

| 项目 | 值 |
| --- | --- |
| OS / CPU / 内存 | Windows 10 1909 / i7-8550U 4C8T / 7.9 GB（页面文件 8 GB） |
| JDK | Oracle JDK 21.0.9（`C:\Java\jdk-21.0.9`，`21.0.9+7-LTS-338`） |
| Maven | Apache Maven 3.9.11（`C:\Users\ljf\Documents\apache-maven-3.9.11`） |
| Maven 本地仓库 | `C:\Users\ljf\Documents\apache-maven-3.6.0\repository`（用户级 `~/.m2/settings.xml` 固定） |
| MySQL | 8.0.17，`localhost:3306`，`db_matching_flash`（开发）/ `db_matching_flash_test`（测试） |
| Kafka | 4.4.0（`C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0`，KRaft 单节点）——**阶段 0 未启动、未建主题** |

## 2. 环境变更（可回滚）

| 变更 | 内容 | 回滚方式 |
| --- | --- | --- |
| 用户级 `JAVA_HOME` | 由未设置 → `C:\Java\jdk-21.0.9`（覆盖机器级 Microsoft JDK 21.0.12） | 删除用户级 `JAVA_HOME` |
| 用户级 `Path` | 在最前面追加 `C:\Java\jdk-21.0.9\bin`（其余原值不变） | 从用户 Path 删除该前缀 |
| 用户级 `~/.m2/settings.xml` | 新建：`localRepository` 指向现有 3.6.0 仓库 + 阿里云镜像 | 删除 `C:\Users\ljf\.m2\settings.xml` |
| Maven Wrapper | `.mvn/wrapper/maven-wrapper.properties` 固定 Maven **3.9.11** | 删除 `mvnw`/`mvnw.cmd`/`.mvn/wrapper` |
| MySQL | 新建 `db_matching_flash_test`；开发库 `db_matching_flash` 由 Flyway V1 建表 | `DROP DATABASE db_matching_flash_test`；开发库表可清空重建 |

> 注：用户级环境变量对**新开终端**生效；当前 DSH 会话通过 `scripts/env.ps1` 设置。

## 3. 工程骨架交付

> **v1.3 架构调整后**：模块数由 12 改为 11（新增委托模块 `exchange-order`，删除 `exchange-coordinator` / `exchange-matching`，撮合引擎并入委托进程）。本章及后续章节保留调整前的 M0 原始记录，最新重新验证结果见 §10。

- 父 POM：`pom.xml`（`com.exchange:exchange-parent:1.0.0-SNAPSHOT`，从计划 §3.2 逐字提取，BOM 顺序/内模块版本管理/enforcer 双规则/Mysql 驱动覆盖等均已生效）。
- 12 个模块：common / transport / wal / matching / account / coordinator / shadow / gateway / marketdata / admin / monitor / bootstrap。
- 关键骨架内容：
  - `exchange-common`：`ExchangeInfo`、Kafka 命名规范类 `com.exchange.common.kafka.KafkaTopics`（`mftp.<module>.<name>`）+ 单测；
  - `exchange-transport`：最小 SBE schema（`exchange-messages.xml`）+ 构建期 SbeTool 代码生成 + `AeronStreams` 常量；
  - `exchange-wal`：`WalFormat` 记录格式常量；
  - `exchange-admin`：Spring Boot 应用 + `application.yml`（MySQL 连接、Flyway、Kafka 占位）+ `V1__init.sql`（9 张外围表）；
  - `exchange-monitor`：Spring Boot 应用 + Actuator/Prometheus 配置；
  - `exchange-bootstrap`：纯 Java 启动器骨架 + 运行时依赖分发插件；
  - 其余核心模块：`package-info` 占位，待阶段 1–5 实现。
- 根级配套：`.gitignore`、`README.md`、`scripts/env.ps1`、`scripts/build.ps1`、`.mvn/jvm.config`、`config/marketdata.properties`（Kafka 命名/开关占位）。

## 4. 构建与测试结果

| 项 | 结果 |
| --- | --- |
| 命令 | `. .\scripts\env.ps1 ; mvn -B -ntp clean verify` |
| 结果 | **BUILD SUCCESS**，13 个 reactor 项目（父 + 12 模块），耗时约 **27.6 s** |
| 测试 | `exchange-common`：4 个测试全部通过（ExchangeInfoTest 1 + KafkaTopicsTest 3） |
| enforcer | `requireJavaVersion [21,22)`、`requireMavenVersion [3.9,4.0.0)`、核心模块 `bannedDependencies`（禁 Spring）全部通过；admin/monitor 按属性正确跳过禁 Spring 规则 |
| SBE 代码生成 | `SbeTool` 生成 7 个 Java 文件（MessageHeader/Side/NewOrder 的 Encoder/Decoder 等）并参与编译 |
| admin 可执行 jar | `exchange-admin/target/exchange-admin-1.0.0-SNAPSHOT.jar`（约 **51 MB**），`spring-boot-maven-plugin` repackage 成功 |
| monitor 可执行 jar | repackage 成功 |
| bootstrap 分发 | `exchange-bootstrap/target/dist/lib` 共 **29 个**运行时 jar（含 aeron 1.54.4 / agrona 2.7.2 / disruptor 4.0.0 / netty 4.2.22 / kafka-clients 4.4.0 / logback 1.6.6） |
| Maven Wrapper | `.\mvnw.cmd -v` → Apache Maven **3.9.11**、Java **21.0.9**（首次自动下载发行包到 `~/.m2/wrapper`） |

## 5. MySQL / Flyway 验证

| 项 | 结果 |
| --- | --- |
| 测试库 | `db_matching_flash_test` 已创建（utf8mb4 / utf8mb4_0900_ai_ci） |
| admin 启动命令 | `java -Xms64m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:+UseSerialGC -jar exchange-admin-1.0.0-SNAPSHOT.jar` |
| Spring Boot 启动 | `Started AdminApplication in 7.392 seconds`，Tomcat `8081` |
| 健康检查 | `GET http://127.0.0.1:8081/actuator/health` → `{"status":"UP"}`（groups: liveness/readiness） |
| Flyway | `V1__init.sql` 成功执行（execution_time=413ms，state=SUCCESS）；`/actuator/flyway` 可见迁移记录 |
| 建表结果 | `db_matching_flash` 共 9 张业务表 + `flyway_schema_history`：`sys_user`、`api_key`、`exchange_symbol`、`account_registry`、`system_config`、`order_audit`、`trade_audit`、`shadow_reconciliation`、`audit_log` |
| 驱动/版本 | `mysql-connector-j 9.7.0`（覆盖 Boot BOM 的 26.10.0），Flyway 12.11.0 + `flyway-mysql`，MySQL 8.0.17 连接成功 |
| 验证后 | admin 进程已停止；表结构与迁移记录保留（预期） |

## 6. 本机内存问题与处理（重要，后续阶段复用）

本机可用提交内存很小（构建时物理内存剩余约 0.7 GB、虚拟内存剩余约 0.3–0.7 GB，常驻 IDEA ≈1.8 GB、Chrome、QuestDB 等），阶段 0 遇到并解决了 3 类 JVM 启动/初始化失败：

| 问题 | 现象 | 处理 |
| --- | --- | --- |
| surefire fork JVM 初始化失败 | `Error occurred during initialization of VM`、`Failed to allocate initial concurrent mark overflow mark stack`（G1） | 父 POM surefire `argLine` 增加 `-Xms32m -Xmx256m -XX:MaxMetaspaceSize=160m -XX:MaxDirectMemorySize=64m -XX:ReservedCodeCacheSize=64m -XX:+UseSerialGC` |
| Maven 自身 JVM 崩溃 | `hs_err`：`Native memory allocation (malloc) failed to allocate ... Chunk::new` | `scripts/env.ps1` 设置 `MAVEN_OPTS` 限堆（`-Xms64m -Xmx384m -XX:MaxMetaspaceSize=192m ... -XX:+UseSerialGC`） |
| admin 默认堆启动风险 | 同类内存不足风险（本机已用限堆参数启动成功） | 本地启动命令统一加 `-Xms64m -Xmx384m -XX:+UseSerialGC` |

> 这些参数只用于本机资源受限环境；内存充足的 CI/服务器可去掉限堆。相关说明已同步到计划 §3.2/§7.6。

## 7. 已知偏差与遗留

1. Kafka 主题**未创建**（按计划阶段 6 执行）；阶段 0 仅提供 `config/marketdata.properties` 占位与 `KafkaTopics` 命名规范类（`mftp.<module>.<name>`）。
2. 核心模块（matching/account/coordinator/shadow/gateway/marketdata）当前只有 `package-info` 占位，业务实现从阶段 1 开始。
3. 计划 §3.2 的 surefire `argLine` 已按本机实测同步更新（增加限堆参数）。
4. 用户级环境变量（JAVA_HOME/Path）与 `~/.m2/settings.xml` 已修改，回滚方式见 §2。
5. `.idea/` 为既有 IDE 目录，已加入 `.gitignore`，未提交。
6. 尚未配置 CI；计划在阶段 6/收尾处理。

## 8. 复现命令

```powershell
cd "C:\Users\ljf\Desktop\Matching Flash"
. .\scripts\env.ps1

# 全量构建
mvn -B -ntp clean verify

# Wrapper 验证
.\mvnw.cmd -v

# admin 启动 + 健康检查
java -Xms64m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:+UseSerialGC `
  -jar exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar
Invoke-RestMethod http://127.0.0.1:8081/actuator/health

# MySQL 检查
mysqlsh --sql --host=127.0.0.1 --port=3306 --user=admin --password=admin `
  --execute="SHOW TABLES FROM db_matching_flash;"
```

## 9. M0 验收结论

- [x] 父 POM + 12 模块骨架，`mvn clean verify` 全绿（含 enforcer 双规则）
- [x] Maven Wrapper 固定 3.9.11 并可用
- [x] MySQL 开发库/测试库就绪，admin 连接成功、Flyway V1 迁移成功、`/actuator/health` UP
- [x] SBE 代码生成链路可用；admin/monitor 可执行 jar、bootstrap 分发均可产出
- [x] 阶段 0 验证记录归档（本文件）

**下一步：阶段 1（撮合引擎）**——SBE 协议 v1 扩展、common 定点类型、OrderPool/OrderBook/OrderIndex、撮合算法、参考实现对拍与 JFR 基线。

## 10. v1.3 架构调整重新验证（2026-12-13 02:20）

按用户要求调整下单流程与模块划分：

- **新增 `exchange-order`（委托模块）**：委托接入与订单生成 → 冻结编排（Order→Account）→ 撮合引擎（原 `exchange-matching` 迁入，同进程）→ 结算调度（Order→Account）；委托与撮合在同一 JVM/进程。
- **删除 `exchange-matching`、`exchange-coordinator`**：模块总数 **12 → 11**；父 POM 的 `<modules>` 与 internal `dependencyManagement`、bootstrap 依赖、`AeronStreams`（v1.3 新 Stream ID 语义：1001 Gateway→Order、1002/1003 冻结、1004/1005 结算、1006 MarketData、1007 Gateway）同步更新。
- 新增 `config/order.properties` 占位；`exchange-order` 建立 `entrust/routing/freeze/matching/settlement/event` 包骨架。
- 计划文档同步升级为 **v1.3**（§0/§3/§4/§6/§7/§8/§9/附录），下单流程与模块交互见 §4.1/§4.4.4/§4.6。

| 验证项 | 结果 |
| --- | --- |
| 命令 | `. .\scripts\env.ps1 ; mvn -B -ntp clean verify` |
| 结果 | **BUILD SUCCESS**，**12 个 reactor 项目**（父 + 11 模块），约 **31.6 s** |
| 测试 | 4 个测试全部通过（common） |
| enforcer | 工具链 + 核心禁 Spring 规则通过（order 模块无 Spring） |
| 新模块 | `exchange-order` 编译 8 个 `package-info`，jar 产出成功 |
| bootstrap 分发 | `target/dist/lib` 共 **28** 个运行时 jar（原 29 个：减少 matching/coordinator 两个模块 jar，增加 order 一个 jar） |

> 结论：v1.3 委托模块架构的工程骨架已构建通过；后续阶段 1 在 `exchange-order` 内实现撮合引擎与委托状态机。
