# Matching Flash 运维手册（Runbook）

> **WAL 全局 consumed 提交**：唯一提交证明是 `<walRoot>/consumed.commit`（WCCM 全量
> 全局快照），不再按 Slot 写 `*.consumed` 或 `consumed.latest`。启动会先按最后一条全局 commit
> 截断各 Slot WAL 的未提交尾部，再打开 writer；已提交前缀缺失/不一致会拒绝启动，不能用旧
> `.consumed` 手工回退时间线。首次升级会在停写状态下从旧 WAL/旧检查点建立一次基线，之后旧
> 文件不参与恢复。详见 [WAL consumed 进度设计](design-wal-consumed-progress.md)。
>
> **生产模式启动已接入重启回放**：Order/Account 进程先创建但不启动 Aeron 消费线程，
> 等待 admin 备份接口就绪后，由 `WalRestartStartup` 对全部 Slot 申请 WAL 重启、恢复备份/
> 创世状态并回放到 WAL committed progress（备份序列号与 committed progress 之间的批次从
> WAL 文件读取），清空入口旧队列、通知 WAL 完成并写回暂存的 Aeron 出站，
> 最后才启动正式消费。启动恢复请求超时由 `wal.restart-query-timeout-ms` 控制（默认 15000ms），
> admin 就绪等待沿用 `backup.admin-wait-ms`。详见设计文档第 4.2 节。

> 适用版本：1.0.0-SNAPSHOT（阶段 0~8 MVP）
> 环境基线：Windows 10、JDK 21.0.9、Maven 3.9.11、MySQL 8.0.17、Kafka 4.4.0（KRaft）、QuestDB 10.1.0

## 1. 端口与服务

| 服务 | 端口 | 启动方式 | 说明 |
| --- | --- | --- | --- |
| admin | 8081 | `scripts\start-admin.ps1` | REST（默认 JWT 登录鉴权：`POST /api/auth/login` 签发 Bearer Token，管理后台内置账号 `admin / admin`，交易页内置账号 `dev007 / Aa123456`）、管理后台 `/admin/`（实时监控）、`/admin/users/`（用户管理）、`/admin/user-accounts/`（用户账户，必选币种默认 USDT，userId 精准搜索，每条记录「充值」按钮记录为系统充值）、`/admin/history-orders/`（历史委托，QuestDB `order_history`）、`/admin/history-trades/`（撮合成交，QuestDB `mf_trade`）、`/admin/funds-flow/`（账户流水，QuestDB `mf_funds_flow`）、MySQL、Kafka 消费、Prometheus、充值 Aeron 客户端、账户余额 HTTP 查询（9103） |
| monitor | 8082 | `scripts\start-monitor.ps1` | Actuator/Prometheus |
| Kafka | 9092 | `scripts\start-kafka.ps1` | 本地 KRaft |
| MySQL | 3306 | 系统服务 | 库 `db_matching_flash`（admin/admin） |
| **历史库 QuestDB（本项目专用实例）** | 19000 HTTP / 18812 PG / 19009 ILP | `scripts\start-questdb.ps1` | 数据目录 `data/questdb`；`mf_*` 表；与机器上 9000/8812/9009 的既有实例隔离 |

## 2. 构建与环境

```powershell
cd "C:\Users\ljf\Desktop\Matching Flash"
. .\scripts\env.ps1
mvn -B -ntp clean verify
```

> 本机内存受限：必须使用 `scripts\env.ps1` 的 `MAVEN_OPTS` 与 surefire 限堆/C1-only 配置，否则 Maven/测试 JVM 可能因页面文件不足崩溃。
> 所有项目 JVM（服务、Admin/Monitor、压测脚本、Kafka/QuestDB 辅助脚本、Maven/surefire）统一使用 G1GC（`-XX:+UseG1GC`）；`start-service.ps1` 与批量压测的 GC 默认值均为 `g1`，详见 [README 的 JVM GC 参数](../README.md)。

## 3. 启动顺序（本地）

1. **MySQL**：确认 `localhost:3306` 可连接，`db_matching_flash` 存在（阶段 0 已创建）。
2. **Kafka**（历史事件与 Kafka 审计相关功能需要）：
   ```powershell
   .\scripts\start-kafka.ps1 -FormatIfNeeded   # 首次初始化 KRaft 存储（已格式化可去掉）
   .\scripts\kafka-init-topics.ps1
   .\scripts\kafka-init-topics.ps1 -ValidateOnly   # 仅校验命名/安装
   ```
3. **admin**：`.\scripts\start-admin.ps1`（**默认开启 JWT 登录鉴权**：`exchange.admin.security-enabled=true`，打开监控中心后点右上角「登录」，用 `sys_user` 账号密码登录，管理后台登录框默认填充内置账号 `admin / admin`；手动 java -jar 时必须加 `--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED` 等 Aeron/Agrona 参数，脚本已内置）。脚本在 Admin 就绪后会通过 [open-monitor-center.ps1](../scripts/open-monitor-center.ps1) 自动用默认浏览器打开监控中心 **http://localhost:8081/admin/**；无桌面/CI 场景传 `-SkipOpenMonitor`。左侧「实时监控」按下单流转顺序展示全部队列的定义大小 / 使用大小 / 占用比例，累计计数独立成一个列表；Aeron 传输队列以字节展示（数据来自 `GET /api/admin/queues`，每 5 秒自动刷新）。端到端冒烟和两个压测脚本启动 Admin/单体时自动传入 `-Dexchange.admin.security-enabled=false` 保持免登陆，就绪后也遵循打开监控中心规则。
4. **monitor**：`.\scripts\start-monitor.ps1`。
5. **历史库**（需要历史记录时）：
   ```powershell
   .\scripts\start-questdb.ps1     # 首次启动会生成 data/questdb/conf/server.conf
   .\scripts\questdb-init.ps1      # 幂等建表/视图（Order/Account 启动时不再自动执行）
   ```
   Order/Account 当前只把历史事件写入第 2 步创建的 `mftp.history.events`，不再在进程内直接写 QuestDB；Kafka 未启动时只做失败计数，不阻塞撮合。QuestDB 的 Kafka 消费落库尚未接入。
6. **远程 RPC 拆分模式**（可选）：
   ```powershell
   .\scripts\start-service.ps1 -Service wal -Build
   .\scripts\start-service.ps1 -Service account
   .\scripts\start-service.ps1 -Service marketdata
   .\scripts\start-service.ps1 -Service websocket
   .\scripts\start-service.ps1 -Service order
   .\scripts\start-service.ps1 -Service gateway
   # 或一键：.\scripts\start-cluster.ps1 -Build
   # 停止：.\scripts\stop-cluster.ps1
   ```
   WAL 服务内嵌 Aeron MediaDriver（使用 `data/aeron` 共享目录，配置在 `config/wal.properties`），
   同时消费四条 WAL 入口队列（Order Submit 3000 / Freeze-Ack 3001、Account Freeze 3100 / Settle 3101），先写 `data/wal/order|<account>/<slot>/*.bin`
   再按 slot(pairId)/slot(userId) 分发到 Slot 队列：
   Order Slot i 用 `1000+i`（应答 `1100+i`），Account Slot i 用 `2000+i`（应答 `2100+i`），
   默认 2 个 Order Slot + 2 个 Account Slot（见 `config/{wal,order,account,gateway}.properties`）。
   Slot 数与 stream 配置必须全部一致；见 [design-parallel-order-flow.md](design-parallel-order-flow.md)。
   WAL 启动时 `aeron.dir-delete-on-start=true`：上一次被强制 kill 的 driver 会残留 `data/aeron/cnc.dat`，Aeron 会误判「已有活跃 driver」；本地开发统一在启动时重建目录。
8. **Prometheus/Grafana**（可选）：用 `ops/prometheus.yml` 启动 Prometheus，导入 `ops/grafana-dashboard.json`；核心服务 `/metrics` 端口 9104（WAL）/9101（Gateway）/9102（Order）/9103（Account）/9107（MarketData）/9109（WebSocket）；行情消费观测 `GET http://127.0.0.1:9107/marketdata`（Order update 线程聚合发送的 `marketdata-tick-aeron` 1700 队列）与 `GET http://127.0.0.1:9107/marketdata/klines`（K 线聚合/刷新计数）；K 线查询 `GET http://127.0.0.1:9107/api/marketdata/klines?symbol=BTCUSDT&interval=1m&limit=100`、`GET /api/marketdata/klines/latest?symbol=BTCUSDT`，管理端 `GET/DELETE http://127.0.0.1:9107/api/admin/klines`；盘口推送端点 `ws://127.0.0.1:9108/ws/orderbook`（默认 200ms，观测 `GET http://127.0.0.1:9109/websocket`）；`/queues` 用 admin 聚合接口 `GET http://127.0.0.1:8081/api/admin/queues` 查询新队列排布记录数。
9. **进程级冒烟/kill 演练**：
   ```powershell
   # 默认 BTC-USDT（symbolId=1）：卖方 202、买方 101、价格 101、数量 10
   java -XX:+UseG1GC --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED -cp "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*" `
     com.exchange.bootstrap.tools.GatewaySmokeClientMain 127.0.0.1 9090
   # ETH-USDT（symbolId=2）：卖方 303、买方 101、价格 20、数量 5
   java -XX:+UseG1GC --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED -cp "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*" `
     com.exchange.bootstrap.tools.GatewaySmokeClientMain 127.0.0.1 9090 2 303 101 20 5
   ```
   参数顺序：`[host] [port] [symbolId] [seller] [buyer] [price] [qty]`；Gateway 不再生成系统 orderId（`ORDER_ACCEPTED.orderId` 固定为 0 占位），系统 orderId 由 WAL 消费线程随 WAL 序列自增分配并持久化，同步 `ORDER_ACCEPTED` 帧原样回传用户指定的 `clientOrderId`，真实 orderId 与 clientOrderId 由后续委托通知（`orderNotification`）一并下发。该客户端现在只校验 `ORDER_ACCEPTED`（请求已入队受理）且回传的 clientOrderId 与请求一致，不再等待/断言 Trade/OrderUpdate。可分别 kill/重启 Order/Gateway/Account 后再次执行，验证进程可继续服务。注意：Order/Account 的业务状态目前都在内存中，重启即重置；输入消息由 WAL 模块统一取号并写入队列消息 WAL（`data/wal`），`OrderService` 不再直接操作 WAL，按业务状态的自动重放尚未接入。
10. **端到端冒烟（admin 用户 + 充值 + 双交易对下单）**：
    ```powershell
    .\scripts\e2e-order-flow.ps1              # 拉起 wal(driver)/account/marketdata/order/gateway/admin -> 冒烟 -> 停止（盘口 WebSocket 走单体或 start-cluster/start-service -Service websocket）
    .\scripts\e2e-order-flow.ps1 -KeepRunning # 保留现场，便于继续手工调用 admin / 下单
    .\scripts\e2e-order-flow.ps1 -SkipStart   # 复用已经启动的集群与 admin
    ```
    输出包含 `ADMIN_USER` / `DEPOSIT` / `ORDER_FLOW` 行，最后以 `ADMIN_ORDER_FLOW_OK pairs=N` 结束；当前只验证请求受理入队，真实撮合/成交状态待订单状态回推链路接入后再校验。

### 3.1 清理旧业务数据

压测基线要求本地 Order/Account/WAL 状态为空时，先停止 WAL/Order/Shadow（`.\scripts\stop-cluster.ps1`，确认没有残留项目服务），再执行：

```powershell
.\scripts\clean-business-data.ps1 -WhatIf   # 预演：只列出将删除的目录
.\scripts\clean-business-data.ps1           # 删除 data\wal、data\order、data\shadow、data\aeron\publications
.\scripts\clean-business-data.ps1 -IncludeQuestDb  # 可选：连同本项目 data\questdb 一起清理（须先停 QuestDB）
```

- [clean-business-data.ps1](../scripts/clean-business-data.ps1) 只清理 `DataRoot`（默认工作区 `data`）下的固定业务目录（含 `data\aeron\publications`）；检测到项目 Java 进程（含压测单体）仍在运行、目标目录是 ReparsePoint、或路径试图越出 `DataRoot` 时拒绝执行。
- [loadtest-mainchain.ps1](../scripts/loadtest-mainchain.ps1) 和 [loadtest-batchtest.ps1](../scripts/loadtest-batchtest.ps1) 默认在启动服务前自动调用该脚本，使队列 WAL 序号、旧业务数据和 Shadow 派生状态从空白开始；清理失败则压测终止。显式 `-SkipCleanup` 可关闭；`-SkipStart` 复用运行中的实例时必须与 `-SkipCleanup` 同时指定，否则脚本直接拒绝，因为无法安全清理运行中实例的状态。
- 不清理 `logs`、`data\aeron` 下除 `publications` 外的其余文件、Admin MySQL、Kafka 存储；`data\aeron` 其余内容由 WAL 启动时的 `aeron.dir-delete-on-start=true` 重建。History 压测已关闭历史写入，默认不清 `data\questdb`，需要时使用 `-IncludeQuestDb`。

## 4. 健康检查

```powershell
# admin
curl.exe http://localhost:8081/actuator/health
curl.exe http://localhost:8081/actuator/prometheus

# monitor
curl.exe http://localhost:8082/actuator/health

# Kafka
& "$env:KAFKA_HOME\bin\windows\kafka-topics.bat" --bootstrap-server localhost:9092 --list

# 历史库（QuestDB）：HTTP 200 且能返回 JSON 即健康
curl.exe "http://localhost:19000/exec?query=select%201"
# 表清单/行数（需要已构建 exchange-bootstrap）
java -XX:+UseG1GC -cp "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*" `
    com.exchange.bootstrap.Bootstrap --service=history-query --counts
```

## 5. Admin API 示例

登录鉴权（JWT）：`exchange.admin.security-enabled` 默认 **true**。除 `POST /api/auth/login` 与 `/api/admin/health` 外，所有 `/api/**` 请求必须携带 `Authorization: Bearer <token>`；校验失败/过期返回 401。`POST /api/auth/login` 使用 `sys_user` 用户名 + 密码（BCrypt）登录并签发 HS256 JWT（默认有效期 120 分钟）。配置项：`exchange.admin.jwt.secret`（至少 32 字节，生产用环境变量 `EXCHANGE_ADMIN_JWT_SECRET` 覆盖）、`exchange.admin.jwt.expire-minutes`、`exchange.admin.jwt.issuer`。内置账号由 Flyway `V3__seed_admin_user.sql` / `V4__seed_login_accounts.sql` 写入：管理后台账号 `admin / admin`（V4 覆盖 V3 初始密码），交易页账号 `dev007 / Aa123456`；管理后台与交易页登录框分别默认填充这两组账号。首次登录后请修改密码。本地免登陆调试可设 `exchange.admin.security-enabled=false`。

```powershell
# 登录获取 JWT（管理后台内置账号 admin / admin；交易页内置账号 dev007 / Aa123456；首次登录后请修改密码）
$login = curl.exe -s -H "Content-Type: application/json" `
  -d '{"username":"admin","password":"admin"}' `
  http://localhost:8081/api/auth/login | ConvertFrom-Json
$token = $login.token
# 以下所有 /api/** 请求都需附加：-H "Authorization: Bearer $token"
curl.exe -H "Authorization: Bearer $token" http://localhost:8081/api/auth/me

# 创建用户（返回 userId；不再分配派生 accountId）
curl.exe -H "Authorization: Bearer $token" -H "Content-Type: application/json" `
  -d '{"username":"alice","password":"correct-horse","displayName":"Alice"}' `
  http://localhost:8081/api/admin/users

# 充值（accountId：0=BTC、1=USDT、2=ETH；Aeron RPC -> 账户服务；requestId 可选，用于幂等重试）
# 充值流水 account_deposit 记录 deposit_type=SYSTEM_RECHARGE（系统充值）
curl.exe -H "Content-Type: application/json" `
  -d '{"accountId":1,"amount":1000000,"requestId":"dep-001"}' `
  http://localhost:8081/api/admin/users/1/deposit

# 充值流水
curl.exe "http://localhost:8081/api/admin/users/1/deposits?page=0&size=20"

# 用户账户（用户表 + 必选币种余额；currencyId：0=BTC、1=USDT、2=ETH，页面默认 USDT）
# 账户服务（account，HTTP 9103）未启动时仍返回用户列表，balancesAvailable=false
curl.exe "http://localhost:8081/api/admin/user-accounts/currencies"
curl.exe "http://localhost:8081/api/admin/user-accounts?currencyId=1&page=0&size=20"
# 按 userId 精准匹配
curl.exe "http://localhost:8081/api/admin/user-accounts?currencyId=1&userId=101&page=0&size=20"

# 创建交易对（BTC/USDT、btc-usdt 会归一化为 BTC-USDT）
curl.exe -H "Content-Type: application/json" `
  -d '{"symbol":"ETH/USDT","baseAsset":"ETH","quoteAsset":"USDT","priceScale":2,"qtyScale":8,"tickSize":1,"lotSize":1}' `
  http://localhost:8081/api/admin/symbols

# 交易对列表（初始脚本已内置 id=1 BTC-USDT、id=2 ETH-USDT）
curl.exe "http://localhost:8081/api/admin/symbols?page=0&size=20"

# 查询审计（MySQL 历史）
curl.exe "http://localhost:8081/api/admin/orders?page=0&size=20"
curl.exe "http://localhost:8081/api/admin/trades?page=0&size=20"
curl.exe "http://localhost:8081/api/admin/shadow/status"

# 查询 Order 服务内存中的当前（非终态）委托：按交易对分页（需先启动 order 服务，否则 503）
curl.exe "http://localhost:8081/api/admin/orders/live?symbol=BTC-USDT&status=ACTIVE&page=0&size=20"
# 可选：按用户查询、全部交易对
curl.exe "http://localhost:8081/api/admin/orders/live?userId=101&page=0&size=20"

# 历史委托（QuestDB order_history，history 服务 HTTP 端口 9106）
# 前端用户查询本人历史委托：userId 必填
curl.exe "http://127.0.0.1:9106/api/history/orders/user?userId=101&symbol=BTC-USDT&status=FILLED,CANCELED&page=0&size=20"
# 后台查询历史委托：userId 可空（全部用户），支持 orderId / 时间范围（epoch 微秒或 ISO-8601）
curl.exe "http://127.0.0.1:9106/api/history/orders/admin?userId=101&orderId=42&from=<起始>&to=<结束>&page=0&size=20"

# 成交记录（QuestDB mf_trade，history 服务 HTTP 端口 9106）
# 前端用户查询本人成交记录：userId 必填（按吃单/挂单方归属，返回 role/userSide/userOrderId）
curl.exe "http://127.0.0.1:9106/api/history/trades/user?userId=101&symbol=BTC-USDT&page=0&size=20"
# 后台查询成交记录：userId 可空，支持 orderId / tradeId / 交易对 / 时间范围
curl.exe "http://127.0.0.1:9106/api/history/trades/admin?userId=101&orderId=700003&from=<起始>&page=0&size=20"

# 账户资金流水（QuestDB mf_funds_flow，history 服务 HTTP 端口 9106）
# 前端用户查询本人账户流水：userId 必填，支持 account / op / orderId / tradeId / 时间范围
curl.exe "http://127.0.0.1:9106/api/history/funds-flow/user?userId=101&account=USDT&op=FREEZE,SETTLE&page=0&size=20"
# 后台查询账户流水：userId 可空（全部用户），支持 account / op / orderId / tradeId / 时间范围
curl.exe "http://127.0.0.1:9106/api/history/funds-flow/admin?account=BTC&op=SETTLE&from=<起始>&page=0&size=20"

# 管理后台页面同款接口（admin 8081，需 Bearer JWT；admin 转发 history 服务 9106 后台查询接口）
curl.exe -H "Authorization: Bearer <JWT>" "http://localhost:8081/api/admin/history/orders?userId=101&page=0&size=20"
curl.exe -H "Authorization: Bearer <JWT>" "http://localhost:8081/api/admin/history/trades?symbol=BTC-USDT&page=0&size=20"
curl.exe -H "Authorization: Bearer <JWT>" "http://localhost:8081/api/admin/history/funds-flow?account=USDT&op=SETTLE&page=0&size=20"
```

充值错误语义：账户服务不可达/通道关闭 → **503**（`{"status":503,...}`，可重试）；非法币种账户或金额非法 → **400**；同一 `requestId` 重复提交返回首次结果，不重复入金。

当前委托实时查询错误语义：Order 服务未启动或查询超时 → **503**；未知交易对/非法状态/非法分页参数 → **400**。前端用户通过 Gateway TCP+SBE 的 `OrderListQuery`（frame type 8）/ `OrderListResponse`（frame type 9）查询本人当前委托，请求含 `userId`、`symbolId`、`statusMask`、`startOffset`、`pageSize`（1..200）。

历史委托查询错误语义：参数非法/未知状态/非法分页/from>to → **400**；非 GET → **405**；QuestDB 不可用 → **503**；成功返回 `{items, page, size, total}`。`user` 接口 `userId` 必填且必须由调用方传入已鉴权用户 ID（history 服务自身不做登录/令牌校验，默认只监听 127.0.0.1），`admin` 接口 `userId` 可空查全部用户；`from`/`to` 按委托创建时间过滤（闭区间）。详见 [design-history-questdb.md §5.1](design-history-questdb.md)。

成交记录查询错误语义与历史委托一致；`trades/user` 的 `userId` 必填，按吃单/挂单方归属（通过 `order_history` 关联用户），返回项带 `role`（TAKER/MAKER）、`userSide`、`userOrderId`；后台查全部成交时这三项为 `null`。用户在某笔成交中的委托进入终态（写入 `order_history`）后，该成交才会出现在该用户的成交列表中；详见 [design-history-questdb.md §5.2](design-history-questdb.md)。

管理后台接口 `GET /api/admin/history/{orders,trades,funds-flow}` 参数与 history 服务对应 `admin` 接口一致，history 返回 400 时透传为 400；history 服务不可达/超时或 QuestDB 不可用返回 **503**（`reason=HISTORY_QUERY_UNAVAILABLE`）。

账户资金流水查询错误语义与历史委托一致；`funds-flow/user` 的 `userId` 必填，`funds-flow/admin` 的 `userId` 可空（全部用户）；支持 `account`（BTC/USDT/ETH，大小写不敏感）、`op`（DEPOSIT/FREEZE/RELEASE/SETTLE，逗号分隔或 `ALL`）、`orderId`、`tradeId`、`from`/`to`（按 `occurred_at` 闭区间过滤）与分页；返回 `{items:[{eventId,userId,account,op,orderId,tradeId,amount,availableAfter,frozenAfter,occurredAtMicros}],page,size,total}`，详见 [design-history-questdb.md §5.3](design-history-questdb.md)。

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
- **WAL 模块（`--service=wal`）最新 WAL 重启规则**：各 Slot 的 `MessageWalWriter` 启动时只
  重新加载最后一份 `*-wal-<from>-<to>.bin`，从文件名 `from` 起按批次 sequence 严格 `+1`
  校验。发现断号时先把原文件完整复制并 force 为同目录 `<原文件名>.bak`，再将原文件截断到
  第一个断号帧之前（该帧及其后所有消息删除）；修正文件的主序列号取最后保留批次，无保留
  批次为 `from-1`，没有 WAL 文件为 0。小于期望序列号的重复批次须与已加载前缀或 WAL 目录
  同号原始批次的 sequence/slotSource/typeSource/recordCount/每条 payload 字节完全一致才
  忽略；找不到同号内容或内容不一致会抛 `WalCorruptionException`，文件不改动并拒绝启动。
  残留未完整尾部帧仍只截断、不生成 `.bak`；最后文件中间 CRC/格式损坏仍 fail-fast。
  `.bak` 是原文件审计/恢复副本，定位断号时先看启动日志中的 `message WAL sequence gap
  repaired` 与 backup 路径；不要手工把 `.bak` 改回 `.bin` 后直接重启，否则同一断号会再次
  触发修正。
- **consumed 重启恢复**：writer 修正并得到主序列号后，`WalService.start` 用
  `WalConsumedFiles.loadProgress` 合并所有 `*.consumed` 与 `consumed.latest`，逐通道核对
  普通批次检查点在当前 WAL 中是否有同 sequence/type 的批次；超前、不匹配或来自已删除尾部
  的检查点回退为完整 WAL 扫描（settle ack 通道保留）。之后扫描检查点后的尾部并始终重放
  最后一份 WAL 文件，严格校验连续性；同号同内容重复忽略，同号不同内容拒绝。
  writer 主序列号与 consumed 普通通道只应落到修正后的有效前缀，重启后不要手工把 consumed
  文件改回更大值；`consumed.latest` 会在周期性/优雅关闭时按恢复后的实时变量覆盖写。
- 启动日志出现 `tailTruncated`/`WalCorruptionException`：
  - **尾部不完整记录**：`WalReader` 识别后自动截断到最后一条完整记录，继续恢复。
  - **中间损坏 / 非最后段损坏**：拒绝启动并打印 segment/position/reason；从备份恢复 WAL + Snapshot，不得跳过。
- 恢复流程：加载 Snapshot → 重放 `sequence > snapshotSequence` → READY。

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

### 7.6 历史事件 Kafka 出口不可用
- 现象：服务日志持续 `history kafka ... failed`；`HistoryStats.failed/dropped` 增长；撮合/结算不受影响。
- 处理：
  1. 确认 Kafka 与 `history.kafka.bootstrap-servers`、`history.kafka.topic` 配置；
  2. 启动 Kafka 并执行 `.\scripts\kafka-init-topics.ps1` 创建 `mftp.history.events`；
  3. 恢复后不必重启业务进程，Kafka producer 会自动重连；
  4. QuestDB 的 Kafka 消费落库尚未接入；停机期间的缺口属于“允许缺口”，后续再按 WAL/消费端补齐。
- 若只是 QuestDB 未启动：Order/Account 仍可写 Kafka，不受影响；启动 QuestDB 并执行 `.\scripts\questdb-init.ps1` 即可。

### 7.7 充值失败（HTTP 503 / 400）
- **503 账户服务不可用**：
  1. `Get-NetTCPConnection -LocalPort 9103 -State Listen` 确认 account 服务；
  2. 确认 `wal` 服务在跑（`data/aeron/cnc.dat` 存在且心跳新鲜），wal 重启会重建该目录；
  3. 确认 admin 的 `exchange.admin.account-rpc.aeron-dir/channel/slot-count/wal-stream/response-stream-base` 与 `config/wal.properties`、`config/account.properties` 一致（默认 `./data/aeron`、`aeron:ipc`、2、3101、2100；充值走 Account Settle WAL）。
- **400 未注册币种账户**：`accountId` 不在 `market.accounts`（`config/market.properties`，0=BTC、1=USDT、2=ETH）范围内；追加后重启 account/order。
- 充值流水状态：`account_deposit.status` = `PENDING`（已下单未回执）/`APPLIED`/`FAILED`，`failure_reason` 记录原因。
- WAL/driver 重启后 admin 的 Aeron 客户端会失效；充值失败会自动丢弃旧连接，下一次充值重连（仍失败则重启 admin）。充值超时的请求结果不确定（账户服务可能已入金），重试请使用新的 `requestId` 并先核对 `account_deposit`。

### 7.8 WAL（Aeron driver）启动报 "Active media driver detected"
- 原因：上一次 driver 被强制 kill，`data/aeron/cnc.dat` 心跳仍在有效期，Aeron 误判为活跃实例。
- 处理：确认没有残留的 `Bootstrap --service=wal` 进程后重新启动（`WalMain` 已设置 `aeron.dir-delete-on-start=true`，会重建目录）；必要时先停止所有服务与 wal 再启动。

## 8. 备份与恢复

- **MySQL**：每日 `mysqldump db_matching_flash`；恢复前停止 admin 写入。
- **WAL/Snapshot**：按 shard 目录整体备份（order/account）；恢复时保证 Snapshot 与 WAL 同源、sequence 连续。
- **历史库 QuestDB**：停实例后整体复制 `data/questdb`（含 `db/` 分区目录）；或按表导出（`COPY mf_trade TO '/path.csv'`）。历史库可由 WAL 重放重建，优先级低于 WAL/Snapshot。
- **配置**：`config/*.properties`、`application.yml`、脚本与 Grafana/Prometheus 资产纳入版本管理。
- **Order/Account 备份模式回放**：`config/order.properties` / `config/account.properties`
  支持 `service.mode=production|backup`（也可用 `-Dservice.mode=backup` 或启动参数
  `--mode=backup` 覆盖）。备份模式下 Order/Account **不连接 Aeron、不消费也不产出任何 Aeron
  消息**，也不直接连接数据库：备份表 `exchange_backup_record` 保存的是**内存记录的备份文件
  路径**（明文 JSON，不做 encode），内存记录集由备份线程写在本地备份目录
  `backup.dir`（默认 `./data/backup`）：
  1. 备份线程（各 Slot 备份模式回放线程）按 WAL 文件把内存记录集写成明文 JSON：
     `<backup.dir>/order/<slot>/order-<slot>-backup-<walSequence>.json`（`orders` 委托记录集 +
     `books` 各交易对 matching 订单簿记录集）；
     `<backup.dir>/account/<slot>/account-<slot>-backup-<walSequence>.json`（`accounts` 余额
     记录集 + 持久化资金流水序号 `eventSequence`：低 48 位序号、高 16 位为 Account Slot，
     `eventId = slot<<48 | eventSequence`，与 `MatchingEngine.tradeSequence` 同理随账户状态
     备份/快照持久化并在恢复后继续递增；备份/回放模式资金流水出口为 NOOP 时序号也按成功
     命令推进，旧备份 JSON 缺少 `eventSequence` 时保留当前引擎内存序号）；
     JSON 内同时带 module/slot/walFile/walFileIndex/walSequence 元数据；
  2. 启动先通过 admin 内部接口 `GET /internal/backup/latest` 查询备份表 `exchange_backup_record`
     最新记录（Flyway `docs/mysql/V5__exchange_backup_record.sql`，字段为备份文件路径
     `backup_path` + 备份覆盖到的 WAL 位点 `wal_file`/`wal_file_index`/`wal_sequence`）；
  3. 无记录从 WAL 文件索引 0 开始；有记录读取最新记录 `backup_path` 指向的明文 JSON 文件恢复
     历史内存记录，再从备份 WAL 位点继续加载后续 WAL 文件；
  4. 加载 WAL 文件前查询 `wal.dir`（默认 `./data/wal`，可用 `backup.wal-dir` 指定）文件列表：
     待加载文件若不是当前最新文件才整文件加载；若仍是最新文件则休眠等待其滚动为非最新文件；
  5. Order/Account WAL 文件按 `WalBatchRecord` 批次帧保存（`EVENT_BATCH=2`，payload 为
     `MWBR` v2：`sequence/recordCount/records/typeSource/slotSource`）。**序列号按批次记录分配**
     （一个批次一个 `sequence`，批内业务消息不再逐条编号）；默认每个 WAL 文件 1000 个批次
     记录（文件名如 `order-0-wal-1-1000.bin`，配置 `wal.batch-records-per-file=1000`）。
     `MessageWalReader` 先校验外层 CRC 与批次元信息，再把批次展开为共享该批次 `sequence` 的
     逐条记录视图（`batches()` 保留批次的 `sequence`）。
     整文件 decode 阶段严格按**批次 sequence** +1 检查：重复批次与已加载批次内容（位点 +
     typeSource + slotSource + recordCount + 各 payload，本轮已加载批次或 WAL 目录中该序列号的
     原始批次）一致则整批放行跳过，不一致抛“双重序列号异常”，断号抛“序列号断号异常”。
     旧单条帧（`EVENT_MESSAGE=1`）只读兼容为 `LEGACY_MESSAGE` 单记录批次，新写入始终为批次帧；
     备份位点 `walSequence` 为最后应用的批次 sequence（备份文件位点不再落在批次内部）。
     详见 `docs/design-wal-batch-record.md`；
     WAL 模块另有 `wal-consumed-tracker` 专用 Disruptor 维护 `(slotSource,msgType)→sequence`
     实时进度，并在 sequence 整除每文件批次数（默认 1000）时写同名 `*.consumed` 检查点
     （如 `order/0/order-0-wal-1-1000.consumed`）。它只用于重启时减少历史 WAL 历遍；
     `WalService.start` 会先合并检查点，校验其在当前 WAL 的 sequence/type 后只扫 WAL 尾部
     并重放最后 WAL 文件补齐；缺失/损坏/超前/属于已删除尾部的检查点回退为完整扫描。
     Order update 线程还会在 update 批次完成后，把实际出现的
     `CANCEL`/`FREEZE_ACK` 及该批 sequence 通过 `order.settle-ack-stream`（默认 3102）发给
     WAL 的 `wal-settle-ack-consumer`；它只更新 consumed 的 `ORDER_CANCEL`/`ORDER_FREEZE_ACK`
     通道，不写 WAL、不路由下游。该通道没有主 WAL 文件，故由 tracker 每秒向同一 Disruptor
     发快照事件并原子覆盖写固定名 `<wal.dir>/consumed.latest`（关闭时补写一次；重启时与
     numbered 检查点按通道取最大合并）。详见 `docs/design-wal-consumed-progress.md`；
  6. 通过检查的记录 for 循环执行真实 Order/Account 内存逻辑；整文件执行完后备份线程把当前
     内存记录集原子写入备份目录 `xxx.json`，并调度 admin `POST /internal/backup/records`
     保存备份记录（提交备份文件路径与 WAL 位点）。
  备份模式地址/超时配置：`backup.admin-url`（默认 `http://127.0.0.1:8081`）、
  `backup.admin-timeout-ms`、`backup.admin-wait-ms`；`backup.dir` 为内存备份 JSON 目录。
  回放期间所有结果、冻结/充值回执、历史与资金流水出口均为 NOOP。备份机
  `account.demo-seed` 需与生产一致（演示种子充值不写 WAL）。备份表以
  `(module, slot, wal_sequence)` 唯一，同序列号同备份路径/位点幂等、不同内容报错。
  备份目录中的 JSON 文件需与备份表一并纳入备份/恢复范围，恢复机器必须能按 `backup_path`
  读取到对应文件。

## 9. 可观测性

- Prometheus：`ops/prometheus.yml` 抓取 admin/monitor actuator，以及核心服务 `/metrics`（wal 9104 / gateway 9101 / order 9102 / account 9103）；告警规则 `ops/alerts.yml`。
- Grafana：`ops/grafana-dashboard.json`（撮合延迟、Shadow lag、WAL fsync、Gateway 请求/拒绝）。
- 核心指标：`com.exchange.common.metrics.CoreMetrics` 暴露 gateway/order/account/shadow 计数与 lag；bootstrap 服务在 `metrics.port` 启 HTTP `/metrics`，并注册 JMX MBean `com.exchange.metrics:type=CoreMetrics`；`ops/jmx-exporter.yml` 为 Prometheus JMX Exporter 样例配置。JVM agent 与延迟直方图为后续增强。
- WAL 重启控制（原 consumed 查询）：`GET http://127.0.0.1:9104/wal/restart/apply?model=orderSlot&slot=0`（`/wal/consumed` 为旧别名）会暂停 WAL 上游消费、等待 tracker 异步队列收口及 WAL committed progress 覆盖的批次写入并提交 WAL 文件，然后返回 applied、distributed 与 `walCommittedSeq`（WAL 已提交进度）快照。每个 Account Slot 独立上报 applied（FARC v2 回传）：order insert/update 查询时跨 Account Slot 取最大值，account 取该槽自己的 applied；applied 与 distributed 都保存在全局 `<walDir>/consumed.commit`（WCCM 全量快照），`walCommittedSeq` 来自 WAL 消费进度（Order 为 insert/update 已提交通道最大值，Account 为 ACCOUNT 通道）。consumed/distributed 更新只发布到 tracker Disruptor 即返回，不等待写盘，tracker 线程批量 force；WAL 进程重启从该记录恢复，不随内存归零。模块重启完成后再调用 `GET http://127.0.0.1:9104/wal/restart/complete?model=orderSlot&slot=0` 开放消费；Account Slot 用 `model=accountSlot`。`AeronWalRestartControl` 封装 Aeron 申请 `1510/1511`、完成 `1512/1513`；`upstreamMessagesRunning` 默认 false，WAL 初始化后 true，存在未完成重启待办时保持 false。`WalRestartReplayer` 按 `min(applied,distributed,walCommittedSeq)` 选备份，并从备份位点回放到 `walCommittedSeq`（备份序列号与 committed progress 之间的批次全部从 WAL 文件读取），超过对应 applied 的产出先在本地集合缓存，清空队列/完成通知后再逐条写 Aeron；写失败保留剩余条目可重试。详见 `docs/design-wal-consumed-progress.md` 第 4.2 节。
- JFR：需在目标 JDK 上用 `-XX:StartFlightRecording` 启动核心进程（本机内存受限，未纳入默认脚本）。

## 10. 已知限制（MVP）

1. 远程 Aeron RPC 三服务拆分已实现并通过共享 driver 的自动化链路测试；多 JVM 独立进程的 kill/重启演练仍待运维环境执行。
2. Kafka/MySQL 真实联调已在本机验证（Trade/OrderUpdate → admin 消费组 → MySQL，重复消息不重复入库）；核心 metrics 已暴露 `/metrics`；Admin 写操作审计与 JVM/JMX Exporter 仍待增强。
3. 下单仅限价单；改单未实现；无手续费/自成交控制。
4. 本机资源受限，生产性能基线需在 Linux/NVMe 目标硬件上用 JFR + 压测客户端复测。
5. 历史库：本期不做 WAL 自动补数、未设 TTL（`ALTER TABLE ... SET TTL n DAYS` 可按合规启用）、`HistoryStats` 尚未暴露到 `/metrics`。
6. 充值：余额只存在于账户服务内存（+ QuestDB 资金流水），MySQL `account_deposit` 仅作请求审计；账户服务重启后余额回到演示种子，需重新充值。生产需接入持久化账本/WAL 恢复。
7. 新增交易对需“配置（`market.properties`）+ 重启服务 + admin 建同 id 交易对”三步；尚无在线热加载。
8. admin 默认开启 JWT 登录鉴权；生产部署前必须替换 `exchange.admin.jwt.secret`（`EXCHANGE_ADMIN_JWT_SECRET`）和内置 `admin` 密码。JWT 目前只保护 admin 提供的 `/api/**`，account/history/marketdata 服务与 Gateway TCP/WebSocket 尚未校验 JWT，对公网暴露前需补齐全链路鉴权与网络隔离。
