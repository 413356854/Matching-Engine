-- =============================================================
-- 初始化脚本：外围数据表 + 内置币种/交易对（MySQL 8.0.17 兼容，utf8mb4）
-- 说明：
--   1) 核心撮合/账户状态在内存 + WAL，不落 MySQL；MySQL 只承载用户、
--      配置、审计、对账结果等外围数据。
--   2) 币种/交易对 ID 约定（必须与 config/market.properties、
--      config/history.properties 对齐）：
--        exchange_currency.id = 币种账户 accountId = market.accounts 列表下标（0 起）
--        exchange_symbol.id   = symbolId = market.symbols 列表下标 + 1（1 起）
--   3) 本文件为当前最新表结构的初始版本，后续变更请新增 Flyway 迁移（V2、V3…）。
-- =============================================================

-- 1. 后台用户
CREATE TABLE IF NOT EXISTS sys_user (
    id BIGINT NOT NULL AUTO_INCREMENT,
    username VARCHAR(64) NOT NULL COMMENT '登录名',
    password_hash VARCHAR(100) NOT NULL COMMENT 'BCrypt 哈希',
    display_name VARCHAR(128) DEFAULT NULL,
    status TINYINT NOT NULL DEFAULT 1 COMMENT '1=ACTIVE 0=DISABLED',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_sys_user_username (username)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '管理员用户';

-- 2. API Key（只存哈希，不存明文）
CREATE TABLE IF NOT EXISTS api_key (
    id BIGINT NOT NULL AUTO_INCREMENT,
    user_id BIGINT NOT NULL,
    key_prefix VARCHAR(16) NOT NULL COMMENT '用于展示的前缀',
    key_hash VARCHAR(128) NOT NULL COMMENT 'SHA-256(或加盐)哈希',
    label VARCHAR(64) DEFAULT NULL,
    permissions VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '逗号分隔的权限点',
    status TINYINT NOT NULL DEFAULT 1,
    expires_at DATETIME(6) DEFAULT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_api_key_prefix (key_prefix),
    KEY idx_api_key_user (user_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = 'API Key';

-- 3. 币种配置（币种账户）
--    id 即币种账户 accountId（0 起），与 market.accounts 下标、history.accounts 对齐：
--    （0=BTC、1=USDT、2=ETH）；Account/Order/Deposit 均以该 accountId 记账。
--    raw_scale 为账本最小单位精度：1 币种 = 10^raw_scale 最小单位；
--    与交易对派生口径一致（基础币 = qty_scale，计价币 = price_scale + qty_scale，
--    如 USDT = 2 + 8 = 10），调整交易对精度时需同步本表。
--    scale 为前端展示小数上限，必须 <= raw_scale。
CREATE TABLE IF NOT EXISTS exchange_currency (
    id INT NOT NULL COMMENT '币种账户 ID（accountId），与 market.accounts 下标对齐：0=BTC、1=USDT、2=ETH',
    code VARCHAR(16) NOT NULL COMMENT '币种代码，如 BTC/USDT/ETH',
    name VARCHAR(64) NOT NULL COMMENT '展示名称，如 比特币/泰达币/以太坊',
    scale INT NOT NULL DEFAULT 8 COMMENT '展示小数上限（<= raw_scale）',
    raw_scale INT NOT NULL DEFAULT 8 COMMENT '账本原始精度：1 币种 = 10^raw_scale 最小单位',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '1=ENABLED 0=DISABLED',
    sort_order INT NOT NULL DEFAULT 0 COMMENT '展示排序（升序）',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_exchange_currency_code (code)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '币种配置';

-- 4. 交易对配置
CREATE TABLE IF NOT EXISTS exchange_symbol (
    id BIGINT NOT NULL AUTO_INCREMENT,
    symbol VARCHAR(32) NOT NULL COMMENT '如 BTC-USDT',
    base_asset VARCHAR(16) NOT NULL,
    quote_asset VARCHAR(16) NOT NULL,
    price_scale INT NOT NULL DEFAULT 2 COMMENT '价格小数位',
    qty_scale INT NOT NULL DEFAULT 8 COMMENT '数量小数位',
    tick_size BIGINT NOT NULL DEFAULT 1 COMMENT '最小价格变动（tick 的整数倍）',
    lot_size BIGINT NOT NULL DEFAULT 1 COMMENT '最小数量变动',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '1=TRADING 0=HALTED',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_exchange_symbol (symbol)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '交易对配置';

-- 5. 充值流水（admin 发起；request_id 唯一键保证重试幂等，status: PENDING/APPLIED/FAILED）
CREATE TABLE IF NOT EXISTS account_deposit (
    deposit_id BIGINT NOT NULL AUTO_INCREMENT,
    request_id VARCHAR(64) NOT NULL COMMENT '幂等键（客户端可传，缺省 UUID）',
    user_id BIGINT NOT NULL,
    account_id INT DEFAULT NULL COMMENT '币种账户 ID（0=BTC、1=USDT、2=ETH）',
    amount BIGINT NOT NULL COMMENT '充值金额（最小单位整数）',
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING/APPLIED/FAILED',
    available_after BIGINT DEFAULT NULL COMMENT '充值后该资产可用余额',
    failure_reason VARCHAR(128) DEFAULT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (deposit_id),
    UNIQUE KEY uk_account_deposit_request (request_id),
    KEY idx_account_deposit_user_time (user_id, created_at),
    KEY idx_account_deposit_account_time (account_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '充值流水';

-- 6. 系统配置
CREATE TABLE IF NOT EXISTS system_config (
    config_key VARCHAR(128) NOT NULL,
    config_value VARCHAR(4096) NOT NULL,
    description VARCHAR(256) DEFAULT NULL,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (config_key)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '系统配置';

-- 7. 订单审计（由 Kafka 消费异步落库，order_id 唯一键保证至少一次幂等）
--    订单归属用户 userId（sys_user.id）
CREATE TABLE IF NOT EXISTS order_audit (
    order_id BIGINT NOT NULL,
    client_order_id VARCHAR(64) DEFAULT NULL,
    user_id BIGINT NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    side TINYINT NOT NULL COMMENT '0=BUY 1=SELL',
    price BIGINT NOT NULL COMMENT '最小单位',
    quantity BIGINT NOT NULL,
    filled_quantity BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL,
    reject_reason VARCHAR(128) DEFAULT NULL,
    created_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_order_audit_client (user_id, client_order_id),
    KEY idx_order_audit_user_time (user_id, created_at),
    KEY idx_order_audit_symbol_time (symbol, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '订单审计';

-- 8. 成交审计（trade_id 唯一键幂等）
CREATE TABLE IF NOT EXISTS trade_audit (
    trade_id BIGINT NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    price BIGINT NOT NULL,
    quantity BIGINT NOT NULL,
    taker_order_id BIGINT NOT NULL,
    maker_order_id BIGINT NOT NULL,
    taker_side TINYINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (trade_id),
    KEY idx_trade_audit_symbol_time (symbol, created_at),
    KEY idx_trade_audit_taker (taker_order_id),
    KEY idx_trade_audit_maker (maker_order_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '成交审计';

-- 9. Shadow 对账记录
CREATE TABLE IF NOT EXISTS shadow_reconciliation (
    id BIGINT NOT NULL AUTO_INCREMENT,
    shard_type VARCHAR(16) NOT NULL COMMENT 'MATCHING/ACCOUNT',
    shard_id VARCHAR(64) NOT NULL COMMENT 'symbol 或 slot',
    sequence BIGINT NOT NULL COMMENT '对账的 sequence',
    primary_hash CHAR(64) NOT NULL,
    shadow_hash CHAR(64) NOT NULL,
    matched TINYINT NOT NULL COMMENT '1=一致 0=不一致',
    lag_ms INT DEFAULT NULL COMMENT 'Shadow 落后毫秒数',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_shadow_recon (shard_type, shard_id, sequence),
    KEY idx_shadow_recon_time (created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = 'Shadow 对账';

-- 10. 操作审计
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT NOT NULL AUTO_INCREMENT,
    actor VARCHAR(64) NOT NULL,
    action VARCHAR(64) NOT NULL,
    target VARCHAR(128) DEFAULT NULL,
    detail JSON DEFAULT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    KEY idx_audit_log_actor_time (actor, created_at),
    KEY idx_audit_log_action_time (action, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '操作审计';

-- =============================================================
-- 内置记录
-- =============================================================

-- 内置币种：显式 id 必须与 config/market.properties 的 market.accounts 顺序一致
INSERT IGNORE INTO exchange_currency
    (id, code, name, scale, raw_scale, status, sort_order)
VALUES
    (0, 'BTC',  '比特币', 8, 8,  1, 1),
    (1, 'USDT', '泰达币', 2, 10, 1, 2),
    (2, 'ETH',  '以太坊', 8, 8,  1, 3);

-- 内置交易对：显式 id 必须与 config/market.properties 的 market.symbols 顺序一致
-- （symbolId = market.symbols 列表下标 + 1：1=BTC-USDT，2=ETH-USDT）
INSERT IGNORE INTO exchange_symbol
    (id, symbol, base_asset, quote_asset, price_scale, qty_scale, tick_size, lot_size, status)
VALUES
    (1, 'BTC-USDT', 'BTC', 'USDT', 2, 8, 1, 1, 1),
    (2, 'ETH-USDT', 'ETH', 'USDT', 2, 8, 1, 1, 1);
