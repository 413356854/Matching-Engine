-- =============================================================
-- V1__init.sql：外围数据表（MySQL 8.0.17 兼容，utf8mb4）
-- 说明：核心撮合/账户状态在内存 + WAL，不落 MySQL；MySQL 只承载用户、
--       配置、审计、对账结果等外围数据。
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

-- 3. 交易对配置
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

-- 4. 账户注册（账户状态在内存，MySQL 只保留注册与展示信息）
CREATE TABLE IF NOT EXISTS account_registry (
    account_id BIGINT NOT NULL COMMENT '外部账户 ID，与内存 AccountSlot 对应',
    user_id BIGINT DEFAULT NULL,
    status TINYINT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (account_id),
    KEY idx_account_registry_user (user_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '账户注册信息';

-- 5. 系统配置
CREATE TABLE IF NOT EXISTS system_config (
    config_key VARCHAR(128) NOT NULL,
    config_value VARCHAR(4096) NOT NULL,
    description VARCHAR(256) DEFAULT NULL,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (config_key)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '系统配置';

-- 6. 订单审计（由 Kafka 消费异步落库，order_id 唯一键保证至少一次幂等）
CREATE TABLE IF NOT EXISTS order_audit (
    order_id BIGINT NOT NULL,
    client_order_id VARCHAR(64) DEFAULT NULL,
    account_id BIGINT NOT NULL,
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
    UNIQUE KEY uk_order_audit_client (account_id, client_order_id),
    KEY idx_order_audit_account_time (account_id, created_at),
    KEY idx_order_audit_symbol_time (symbol, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '订单审计';

-- 7. 成交审计（trade_id 唯一键幂等）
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

-- 8. Shadow 对账记录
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

-- 9. 操作审计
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
