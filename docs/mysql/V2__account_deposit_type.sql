-- 充值流水增加充值类型列：管理后台为用户入金时记录为「系统充值」。
-- SYSTEM_RECHARGE = 系统充值（管理后台「用户账户」页面发起）。
ALTER TABLE account_deposit
    ADD COLUMN deposit_type VARCHAR(32) NOT NULL DEFAULT 'SYSTEM_RECHARGE'
        COMMENT '充值类型：SYSTEM_RECHARGE=系统充值'
        AFTER account_id;
