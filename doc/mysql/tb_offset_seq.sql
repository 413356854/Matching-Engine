-- =====================================================================
-- offset-seq 消费水位表 tb_offset_seq
-- 库：db_exchange（MySQL 8.0.17，utf8mb4 / utf8mb4_0900_ai_ci）
-- 说明：
--   1. admin 模块消费 me.order.offset-seq-batch / me.account.offset-seq-batch，
--      每个 poll 批次只取最后一条记录，按 module 覆盖写一行；
--   2. op_seq 是归档时模块当前的操作序列号水位（orderSeq / accountSeq），
--      kafka_offset 是这条 offset-seq 记录自身的 Kafka offset；
--   3. *_seq 列覆盖 AccountSeqWatermarks / OrderSeqWatermarks 的全部 seq 字段，
--      归档时读取对应模块的当前水位；不适用的列写 0：
--        account 行：flow_id / recv_deposit_seq / send_deposit_result_seq /
--                     recv_freeze_seq / send_freeze_ack_seq / recv_settle_seq /
--                     send_settle_ack_seq
--        order 行：  send_freeze_seq / recv_freeze_ack_seq / send_settle_seq /
--                     recv_settle_ack_seq
--   4. 脚本幂等，可重复执行；字段变更后本地重建需先 DROP TABLE 再执行本脚本。
-- =====================================================================

CREATE TABLE IF NOT EXISTS `tb_offset_seq` (
    `id`                      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    `module`                  VARCHAR(16)     NOT NULL COMMENT '模块：order / account',
    `topic`                   VARCHAR(128)    NOT NULL COMMENT 'offset-seq topic',
    `partition_no`            INT             NOT NULL COMMENT '最后一条记录的 Kafka 分区',
    `kafka_offset`            BIGINT          NOT NULL COMMENT '最后一条记录的 Kafka offset',
    `op_seq`                  BIGINT          NOT NULL COMMENT '归档时模块当前操作序列号水位（orderSeq / accountSeq）',
    `flow_id`                 BIGINT          NOT NULL DEFAULT 0 COMMENT '账户资金流水序号水位（order 写 0）',
    `recv_deposit_seq`        BIGINT          NOT NULL DEFAULT 0 COMMENT '账户接收系统充提序号水位（order 写 0）',
    `send_deposit_result_seq` BIGINT          NOT NULL DEFAULT 0 COMMENT '账户发送系统充提结果序号水位（order 写 0）',
    `recv_freeze_seq`         BIGINT          NOT NULL DEFAULT 0 COMMENT '账户接收委托冻结序号水位（order 写 0）',
    `send_freeze_ack_seq`     BIGINT          NOT NULL DEFAULT 0 COMMENT '账户发送委托冻结回执序号水位（order 写 0）',
    `recv_settle_seq`         BIGINT          NOT NULL DEFAULT 0 COMMENT '账户接收委托清算序号水位（order 写 0）',
    `send_settle_ack_seq`     BIGINT          NOT NULL DEFAULT 0 COMMENT '账户发送委托清算回执序号水位（order 写 0）',
    `send_freeze_seq`         BIGINT          NOT NULL DEFAULT 0 COMMENT '委托发送冻结命令序号水位（account 写 0）',
    `recv_freeze_ack_seq`     BIGINT          NOT NULL DEFAULT 0 COMMENT '委托接收冻结回执序号水位（account 写 0）',
    `send_settle_seq`         BIGINT          NOT NULL DEFAULT 0 COMMENT '委托发送清算命令序号水位（account 写 0）',
    `recv_settle_ack_seq`     BIGINT          NOT NULL DEFAULT 0 COMMENT '委托接收清算回执序号水位（account 写 0）',
    `entry_count`             INT UNSIGNED    NOT NULL DEFAULT 0 COMMENT '记录内的映射条数',
    `partition_offsets_json`  JSON            NULL COMMENT 'order 行：按输入 topic/partition 的已应用最大 offset',
    `created_at`              DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '首次写入时间',
    `updated_at`              DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                                              ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_tb_offset_seq_module` (`module`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_0900_ai_ci
  COMMENT = 'offset-seq 消费水位';

-- 已存在的表升级（MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，执行前先确认列不存在）：
-- ALTER TABLE `tb_offset_seq`
--     ADD COLUMN `partition_offsets_json` JSON NULL
--     COMMENT 'order 行：按输入 topic/partition 的已应用最大 offset'
--     AFTER `entry_count`;
