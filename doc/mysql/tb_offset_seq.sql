-- =====================================================================
-- offset-seq 消费水位表 tb_offset_seq
-- 库：db_exchange（MySQL 8.0.17，utf8mb4 / utf8mb4_0900_ai_ci）
-- 说明：
--   1. admin 模块消费 me.order.offset-seq-batch / me.account.offset-seq-batch，
--      每个 poll 批次只取最后一条有效记录，按 module 覆盖写一行；
--   2. op_seq 取该记录内最后一条映射的 orderSeq / accountSeq，
--      kafka_offset 是这条 offset-seq 记录自身的 Kafka offset；
--   3. 链路序号水位不落本表：快照 payload 的 OrderLinkSeqSnapshot /
--      AccountLinkSeqSnapshot 在快照切点记录，并在快照恢复时还原；
--   4. offset-seq 由 committer 两段式发送（同包业务输出 broker-ack 后才写），
--      因此 op_seq 表示该序号之前的业务输出已经到达 Kafka；
--   5. 本表字段有变更时不做在线迁移，直接 DROP TABLE 后重新执行本脚本。
-- =====================================================================

CREATE TABLE IF NOT EXISTS `tb_offset_seq` (
    `id`                      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    `module`                  VARCHAR(16)     NOT NULL COMMENT '模块：order / account',
    `topic`                   VARCHAR(128)    NOT NULL COMMENT 'offset-seq topic',
    `partition_no`            INT             NOT NULL COMMENT '最后一条记录的 Kafka 分区',
    `kafka_offset`            BIGINT          NOT NULL COMMENT '最后一条记录的 Kafka offset',
    `op_seq`                  BIGINT          NOT NULL COMMENT '最后一条 offset-seq 映射的操作序列号（orderSeq / accountSeq）',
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
