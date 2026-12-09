/**
 * admin 模块 Kafka 适配层：消费 me.funds-batch 资金流水、me.order.history-batch 委托历史
 * 与 me.match-pair-batch 撮合对，批量归档 QuestDB {@code funds_flow} / {@code ord_history} /
 * {@code user_trade}；并消费 me.order / me.account.offset-seq-batch 审计序列，每个 poll
 * 批次只把最后一条有效记录写入 MySQL {@code tb_offset_seq}（{@code op_seq} 取记录内
 * 最后一条映射）。账户映射里的 Kafka 位置留白，记录 accountSeq + linkSeq；链路序号
 * 水位由快照 payload 记录与恢复，不在本表。
 */
package com.me.admin.mq;
