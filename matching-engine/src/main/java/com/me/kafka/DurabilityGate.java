package com.me.kafka;

import com.me.seq.protocol.ModuleId;

/**
 * 出站前的 WAL 持久化确认条件（纯数据）：module + linkType + linkSeq。
 *
 * <p>只挂在 Kafka 输出的 {@link SendPackage} 上；水位由
 * {@link DurabilityGateService} 在 committer 线程查询，是否覆盖 linkSeq 由调用方
 * 比较并重试。<b>Aeron 冻结回执 / 冻结 / 清算发送不等待持久化</b>：它们只要求先把
 * 对应的 WAL 记录发给序列号模块（publisher 内部 offerToSeq 先于 offerToAccount /
 * offerToOrder），是否已 force 不影响 Aeron 出站。
 *
 * <p>等待发生在 committer 线程，<b>不占 accountLock / orderLock</b>；队列满时仍会通过
 * {@link ModuleCommitPipeline#enqueue} 的 {@code queue.put} 形成背压。
 */
public record DurabilityGate(ModuleId module, int linkType, long linkSeq) {
}
