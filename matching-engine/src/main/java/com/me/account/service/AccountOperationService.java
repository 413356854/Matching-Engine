package com.me.account.service;

import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.kafka.BatchOutput;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * 账户操作执行器：Kafka 输入（充值 / 扣账）与 Aeron 账单（冻结 / 清算）的统一业务入口。
 *
 * <p>每个 {@code execute*} 方法在账户全局锁内完成一个消费批次：
 * <ol>
 *   <li>批次之间严格串行；批内命令按输入顺序执行，同一账户由账户分片锁保证互斥；</li>
 *   <li>处理完成后按 ConsumerRecord 输入顺序，为每条 Kafka 输入记录
 *       {@code accountSeq.incrementAndGet()} 分配独立序号，因此序号顺序就是输入记录被
 *       账户模块处理的顺序；</li>
 *   <li>在同一把 accountLock 内把资金流水和 offset-seq 映射写入调用方传入的
 *       {@link BatchOutput}，由模块 committer 按 FIFO 发送；冻结回执走 Aeron，不经过
 *       BatchOutput；</li>
 *   <li>返回 {@link AccountOperationResult}（输出内容的快照，供调用方检查 / 测试）：
 *       每条输入消费记录的位置与独立序号、资金流水与（冻结链路的）回执。</li>
 * </ol>
 *
 * <p>输入 offset 只做诊断水位，不再与输出做 Kafka 事务级原子提交；恢复权威是序列号模块
 * WAL 与快照。
 *
 * <p>本服务不缓存拒绝结果：整批回滚后的重投会按当时的余额重新执行。结算被拒绝时
 * 直接抛错进入 fatal，等待重启与恢复。
 */
public interface AccountOperationService {

    /** 执行一个 {@code me.account.commands} 批次（逐条 FundsCommand）。 */
    AccountOperationResult executeCommands(
            List<ConsumerRecord<String, FundsCommand>> records, BatchOutput output);

    /**
     * 执行一条 Aeron 冻结账单（委托模块已分配 {@code linkSeq}）。
     *
     * <p>没有 Kafka 输入 offset，因此不发布 offset-seq；接收序列号先推进，再按
     * 「操作账户序列号」执行冻结，最后按「发送委托冻结序列号」回传账单回执。
     */
    AccountOperationResult executeFreezeCommands(
            AeronFreezeCommandsBatch batch, BatchOutput output);

    /**
     * 执行一条 Aeron 清算账单（委托模块已分配 {@code linkSeq}）。
     *
     * <p>没有 Kafka 输入 offset，不发布 offset-seq；接收序列号先推进，再按
     * 「操作账户序列号」执行清算。
     */
    AccountOperationResult executeSettlements(AeronSettlementBatch batch, BatchOutput output);

    /**
     * 最近一次分配到的全局序号。
     *
     * <p>备份快照可以用它标记「已执行的账户操作水位」；读取时不会阻塞正在执行的批次，
     * 快照实现需要在账户全局锁内调用才能得到一致水位。
     */
    long currentSeq();

    /**
     * 恢复 / 重放用：把全局序号计数器设为指定值。
     *
     * <p>只能在启动恢复阶段、consumer 尚未启动时调用。允许向前跳（失败事务已分配但
     * 未提交的 seq 会形成空洞），不允许回退。
     */
    void restoreSeq(long seq);
}
