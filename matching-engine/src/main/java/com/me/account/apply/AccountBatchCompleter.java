package com.me.account.apply;

/**
 * 一个账户批次 8 个子包全部完成后的聚合/发出回调。
 *
 * <p>由 {@code AccountOperationServiceImpl} 实现；回调运行在“最后一个完成子包”的
 * slot handler 线程上。由于每批固定发布 8 个子包（空 slot 也发布），且同一 poller
 * 按 opSeq 顺序发布，完成顺序严格等于 opSeq 顺序，因此回调天然串行、有序。
 */
public interface AccountBatchCompleter {

    /** 聚合冻结子包结果、写资金流水/seq-info、构造冻结回执并发送。 */
    void completeFreeze(FreezeBatchContext context);

    /** 聚合清算子包结果、写资金流水/seq-info。 */
    void completeSettle(SettleBatchContext context);
}
