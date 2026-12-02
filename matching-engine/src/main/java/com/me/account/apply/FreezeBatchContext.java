package com.me.account.apply;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.FundsCommand;
import com.me.kafka.BatchOutput;
import java.util.List;

/** 一条 2002 冻结账单的并行 apply 上下文。 */
public final class FreezeBatchContext extends AccountBatchContext {

    private final AeronFreezeCommandsBatch batch;
    private final List<FundsCommand> commands;
    private final AccountApplyResult[] applied;

    public FreezeBatchContext(long linkSeq, long opSeq,
                              AeronFreezeCommandsBatch batch, BatchOutput output,
                              int[][] indexes) {
        super(linkSeq, opSeq, output, indexes);
        this.batch = batch;
        this.commands = batch.msgList();
        this.applied = new AccountApplyResult[commands.size()];
    }

    public AeronFreezeCommandsBatch batch() {
        return batch;
    }

    public List<FundsCommand> commands() {
        return commands;
    }

    /** 按原命令 index 的回执；handler 只写本 slot 的下标。 */
    public AccountApplyResult[] applied() {
        return applied;
    }

    @Override
    public int commandCount() {
        return commands.size();
    }
}
