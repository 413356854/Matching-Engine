package com.me.account.apply;

import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.kafka.BatchOutput;
import java.util.List;

/** 一条 2004 清算账单的并行 apply 上下文。 */
public final class SettleBatchContext extends AccountBatchContext {

    private final AeronSettlementBatch batch;
    private final List<TradeSettlementCommand> commands;
    private final TradeSettleResult[] settled;

    public SettleBatchContext(long linkSeq, long opSeq,
                              AeronSettlementBatch batch, BatchOutput output,
                              int[][] indexes) {
        super(linkSeq, opSeq, output, indexes);
        this.batch = batch;
        this.commands = batch.msgList();
        this.settled = new TradeSettleResult[commands.size()];
    }

    public AeronSettlementBatch batch() {
        return batch;
    }

    public List<TradeSettlementCommand> commands() {
        return commands;
    }

    /** 按原命令 index 的清算结果；handler 只写本 slot 的下标。 */
    public TradeSettleResult[] settled() {
        return settled;
    }

    @Override
    public int commandCount() {
        return commands.size();
    }
}
