package com.me.account.apply;

import com.lmax.disruptor.EventHandler;
import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.service.AccountService;
import com.me.shared.event.FundsLogType;
import java.util.List;

/**
 * 一个账户 slot 的固定 handler：只 apply 本 slot 的命令，结果按原命令 index 写回，
 * 第 8 个完成的 handler 触发聚合。
 *
 * <p>handler 不获取 accountLock；AccountService 的 slot 锁只保护同一 slot 内的账户。
 * 每个 slot 一条固定线程，同一 slot 的批次按 ring FIFO 顺序执行。
 */
final class AccountSlotHandler implements EventHandler<SlotEvent> {

    private final int slot;
    private final AccountApplyPipeline pipeline;
    private final AccountService accountService;

    AccountSlotHandler(int slot, AccountApplyPipeline pipeline, AccountService accountService) {
        this.slot = slot;
        this.pipeline = pipeline;
        this.accountService = accountService;
    }

    @Override
    public void onEvent(SlotEvent event, long sequence, boolean endOfBatch) {
        AccountBatchContext context = event.context();
        try {
            if (context instanceof FreezeBatchContext freeze) {
                applyFreeze(freeze);
            } else {
                applySettle((SettleBatchContext) context);
            }
        } catch (Throwable error) {
            context.fail(error);
        } finally {
            event.clear();
            pipeline.completeSlot(context, slot);
        }
    }

    private void applyFreeze(FreezeBatchContext context) {
        int[] indexes = context.indexes(slot);
        List<FundsCommand> commands = context.commands();
        for (int index : indexes) {
            FundsCommand command = commands.get(index);
            if (command == null || command.logType() != FundsLogType.ORDER_FREEZE) {
                // 串行路径会逐条告警并跳过；这里留给聚合线程按 index 顺序补日志。
                continue;
            }
            AccountApplyResult applied = accountService.apply(command);
            context.applied()[index] = applied;
        }
    }

    private void applySettle(SettleBatchContext context) {
        int[] indexes = context.indexes(slot);
        List<TradeSettlementCommand> commands = context.commands();
        for (int index : indexes) {
            TradeSettlementCommand command = commands.get(index);
            if (command == null) {
                continue;
            }
            TradeSettleResult settled = accountService.settle(command);
            context.settled()[index] = settled;
        }
    }
}
