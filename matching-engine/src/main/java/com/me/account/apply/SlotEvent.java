package com.me.account.apply;

/** Disruptor 复用事件：只持有批次上下文与目标 slot，处理完清空。 */
final class SlotEvent {

    private AccountBatchContext context;
    private int slot = -1;

    void set(AccountBatchContext context, int slot) {
        this.context = context;
        this.slot = slot;
    }

    AccountBatchContext context() {
        if (context == null) {
            throw new IllegalStateException("slot event is empty");
        }
        return context;
    }

    int slot() {
        return slot;
    }

    void clear() {
        context = null;
        slot = -1;
    }
}
