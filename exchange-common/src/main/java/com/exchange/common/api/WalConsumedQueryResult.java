package com.exchange.common.api;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一个 WAL 模型 Slot 的进度快照（重启申请/完成的响应结构，沿用原 consumed
 * 查询字段）。
 *
 * <p>重启申请/完成响应中的 orderInsertConsumedSeq/orderUpdateConsumedSeq/
 * accountConsumedSeq 是业务完成（applied）水位：来自各 Account Slot 完成入站批次后
 * 自己发出的 FARC。Order 的 insert/update 跨 Account Slot 取最大值；Account 取本槽
 * FARC 的 account sequence。它不同于 {@code WalService.consumedSequences} 的 WAL
 * 上游 consumed 原始观测值。0 表示尚无对应完成确认。另带一个 Slot 级已分发批次序列号
 * （{@code orderDistributedSeq}/
 * {@code accountDistributedSeq}），表示 WAL 已成功向该 Slot 的下游 Aeron 队列
 * 投递到的最高批次序列号；以及 WAL 已提交进度 {@code walCommittedSeq}（该 Slot
 * WAL 文件已提交的最高批次序列号，Order 为 insert/update 已提交通道最大值），
 * 作为重启回放的恢复上界。distributed/applied 可以落后于 committed；
 * 回放区间内大于 applied 的批次需要重发产出。
 * 重启申请在 WAL 上游消费闸门关闭且稳定后返回本快照，
 * 快照内各通道逐个读取实时值，不承诺多个通道来自同一原子时点；Order insert/update
 * 共用序列号空间，已分发号覆盖两条 lane。不同模型的序列号空间彼此独立，不能相互比较。</p>
 *
 * @param model   模型维度
 * @param slot    Slot 编号
 * @param sequences 通道名 → 已消费批次序列号
 */
public record WalConsumedQueryResult(
        WalConsumedModel model,
        int slot,
        Map<String, Long> sequences) {

    public static final String ORDER_INSERT_CONSUMED_SEQ = "orderInsertConsumedSeq";
    public static final String ORDER_UPDATE_CONSUMED_SEQ = "orderUpdateConsumedSeq";
    public static final String ORDER_CANCEL_CONSUMED_SEQ = "orderCancelConsumedSeq";
    public static final String ORDER_FREEZE_ACK_CONSUMED_SEQ = "orderFreezeAckConsumedSeq";
    public static final String ACCOUNT_CONSUMED_SEQ = "accountConsumedSeq";
    /** 已成功写入 Order Slot 下游队列的最高 WAL 批次序列号（跨 insert/update lane）。 */
    public static final String ORDER_DISTRIBUTED_SEQ = "orderDistributedSeq";
    /** 已成功写入 Account Slot 下游队列的最高 WAL 批次序列号。 */
    public static final String ACCOUNT_DISTRIBUTED_SEQ = "accountDistributedSeq";
    /** WAL 已提交进度（该 Slot WAL 文件已提交的最高批次序列号）；重启回放上界。 */
    public static final String WAL_COMMITTED_SEQ = "walCommittedSeq";

    public WalConsumedQueryResult {
        if (model == null) {
            throw new IllegalArgumentException("model must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (sequences == null) {
            throw new IllegalArgumentException("sequences must not be null");
        }
        LinkedHashMap<String, Long> copy = new LinkedHashMap<>();
        for (Map.Entry<String, Long> entry : sequences.entrySet()) {
            String name = entry.getKey();
            Long sequence = entry.getValue();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("consumed sequence name must not be blank");
            }
            if (sequence == null || sequence < 0L) {
                throw new IllegalArgumentException(
                        "consumed sequence must be >= 0: " + name + "=" + sequence);
            }
            copy.put(name, sequence);
        }
        sequences = Collections.unmodifiableMap(copy);
    }

    /** 构造 Order Slot 查询结果：insert/update 批次与 cancel/freezeAck 确认通道。 */
    public static WalConsumedQueryResult orderSlot(
            int slot,
            long orderInsertConsumedSeq,
            long orderUpdateConsumedSeq,
            long orderCancelConsumedSeq,
            long orderFreezeAckConsumedSeq) {
        return orderSlot(
                slot,
                orderInsertConsumedSeq,
                orderUpdateConsumedSeq,
                orderCancelConsumedSeq,
                orderFreezeAckConsumedSeq,
                0L);
    }

    /** 构造 Order Slot 结果，并携带已成功分发到下游队列的最高批次序列号。 */
    public static WalConsumedQueryResult orderSlot(
            int slot,
            long orderInsertConsumedSeq,
            long orderUpdateConsumedSeq,
            long orderCancelConsumedSeq,
            long orderFreezeAckConsumedSeq,
            long orderDistributedSeq) {
        LinkedHashMap<String, Long> sequences = new LinkedHashMap<>();
        sequences.put(ORDER_INSERT_CONSUMED_SEQ, orderInsertConsumedSeq);
        sequences.put(ORDER_UPDATE_CONSUMED_SEQ, orderUpdateConsumedSeq);
        sequences.put(ORDER_CANCEL_CONSUMED_SEQ, orderCancelConsumedSeq);
        sequences.put(ORDER_FREEZE_ACK_CONSUMED_SEQ, orderFreezeAckConsumedSeq);
        sequences.put(ORDER_DISTRIBUTED_SEQ, orderDistributedSeq);
        return new WalConsumedQueryResult(WalConsumedModel.ORDER_SLOT, slot, sequences);
    }

    /**
     * 构造 Order Slot 结果，携带已成功分发序列号与 WAL committed 进度上界。
     * {@code walCommittedSeq} 是 WAL 文件已提交的最高批次序列号，重启恢复只回放到该值。
     */
    public static WalConsumedQueryResult orderSlot(
            int slot,
            long orderInsertConsumedSeq,
            long orderUpdateConsumedSeq,
            long orderCancelConsumedSeq,
            long orderFreezeAckConsumedSeq,
            long orderDistributedSeq,
            long walCommittedSeq) {
        LinkedHashMap<String, Long> sequences = new LinkedHashMap<>();
        sequences.put(ORDER_INSERT_CONSUMED_SEQ, orderInsertConsumedSeq);
        sequences.put(ORDER_UPDATE_CONSUMED_SEQ, orderUpdateConsumedSeq);
        sequences.put(ORDER_CANCEL_CONSUMED_SEQ, orderCancelConsumedSeq);
        sequences.put(ORDER_FREEZE_ACK_CONSUMED_SEQ, orderFreezeAckConsumedSeq);
        sequences.put(ORDER_DISTRIBUTED_SEQ, orderDistributedSeq);
        sequences.put(WAL_COMMITTED_SEQ, walCommittedSeq);
        return new WalConsumedQueryResult(WalConsumedModel.ORDER_SLOT, slot, sequences);
    }

    /** 构造 Account Slot 查询结果：当前 Account WAL 批次共享一个 ACCOUNT 进度通道。 */
    public static WalConsumedQueryResult accountSlot(int slot, long accountConsumedSeq) {
        return accountSlot(slot, accountConsumedSeq, 0L);
    }

    /** 构造 Account Slot 结果，并携带已成功分发到下游队列的最高批次序列号。 */
    public static WalConsumedQueryResult accountSlot(
            int slot, long accountConsumedSeq, long accountDistributedSeq) {
        LinkedHashMap<String, Long> sequences = new LinkedHashMap<>();
        sequences.put(ACCOUNT_CONSUMED_SEQ, accountConsumedSeq);
        sequences.put(ACCOUNT_DISTRIBUTED_SEQ, accountDistributedSeq);
        return new WalConsumedQueryResult(WalConsumedModel.ACCOUNT_SLOT, slot, sequences);
    }

    /**
     * 构造 Account Slot 结果，携带已成功分发序列号与 WAL committed 进度上界。
     * {@code walCommittedSeq} 是 WAL 文件已提交的最高批次序列号，重启恢复只回放到该值。
     */
    public static WalConsumedQueryResult accountSlot(
            int slot,
            long accountConsumedSeq,
            long accountDistributedSeq,
            long walCommittedSeq) {
        LinkedHashMap<String, Long> sequences = new LinkedHashMap<>();
        sequences.put(ACCOUNT_CONSUMED_SEQ, accountConsumedSeq);
        sequences.put(ACCOUNT_DISTRIBUTED_SEQ, accountDistributedSeq);
        sequences.put(WAL_COMMITTED_SEQ, walCommittedSeq);
        return new WalConsumedQueryResult(WalConsumedModel.ACCOUNT_SLOT, slot, sequences);
    }

    /** 读取指定通道的已消费序列；通道不存在时抛出 IllegalArgumentException。 */
    public long sequence(String name) {
        Long value = sequences.get(name);
        if (value == null) {
            throw new IllegalArgumentException(
                    "unknown consumed sequence channel: " + name + " for " + model.apiName());
        }
        return value;
    }

    /**
     * 重启回放的状态应用上界：Order 取 insert/update 两个来源 lane 的 applied 水位
     * 较小值，Account 取 ACCOUNT applied 水位。cancel/freezeAck 确认通道不参与，因为
     * 它们没有对应的普通 WAL 批次，且可能长期为 0。
     */
    public long replayConsumedSequence() {
        return switch (model) {
            case ORDER_SLOT -> Math.min(
                    sequence(ORDER_INSERT_CONSUMED_SEQ),
                    sequence(ORDER_UPDATE_CONSUMED_SEQ));
            case ACCOUNT_SLOT -> sequence(ACCOUNT_CONSUMED_SEQ);
        };
    }

    /** 该 Slot 已成功写入下游 Aeron 队列的最高 WAL 批次序列号。 */
    public long distributedSequence() {
        return switch (model) {
            case ORDER_SLOT -> sequence(ORDER_DISTRIBUTED_SEQ);
            case ACCOUNT_SLOT -> sequence(ACCOUNT_DISTRIBUTED_SEQ);
        };
    }

    /**
     * WAL 已提交进度（该 Slot WAL 文件已提交的最高批次序列号），重启回放的上界。
     * 旧版响应没有 {@code walCommittedSeq} 字段时回退为已分发序列号，保持旧行为。
     */
    public long walCommittedSequence() {
        Long committed = sequences.get(WAL_COMMITTED_SEQ);
        return committed != null ? committed : distributedSequence();
    }

    /** 备份/回放的安全上界：消费（applied）上界与已分发、已提交上界取较小值。 */
    public long safeReplaySequence() {
        return Math.min(
                replayConsumedSequence(),
                Math.min(distributedSequence(), walCommittedSequence()));
    }

    /** 稳定字段顺序的紧凑 JSON，供 WAL metrics HTTP 重启控制接口直接返回。 */
    public String toJson() {
        StringBuilder json = new StringBuilder(128);
        json.append("{\"model\":\"").append(model.apiName()).append("\",\"slot\":").append(slot);
        for (Map.Entry<String, Long> entry : sequences.entrySet()) {
            json.append(",\"").append(escape(entry.getKey())).append("\":")
                    .append(entry.getValue());
        }
        return json.append('}').toString();
    }

    private static String escape(String value) {
        StringBuilder escaped = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }
}
