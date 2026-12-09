package com.me.aeron;

/**
 * 模块锁内编码好的 Aeron 出站帧，纯数据，不携带任何发送逻辑。
 *
 * <p>{@code seqFrame} 是发给序列号模块的 WAL 记录，{@code targetFrame} 是发给对端业务
 * 模块的账单；没有对端输出时 {@code targetFrame} 为 {@code null}，只发序列号模块。
 *
 * <p>发布器在锁内只负责编码并返回本记录；释放模块锁后由业务 serviceImpl 的普通发送方法
 * 决定发送顺序、记录阶段耗时并调用发布器的 {@code offer*Frame} 方法，避免订阅方背压时
 * 持锁等待，形成跨模块的锁-背压环。
 */
public record PendingOffer(Kind kind, long opSeq, long linkSeq,
                           byte[] seqFrame, byte[] targetFrame) {

    public enum Kind {
        FREEZE,
        FREEZE_ACK,
        SETTLE,
        /** 只有输入、没有对端账单的 WAL 记录（全部命令被拒绝的输入）。 */
        INPUT_ONLY
    }

    /** 是否有对端业务模块账单；没有时只发序列号模块。 */
    public boolean sendsTarget() {
        return targetFrame != null;
    }
}
