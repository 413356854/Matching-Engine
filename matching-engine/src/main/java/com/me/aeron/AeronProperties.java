package com.me.aeron;

import io.aeron.ChannelUri;
import io.aeron.CommonContext;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Aeron IPC 通道配置（{@code app.aeron.*}）。
 *
 * <p>media driver（seq.aeron）归 seq 模块所有：单 jar 演示由
 * {@link SeqAeronHost} 在本进程启动 driver；独立部署由 seq 进程的
 * {@code SeqServerMain} 托管 driver + receiver + WAL，业务进程设置
 * {@code embedded-driver=false} 并连接同一个 {@code dir}。两种形态下业务模块都只
 * 作为 Aeron 客户端使用 {@code aeron:ipc}。后续 WS 独立部署时把 {@code channel}
 * 换成 {@code aeron:udp?...}。
 *
 * @param dir             media driver 目录；相对路径按进程工作目录解析
 * @param channel         Aeron channel；同机 IPC 为 {@code aeron:ipc}
 * @param requestStreamId WS → 币币的请求 stream
 * @param ackStreamId     币币 → WS 的 ack stream
 * @param seqStreamId     委托模块 → 序列号模块的 WAL append stream（ORDER/FREEZE、SETTLE）
 * @param seqAccountStreamId 账户模块 → 序列号模块的 WAL append stream（ACCOUNT/FREEZE_ACK）
 * @param depositStreamId admin → 账户模块的充值 / 提现命令 stream
 * @param seqAdminStreamId admin → 序列号模块的 WAL append stream（ADMIN/DEPOSIT）
 * @param freezeStreamId  委托 → 账户的冻结账单 stream
 * @param freezeAckStreamId 账户 → 委托的冻结回执 stream
 * @param settleStreamId  委托 → 账户的清算账单 stream
 * @param seqQueryStreamId 模块 → 序列号模块的水位查询 stream
 * @param seqQueryResponseStreamId 序列号模块 → 模块的水位查询响应 stream
 * @param embeddedDriver  是否由本进程托管 seq.aeron driver（单 jar / 内嵌 seq）；
 *                        false 表示 driver 由独立 seq 进程托管，本进程只连接
 * @param dirDeleteOnStart 仅内嵌 host 生效：启动 driver 时是否清空目录；
 *                         独立 seq 由 SeqServerMain 的 {@code -Daeron.dir.delete.on.start} 控制
 * @param termBufferLength term buffer 长度，必须是 2 的幂
 * @param seqTermBufferLength 序列号 append 流（2001/2007）的 term buffer 长度；
 *                           必须是 2 的幂，流控窗口 = term/2
 * @param maxMessageBytes 单条消息上限
 * @param idleStrategy    poll 线程空转策略：{@code sleeping}（默认）/ {@code backoff} / {@code busy}，
 *                        见 {@link AeronIdleStrategies}
 * @param idleSleepNanos  {@code sleeping} 策略的 park 时长（纳秒），默认 50µs；
 *                        只影响空闲 poll 的唤醒粒度，不影响正确性
 */
@ConfigurationProperties(prefix = "app.aeron")
public record AeronProperties(
        @DefaultValue("./target/aeron") String dir,
        @DefaultValue("aeron:ipc") String channel,
        @DefaultValue("1001") int requestStreamId,
        @DefaultValue("1002") int ackStreamId,
        @DefaultValue("2001") int seqStreamId,
        @DefaultValue("2007") int seqAccountStreamId,
        @DefaultValue("2009") int depositStreamId,
        @DefaultValue("2008") int seqAdminStreamId,
        @DefaultValue("2002") int freezeStreamId,
        @DefaultValue("2003") int freezeAckStreamId,
        @DefaultValue("2004") int settleStreamId,
        @DefaultValue("2005") int seqQueryStreamId,
        @DefaultValue("2006") int seqQueryResponseStreamId,
        @DefaultValue("true") boolean embeddedDriver,
        @DefaultValue("true") boolean dirDeleteOnStart,
        @DefaultValue("16777216") int termBufferLength,
        @DefaultValue("67108864") int seqTermBufferLength,
        @DefaultValue("16384") int maxMessageBytes,
        @DefaultValue("sleeping") String idleStrategy,
        @DefaultValue("50000") long idleSleepNanos) {

    private static final int MIN_TERM_BUFFER_LENGTH = 64 * 1024;
    private static final int MIN_MAX_MESSAGE_BYTES = 1024;

    public AeronProperties {
        if (dir == null || dir.isBlank()) {
            throw new IllegalArgumentException("app.aeron.dir must not be blank");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("app.aeron.channel must not be blank");
        }
        if (requestStreamId <= 0 || ackStreamId <= 0
                || seqStreamId <= 0 || seqAccountStreamId <= 0
                || depositStreamId <= 0 || seqAdminStreamId <= 0
                || freezeStreamId <= 0 || freezeAckStreamId <= 0 || settleStreamId <= 0
                || seqQueryStreamId <= 0 || seqQueryResponseStreamId <= 0) {
            throw new IllegalArgumentException(
                    "app.aeron stream ids must be positive: request=" + requestStreamId
                            + ", ack=" + ackStreamId + ", seq=" + seqStreamId
                            + ", seqAccount=" + seqAccountStreamId
                            + ", deposit=" + depositStreamId
                            + ", seqAdmin=" + seqAdminStreamId
                            + ", freeze=" + freezeStreamId
                            + ", freezeAck=" + freezeAckStreamId
                            + ", settle=" + settleStreamId
                            + ", seqQuery=" + seqQueryStreamId
                            + ", seqQueryResponse=" + seqQueryResponseStreamId);
        }
        if (java.util.Set.of(requestStreamId, ackStreamId, seqStreamId, seqAccountStreamId,
                depositStreamId, seqAdminStreamId,
                freezeStreamId, freezeAckStreamId, settleStreamId, seqQueryStreamId,
                seqQueryResponseStreamId).size() != 11) {
            throw new IllegalArgumentException(
                    "app.aeron stream ids must differ: request=" + requestStreamId
                            + ", ack=" + ackStreamId + ", seq=" + seqStreamId
                            + ", seqAccount=" + seqAccountStreamId
                            + ", deposit=" + depositStreamId
                            + ", seqAdmin=" + seqAdminStreamId
                            + ", freeze=" + freezeStreamId
                            + ", freezeAck=" + freezeAckStreamId
                            + ", settle=" + settleStreamId
                            + ", seqQuery=" + seqQueryStreamId
                            + ", seqQueryResponse=" + seqQueryResponseStreamId);
        }
        if (termBufferLength < MIN_TERM_BUFFER_LENGTH
                || Integer.bitCount(termBufferLength) != 1) {
            throw new IllegalArgumentException(
                    "app.aeron.term-buffer-length must be a power of two >= "
                            + MIN_TERM_BUFFER_LENGTH + ": " + termBufferLength);
        }
        if (seqTermBufferLength < MIN_TERM_BUFFER_LENGTH
                || Integer.bitCount(seqTermBufferLength) != 1) {
            throw new IllegalArgumentException(
                    "app.aeron.seq-term-buffer-length must be a power of two >= "
                            + MIN_TERM_BUFFER_LENGTH + ": " + seqTermBufferLength);
        }
        if (maxMessageBytes < MIN_MAX_MESSAGE_BYTES || maxMessageBytes > termBufferLength) {
            throw new IllegalArgumentException(
                    "app.aeron.max-message-bytes must be in ["
                            + MIN_MAX_MESSAGE_BYTES + ", " + termBufferLength + "]: "
                            + maxMessageBytes);
        }
        // 启动即失败优于 poll 线程起来后才抛：策略名写错时不应等到 /ws/trade 有流量才暴露。
        // 注意：紧凑构造器体内实例字段尚未赋值，必须用参数而不是 this。
        AeronIdleStrategies.create(idleStrategy, idleSleepNanos);
    }

    /**
     * 序列号 append 流（order=2001 / account=2007）的 publication channel。
     *
     * <p>为两条流显式指定 {@code term-length}（取 {@code app.aeron.seq-term-buffer-length}，
     * 默认 32MiB），不依赖 driver 的全局 IPC 默认值；Aeron 的可用流控窗口 = term/2，
     * 即每条流 16MiB。subscription 用基础 {@code channel} 即可匹配。
     */
    public String seqAppendChannel() {
        ChannelUri uri = ChannelUri.parse(channel);
        uri.put(CommonContext.TERM_LENGTH_PARAM_NAME, Integer.toString(seqTermBufferLength));
        return uri.toString();
    }
}
