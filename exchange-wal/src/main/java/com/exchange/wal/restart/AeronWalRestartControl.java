package com.exchange.wal.restart;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.transport.aeron.WalConsumedQueryClient;
import com.exchange.wal.aeron.WalConsumedQueryServer;
import io.aeron.Aeron;

/**
 * 用两对 Aeron 控制流实现 {@link WalRestartReplayer.Control}：申请走原 1510/1511，
 * 完成走 1512/1513。复用 {@link WalConsumedQueryClient} 的请求/应答关联与超时语义，
 * 不更改 WAL 协议格式。实例关闭时同时关闭两条客户端。
 */
public final class AeronWalRestartControl implements WalRestartReplayer.Control, AutoCloseable {

    private final WalConsumedQueryClient applyClient;
    private final WalConsumedQueryClient completeClient;

    private AeronWalRestartControl(
            WalConsumedQueryClient applyClient,
            WalConsumedQueryClient completeClient) {
        this.applyClient = applyClient;
        this.completeClient = completeClient;
    }

    /** 使用已有 Aeron 连接打开默认申请/完成 Stream 对。 */
    public static AeronWalRestartControl open(
            Aeron aeron, String channel, long timeoutMillis) {
        WalConsumedQueryClient apply = WalConsumedQueryClient.open(
                aeron,
                channel,
                WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                timeoutMillis);
        try {
            WalConsumedQueryClient complete = WalConsumedQueryClient.open(
                    aeron,
                    channel,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                    timeoutMillis);
            return new AeronWalRestartControl(apply, complete);
        } catch (RuntimeException e) {
            apply.close();
            throw e;
        }
    }

    @Override
    public WalConsumedQueryResult requestRestart(WalConsumedModel model, int slot) {
        return applyClient.query(model, slot);
    }

    @Override
    public WalConsumedQueryResult completeRestart(WalConsumedModel model, int slot) {
        return completeClient.query(model, slot);
    }

    @Override
    public void close() {
        try {
            completeClient.close();
        } finally {
            applyClient.close();
        }
    }
}
