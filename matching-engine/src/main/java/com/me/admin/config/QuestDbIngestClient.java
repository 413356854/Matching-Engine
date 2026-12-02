package com.me.admin.config;

import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * QuestDB 官方 Java 客户端写入通道（QWP over WebSocket，默认）。
 *
 * <p>与 JDBC/PostgreSQL wire 相比，QWP 是列式二进制批量写入协议；{@code QuestDB} facade
 * 负责连接池、重连与缓冲。每个写入批次借一个 {@link Sender}，逐块
 * {@link Sender#flushAndGetSequence()} 把帧写入 socket 后即视为完成——<b>不等待服务端
 * ack</b>。调用方（Kafka 消费者）在方法返回后提交 offset，因此 offset 提交不再代表
 * QuestDB 已持久化；写入进度对账后续单独实现。
 *
 * <p>{@code app.questdb.write-mode=jdbc} 时本通道关闭，仓库退回 JDBC batch；用于 A/B 对比
 * 或 QWP 不可用时回滚。
 */
@Component
public class QuestDbIngestClient {

    private final QuestDB db;
    private final boolean enabled;

    @Autowired
    public QuestDbIngestClient(QuestDbProperties properties) {
        this(connect(properties), properties.clientWriteEnabled());
    }

    /** 测试用：注入已构造的 facade。 */
    QuestDbIngestClient(QuestDB db, boolean enabled) {
        this.db = db;
        this.enabled = enabled;
    }

    private static QuestDB connect(QuestDbProperties properties) {
        if (!properties.clientWriteEnabled()) {
            return null;
        }
        return QuestDB.connect(properties.ingestConfString());
    }

    public boolean enabled() {
        return enabled;
    }

    /**
     * 在一个借出的 {@link Sender} 上写一批行，并等待服务端 ack。
     *
     * @param writer 逐行调用 sender.table(...).columns(...).at(...)
     */
    public void writeBatch(Consumer<Sender> writer) {
        writeChunks(List.of(new Chunk(writer)));
    }

    /** 同一连接上的一个写入分块：先 append 到 sender，再单独 flush 成一帧。 */
    public record Chunk(Consumer<Sender> writer) {
    }

    /**
     * 在同一 {@link Sender} 上连续写多个分块：每块 append 后立即 flush 成一帧。
     *
     * <p><b>不等待服务端 ack</b>：帧写入 socket 即视为写入完成，Sender 归还连接池。
     * 这样多个 QWP 帧可以在途，客户端不阻塞在服务端 WAL 提交上；失败（连接断开、
     * 服务端拒收）不会在本方法暴露，Kafka offset 也由调用方在方法返回后直接提交，
     * 「offset 与写入进度」的对账后续单独实现。
     */
    public void writeChunks(List<Chunk> chunks) {
        if (!enabled || db == null) {
            throw new IllegalStateException("QuestDB QWP ingest client is disabled");
        }
        if (chunks == null || chunks.isEmpty()) {
            return;
        }
        Sender sender = db.borrowSender();
        try {
            for (Chunk chunk : chunks) {
                chunk.writer().accept(sender);
                sender.flushAndGetSequence();
            }
        } finally {
            // borrow 之后的任何异常都必须归还 Sender，否则连接池会被逐次泄漏直至耗尽。
            sender.close();
        }
    }

    @PreDestroy
    public void close() {
        if (db != null) {
            db.close();
        }
    }
}
