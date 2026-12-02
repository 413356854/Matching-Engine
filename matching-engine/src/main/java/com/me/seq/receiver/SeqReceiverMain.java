package com.me.seq.receiver;

import com.me.seq.protocol.ModuleId;
import io.aeron.Aeron;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

/**
 * 独立启动入口：连接已有 Aeron driver，接收 order(2001) / account(2007) 上的 WAL 记录，
 * 并回答 2005/2006 水位查询。
 *
 * <p>参数/环境变量：
 * <pre>
 *   SEQ_WAL_DIR   WAL 目录，默认 ./seq-receiver-wal
 *   AERON_DIR     Aeron media driver 目录，默认 ./target/aeron（与应用共享）
 * </pre>
 */
public final class SeqReceiverMain {

    private static final String CHANNEL = "aeron:ipc";
    private static final int ORDER_APPEND_STREAM_ID = 2001;
    private static final int ACCOUNT_APPEND_STREAM_ID = 2007;
    private static final int QUERY_STREAM_ID = 2005;
    private static final int RESPONSE_STREAM_ID = 2006;

    private SeqReceiverMain() {
    }

    public static void main(String[] args) throws Exception {
        String walDir = envOr("SEQ_WAL_DIR", args.length > 0 ? args[0] : "./seq-receiver-wal");
        String aeronDir = envOr("AERON_DIR", args.length > 1 ? args[1] : "./target/aeron");

        Aeron aeron = Aeron.connect(new Aeron.Context()
                .aeronDirectoryName(Path.of(aeronDir).toAbsolutePath().normalize().toString()));
        SeqReceiver receiver = new SeqReceiver(aeron, Path.of(walDir).toAbsolutePath(),
                CHANNEL, ORDER_APPEND_STREAM_ID, ACCOUNT_APPEND_STREAM_ID,
                QUERY_STREAM_ID, RESPONSE_STREAM_ID,
                Set.of(ModuleId.ORDER, ModuleId.ACCOUNT));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            receiver.close();
            aeron.close();
        }, "seq-receiver-shutdown"));
        receiver.start();
        new CountDownLatch(1).await();
    }

    private static String envOr(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
