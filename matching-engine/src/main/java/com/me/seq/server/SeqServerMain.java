package com.me.seq.server;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 独立启动入口：SEQ_DIR 或第一个参数指定数据目录。 */
public final class SeqServerMain {

    private static final Logger log = LoggerFactory.getLogger(SeqServerMain.class);

    private SeqServerMain() {
    }

    public static void main(String[] args) throws Exception {
        String dir = System.getenv("SEQ_DIR");
        if (dir == null || dir.isBlank()) {
            dir = args.length > 0 ? args[0] : "./seq-data";
        }
        SeqServerConfig config = SeqServerConfig.defaults(Path.of(dir).toAbsolutePath());
        SeqServer server = new SeqServer(config);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "seq-server-shutdown"));
        log.info("seq-server ready: dir={}", config.dir());
        new CountDownLatch(1).await();
    }
}
