package com.me.seq.server;

import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.SeqProtocol;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import io.aeron.logbuffer.Header;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.SleepingIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 序列号服务：Aeron 接入 + WAL + 水位。 */
public final class SeqServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SeqServer.class);

    private final SeqServerConfig config;
    private final WalStore store;
    private final EpochManager epochs;
    private final WatermarkRegistry watermarks;
    private final MediaDriver driver;
    private final Aeron aeron;
    private final Subscription appendSub;
    private final Subscription controlSub;
    private final Publication ackPub;
    private final ConcurrentLinkedQueue<byte[]> outbound = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread pollThread;

    public SeqServer(SeqServerConfig config) throws IOException {
        this.config = config;
        Files.createDirectories(config.dir());

        if (config.embeddedDriver()) {
            MediaDriver.Context driverContext = new MediaDriver.Context()
                    .aeronDirectoryName(config.aeronDir().toAbsolutePath().toString())
                    .dirDeleteOnStart(config.dirDeleteOnStart())
                    .dirDeleteOnShutdown(config.dirDeleteOnStart());
            this.driver = MediaDriver.launch(driverContext);
        } else {
            this.driver = null;
        }

        Aeron.Context aeronContext = new Aeron.Context()
                .aeronDirectoryName(config.aeronDir().toAbsolutePath().toString());
        this.aeron = Aeron.connect(aeronContext);
        this.appendSub = aeron.addSubscription(config.channel(), config.appendStreamId());
        this.controlSub = aeron.addSubscription(config.channel(), config.controlStreamId());
        this.ackPub = aeron.addPublication(config.channel(), config.ackStreamId());

        this.store = new WalStore(config.walDir(), config.walConfig());
        this.store.openAll(config.modules());
        this.epochs = new EpochManager(config.epochFile());
        this.watermarks = new WatermarkRegistry();

        this.pollThread = new Thread(this::pollLoop, "seq-server-poll");
        this.pollThread.setDaemon(true);
        this.pollThread.start();
        log.info("seq-server started: dir={}, aeronDir={}, append={}, ack={}, control={}",
                config.dir(), config.aeronDir(), config.appendStreamId(),
                config.ackStreamId(), config.controlStreamId());
    }

    public WatermarkRegistry watermarks() {
        return watermarks;
    }

    public WalStore store() {
        return store;
    }

    public int truncateEligible(ModuleId module) {
        long floor = watermarks.floor(module);
        return floor <= 0 ? 0 : store.truncate(module, floor);
    }

    private void pollLoop() {
        SleepingIdleStrategy idle =
                new SleepingIdleStrategy(TimeUnit.MICROSECONDS.toNanos(50));
        while (running.get()) {
            int work = 0;
            try {
                work += appendSub.poll(this::onAppend, 1);
                work += controlSub.poll(this::onControl, 1);
                work += drainOutbound();
            } catch (Throwable t) {
                log.error("seq-server poll failed", t);
            }
            idle.idle(work);
        }
    }

    // ------------------------------------------------------------------
    // append
    // ------------------------------------------------------------------

    private void onAppend(DirectBuffer buffer, int offset, int length, Header header) {
        byte[] data = new byte[length];
        buffer.getBytes(offset, data);
        ControlMessage message;
        try {
            message = ControlMessageCodec.decode(data);
        } catch (RuntimeException e) {
            log.warn("bad append frame", e);
            return;
        }
        if (message.msgType() != MsgType.WAL_APPEND.id()) {
            log.warn("unexpected message {} on append stream", message.msgType());
            return;
        }
        WalRecord record;
        try {
            record = WalRecordCodec.decode(message.body());
        } catch (RuntimeException e) {
            enqueue(ServerMessages.control(MsgType.WAL_ACK, 0, message.correlationId(),
                    ServerMessages.walAck(0, 0, Status.CRC_MISMATCH, 0)));
            return;
        }
        ModuleId module = ModuleId.fromId(record.module());
        if (record.writerEpoch() != message.writerEpoch()
                || !epochs.validate(module, message.writerEpoch())) {
            enqueue(ServerMessages.control(MsgType.WAL_ACK, 0, message.correlationId(),
                    ServerMessages.walAck(record.opSeq(), store.durableOpSeq(module),
                            Status.STALE_EPOCH, 0)));
            return;
        }
        long correlation = message.correlationId();
        store.append(record).thenAccept(result -> enqueue(ServerMessages.control(
                MsgType.WAL_ACK, 0, correlation,
                ServerMessages.walAck(result.opSeq(), result.durableOpSeq(),
                        result.status(), result.contentCrc()))));
    }

    // ------------------------------------------------------------------
    // control
    // ------------------------------------------------------------------

    private void onControl(DirectBuffer buffer, int offset, int length, Header header) {
        byte[] data = new byte[length];
        buffer.getBytes(offset, data);
        ControlMessage message;
        try {
            message = ControlMessageCodec.decode(data);
        } catch (RuntimeException e) {
            log.warn("bad control frame", e);
            return;
        }
        try {
            MsgType type = MsgType.fromId(message.msgType());
            switch (type) {
                case EPOCH_REQ -> handleEpoch(message);
                case WATERMARK_REQ -> handleWatermark(message);
                case READ_REQ -> handleRead(message);
                case BARRIER_REQ -> handleBarrier(message);
                case LOOKUP_REQ -> handleLookup(message);
                case HEALTH_REQ -> handleHealth(message);
                case WM_REPORT -> handleWmReport(message);
                case PUBLISHED_REPORT -> handlePublished(message);
                default -> log.warn("unexpected control message {}", type);
            }
        } catch (RuntimeException e) {
            log.error("control handler failed: msgType={}, corr={}",
                    message.msgType(), message.correlationId(), e);
        }
    }

    private void handleEpoch(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        try {
            long granted = epochs.grant(module);
            enqueue(ServerMessages.control(MsgType.EPOCH_RESP, granted, message.correlationId(),
                    ServerMessages.epochResp(granted, Status.OK)));
        } catch (IOException e) {
            log.error("failed to persist epoch for {}", module, e);
            enqueue(ServerMessages.control(MsgType.EPOCH_RESP, 0, message.correlationId(),
                    ServerMessages.epochResp(0, Status.IO_ERROR)));
        }
    }

    private void handleWatermark(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        long durableLinkSeq = store.maxLinkSeq(module, linkType);
        long durableOpSeq = store.durableOpSeq(module);
        long peerSnapshotRecv = watermarks.peerSnapshotRecv(module, LinkType.fromId(linkType));
        int state = store.faulted(module) ? 6 : 3;
        enqueue(ServerMessages.control(MsgType.WATERMARK_RESP, 0, message.correlationId(),
                ServerMessages.watermarkResp(durableLinkSeq, durableOpSeq,
                        peerSnapshotRecv, state)));
    }

    private void handleRead(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long fromOpSeq = body.getLong();
        int maxBytes = body.getInt();
        int maxRecords = body.getInt();
        List<byte[]> records = store.readRaw(module, fromOpSeq, maxBytes, maxRecords);
        int maxBody = config.maxMessageBytes() - SeqProtocol.CONTROL_HEADER_LEN;
        ByteArrayOutputStream chunk = new ByteArrayOutputStream();
        for (byte[] record : records) {
            if (chunk.size() > 0 && chunk.size() + record.length > maxBody) {
                enqueue(readResp(message.correlationId(), chunk.toByteArray(), true));
                chunk.reset();
            }
            chunk.writeBytes(record);
        }
        enqueue(readResp(message.correlationId(), chunk.toByteArray(), false));
    }

    private void handleBarrier(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        long appliedOpSeq = body.getLong();
        long durableOpSeq = store.durableOpSeq(module);
        Status status = appliedOpSeq == durableOpSeq
                ? Status.OK : Status.SNAPSHOT_NOT_QUIESCENT;
        enqueue(ServerMessages.control(MsgType.BARRIER_RESP, 0, message.correlationId(),
                ServerMessages.barrierResp(appliedOpSeq, durableOpSeq, status)));
    }

    private void handleLookup(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        long linkSeq = body.getLong();
        WalRecord record = store.lookup(module, linkType, linkSeq);
        byte[] encoded = record == null ? null : WalRecordCodec.encode(record);
        enqueue(ServerMessages.control(MsgType.LOOKUP_RESP, 0, message.correlationId(),
                ServerMessages.lookupResp(record == null ? 0 : record.opSeq(), encoded)));
    }

    private void handleHealth(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int state = store.faulted(module) ? 6 : 3;
        enqueue(ServerMessages.control(MsgType.HEALTH_RESP, 0, message.correlationId(),
                ServerMessages.healthResp(state, store.lastOpSeq(module),
                        store.durableOpSeq(module), 0, epochs.current(module))));
    }

    private void handleWmReport(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int linkType = body.get() & 0xFF;
        body.getLong();
        long snapshotRecvSeq = body.getLong();
        long epoch = body.getLong();
        if (!epochs.validate(module, epoch)) {
            return;
        }
        watermarks.reportSnapshotRecv(module, linkType, snapshotRecvSeq);
    }

    private void handlePublished(ControlMessage message) {
        ByteBuffer body = ServerMessages.wrap(message.body());
        ModuleId module = ModuleId.fromId(body.get() & 0xFF);
        int laneId = body.getInt();
        long publishedOpSeq = body.getLong();
        long epoch = body.getLong();
        if (!epochs.validate(module, epoch)) {
            return;
        }
        watermarks.reportPublished(module, laneId, publishedOpSeq);
    }

    private ControlMessage readResp(long correlationId, byte[] body, boolean more) {
        return new ControlMessage(MsgType.READ_RESP.id(), more ? 1 : 0, 0, correlationId, body);
    }

    private void enqueue(ControlMessage message) {
        outbound.add(ControlMessageCodec.encode(message));
    }

    private int drainOutbound() {
        int sent = 0;
        for (int i = 0; i < 256; i++) {
            byte[] data = outbound.peek();
            if (data == null) {
                break;
            }
            UnsafeBuffer buffer = new UnsafeBuffer(data);
            long result = ackPub.offer(buffer, 0, data.length);
            if (result < 0) {
                break;
            }
            outbound.poll();
            sent++;
        }
        return sent;
    }

    @Override
    public void close() {
        running.set(false);
        try {
            pollThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (pollThread.isAlive()) {
            pollThread.interrupt();
        }
        store.close();
        epochs.close();
        aeron.close();
        if (driver != null) {
            driver.close();
        }
    }
}
