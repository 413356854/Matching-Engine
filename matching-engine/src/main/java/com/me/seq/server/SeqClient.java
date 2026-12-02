package com.me.seq.server;

import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.ControlMessageCodec;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.Header;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.SleepingIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/** 同步客户端：append / epoch / barrier / lookup / read / watermark 上报。 */
public final class SeqClient implements AutoCloseable {

    private final Aeron aeron;
    private final Publication appendPub;
    private final Publication controlPub;
    private final Subscription ackSub;
    private final Map<Long, CompletableFuture<ControlMessage>> pending = new ConcurrentHashMap<>();
    private final Map<Long, ByteArrayOutputStream> readChunks = new ConcurrentHashMap<>();
    private final AtomicLong correlation = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread dispatcher;

    public SeqClient(SeqServerConfig config, long connectTimeoutMs) throws IOException {
        Aeron.Context context = new Aeron.Context()
                .aeronDirectoryName(config.aeronDir().toAbsolutePath().toString());
        this.aeron = Aeron.connect(context);
        this.appendPub = aeron.addPublication(config.channel(), config.appendStreamId());
        this.controlPub = aeron.addPublication(config.channel(), config.controlStreamId());
        this.ackSub = aeron.addSubscription(config.channel(), config.ackStreamId());
        waitConnected(appendPub, controlPub, connectTimeoutMs);
        this.dispatcher = new Thread(this::dispatchLoop, "seq-client-ack");
        this.dispatcher.setDaemon(true);
        this.dispatcher.start();
    }

    public long grantEpoch(ModuleId module, long timeoutMs) throws Exception {
        ControlMessage response = request(MsgType.EPOCH_REQ, controlPub, 0,
                ServerMessages.epochReq((byte) module.id(), 0), timeoutMs);
        ByteBuffer body = ServerMessages.wrap(response.body());
        long granted = body.getLong();
        Status status = Status.fromId(body.get() & 0xFF);
        if (status != Status.OK) {
            throw new IllegalStateException("epoch grant failed: " + status);
        }
        return granted;
    }

    public AppendResult append(WalRecord record, long epoch, long timeoutMs) throws Exception {
        ControlMessage response = request(MsgType.WAL_APPEND, appendPub, epoch,
                WalRecordCodec.encode(record), timeoutMs);
        return ServerMessages.decodeWalAck(response.body());
    }

    public BarrierResult barrier(ModuleId module, long appliedOpSeq, long timeoutMs)
            throws Exception {
        ControlMessage response = request(MsgType.BARRIER_REQ, controlPub, 0,
                ServerMessages.barrierReq((byte) module.id(), appliedOpSeq), timeoutMs);
        ByteBuffer body = ServerMessages.wrap(response.body());
        return new BarrierResult(body.getLong(), body.getLong(),
                Status.fromId(body.get() & 0xFF));
    }

    public WatermarkResult watermark(ModuleId module, LinkType linkType, long timeoutMs)
            throws Exception {
        ControlMessage response = request(MsgType.WATERMARK_REQ, controlPub, 0,
                ServerMessages.watermarkReq((byte) module.id(), (byte) linkType.id()), timeoutMs);
        ByteBuffer body = ServerMessages.wrap(response.body());
        return new WatermarkResult(body.getLong(), body.getLong(), body.getLong(),
                body.get() & 0xFF);
    }

    public WalRecord lookup(ModuleId module, LinkType linkType, long linkSeq, long timeoutMs)
            throws Exception {
        ControlMessage response = request(MsgType.LOOKUP_REQ, controlPub, 0,
                ServerMessages.lookupReq((byte) module.id(), (byte) linkType.id(), linkSeq),
                timeoutMs);
        ByteBuffer body = ServerMessages.wrap(response.body());
        body.getLong();
        boolean found = (body.get() & 0xFF) == 1;
        if (!found) {
            return null;
        }
        byte[] record = new byte[body.remaining()];
        body.get(record);
        return WalRecordCodec.decode(record);
    }

    public List<byte[]> readRaw(ModuleId module, long fromOpSeq, int maxBytes,
                                int maxRecords, long timeoutMs) throws Exception {
        ControlMessage response = request(MsgType.READ_REQ, controlPub, 0,
                ServerMessages.readReq((byte) module.id(), fromOpSeq, maxBytes, maxRecords),
                timeoutMs);
        byte[] data = response.body();
        List<byte[]> records = new ArrayList<>();
        int offset = 0;
        while (offset < data.length) {
            int total = WalRecordCodec.totalLength(java.util.Arrays.copyOfRange(
                    data, offset, data.length));
            byte[] record = new byte[total];
            System.arraycopy(data, offset, record, 0, total);
            records.add(record);
            offset += total;
        }
        return records;
    }

    public void reportSnapshotRecv(ModuleId module, LinkType linkType, long appliedRecvSeq,
                                   long snapshotRecvSeq, long epoch) {
        fire(MsgType.WM_REPORT, ServerMessages.wmReport((byte) module.id(),
                (byte) linkType.id(), appliedRecvSeq, snapshotRecvSeq, epoch));
    }

    public void reportPublished(ModuleId module, int laneId, long publishedOpSeq, long epoch) {
        fire(MsgType.PUBLISHED_REPORT, ServerMessages.publishedReport((byte) module.id(),
                laneId, publishedOpSeq, epoch));
    }

    private void fire(MsgType type, byte[] body) {
        ControlMessage message = new ControlMessage(type.id(), 0, 0,
                correlation.incrementAndGet(), body);
        send(controlPub, message, 5000);
    }

    private ControlMessage request(MsgType type, Publication publication, long epoch,
                                   byte[] body, long timeoutMs) throws Exception {
        long id = correlation.incrementAndGet();
        CompletableFuture<ControlMessage> future = new CompletableFuture<>();
        pending.put(id, future);
        try {
            send(publication, new ControlMessage(type.id(), 0, epoch, id, body), timeoutMs);
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("request " + type + " failed", e);
        } finally {
            pending.remove(id);
        }
    }

    private void send(Publication publication, ControlMessage message, long timeoutMs) {
        byte[] data = ControlMessageCodec.encode(message);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        UnsafeBuffer buffer = new UnsafeBuffer(data);
        while (System.nanoTime() < deadline) {
            if (publication.isConnected()) {
                long result = publication.offer(buffer, 0, data.length);
                if (result >= 0) {
                    return;
                }
            }
            try {
                Thread.sleep(0, 100_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while sending", e);
            }
        }
        throw new IllegalStateException("send timed out: connected=" + publication.isConnected());
    }

    private void dispatchLoop() {
        SleepingIdleStrategy idle =
                new SleepingIdleStrategy(TimeUnit.MICROSECONDS.toNanos(50));
        while (running.get()) {
            int work = ackSub.poll(this::onAck, 10);
            idle.idle(work);
        }
    }

    private void onAck(DirectBuffer buffer, int offset, int length, Header header) {
        byte[] data = new byte[length];
        buffer.getBytes(offset, data);
        ControlMessage message;
        try {
            message = ControlMessageCodec.decode(data);
        } catch (RuntimeException e) {
            return;
        }
        long id = message.correlationId();
        if (message.msgType() == MsgType.READ_RESP.id()) {
            ByteArrayOutputStream chunks =
                    readChunks.computeIfAbsent(id, ignored -> new ByteArrayOutputStream());
            chunks.writeBytes(message.body());
            if ((message.flags() & 1) != 0) {
                return;
            }
            readChunks.remove(id);
            ControlMessage combined = new ControlMessage(MsgType.READ_RESP.id(), 0,
                    message.writerEpoch(), id, chunks.toByteArray());
            CompletableFuture<ControlMessage> future = pending.get(id);
            if (future != null) {
                future.complete(combined);
            }
            return;
        }
        CompletableFuture<ControlMessage> future = pending.get(id);
        if (future != null) {
            future.complete(message);
        }
    }

    private static void waitConnected(Publication first, Publication second, long timeoutMs)
            throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (first.isConnected() && second.isConnected()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while waiting for Aeron connection", e);
            }
        }
        throw new IOException("Aeron publications did not connect within " + timeoutMs + "ms");
    }

    @Override
    public void close() {
        running.set(false);
        try {
            dispatcher.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        aeron.close();
    }

    public record BarrierResult(long appliedOpSeq, long durableOpSeq, Status status) {
    }

    public record WatermarkResult(long durableLinkSeq, long durableOpSeq,
                                  long peerSnapshotRecv, int state) {
    }
}
