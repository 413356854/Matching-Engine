package com.exchange.history;

import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.archive.codecs.SourceLocation;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * history 服务内嵌的 Aeron Archive 生命周期与录制/回放控制。
 *
 * <p>不修改 WAL 进程：Archive 以独立 agent 运行在 history JVM 内，通过共享的
 * {@code aeron.dir} 连接 WAL 进程的 MediaDriver（Aeron 支持 out-of-process Archive），
 * 因此可以直接录制同一驱动上的 IPC 发布流（1300+N / 1400+N）。</p>
 *
 * <p>recording 只增不减：长期运行需按 checkpoint 定期清理旧 recording（当前保留策略与
 * {@link HistoryArchiveConfig#archiveDir()} 同目录，属于后续运维项）。</p>
 */
public final class HistoryArchive implements AutoCloseable {

    /** Archive 中单条 recording 的元数据摘要；{@code stopPosition=-1} 表示仍在录制。 */
    public record RecordingInfo(
            long recordingId, long startPosition, long stopPosition, int streamId) {

        /** 是否仍在录制（stopPosition == NULL_POSITION）。 */
        public boolean active() {
            return stopPosition == AeronArchive.NULL_POSITION;
        }
    }

    private static final Logger LOG = System.getLogger(HistoryArchive.class.getName());
    private static final String REPLICATION_CHANNEL = "aeron:udp?endpoint=localhost:0";
    private static final String CONTROL_RESPONSE_CHANNEL = "aeron:udp?endpoint=localhost:0";
    private static final int RECORDING_LIST_LIMIT = 1_024;

    private final Archive archive;
    private final AeronArchive client;
    private final String sourceChannel;
    private final String replayChannel;
    private final AtomicInteger threadSequence = new AtomicInteger();

    private HistoryArchive(
            Archive archive,
            AeronArchive client,
            String sourceChannel,
            String replayChannel) {
        this.archive = archive;
        this.client = client;
        this.sourceChannel = sourceChannel;
        this.replayChannel = replayChannel;
    }

    public static HistoryArchive launch(
            Path aeronDir,
            HistoryArchiveConfig config,
            String sourceChannel,
            Aeron aeron) {
        if (aeronDir == null) {
            throw new IllegalArgumentException("aeronDir must not be null");
        }
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (sourceChannel == null || sourceChannel.isBlank()) {
            throw new IllegalArgumentException("sourceChannel must not be blank");
        }
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        Path absAeronDir = aeronDir.toAbsolutePath();
        Archive.Context archiveCtx = new Archive.Context()
                .aeronDirectoryName(absAeronDir.toString())
                .archiveDir(config.archiveDir().toFile())
                .controlChannel(config.controlChannel())
                .replicationChannel(REPLICATION_CHANNEL)
                .recordingEventsEnabled(false)
                .segmentFileLength(config.segmentFileLength())
                .fileSyncLevel(config.fileSyncLevel())
                .deleteArchiveOnStart(false)
                .errorHandler(error -> LOG.log(
                        Level.WARNING, "aeron archive error: {0}", error.getMessage(), error))
                .threadFactory(daemonThreadFactory());
        Archive launched = Archive.launch(archiveCtx);
        AeronArchive connected = null;
        try {
            AeronArchive.Context clientCtx = new AeronArchive.Context()
                    .aeron(aeron)
                    .controlRequestChannel(config.controlChannel())
                    .controlResponseChannel(CONTROL_RESPONSE_CHANNEL)
                    .clientName("history-archive-client");
            connected = AeronArchive.connect(clientCtx);
            return new HistoryArchive(launched, connected, sourceChannel, config.replayChannel());
        } catch (RuntimeException e) {
            if (connected != null) {
                try {
                    connected.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
            }
            try {
                launched.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            throw e;
        }
    }

    private static ThreadFactory daemonThreadFactory() {
        AtomicInteger sequence = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, "history-aeron-archive-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * 开始录制指定源 Stream。重复调用（同一 Archive 内已有活动订阅）视为成功。
     */
    public void startRecording(int streamId) {
        try {
            client.startRecording(sourceChannel, streamId, SourceLocation.LOCAL);
        } catch (ArchiveException e) {
            if (e.errorCode() == ArchiveException.ACTIVE_SUBSCRIPTION) {
                return;
            }
            throw e;
        }
    }

    /** 列出该源 Stream 在 Archive 中的全部 recording（按 recordingId 升序）。 */
    public List<RecordingInfo> listRecordings(int streamId) {
        List<RecordingInfo> recordings = new ArrayList<>();
        client.listRecordingsForUri(
                0L,
                RECORDING_LIST_LIMIT,
                sourceChannel,
                streamId,
                (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp,
                        startPosition, stopPosition, initialTermId, segmentFileLength,
                        termBufferLength, mtuLength, sessionId, descriptorStreamId,
                        strippedChannel, originalChannel, sourceIdentity) -> {
                    if (descriptorStreamId == streamId) {
                        recordings.add(new RecordingInfo(
                                recordingId, startPosition, stopPosition, descriptorStreamId));
                    }
                });
        recordings.sort(Comparator.comparingLong(RecordingInfo::recordingId));
        return recordings;
    }

    /**
     * 从 {@code position} 开始回放 recording 并持续跟随仍在录制的流。
     *
     * @return replay session id（低 32 位为回放消息的 image sessionId）
     */
    public long startReplay(long recordingId, long position, int replayStreamId) {
        return client.startReplay(
                recordingId,
                position,
                AeronArchive.REPLAY_ALL_AND_FOLLOW,
                replayChannel,
                replayStreamId);
    }

    public void stopReplay(long replaySessionId) {
        try {
            client.stopReplay(replaySessionId);
        } catch (RuntimeException e) {
            LOG.log(Level.DEBUG, "stopReplay ignored: session={0} ({1})",
                    replaySessionId, e.getMessage());
        }
    }

    public String sourceChannel() {
        return sourceChannel;
    }

    public String replayChannel() {
        return replayChannel;
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "close aeron archive client failed: {0}", e.getMessage());
        }
        try {
            archive.close();
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "close aeron archive failed: {0}", e.getMessage());
        }
    }
}
