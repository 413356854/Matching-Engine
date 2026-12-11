package com.me.seq.receiver;

import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.RawWalRecord;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 序列号模块的持久化存储：按接收方模块（account / order）分目录，目录内再按
 * 出站链路（sender-link）分文件，append-only。
 *
 * <p>目录与文件名：
 * <pre>
 *   account/admin-deposit-1-1000.log
 *   account/order-freeze-1-1000.log
 *   account/order-settle-1-1000.log
 *   order/account-freeze-ack-1-1000.log
 *   order/account-settle-ack-1-1000.log
 *   order/account-account-applied-1-1000.log
 *   order/order-opseq-1-1000.log
 *   opseq/account-input-1-1000.log
 * </pre>
 * 链路文件名上的区间是接收方侧链路序号（recvSeq，即记录头里的 linkSeq），每段覆盖
 * {@link #RECV_SEQ_PER_FILE} 个序号，恢复时按 linkSeq 区间定位参数块文件。
 *
 * <p>ORDER 模块的每一次输入（Kafka 命令 / 撤单、ACCOUNT/FREEZE_ACK、无出站链路的
 * journal）都会在 {@code order/order-opseq-<start>-<end>.log} 写一行
 * {@link OrderWalIndexEntry}，只保留 opSeq + 输入定位（topic/partition/offset 或
 * linkType/linkSeq）；参数块仍在各链路文件里。原 {@code opseq/order-input-*}
 * 不再写入。账户 / admin 的无链路输入仍写 {@code opseq/<module>-input-<start>-<end>.log}。
 * 没有归属目录的链路（DEPOSIT_ACK）仍然不落盘。
 *
 * <p>例外：{@code ACCOUNT_APPLIED} 是账户模块的 apply-order journal，没有真实接收方；
 * 记录头里的 linkSeq 复用 account opSeq，用于分段和单调游标。
 *
 * <p>每个目录维护一个日志序号：{@code accountLogSeq} / {@code orderLogSeq}。记录写入
 * 目录时按到达顺序分配该目录的下一个序号，并写入 WAL 头的 logSeq 字段；重启扫描
 * 目录取最大值恢复。写失败允许序号空洞，只保证单调。
 *
 * <p>写入与刷盘分离：{@link #appendBatch} 把记录写进操作系统页缓存，写完后立即推进
 * (module, linkType) 链路水位；索引与读取可见性在 {@link #forcePending()} 刷盘成功后
 * 才建立。水位查询不再等待 fsync，刷盘只用于读取可见性与重启恢复。
 *
 * <p>线程模型：{@link #appendRawBatch} 与查询在 seq-receiver-poll 线程，
 * {@link #forcePending()} 在 seq-wal-flusher 线程。切段只切换写 channel 并把旧
 * channel 放进 retired 队列，由 flusher 统一 force + close；poll 线程不再执行
 * 切段 fsync。append 与 force 只在 pending / retired 快照时短暂互斥，索引结构由
 * {@code indexLock} 串行化；因此 force 不再阻塞 ingest 与水位查询。
 *
 * <p>每条记录是「4 字节大端长度 + {@link WalRecordCodec} 字节」。
 *
 * <p>旧版根目录日志（{@code account-*-*.log} / {@code order-*-*.log} / {@code <module>.log}）
 * 不再读取也不追加；启动时保留原文件并告警，需要干净水位时移走它们。
 *
 * <p>重启时扫描新目录重建水位，遇到 torn tail / 损坏记录就截断到最后一个完整记录。
 */
public final class SeqRecordStore implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SeqRecordStore.class);

    private static final int LENGTH_PREFIX_BYTES = Integer.BYTES;

    /** 每个日志文件覆盖的 recvSeq 范围大小（按序号值，不是记录条数）。 */
    static final long RECV_SEQ_PER_FILE = 1_000L;

    private final Map<LinkType, LinkLog> linkLogs = new EnumMap<>(LinkType.class);
    private final List<LinkLog> allLinks = new ArrayList<>();
    private final Map<ModuleId, List<RecordMeta>> moduleRecords = new EnumMap<>(ModuleId.class);
    /**
     * 模块 opSeq → 该 opSeq 的全部记录（按写入 logSeq 排序）。
     *
     * <p>同一 opSeq 可能对应多条记录：账户模块的 APPLY_ORDER journal + 冻结回执共享
     * 同一个 account opSeq；回放按 opSeq 从快照水位 +1 逐一推进时必须把它们放在一起。
     */
    private final Map<ModuleId, TreeMap<Long, List<RecordMeta>>> moduleOpSeq =
            new EnumMap<>(ModuleId.class);
    private final Map<ModuleId, AtomicLong> maxOpSeq = new EnumMap<>(ModuleId.class);
    /** 没有出站链路（linkType=0）的输入记录：按模块 opSeq 分文件，供 WAL 完整回放。 */
    private final Map<ModuleId, InputLog> inputLogs = new EnumMap<>(ModuleId.class);
    private final ConcurrentHashMap<LinkKey, AtomicLong> maxLinkSeq = new ConcurrentHashMap<>();
    private final RecipientLog accountLog;
    private final RecipientLog orderLog;
    /** ORDER 模块 WAL 索引：order/order-opseq-<start>-<end>.log，替代原 opseq/order-input-*。 */
    private final OrderWalIndexLog orderIndex;
    /**
     * 串行化刷盘：{@link #forcePending()} 由独立的 flusher 线程调用，测试 / 压测工具
     * 也可能直接调用，两批 pending 不能交错提交。
     */
    private final Object forceLock = new Object();
    /**
     * 保护 {@link #moduleRecords} / {@link #moduleOpSeq}：索引由 flusher 线程在刷盘成功后
     * 建立，query 线程在读取时遍历，两者不能并发。读路径只在持有该锁时访问这两个结构。
     */
    private final Object indexLock = new Object();

    public SeqRecordStore(Path dir) throws IOException {
        Files.createDirectories(dir);
        warnLegacyRootFiles(dir);
        this.accountLog = new RecipientLog(dir.resolve("account"), ModuleId.ACCOUNT);
        this.orderLog = new RecipientLog(dir.resolve("order"), ModuleId.ORDER);
        for (LinkLog link : accountLog.links()) {
            linkLogs.put(link.type(), link);
            allLinks.add(link);
        }
        for (LinkLog link : orderLog.links()) {
            linkLogs.put(link.type(), link);
            allLinks.add(link);
        }
        Path opSeqDir = dir.resolve("opseq");
        Files.createDirectories(opSeqDir);
        // ORDER 的非链路输入改由 order/order-opseq-* 索引承载，不再写 opseq/order-input-*；
        // account / admin 的非链路输入保持原 InputLog。
        for (ModuleId module : List.of(ModuleId.ACCOUNT, ModuleId.ADMIN)) {
            inputLogs.put(module, new InputLog(opSeqDir, module));
        }
        this.orderIndex = new OrderWalIndexLog(dir.resolve("order"),
                opSeq -> updateMaxOpSeq(ModuleId.ORDER, opSeq));
        List<RecordMeta> recovered = new ArrayList<>();
        recovered.addAll(accountLog.recover());
        recovered.addAll(orderLog.recover());
        for (InputLog inputLog : inputLogs.values()) {
            recovered.addAll(inputLog.recover());
        }
        orderIndex.recover();
        // 不同目录的 logSeq 互不相干，但每个发送模块的记录只落在一个目录，
        // 按 logSeq 排序不会打乱同一模块内的写入顺序（同一目录内严格递增）。
        recovered.sort(Comparator.comparingLong(RecordMeta::logSeq));
        // 无链路输入日志与链路文件共用发送方目录的 logSeq；重启后要把目录计数器
        // 恢复到这些记录的最大值，否则新记录会复用已存在的 logSeq。
        long maxAccountLogSeq = 0;
        long maxOrderLogSeq = 0;
        for (RecordMeta meta : recovered) {
            if (recipientForSender(meta.module()) == accountLog) {
                maxAccountLogSeq = Math.max(maxAccountLogSeq, meta.logSeq());
            } else {
                maxOrderLogSeq = Math.max(maxOrderLogSeq, meta.logSeq());
            }
        }
        accountLog.restoreLogSeq(maxAccountLogSeq);
        orderLog.restoreLogSeq(maxOrderLogSeq);
        for (RecordMeta meta : recovered) {
            index(meta);
        }
    }

    /**
     * 追加一批完整 {@link WalRecord}（测试 / 非热路径）：编码成带前缀的原始帧后走
     * {@link #appendRawBatch(List)}。在线路径直接用 Aeron 收到的原始帧，不经过本方法。
     */
    public int appendBatch(List<WalRecord> records) throws IOException {
        if (records == null || records.isEmpty()) {
            return 0;
        }
        List<RawWalRecord> raw = new ArrayList<>(records.size());
        for (WalRecord record : records) {
            raw.add(RawWalRecord.of(record));
        }
        return appendRawBatch(raw);
    }

    /**
     * 追加一批原始 WAL 帧（在线路径）：按接收方目录分配 logSeq，再严格按 logSeq
     * 顺序逐条写入页缓存（跨链路文件交错），写完后立即推进链路水位；不刷盘。
     *
     * <p>帧格式已经是 {@code 4 字节大端长度 + WAL payload}，写盘时只 patch
     * logSeq + CRC，不再 decode / 重新 encode body。没有接收方的记录直接跳过。
     *
     * <p>调用方仍需在满足刷盘间隔后调用 {@link #forcePending()}；刷盘成功前这些记录
     * 不出现在读取 / 查找结果里。
     *
     * @return 写入页缓存的记录数
     */
    public int appendRawBatch(List<RawWalRecord> records) throws IOException {
        if (records == null || records.isEmpty()) {
            return 0;
        }
        List<Routed> routed = new ArrayList<>(records.size());
        List<RoutedInput> inputs = new ArrayList<>();
        List<OrderWalIndexEntry> indexEntries = new ArrayList<>();
        for (RawWalRecord record : records) {
            int linkTypeId = record.linkType();
            ModuleId module = ModuleId.fromId(record.module());
            if (module == ModuleId.ORDER) {
                // ORDER 的每一次输入都进 order-opseq-* 索引；linkType=0 的输入
                // （journal / 无输出完成记录 / 被拒绝的命令）只保留索引，
                // 不再写 opseq/order-input-*。
                OrderWalIndexEntry entry = record.toOrderIndexEntry();
                if (entry != null) {
                    indexEntries.add(entry);
                }
                if (linkTypeId == 0) {
                    continue;
                }
            } else if (linkTypeId == 0) {
                // 没有出站链路的输入（如无清算命令的冻结回执）也属于 WAL：
                // 不落盘会让 opSeq 回放漏掉委托状态推进（ACCEPTED → PAID / 入簿）。
                InputLog inputLog = inputLogs.get(module);
                if (inputLog != null) {
                    inputs.add(new RoutedInput(record, inputLog,
                            recipientForSender(module).nextLogSeq()));
                }
                continue;
            }
            LinkType linkType;
            try {
                linkType = LinkType.fromId(linkTypeId);
            } catch (IllegalArgumentException e) {
                throw new IOException("unknown link type: " + linkTypeId, e);
            }
            LinkLog linkLog = linkLogs.get(linkType);
            if (linkLog == null) {
                // DEPOSIT_ACK 等暂无归属目录的链路。
                continue;
            }
            if (record.module() != linkType.sender().id()) {
                throw new IOException("WAL record module " + record.module()
                        + " is not sender of " + linkType);
            }
            if (record.linkSeq() < 1) {
                throw new IOException("WAL record recvSeq must be >= 1 for " + linkType
                        + ": " + record.linkSeq());
            }
            RecipientLog recipient = switch (linkType.receiver()) {
                case ACCOUNT -> accountLog;
                case ORDER -> orderLog;
                default -> throw new IOException("no log folder for " + linkType);
            };
            routed.add(new Routed(record, linkLog, recipient.nextLogSeq()));
        }
        if (routed.isEmpty() && inputs.isEmpty() && indexEntries.isEmpty()) {
            return 0;
        }
        // 严格按 logSeq 顺序跨链路落盘。不能先按链路分组再整组写：同一 poll 批次里
        // 若 FREEZE_ACK 组排在 ACCOUNT_APPLIED 组之前，进程在两组之间被杀就会留下
        // 「较大 logSeq 已落盘、较小 logSeq 缺失」的跨文件非前缀尾，WAL 回放按
        // opSeq 连续校验时直接失败。按 logSeq 逐条写保证崩溃后磁盘上只可能是前缀，
        // 剩余 torn tail 由启动扫描按文件尾部截断。
        routed.sort(Comparator.comparingLong(Routed::logSeq));
        inputs.sort(Comparator.comparingLong(RoutedInput::logSeq));
        List<RecordMeta> written = new ArrayList<>(routed.size() + inputs.size());
        int routedIndex = 0;
        int inputIndex = 0;
        while (routedIndex < routed.size() || inputIndex < inputs.size()) {
            if (inputIndex >= inputs.size()
                    || (routedIndex < routed.size()
                            && routed.get(routedIndex).logSeq()
                                    < inputs.get(inputIndex).logSeq())) {
                Routed item = routed.get(routedIndex);
                written.add(item.linkLog().append(item.record(), item.logSeq()));
                routedIndex++;
            } else {
                RoutedInput item = inputs.get(inputIndex);
                written.add(item.inputLog().append(item.record(), item.logSeq()));
                inputIndex++;
            }
        }
        for (RecordMeta meta : written) {
            updateLinkWatermark(meta.linkType(), meta.linkSeq());
        }
        if (!indexEntries.isEmpty()) {
            orderIndex.appendAll(indexEntries);
        }
        return written.size();
    }

    /**
     * 无出站链路记录使用的目录：与发送方其他出站记录落在同一个接收方目录，
     * 这样 logSeq 仍由该目录统一分配，重启排序不会打乱写入顺序。
     */
    private RecipientLog recipientForSender(ModuleId module) {
        return module == ModuleId.ACCOUNT ? orderLog : accountLog;
    }

    /**
     * 把所有已写入页缓存、尚未刷盘的记录刷入磁盘，刷盘成功后才建立索引。
     *
     * <p>本方法由 {@code seq-wal-flusher} 线程周期调用（不在 {@code seq-receiver-poll}
     * 线程上）：{@code force} 期间 poll 线程可以继续 append 与应答查询；切段只换
     * channel，旧 channel 由本方法统一 force + close，poll 线程不再等待 IO 锁。
     *
     * @return 本次提交（已 durable）的记录数
     */
    public int forcePending() throws IOException {
        synchronized (forceLock) {
            // 索引可能在没有任何链路 / 输入记录时也有新条目（linkType=0 的 ORDER 输入），
            // 必须在 early return 之前刷盘并推进 maxOpSeq。
            orderIndex.forcePending();
            List<RecordMeta> batch = new ArrayList<>();
            for (LinkLog link : allLinks) {
                batch.addAll(link.forcePending());
            }
            for (InputLog inputLog : inputLogs.values()) {
                batch.addAll(inputLog.forcePending());
            }
            if (batch.isEmpty()) {
                return 0;
            }
            batch.sort(Comparator.comparingLong(RecordMeta::logSeq));
            synchronized (indexLock) {
                for (RecordMeta meta : batch) {
                    index(meta);
                }
            }
            return batch.size();
        }
    }

    /** 已写入页缓存的最大链路序号；没有记录时返回 0。 */
    public long maxLinkSeq(ModuleId module, int linkType) {
        AtomicLong value = maxLinkSeq.get(new LinkKey(module, linkType));
        return value == null ? 0 : value.get();
    }

    /** account 目录最后分配的日志序号；没有记录时返回 0。 */
    public long accountLogSeq() {
        return accountLog.logSeq();
    }

    /** order 目录最后分配的日志序号；没有记录时返回 0。 */
    public long orderLogSeq() {
        return orderLog.logSeq();
    }

    /**
     * 按 opSeq 升序读取 opSeq >= fromOpSeq 的记录，受 maxBytes / maxRecords 限制。
     *
     * <p>同一 opSeq 的多条记录作为一组完整返回：账户模块的 APPLY_ORDER journal 与
     * 冻结回执共享一个 opSeq，分页游标用「最后一条记录的 opSeq + 1」，组内记录不能被
     * 拆到两次响应里，否则客户端会把同 opSeq 的后半组跳过。
     */
    public ReadResult readRaw(ModuleId module, long fromOpSeq, int maxBytes, int maxRecords) {
        synchronized (indexLock) {
            TreeMap<Long, List<RecordMeta>> byOpSeq = moduleOpSeq.get(module);
            if (byOpSeq == null || maxBytes <= 0 || maxRecords <= 0) {
                return new ReadResult(List.of(), false);
            }
            return readFromOpSeq(byOpSeq, fromOpSeq, maxBytes, maxRecords);
        }
    }

    /**
     * 读取一条链路在 [fromLinkSeq, toLinkSeq] 闭区间内的参数块。
     *
     * <p>只访问覆盖该区间的链路文件：每条记录元数据都带 segmentStart，
     * {@code LinkLog.channelFor} 按 {@code <sender>-<link>-<start>-<end>.log} 打开对应
     * 文件，不会扫描模块全部 WAL。
     */
    public ReadResult readByLinkSeq(ModuleId module, int linkType, long fromLinkSeq,
                                    long toLinkSeq, int maxBytes, int maxRecords) {
        if (maxBytes <= 0 || maxRecords <= 0 || fromLinkSeq < 1 || toLinkSeq < fromLinkSeq) {
            return new ReadResult(List.of(), false);
        }
        LinkType type;
        try {
            type = LinkType.fromId(linkType);
        } catch (IllegalArgumentException e) {
            return new ReadResult(List.of(), false);
        }
        if (type.sender() != module) {
            return new ReadResult(List.of(), false);
        }
        LinkLog linkLog = linkLogs.get(type);
        if (linkLog == null) {
            return new ReadResult(List.of(), false);
        }
        return linkLog.readRange(fromLinkSeq, toLinkSeq, maxBytes, maxRecords);
    }

    private ReadResult readFromOpSeq(TreeMap<Long, List<RecordMeta>> byOpSeq, long fromOpSeq,
                                     int maxBytes, int maxRecords) {
        List<byte[]> result = new ArrayList<>();
        int bytes = 0;
        for (Map.Entry<Long, List<RecordMeta>> entry : byOpSeq.tailMap(fromOpSeq, true)
                .entrySet()) {
            List<RecordMeta> group = entry.getValue();
            // 组内记录必须一起返回；只在组边界判断限额。
            for (RecordMeta meta : group) {
                byte[] data;
                try {
                    data = readRecord(meta);
                } catch (IOException e) {
                    return new ReadResult(result, false);
                }
                if (data == null) {
                    return new ReadResult(result, false);
                }
                result.add(data);
                bytes += data.length;
            }
            Long next = byOpSeq.higherKey(entry.getKey());
            if (next != null && (result.size() >= maxRecords || bytes >= maxBytes)) {
                return new ReadResult(result, true);
            }
        }
        return new ReadResult(result, false);
    }

    /**
     * 按写入顺序读取 logSeq >= fromLogSeq 的记录，受 maxBytes / maxRecords 限制。
     *
     * <p>同一模块的记录都落在同一个接收方目录，{@code logSeq} 严格递增且唯一；因此它
     * 可以作为翻页游标，即使一条输入产生多条 WAL 记录（例如 apply-order + ack）共享
     * 同一个 opSeq 也不会重复 / 遗漏。
     */
    public ReadResult readRawByLogSeq(ModuleId module, long fromLogSeq, int maxBytes,
                                      int maxRecords) {
        synchronized (indexLock) {
            List<RecordMeta> records = moduleRecords.get(module);
            if (records == null || maxBytes <= 0 || maxRecords <= 0) {
                return new ReadResult(List.of(), false);
            }
            return readFrom(records, firstLogSeqAtOrAfter(records, fromLogSeq), maxBytes,
                    maxRecords);
        }
    }

    /** 二分查找第一条 logSeq >= fromLogSeq 的记录下标；moduleRecords 按 logSeq 升序。 */
    private static int firstLogSeqAtOrAfter(List<RecordMeta> records, long fromLogSeq) {
        int low = 0;
        int high = records.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (records.get(mid).logSeq() < fromLogSeq) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    private ReadResult readFrom(List<RecordMeta> records, int index, int maxBytes,
                                int maxRecords) {
        List<byte[]> result = new ArrayList<>();
        int bytes = 0;
        while (index < records.size()) {
            RecordMeta meta = records.get(index);
            if (result.size() >= maxRecords) {
                return new ReadResult(result, true);
            }
            // 单条记录可能大于请求的 maxBytes：只要当前为空就允许它单独返回。
            if (bytes > 0 && bytes + meta.length() > maxBytes) {
                return new ReadResult(result, true);
            }
            byte[] data;
            try {
                data = readRecord(meta);
            } catch (IOException e) {
                return new ReadResult(result, false);
            }
            if (data == null) {
                return new ReadResult(result, false);
            }
            result.add(data);
            bytes += data.length;
            index++;
        }
        return new ReadResult(result, false);
    }

    /** 按 (module, linkType, linkSeq) 查找记录字节；没有时返回 null。 */
    public byte[] lookup(ModuleId module, int linkType, long linkSeq) {
        LinkType type;
        try {
            type = LinkType.fromId(linkType);
        } catch (IllegalArgumentException e) {
            return null;
        }
        if (type.sender() != module) {
            return null;
        }
        LinkLog linkLog = linkLogs.get(type);
        return linkLog == null ? null : linkLog.lookup(linkSeq);
    }

    /** 该模块已持久化的最大 opSeq；没有记录时返回 0。 */
    public long maxOpSeq(ModuleId module) {
        AtomicLong value = maxOpSeq.get(module);
        return value == null ? 0 : value.get();
    }

    /** 从 order/order-opseq-* 读取 ORDER 输入索引。 */
    public OrderIndexPage readOrderIndex(long fromOpSeq, int maxBytes, int maxRecords) {
        return orderIndex.read(fromOpSeq, maxBytes, maxRecords);
    }

    @Override
    public void close() {
        for (LinkLog link : allLinks) {
            link.close();
        }
        for (InputLog inputLog : inputLogs.values()) {
            inputLog.close();
        }
        orderIndex.close();
    }

    private void index(RecordMeta meta) {
        LinkLog linkLog = meta.linkType() == null ? null : linkLogs.get(meta.linkType());
        if (linkLog != null) {
            linkLog.index(meta);
        }
        ModuleId module = meta.module();
        moduleRecords.computeIfAbsent(module, ignored -> new ArrayList<>()).add(meta);
        moduleOpSeq.computeIfAbsent(module, ignored -> new TreeMap<>())
                .computeIfAbsent(meta.opSeq(), ignored -> new ArrayList<>()).add(meta);
        updateMaxOpSeq(module, meta.opSeq());
        // 重启恢复时从这里重建链路水位；在线刷盘时 append 已推进，重复取 max 无副作用。
        updateLinkWatermark(meta.linkType(), meta.linkSeq());
    }

    /** 记录已刷盘的 maxOpSeq；ORDER 索引与链路记录共用同一个水位。 */
    private void updateMaxOpSeq(ModuleId module, long opSeq) {
        maxOpSeq.computeIfAbsent(module, ignored -> new AtomicLong())
                .accumulateAndGet(opSeq, Math::max);
    }

    private void updateLinkWatermark(LinkType linkType, long linkSeq) {
        if (linkType == null || linkSeq <= 0) {
            return;
        }
        maxLinkSeq.computeIfAbsent(new LinkKey(linkType.sender(), linkType.id()),
                        ignored -> new AtomicLong())
                .accumulateAndGet(linkSeq, Math::max);
    }

    /** 按记录来源分派到链路文件或无链路输入日志。 */
    private byte[] readRecord(RecordMeta meta) throws IOException {
        if (meta.linkType() != null) {
            LinkLog linkLog = linkLogs.get(meta.linkType());
            return linkLog == null ? null : linkLog.readRecord(meta);
        }
        InputLog inputLog = inputLogs.get(meta.module());
        return inputLog == null ? null : inputLog.readRecord(meta);
    }

    /** 旧版根目录日志已不再读取；有残留时提示移走，避免误以为水位被继承。 */
    private static void warnLegacyRootFiles(Path dir) throws IOException {
        boolean legacy = false;
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path path : stream.toList()) {
                if (Files.isRegularFile(path) && path.getFileName().toString().endsWith(".log")) {
                    legacy = true;
                    break;
                }
            }
        }
        if (legacy) {
            log.warn("ignoring legacy seq WAL files in {}; new layout writes to {}/account "
                    + "and {}/order", dir, dir, dir);
        }
    }

    /** 一次读取的结果；{@code hasMore} 表示后面还有符合 fromOpSeq 的记录。 */
    public record ReadResult(List<byte[]> records, boolean hasMore) {

        public ReadResult {
            records = records == null ? List.of() : List.copyOf(records);
        }
    }

    private record LinkKey(ModuleId module, int linkType) {
    }

    private record Routed(RawWalRecord record, LinkLog linkLog, long logSeq) {
    }

    /** 无出站链路的输入记录：写模块 opSeq 日志，不占用链路序号。 */
    private record RoutedInput(RawWalRecord record, InputLog inputLog, long logSeq) {
    }

    /** 一个接收方目录：account 或 order，维护该目录的日志序号。 */
    private static final class RecipientLog {

        private final AtomicLong logSeq = new AtomicLong();
        private final List<LinkLog> links;

        private RecipientLog(Path dir, ModuleId recipient) throws IOException {
            Files.createDirectories(dir);
            List<LinkType> types = switch (recipient) {
                case ACCOUNT -> List.of(LinkType.DEPOSIT, LinkType.FREEZE, LinkType.SETTLE);
                case ORDER -> List.of(LinkType.FREEZE_ACK, LinkType.SETTLE_ACK,
                        LinkType.ACCOUNT_APPLIED);
                default -> throw new IllegalArgumentException(
                        "no log folder for " + recipient);
            };
            List<LinkLog> logs = new ArrayList<>(types.size());
            for (LinkType type : types) {
                logs.add(new LinkLog(dir, type));
            }
            this.links = List.copyOf(logs);
        }

        private List<LinkLog> links() {
            return links;
        }

        private long nextLogSeq() {
            return logSeq.incrementAndGet();
        }

        private long logSeq() {
            return logSeq.get();
        }

        /** 重启恢复：并入无链路输入日志占用的 logSeq。 */
        private void restoreLogSeq(long value) {
            logSeq.accumulateAndGet(value, Math::max);
        }

        private List<RecordMeta> recover() throws IOException {
            List<RecordMeta> all = new ArrayList<>();
            for (LinkLog link : links) {
                all.addAll(link.recover());
            }
            all.sort(Comparator.comparingLong(RecordMeta::logSeq));
            long last = 0;
            for (RecordMeta meta : all) {
                last = Math.max(last, meta.logSeq());
            }
            logSeq.set(last);
            return all;
        }
    }

    /** 一条出站链路的日志段集合；文件名前缀为 {@code <sender>-<link>-}。 */
    private static final class LinkLog {

        private final Path dir;
        private final LinkType type;
        private final String filePrefix;
        /** 串行化 forcePending，避免两次刷盘重复提交同一批 pending。 */
        private final Object forceLock = new Object();
        private final List<RecordMeta> pending = new ArrayList<>();
        /**
         * 已切走、等待 flusher 刷盘并关闭的旧段 channel。
         *
         * <p>append 切段时只切换 {@link #writeChannel} 并把旧 channel 放进本队列，
         * 不在 seq-receiver-poll 线程上 force / close；{@link #forcePending()} 在
         * seq-wal-flusher 线程上统一 force + close。新记录继续写新 channel。
         */
        private final Deque<FileChannel> retired = new ArrayDeque<>();
        /** linkSeq → 记录元数据；按 linkSeq 有序，用于闭区间读取。 */
        private final TreeMap<Long, RecordMeta> byLinkSeq = new TreeMap<>();
        /** 非当前段的只读 channel，按需打开；键为段起点。 */
        private final Map<Long, FileChannel> readChannels = new HashMap<>();
        /** 当前追加段的 channel；切段时才切换。 */
        private FileChannel writeChannel;
        private long writeSegmentStart = -1;
        private long writeSegmentSize;

        private LinkLog(Path dir, LinkType type) {
            this.dir = dir;
            this.type = type;
            String sender = type.sender().name().toLowerCase(Locale.ROOT);
            String link = type.name().toLowerCase(Locale.ROOT).replace('_', '-');
            this.filePrefix = sender + "-" + link + "-";
        }

        private LinkType type() {
            return type;
        }

        /**
         * 追加一条原始 WAL 帧。调用方（{@link SeqRecordStore#appendRawBatch}）已按
         * logSeq 顺序逐条调用，因此跨链路文件写盘顺序与 logSeq 一致，崩溃后磁盘上
         * 只出现前缀。
         *
         * <p>写盘时只 {@link RawWalRecord#assignLogSeq(long)} patch logSeq + CRC，
         * 不再 decode / 重新 encode body。
         */
        private synchronized RecordMeta append(RawWalRecord record, long logSeq)
                throws IOException {
            record.assignLogSeq(logSeq);
            long segmentStart = segmentStart(record.linkSeq());
            FileChannel channel = writable(segmentStart);
            long position = writeSegmentSize;
            long payloadOffset = position + LENGTH_PREFIX_BYTES;
            // 一次写入「4 字节长度前缀 + WAL payload」；frame 由本记录独占。
            writeFully(ByteBuffer.wrap(record.frame()), channel, position);
            writeSegmentSize = position + record.frame().length;
            RecordMeta meta = new RecordMeta(type.sender(), type, record.opSeq(),
                    record.linkSeq(), logSeq, segmentStart, payloadOffset,
                    record.payloadLength());
            pending.add(meta);
            return meta;
        }

        /**
         * 刷盘本链路已写入页缓存的记录。
         *
         * <p>先 force 所有已切走的旧段 channel，再 force 当前段；两者都成功后，
         * 本批 pending 才算 durable。旧段由 flusher 在本方法里 force + close，
         * seq-receiver-poll 的切段路径不再同步 force。
         *
         * <p>{@code force} 不持 {@code this}（append 的监视器）：只在本方法开头短暂
         * 取一次 pending / retired / writeChannel 快照，force 期间 append 可以继续
         * 写当前段。
         */
        private List<RecordMeta> forcePending() throws IOException {
            synchronized (forceLock) {
                List<RecordMeta> batch;
                List<FileChannel> retiredSnapshot;
                FileChannel current;
                synchronized (this) {
                    if (pending.isEmpty() && retired.isEmpty()) {
                        return List.of();
                    }
                    batch = new ArrayList<>(pending);
                    pending.clear();
                    retiredSnapshot = new ArrayList<>(retired);
                    retired.clear();
                    current = writeChannel;
                }
                try {
                    for (FileChannel channel : retiredSnapshot) {
                        channel.force(false);
                    }
                    if (current != null) {
                        current.force(false);
                    }
                } catch (IOException e) {
                    synchronized (this) {
                        pending.addAll(0, batch);
                        for (int i = retiredSnapshot.size() - 1; i >= 0; i--) {
                            retired.addFirst(retiredSnapshot.get(i));
                        }
                    }
                    throw e;
                }
                for (FileChannel channel : retiredSnapshot) {
                    try {
                        channel.close();
                    } catch (IOException e) {
                        log.error("failed to close retired seq WAL segment", e);
                    }
                }
                return batch;
            }
        }

        private List<RecordMeta> recover() throws IOException {
            List<Path> segments = new ArrayList<>();
            try (Stream<Path> stream = Files.list(dir)) {
                for (Path path : stream.toList()) {
                    if (Files.isRegularFile(path) && segmentStartOf(path) >= 0) {
                        segments.add(path);
                    }
                }
            }
            segments.sort(Comparator.comparingLong(this::segmentStartOf));
            List<RecordMeta> recovered = new ArrayList<>();
            for (Path path : segments) {
                long segmentStart = segmentStartOf(path);
                recoverFile(path, segmentStart, segmentStart + RECV_SEQ_PER_FILE - 1, recovered);
            }
            return recovered;
        }

        /** 读取一个日志文件并重建索引；torn tail 截断到最后一条完整记录。 */
        private void recoverFile(Path file, long segmentStart, long lastRecvSeq,
                                 List<RecordMeta> recovered) throws IOException {
            try (FileChannel channel = FileChannel.open(file,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long fileSize = channel.size();
                long position = 0;
                while (position + LENGTH_PREFIX_BYTES <= fileSize) {
                    ByteBuffer header = ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                            .order(ByteOrder.BIG_ENDIAN);
                    if (!readFully(channel, header, position)) {
                        break;
                    }
                    header.flip();
                    int length = header.getInt();
                    if (length <= 0 || position + LENGTH_PREFIX_BYTES + length > fileSize) {
                        break;
                    }
                    long payloadOffset = position + LENGTH_PREFIX_BYTES;
                    byte[] data = new byte[length];
                    if (!readFully(channel, ByteBuffer.wrap(data), payloadOffset)) {
                        break;
                    }
                    WalRecord record;
                    try {
                        record = WalRecordCodec.decode(data);
                    } catch (RuntimeException e) {
                        break;
                    }
                    if (record.module() != type.sender().id()
                            || record.linkType() != type.id()) {
                        throw new IllegalStateException("WAL record does not belong to " + type
                                + ": module=" + record.module()
                                + ", linkType=" + record.linkType() + ", file=" + file);
                    }
                    if (record.logSeq() < 1) {
                        throw new IllegalStateException("WAL record logSeq missing: "
                                + record.logSeq() + ", file=" + file);
                    }
                    if (record.linkSeq() < segmentStart || record.linkSeq() > lastRecvSeq) {
                        throw new IllegalStateException("WAL record recvSeq " + record.linkSeq()
                                + " outside segment range [" + segmentStart + ", "
                                + lastRecvSeq + "]: " + file);
                    }
                    recovered.add(new RecordMeta(type.sender(), type, record.opSeq(),
                            record.linkSeq(), record.logSeq(), segmentStart, payloadOffset,
                            length));
                    position += LENGTH_PREFIX_BYTES + length;
                }
                if (position < fileSize) {
                    channel.truncate(position);
                    channel.force(true);
                }
            }
        }

        private synchronized void index(RecordMeta meta) {
            if (meta.linkSeq() > 0) {
                byLinkSeq.put(meta.linkSeq(), meta);
            }
        }

        private synchronized byte[] lookup(long linkSeq) {
            RecordMeta meta = byLinkSeq.get(linkSeq);
            if (meta == null) {
                return null;
            }
            try {
                return readRecord(meta);
            } catch (IOException e) {
                return null;
            }
        }

        /**
         * 读取 [from, to] 闭区间内的记录。记录元数据带 segmentStart，
         * 需要跨段时只会打开实际覆盖该区间的链路文件。
         */
        private synchronized ReadResult readRange(long from, long to, int maxBytes,
                                                  int maxRecords) {
            List<byte[]> result = new ArrayList<>();
            int bytes = 0;
            for (RecordMeta meta : byLinkSeq.subMap(from, true, to, true).values()) {
                if (result.size() >= maxRecords
                        || (bytes > 0 && bytes + meta.length() > maxBytes)) {
                    return new ReadResult(result, true);
                }
                byte[] data;
                try {
                    data = readRecord(meta);
                } catch (IOException e) {
                    return new ReadResult(result, false);
                }
                if (data == null) {
                    return new ReadResult(result, false);
                }
                result.add(data);
                bytes += data.length;
            }
            return new ReadResult(result, false);
        }

        /** 读取一条记录的 payload 字节（不含 4 字节长度前缀）。 */
        private synchronized byte[] readRecord(RecordMeta meta) throws IOException {
            ByteBuffer buffer = ByteBuffer.allocate(meta.length());
            if (!readFully(channelFor(meta), buffer, meta.offset())) {
                return null;
            }
            return buffer.array();
        }

        private FileChannel channelFor(RecordMeta meta) throws IOException {
            if (writeChannel != null && meta.segmentStart() == writeSegmentStart) {
                return writeChannel;
            }
            FileChannel cached = readChannels.get(meta.segmentStart());
            if (cached != null) {
                return cached;
            }
            Path path = segmentPath(meta.segmentStart());
            FileChannel channel = FileChannel.open(path, StandardOpenOption.READ);
            readChannels.put(meta.segmentStart(), channel);
            return channel;
        }

        /** 取得 dst 段的写 channel；跨段时先把旧段 force 落盘再切换。 */
        private FileChannel writable(long segmentStart) throws IOException {
            if (writeChannel != null && writeSegmentStart == segmentStart) {
                return writeChannel;
            }
            // 调用方 append 已持有 this；这里只换 channel，不 force / close 旧段。
            // 旧段交给 retired 队列，由 seq-wal-flusher 在 forcePending() 中处理。
            FileChannel next = FileChannel.open(segmentPath(segmentStart),
                    StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            FileChannel old = writeChannel;
            writeChannel = next;
            writeSegmentStart = segmentStart;
            writeSegmentSize = next.size();
            if (old != null) {
                retired.addLast(old);
            }
            return next;
        }

        private void writeFully(ByteBuffer buffer, FileChannel channel, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                current += channel.write(buffer, current);
            }
        }

        private boolean readFully(FileChannel channel, ByteBuffer buffer, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, current);
                if (read < 0) {
                    return false;
                }
                current += read;
            }
            return true;
        }

        private void close() {
            FileChannel current;
            List<FileChannel> retiredSnapshot;
            synchronized (this) {
                current = writeChannel;
                writeChannel = null;
                retiredSnapshot = new ArrayList<>(retired);
                retired.clear();
            }
            if (current != null) {
                forceAndClose(current);
            }
            for (FileChannel channel : retiredSnapshot) {
                forceAndClose(channel);
            }
            for (FileChannel channel : readChannels.values()) {
                try {
                    channel.close();
                } catch (IOException ignored) {
                    // 同上。
                }
            }
            readChannels.clear();
        }

        /** 关闭阶段尽力刷盘；失败由外部重启/恢复扫描处理。 */
        private void forceAndClose(FileChannel channel) {
            try {
                channel.force(true);
            } catch (IOException ignored) {
                // 关闭阶段尽力刷盘；失败由外部重启/恢复扫描处理。
            }
            try {
                channel.close();
            } catch (IOException ignored) {
                // 同上。
            }
        }

        private static long segmentStart(long recvSeq) {
            return ((recvSeq - 1) / RECV_SEQ_PER_FILE) * RECV_SEQ_PER_FILE + 1;
        }

        private Path segmentPath(long segmentStart) {
            return dir.resolve(filePrefix + segmentStart + "-"
                    + (segmentStart + RECV_SEQ_PER_FILE - 1) + ".log");
        }

        /**
         * 解析本链路分段文件名对应的段起点；不是分段文件时返回 -1。
         * 形如 {@code order-freeze-1001-2000.log} 但范围不对的文件会直接报错，
         * 避免静默丢数据。
         */
        private long segmentStartOf(Path path) {
            String name = path.getFileName().toString();
            if (!name.startsWith(filePrefix) || !name.endsWith(".log")) {
                return -1;
            }
            String range = name.substring(filePrefix.length(), name.length() - ".log".length());
            int dash = range.indexOf('-');
            if (dash <= 0 || dash == range.length() - 1) {
                return -1;
            }
            long start;
            long end;
            try {
                start = Long.parseLong(range.substring(0, dash));
                end = Long.parseLong(range.substring(dash + 1));
            } catch (NumberFormatException e) {
                return -1;
            }
            if (start != segmentStart(start) || end != start + RECV_SEQ_PER_FILE - 1) {
                throw new IllegalStateException("unexpected seq WAL segment name: " + path);
            }
            return start;
        }
    }

    /**
     * 无出站链路（linkType=0）的模块输入日志，按 opSeq 分段。
     *
     * <p>典型记录是无清算命令的冻结回执输入：它没有 linkSeq，无法写进任何链路参数块，
     * 但会推进委托状态（ACCEPTED → PAID、入簿）。WAL 作为唯一重放源时必须把它按 opSeq
     * 持久化；文件名 {@code <module>-input-<start>-<end>.log}，回放按 opSeq 段定位。
     */
    private static final class InputLog {

        private static final long OP_SEQ_PER_FILE = 1_000L;

        private final Path dir;
        private final ModuleId module;
        private final String filePrefix;
        private final List<RecordMeta> pending = new ArrayList<>();
        /** 已切走、等待 flusher force + close 的旧段 channel。 */
        private final Deque<FileChannel> retired = new ArrayDeque<>();
        private final Map<Long, FileChannel> readChannels = new HashMap<>();
        private FileChannel writeChannel;
        private long writeSegmentStart = -1;
        private long writeSegmentSize;

        private InputLog(Path dir, ModuleId module) {
            this.dir = dir;
            this.module = module;
            this.filePrefix = module.name().toLowerCase(Locale.ROOT) + "-input-";
        }

        /** 追加一条无出站链路的输入记录；调用顺序同样由 logSeq 统一决定。 */
        private synchronized RecordMeta append(RawWalRecord record, long logSeq)
                throws IOException {
            record.assignLogSeq(logSeq);
            long segmentStart = segmentStart(record.opSeq());
            FileChannel channel = writable(segmentStart);
            long position = writeSegmentSize;
            long payloadOffset = position + LENGTH_PREFIX_BYTES;
            writeFully(ByteBuffer.wrap(record.frame()), channel, position);
            writeSegmentSize = position + record.frame().length;
            RecordMeta meta = new RecordMeta(module, null, record.opSeq(), 0L, logSeq,
                    segmentStart, payloadOffset, record.payloadLength());
            pending.add(meta);
            return meta;
        }

        private List<RecordMeta> forcePending() throws IOException {
            List<RecordMeta> batch;
            List<FileChannel> retiredSnapshot;
            FileChannel current;
            synchronized (this) {
                if (pending.isEmpty() && retired.isEmpty()) {
                    return List.of();
                }
                batch = new ArrayList<>(pending);
                pending.clear();
                retiredSnapshot = new ArrayList<>(retired);
                retired.clear();
                current = writeChannel;
            }
            try {
                for (FileChannel channel : retiredSnapshot) {
                    channel.force(false);
                }
                if (current != null) {
                    current.force(false);
                }
            } catch (IOException e) {
                synchronized (this) {
                    pending.addAll(0, batch);
                    for (int i = retiredSnapshot.size() - 1; i >= 0; i--) {
                        retired.addFirst(retiredSnapshot.get(i));
                    }
                }
                throw e;
            }
            for (FileChannel channel : retiredSnapshot) {
                try {
                    channel.close();
                } catch (IOException e) {
                    log.error("failed to close retired seq input segment", e);
                }
            }
            return batch;
        }

        private List<RecordMeta> recover() throws IOException {
            List<Path> segments = new ArrayList<>();
            try (Stream<Path> stream = Files.list(dir)) {
                for (Path path : stream.toList()) {
                    if (Files.isRegularFile(path) && segmentStartOf(path) >= 0) {
                        segments.add(path);
                    }
                }
            }
            segments.sort(Comparator.comparingLong(this::segmentStartOf));
            List<RecordMeta> recovered = new ArrayList<>();
            for (Path path : segments) {
                long segmentStart = segmentStartOf(path);
                recoverFile(path, segmentStart, segmentStart + OP_SEQ_PER_FILE - 1, recovered);
            }
            return recovered;
        }

        private void recoverFile(Path file, long segmentStart, long lastOpSeq,
                                 List<RecordMeta> recovered) throws IOException {
            try (FileChannel channel = FileChannel.open(file,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long fileSize = channel.size();
                long position = 0;
                while (position + LENGTH_PREFIX_BYTES <= fileSize) {
                    ByteBuffer header = ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                            .order(ByteOrder.BIG_ENDIAN);
                    if (!readFully(channel, header, position)) {
                        break;
                    }
                    header.flip();
                    int length = header.getInt();
                    if (length <= 0 || position + LENGTH_PREFIX_BYTES + length > fileSize) {
                        break;
                    }
                    long payloadOffset = position + LENGTH_PREFIX_BYTES;
                    byte[] data = new byte[length];
                    if (!readFully(channel, ByteBuffer.wrap(data), payloadOffset)) {
                        break;
                    }
                    WalRecord record;
                    try {
                        record = WalRecordCodec.decode(data);
                    } catch (RuntimeException e) {
                        break;
                    }
                    if (record.module() != module.id() || record.linkType() != 0) {
                        throw new IllegalStateException("input WAL record does not belong to "
                                + module + ": module=" + record.module()
                                + ", linkType=" + record.linkType() + ", file=" + file);
                    }
                    if (record.opSeq() < segmentStart || record.opSeq() > lastOpSeq) {
                        throw new IllegalStateException("input WAL record opSeq "
                                + record.opSeq() + " outside segment range [" + segmentStart
                                + ", " + lastOpSeq + "]: " + file);
                    }
                    if (record.logSeq() < 1) {
                        throw new IllegalStateException("input WAL record logSeq missing: "
                                + record.logSeq() + ", file=" + file);
                    }
                    recovered.add(new RecordMeta(module, null, record.opSeq(), 0L,
                            record.logSeq(), segmentStart, payloadOffset, length));
                    position += LENGTH_PREFIX_BYTES + length;
                }
                if (position < fileSize) {
                    channel.truncate(position);
                    channel.force(true);
                }
            }
        }

        private synchronized byte[] readRecord(RecordMeta meta) throws IOException {
            ByteBuffer buffer = ByteBuffer.allocate(meta.length());
            FileChannel channel = channelFor(meta);
            if (channel == null || !readFully(channel, buffer, meta.offset())) {
                return null;
            }
            return buffer.array();
        }

        private FileChannel channelFor(RecordMeta meta) throws IOException {
            if (writeChannel != null && meta.segmentStart() == writeSegmentStart) {
                return writeChannel;
            }
            FileChannel cached = readChannels.get(meta.segmentStart());
            if (cached != null) {
                return cached;
            }
            Path path = segmentPath(meta.segmentStart());
            FileChannel channel = FileChannel.open(path, StandardOpenOption.READ);
            readChannels.put(meta.segmentStart(), channel);
            return channel;
        }

        private FileChannel writable(long segmentStart) throws IOException {
            if (writeChannel != null && writeSegmentStart == segmentStart) {
                return writeChannel;
            }
            // 调用方 append 已持有 this；旧段交给 flusher force + close。
            FileChannel next = FileChannel.open(segmentPath(segmentStart),
                    StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            FileChannel old = writeChannel;
            writeChannel = next;
            writeSegmentStart = segmentStart;
            writeSegmentSize = next.size();
            if (old != null) {
                retired.addLast(old);
            }
            return next;
        }

        private void writeFully(ByteBuffer buffer, FileChannel channel, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                current += channel.write(buffer, current);
            }
        }

        private boolean readFully(FileChannel channel, ByteBuffer buffer, long position)
                throws IOException {
            long current = position;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, current);
                if (read < 0) {
                    return false;
                }
                current += read;
            }
            return true;
        }

        private void close() {
            FileChannel current;
            List<FileChannel> retiredSnapshot;
            synchronized (this) {
                current = writeChannel;
                writeChannel = null;
                retiredSnapshot = new ArrayList<>(retired);
                retired.clear();
            }
            if (current != null) {
                forceAndClose(current);
            }
            for (FileChannel channel : retiredSnapshot) {
                forceAndClose(channel);
            }
            for (FileChannel channel : readChannels.values()) {
                try {
                    channel.close();
                } catch (IOException ignored) {
                    // 同上。
                }
            }
            readChannels.clear();
        }

        /** 关闭阶段尽力刷盘；失败由重启扫描处理。 */
        private void forceAndClose(FileChannel channel) {
            try {
                channel.force(true);
            } catch (IOException ignored) {
                // 关闭阶段尽力刷盘；失败由重启扫描处理。
            }
            try {
                channel.close();
            } catch (IOException ignored) {
                // 同上。
            }
        }

        private static long segmentStart(long opSeq) {
            return ((opSeq - 1) / OP_SEQ_PER_FILE) * OP_SEQ_PER_FILE + 1;
        }

        private Path segmentPath(long segmentStart) {
            return dir.resolve(filePrefix + segmentStart + "-"
                    + (segmentStart + OP_SEQ_PER_FILE - 1) + ".log");
        }

        private long segmentStartOf(Path path) {
            String name = path.getFileName().toString();
            if (!name.startsWith(filePrefix) || !name.endsWith(".log")) {
                return -1;
            }
            String range = name.substring(filePrefix.length(), name.length() - ".log".length());
            int dash = range.indexOf('-');
            if (dash <= 0 || dash == range.length() - 1) {
                return -1;
            }
            long start;
            long end;
            try {
                start = Long.parseLong(range.substring(0, dash));
                end = Long.parseLong(range.substring(dash + 1));
            } catch (NumberFormatException e) {
                return -1;
            }
            if (start != segmentStart(start) || end != start + OP_SEQ_PER_FILE - 1) {
                throw new IllegalStateException("unexpected input WAL segment name: " + path);
            }
            return start;
        }
    }

    private record RecordMeta(ModuleId module, LinkType linkType, long opSeq, long linkSeq,
                              long logSeq, long segmentStart, long offset, int length) {
    }
}
