package com.me.account.recovery;

import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.AeronCodec;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.BatchOutput;
import com.me.kafka.ModuleCommitPipeline;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.PeerInputRef;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalOutput;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.protocol.WalRecordPage;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

/**
 * 账户模块自己的序列号 WAL 回放（phase 70，账户主段）。
 *
 * <p>只回放账户 WAL 中快照切点之后的 {@code APPLY_ORDER} journal：按 journal 的
 * opSeq 严格逐 +1，用输入 linkSeq 到发送方链路文件（order-freeze / order-settle /
 * admin-deposit）读取参数块并重执行。
 *
 * <p>WAL 按页读取（每页 ≤100 条），读一页回放一页；每页只按页内引用聚合 linkSeq
 * 区间到序列号模块取参数块，不把整段 WAL / 整个链路文件加载进内存。
 *
 * <p>账户 opSeq 严格连续：每个账户输入都会先写 APPLY_ORDER journal 再 apply，
 * 缺号说明 WAL 不完整，直接失败。队列同步（缺口回补 / 开关）由
 * {@code com.me.recovery.SeqModuleReplayService} 在两段回放后统一编排。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class AccountWalReplay {

    private static final int READ_MAX_BYTES = 256 * 1024;
    /** 每页 opSeq 记录数：读一页回放一页，不堆积整段 WAL。 */
    private static final int READ_MAX_RECORDS = 100;

    private final SeqWatermarkClient seqClient;
    private final AccountOperationService accountOperationService;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final AeronCodec codec;
    private final ModuleCommitPipeline accountCommitPipeline;
    private final AccountReplayBaseline replayBaseline;

    public AccountWalReplay(
            SeqWatermarkClient seqClient,
            AccountOperationService accountOperationService,
            AccountSeqWatermarks accountSeqWatermarks,
            AeronCodec codec,
            @Qualifier("accountCommitPipeline") ModuleCommitPipeline accountCommitPipeline,
            AccountReplayBaseline replayBaseline) {
        this.seqClient = seqClient;
        this.accountOperationService = accountOperationService;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.codec = codec;
        this.accountCommitPipeline = accountCommitPipeline;
        this.replayBaseline = replayBaseline;
    }

    /**
     * 从快照 accountSeq + 1 开始回放账户 WAL 主段。
     *
     * <p>必须早于委托段：账户回放可能为崩溃窗口补写 FREEZE_ACK WAL，委托段读取回执
     * 参数时要能看到这条记录。
     */
    public void replay() {
        long accountSeq = replayBaseline.accountSeq();
        // 账户每个输入都会写 APPLY_ORDER journal；快照 accountSeq 领先 WAL 最大值
        // 说明 WAL 被清空 / 换过目录，与快照不是同一轮数据，不能带着旧状态启动。
        // maxOpSeq 查询失败会直接抛异常，不会被误当成 WAL 为空 / 被 reset。
        if (accountSeq > 0) {
            long walMax = seqClient.maxOpSeq(ModuleId.ACCOUNT);
            if (walMax < accountSeq) {
                throw new IllegalStateException("snapshot accountSeq " + accountSeq
                        + " is ahead of seq WAL maxOpSeq " + walMax
                        + "; the seq WAL was reset or belongs to another run");
            }
        }
        long cursor = accountSeq + 1;
        while (true) {
            // 读一页（≤100 条）回放一页：页内按 (sender, linkType) 聚合 linkSeq 区间，
            // 只到序列号模块读取这些区间，不加载整段 WAL / 整个链路文件。
            WalRecordPage page = seqClient.readByOpSeqPage(ModuleId.ACCOUNT, cursor,
                    READ_MAX_BYTES, READ_MAX_RECORDS);
            List<WalRecord> records = decode(page.records());
            if (records.isEmpty()) {
                return;
            }
            Map<InputLinkKey, byte[]> inputPayloads = loadAccountInputPayloads(records);
            replayAccount(records, inputPayloads, cursor);
            if (!page.hasMore()) {
                return;
            }
            long next = page.lastOpSeq() + 1;
            if (next <= cursor) {
                throw new IllegalStateException("account WAL page did not advance: cursor="
                        + cursor + ", lastOpSeq=" + page.lastOpSeq());
            }
            cursor = next;
        }
    }

    /**
     * 按 account opSeq 严格逐 +1 回放 APPLY_ORDER journal。
     *
     * <p>同一 opSeq 在 WAL 里可能还有一条冻结回执输出记录；这里只取 journal 作为输入，
     * 回执输出已经由上面的委托回放消费。
     */
    private void replayAccount(List<WalRecord> records,
                               Map<InputLinkKey, byte[]> inputPayloads,
                               long startOpSeq) {
        // 已有 FREEZE_ACK WAL 对应的输入 linkSeq。没有记录说明崩溃前回执未落盘；
        // 回放应用该冻结后要按重算结果补写一条回执，否则队列同步会按「已发未落盘」
        // 的发送水位找不到缺口帧。序列号模块保证同一 opSeq 的 journal 与回执不跨页，
        // 所以扫描本页即可覆盖本页 journal 的回执。
        Set<Long> durableFreezeAcks = new HashSet<>();
        for (WalRecord record : records) {
            if (record.recordType() == RecordType.INPUT_APPLIED.id()
                    && record.linkType() == LinkType.FREEZE_ACK.id()) {
                durableFreezeAcks.add(record.linkSeq());
            }
        }
        long expected = startOpSeq;
        int index = 0;
        while (index < records.size()) {
            long opSeq = records.get(index).opSeq();
            if (opSeq != expected) {
                throw new IllegalStateException("account WAL opSeq gap: expected " + expected
                        + ", next journal opSeq " + opSeq);
            }
            WalRecord journal = null;
            int end = index;
            while (end < records.size() && records.get(end).opSeq() == opSeq) {
                WalRecord record = records.get(end);
                if (record.recordType() == RecordType.APPLY_ORDER.id()) {
                    if (journal != null) {
                        throw new IllegalStateException("duplicate APPLY_ORDER journal for "
                                + "account opSeq " + opSeq);
                    }
                    journal = record;
                }
                end++;
            }
            if (journal == null) {
                throw new IllegalStateException("account opSeq " + opSeq
                        + " has no APPLY_ORDER journal");
            }
            if (!(journal.inputRef() instanceof PeerInputRef peer)) {
                throw new IllegalStateException("APPLY_ORDER journal has non-peer input: "
                        + "opSeq=" + opSeq + ", inputRef=" + journal.inputRef());
            }
            InputLinkKey key = new InputLinkKey(peer.fromModule(), peer.fromLinkType(),
                    peer.fromLinkSeq());
            byte[] payload = inputPayloads.get(key);
            if (payload == null) {
                throw new IllegalStateException("missing input payload for account opSeq "
                        + opSeq + ": " + key);
            }

            long current = accountOperationService.currentSeq();
            if (opSeq <= current) {
                throw new IllegalStateException("account replay opSeq " + opSeq
                        + " is not after current accountSeq " + current);
            }
            accountOperationService.restoreSeq(opSeq - 1);
            applyAccountInput(opSeq, peer, payload, durableFreezeAcks);

            long applied = accountOperationService.currentSeq();
            if (applied != opSeq) {
                throw new IllegalStateException("account replay allocated opSeq " + applied
                        + " but journal expects " + opSeq);
            }
            expected = opSeq + 1;
            index = end;
        }
    }

    private void applyAccountInput(long opSeq, PeerInputRef peer, byte[] payload,
                                   Set<Long> durableFreezeAcks) {
        LinkType linkType = LinkType.fromId(peer.fromLinkType());
        // 回放输入携带原始 opSeq；Kafka 流水 / offset-seq / seq-info 进入 account committer，
        // 由队列开关 + offset_seq 归档水位过滤后投递。Aeron 回执与 journal 由 service 的
        // 回放分支抑制。
        BatchOutput output =
                BatchOutput.replay("seq-replay-account", accountCommitPipeline, opSeq);
        switch (linkType) {
            case FREEZE -> {
                if (peer.fromModule() != ModuleId.ORDER.id()) {
                    throw new IllegalStateException("FREEZE input must come from ORDER: "
                            + peer);
                }
                AeronFreezeCommandsBatch batch = codec.decodeFreezeBatch(payload);
                // 回放强制走串行 apply，返回值带本批冻结结果，可用于派生回执。
                AccountOperationResult result =
                        accountOperationService.executeFreezeCommands(batch, output);
                // 回放不重新分配 2003 序号，但每条已应用冻结都对应一个 ack；
                // 快照之后应用过的冻结必须把 ack 发送水位推进到输入 linkSeq。
                accountSeqWatermarks.observeSendFreezeAckSeq(batch.linkSeq());
                if (!durableFreezeAcks.contains(batch.linkSeq())) {
                    // 崩溃窗口：冻结已应用、回执 WAL 未落盘。按回放结果补写回执 WAL，
                    // 并等待它写入后再做队列同步（同步按 WAL 缺口补发 2003）。
                    accountOperationService.persistDerivedFreezeAck(opSeq, batch, result);
                    // 队列同步按 WAL 索引读缺口，必须等 flusher 建立索引（≤500ms）。
                    seqClient.awaitLinkIndexed(ModuleId.ACCOUNT, LinkType.FREEZE_ACK,
                            batch.linkSeq());
                }
            }
            case SETTLE -> {
                if (peer.fromModule() != ModuleId.ORDER.id()) {
                    throw new IllegalStateException("SETTLE input must come from ORDER: "
                            + peer);
                }
                AeronSettlementBatch batch = codec.decodeSettlementBatch(payload);
                accountOperationService.executeSettlements(batch, output);
                // 清算没有真实回执，但 sendSettleAckSeq 与输入 linkSeq 强对标。
                accountSeqWatermarks.observeSendSettleAckSeq(batch.linkSeq());
            }
            case DEPOSIT -> {
                if (peer.fromModule() != ModuleId.ADMIN.id()) {
                    throw new IllegalStateException("DEPOSIT input must come from ADMIN: "
                            + peer);
                }
                AeronDepositCommandsBatch batch = codec.decodeDepositBatch(payload);
                accountOperationService.executeDepositCommands(batch, output);
                // 充提没有真实回执，sendDepositResultSeq 与输入 linkSeq 强对标。
                accountSeqWatermarks.observeSendDepositResultSeq(batch.linkSeq());
            }
            default -> throw new IllegalStateException("unsupported account input linkType: "
                    + linkType + ", peer=" + peer);
        }
    }

    /**
     * 从 APPLY_ORDER journal 收集输入参数块范围，按 (sender, linkType) 分组后
     * 用 linkSeq 区间读取发送方链路文件。
     */
    private Map<InputLinkKey, byte[]> loadAccountInputPayloads(List<WalRecord> records) {
        Map<LinkRangeKey, long[]> ranges = new LinkedHashMap<>();
        for (WalRecord record : records) {
            if (record.recordType() != RecordType.APPLY_ORDER.id()
                    || !(record.inputRef() instanceof PeerInputRef peer)) {
                continue;
            }
            LinkRangeKey key = new LinkRangeKey(peer.fromModule(), peer.fromLinkType());
            long[] range = ranges.computeIfAbsent(key,
                    ignored -> new long[]{Long.MAX_VALUE, 0L});
            range[0] = Math.min(range[0], peer.fromLinkSeq());
            range[1] = Math.max(range[1], peer.fromLinkSeq());
        }
        Map<InputLinkKey, byte[]> payloads = new HashMap<>();
        for (Map.Entry<LinkRangeKey, long[]> entry : ranges.entrySet()) {
            LinkRangeKey key = entry.getKey();
            long[] range = entry.getValue();
            LinkType linkType = LinkType.fromId(key.linkType());
            List<byte[]> raw = seqClient.readLinkRange(ModuleId.fromId(key.module()),
                    linkType, range[0], range[1], READ_MAX_BYTES, READ_MAX_RECORDS);
            for (byte[] bytes : raw) {
                WalRecord record = WalRecordCodec.decode(bytes);
                payloads.put(new InputLinkKey(key.module(), key.linkType(), record.linkSeq()),
                        aeronPayload(record));
            }
        }
        return payloads;
    }

    private static List<WalRecord> decode(List<byte[]> raw) {
        List<WalRecord> records = new ArrayList<>(raw.size());
        for (byte[] bytes : raw) {
            records.add(WalRecordCodec.decode(bytes));
        }
        return records;
    }

    private static byte[] aeronPayload(WalRecord record) {
        for (WalOutput output : record.outputs()) {
            if (output instanceof AeronWalOutput aeron) {
                return aeron.payload();
            }
        }
        throw new IllegalStateException("record has no aeron output: module=" + record.module()
                + ", opSeq=" + record.opSeq());
    }

    /** 账户输入参数块在链路空间的唯一键。 */
    private record InputLinkKey(int module, int linkType, long linkSeq) {
    }

    /** 按 (sender, linkType) 聚合的 linkSeq 读取区间。 */
    private record LinkRangeKey(int module, int linkType) {
    }
}
