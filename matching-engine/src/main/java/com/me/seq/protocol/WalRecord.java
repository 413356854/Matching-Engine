package com.me.seq.protocol;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 一条 WAL 记录：一个输入 + 本模块全部出站消息。
 *
 * <p>约束：至多一个 AERON 输出链路；有 AERON 输出时头里的 linkType/linkSeq 必须与之
 * 一致；没有时 linkType/linkSeq 均为 0。
 *
 * <p>例外：{@link RecordType#APPLY_ORDER} 是账户模块的“输入应用顺序”journal，没有出站
 * 消息，但必须携带 linkType/linkSeq（linkSeq 复用 account opSeq，作为该 journal 的单调
 * 序号）。重放时用它恢复 FREEZE / SETTLE 跨链路的原始执行顺序。
 *
 * <p>{@code logSeq} 是序列号模块按接收方目录（account / order）分配的日志序号：
 * 发送方构造记录时填 0，序列号模块写盘时填入；重启回放读出的记录带该值。
 */
public record WalRecord(
        int module,
        int recordType,
        int linkType,
        long opSeq,
        long linkSeq,
        long logSeq,
        InputRef inputRef,
        List<WalOutput> outputs) {

    public WalRecord {
        ModuleId.fromId(module);
        RecordType.fromId(recordType);
        if (linkType != 0) {
            LinkType.fromId(linkType);
        }
        if (opSeq < 1) {
            throw new IllegalArgumentException("opSeq must be >= 1: " + opSeq);
        }
        if (linkSeq < 0) {
            throw new IllegalArgumentException("linkSeq must be >= 0: " + linkSeq);
        }
        if (logSeq < 0) {
            throw new IllegalArgumentException("logSeq must be >= 0: " + logSeq);
        }
        Objects.requireNonNull(inputRef, "inputRef");
        outputs = outputs == null ? List.of() : List.copyOf(outputs);
        if (outputs.size() > 0xFFFF) {
            throw new IllegalArgumentException("too many outputs: " + outputs.size());
        }

        int aeronLinkType = -1;
        long aeronLinkSeq = -1;
        int aeronElementCount = -1;
        Set<Integer> aeronIndexes = new HashSet<>();
        for (WalOutput output : outputs) {
            if (output instanceof AeronWalOutput aeron) {
                if (aeronLinkType == -1) {
                    aeronLinkType = linkType;
                    aeronLinkSeq = aeron.linkSeq();
                    aeronElementCount = aeron.elementCount();
                } else {
                    if (aeronLinkSeq != aeron.linkSeq() || aeronElementCount != aeron.elementCount()) {
                        throw new IllegalArgumentException(
                                "all aeron outputs in one WAL record must share linkSeq/elementCount");
                    }
                }
                if (!aeronIndexes.add(aeron.elementIndex())) {
                    throw new IllegalArgumentException("duplicate aeron elementIndex: "
                            + aeron.elementIndex());
                }
            }
        }
        boolean applyOrder = recordType == RecordType.APPLY_ORDER.id();
        if (aeronLinkType == -1) {
            if (applyOrder) {
                if (linkType == 0 || linkSeq < 1) {
                    throw new IllegalArgumentException(
                            "apply-order record requires linkType/linkSeq");
                }
            } else if (linkType != 0 || linkSeq != 0) {
                throw new IllegalArgumentException(
                        "linkType/linkSeq must be 0 when there is no aeron output");
            }
        } else {
            if (applyOrder) {
                throw new IllegalArgumentException(
                        "apply-order record must not carry an aeron output");
            }
            if (linkType == 0) {
                throw new IllegalArgumentException("linkType must be set when there is an aeron output");
            }
            if (linkSeq != aeronLinkSeq) {
                throw new IllegalArgumentException("header linkSeq " + linkSeq
                        + " does not match aeron output " + aeronLinkSeq);
            }
        }
    }

    public boolean hasKafkaOutputs() {
        for (WalOutput output : outputs) {
            if (output instanceof KafkaWalOutput) {
                return true;
            }
        }
        return false;
    }

    public boolean hasAeronOutputs() {
        for (WalOutput output : outputs) {
            if (output instanceof AeronWalOutput) {
                return true;
            }
        }
        return false;
    }
}
