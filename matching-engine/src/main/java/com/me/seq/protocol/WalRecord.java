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
 */
public record WalRecord(
        int module,
        int recordType,
        int linkType,
        int flags,
        long opSeq,
        long linkSeq,
        long writerEpoch,
        InputRef inputRef,
        int inputHash,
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
        if (writerEpoch < 0) {
            throw new IllegalArgumentException("writerEpoch must be >= 0: " + writerEpoch);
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
        if (aeronLinkType == -1) {
            if (linkType != 0 || linkSeq != 0) {
                throw new IllegalArgumentException(
                        "linkType/linkSeq must be 0 when there is no aeron output");
            }
        } else {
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
