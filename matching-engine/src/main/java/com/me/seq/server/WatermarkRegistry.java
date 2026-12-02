package com.me.seq.server;

import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 截断水位注册表。
 *
 * <p>floor(module) = min(本地快照, Kafka 已发布, 各出站链路对端的快照覆盖水位)。
 * 未上报的水位视为 0，表示“不能截断”，保守但安全。
 */
public final class WatermarkRegistry {

    private final ConcurrentHashMap<ModuleId, AtomicLong> snapshot = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<LaneKey, AtomicLong> published = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<PeerKey, AtomicLong> peerSnapshotRecv = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ModuleId, Set<LinkType>> activeOutbound = new ConcurrentHashMap<>();

    public WatermarkRegistry() {
        activeOutbound.put(ModuleId.ORDER, EnumSet.of(LinkType.FREEZE, LinkType.SETTLE));
        activeOutbound.put(ModuleId.ACCOUNT,
                EnumSet.of(LinkType.FREEZE_ACK, LinkType.SETTLE_ACK));
        activeOutbound.put(ModuleId.ADMIN, EnumSet.of(LinkType.DEPOSIT));
    }

    public void activate(ModuleId module, LinkType linkType) {
        if (linkType.sender() != module) {
            throw new IllegalArgumentException(linkType + " is not outbound of " + module);
        }
        activeOutbound.computeIfAbsent(module, ignored -> EnumSet.noneOf(LinkType.class))
                .add(linkType);
    }

    public void reportSnapshot(ModuleId module, long opSeq) {
        snapshot.computeIfAbsent(module, ignored -> new AtomicLong())
                .accumulateAndGet(opSeq, Math::max);
    }

    public void reportPublished(ModuleId module, int laneId, long opSeq) {
        published.computeIfAbsent(new LaneKey(module, laneId), ignored -> new AtomicLong())
                .accumulateAndGet(opSeq, Math::max);
    }

    public void reportSnapshotRecv(ModuleId receiver, int linkTypeId, long linkSeq) {
        LinkType linkType = LinkType.fromId(linkTypeId);
        if (linkType.receiver() != receiver) {
            throw new IllegalArgumentException(receiver + " is not receiver of " + linkType);
        }
        peerSnapshotRecv.computeIfAbsent(new PeerKey(linkType.sender(), linkTypeId),
                        ignored -> new AtomicLong())
                .accumulateAndGet(linkSeq, Math::max);
    }

    public long snapshot(ModuleId module) {
        AtomicLong value = snapshot.get(module);
        return value == null ? 0 : value.get();
    }

    public long published(ModuleId module) {
        long min = Long.MAX_VALUE;
        boolean any = false;
        for (var entry : published.entrySet()) {
            if (entry.getKey().module() == module) {
                min = Math.min(min, entry.getValue().get());
                any = true;
            }
        }
        return any ? min : 0;
    }

    public long peerSnapshotRecv(ModuleId sender, LinkType linkType) {
        AtomicLong value = peerSnapshotRecv.get(new PeerKey(sender, linkType.id()));
        return value == null ? 0 : value.get();
    }

    public long floor(ModuleId module) {
        long floor = Math.min(snapshot(module), published(module));
        for (LinkType linkType : activeOutbound.getOrDefault(module, Set.of())) {
            floor = Math.min(floor, peerSnapshotRecv(module, linkType));
        }
        return Math.max(0, floor);
    }

    private record LaneKey(ModuleId module, int laneId) {
    }

    private record PeerKey(ModuleId sender, int linkType) {
    }
}
