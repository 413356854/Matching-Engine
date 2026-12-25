package com.exchange.common.routing;

/**
 * 并行分片路由：交易对 → Order Slot，账户 → Account Slot。
 *
 * <p>设计依据见 {@code docs/并行设计方案.md}：</p>
 * <ul>
 *   <li>{@code OrderSlot = symbolId mod orderSlotCount}：一个交易对永远落在同一个
 *       Matching Worker（Order Slot）上，该 Worker 独占它负责的 OrderBook；</li>
 *   <li>{@code AccountSlot = userId mod accountSlotCount}：一个用户永远落在同一个
 *       Account Worker（Account Slot）上，该 Worker 独占该用户的余额。</li>
 * </ul>
 *
 * <p>两个路由函数都是纯函数：只要 {@code slotCount} 不变，同一个 ID 永远路由到同一个
 * Slot；配置扩容（slotCount 变化）需要整体停机迁移，见设计文档 §10。</p>
 */
public final class SlotRouter {

    /** 默认 Order Slot 数（2 个 Matching Worker；pairId = symbolId）。 */
    public static final int DEFAULT_ORDER_SLOT_COUNT = 2;
    /** 默认 Account Slot 数（2 个 Account Worker）。 */
    public static final int DEFAULT_ACCOUNT_SLOT_COUNT = 2;

    /** Slot 数量上限，用于配置校验（防止误配把 stream 段打穿）。 */
    public static final int MAX_SLOT_COUNT = 1_024;

    private SlotRouter() {
    }

    /**
     * 交易对所属的 Order Slot。
     *
     * @param symbolId 交易对 ID（1 起，0 非法）
     * @param slotCount Order Slot 数（&gt;= 1）
     */
    public static int orderSlot(int symbolId, int slotCount) {
        checkSlotCount(slotCount);
        return Math.floorMod(symbolId, slotCount);
    }

    /**
     * 交易对（pairId 即 symbolId）所属的 Order Slot。
     * 与 {@link #orderSlot(int, int)} 等价，命名用于与队列拓扑文档保持一致。
     */
    public static int orderSlotByPair(int pairId, int slotCount) {
        return orderSlot(pairId, slotCount);
    }

    /**
     * 账户所属的 Account Slot。
     *
     * @param userId 下单用户 ID（&gt; 0）
     * @param slotCount Account Slot 数（&gt;= 1）
     */
    public static int accountSlot(long userId, int slotCount) {
        checkSlotCount(slotCount);
        return (int) Math.floorMod(userId, (long) slotCount);
    }

    /**
     * 用户（userId）所属的 Account Slot。
     * 与 {@link #accountSlot(long, int)} 等价，命名用于与队列拓扑文档保持一致。
     */
    public static int accountSlotByUser(long userId, int slotCount) {
        return accountSlot(userId, slotCount);
    }

    /** 配置校验：Slot 数必须在 {@code [1, MAX_SLOT_COUNT]}。 */
    public static void checkSlotCount(int slotCount) {
        if (slotCount < 1 || slotCount > MAX_SLOT_COUNT) {
            throw new IllegalArgumentException(
                    "slotCount must be in [1, " + MAX_SLOT_COUNT + "]: " + slotCount);
        }
    }
}
