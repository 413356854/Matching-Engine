package com.exchange.common.rpc;

/**
 * 全流程统一的批次参数（Order Slot / WAL / Account / History / FundsFlow 等共用）：
 *
 * <ul>
 *   <li>{@link #BATCH_MAX_RECORDS}：每个批次信封/每次出站切批的最大记录数（默认 1000）；</li>
 *   <li>{@link #POLL_MAX_BATCHES}：水位窗口与单轮 poll 的最大批次数（order/account poll 与
 *       水位占位粒度共用，默认 10）；</li>
 *   <li>{@link #WATERMARK_RESERVE_RECORDS}：单轮水位占位记录数 =
 *       {@code POLL_MAX_BATCHES × BATCH_MAX_RECORDS}（= 10,000）。</li>
 * </ul>
 */
public final class BatchLimits {

    /** 全流程统一每批最大记录数。 */
    public static final int BATCH_MAX_RECORDS = 1_000;
    /** 全流程统一单轮 poll / 水位占位最大批次数。 */
    public static final int POLL_MAX_BATCHES = 10;
    /** 单轮水位占位记录数 = 批次数 × 每批记录数 = 10,000。 */
    public static final int WATERMARK_RESERVE_RECORDS =
            POLL_MAX_BATCHES * BATCH_MAX_RECORDS;

    private BatchLimits() {
    }
}
