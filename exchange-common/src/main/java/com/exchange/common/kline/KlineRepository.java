package com.exchange.common.kline;

import java.util.List;

/**
 * K 线持久化端口：行情模块只依赖本接口，QuestDB 实现在 {@code exchange-history}
 * （{@code QuestDbKlineStore}），内存实现在 {@code exchange-marketdata}
 * （{@code InMemoryKlineRepository}，用于测试与 QuestDB 未启用时的降级模式）。
 *
 * <p>语义与源实现的 {@code MarketDataRepository} 一致：同一 bucket 只保留最新快照；
 * 锚点按 {@code (symbolId, interval)} 覆盖写。</p>
 */
public interface KlineRepository extends AutoCloseable {

    /** 读取 {@code (symbolId, interval)} 的锚点；没有则返回 {@code null}。 */
    KlineAnchor findAnchor(int symbolId, KlineInterval interval);

    /** 读取指定 {@code (symbolId, interval)} 最新的一根 K 线；没有则返回 {@code null}。 */
    Kline findLatestKline(int symbolId, KlineInterval interval);

    /**
     * 读取 {@code [fromMicros, toMicros]} 闭区间内已有的 K 线，按 bucket 升序返回。
     *
     * <p>同一 bucket 可能因 DEDUP 尚未 apply 出现多行，{@code updated_at} 最新的排在最前，
     * 调用方用 {@code putIfAbsent} 保留第一行即可。</p>
     */
    List<Kline> findKlinesBetween(
            int symbolId, KlineInterval interval, long fromMicros, long toMicros);

    /**
     * 查询最近 {@code limit} 条 K 线，按 bucket 起点升序返回（便于直接画图）。
     *
     * @param limit 1..1000，超出范围会被夹到边界值
     */
    List<Kline> findKlines(int symbolId, KlineInterval interval, int limit);

    /**
     * 管理端查询最近 {@code limit} 条 K 线，按 bucket 起点倒序（最新在前）。
     *
     * @param symbolId {@code null} 表示不筛选交易对
     * @param interval {@code null} 表示不筛选周期
     * @param limit    1..1000，超出范围会被夹到边界值
     */
    List<Kline> findRecentKlines(Integer symbolId, KlineInterval interval, int limit);

    /** 批量写入 K 线快照；同一 bucket 后写覆盖。失败抛出 {@link KlineStoreException}。 */
    void insertKlines(List<Kline> klines);

    /**
     * 批量写入锚点；同一 {@code (symbolId, interval)} 后写覆盖。
     * 调用方保证在 K 线写入成功之后再写锚点。失败抛出 {@link KlineStoreException}。
     */
    void upsertAnchors(List<KlineAnchor> anchors);

    /** 一键清空全部 K 线与锚点，返回清空前的 K 线记录数。 */
    long truncateKlines();

    @Override
    default void close() {
    }
}
