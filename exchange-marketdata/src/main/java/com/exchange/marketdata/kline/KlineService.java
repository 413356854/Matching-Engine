package com.exchange.marketdata.kline;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.market.MarketDataTick;
import java.util.List;

/**
 * 行情 K 线业务接口：消费聚合行情队列，生成 K 线并归档到 QuestDB（或内存降级存储）。
 */
public interface KlineService extends AutoCloseable {

    /** 启动后台定时刷新线程（幂等）。 */
    void start();

    /**
     * 处理一条聚合行情：逐条只更新基准周期（通常为 1m），基准线完成时再合并到更高周期；
     * 内存状态在后台刷新线程按固定间隔批量落库。
     *
     * @param slot     Order Slot（行情消息来源）
     * @param position 该行情消息在共享行情流中的 Aeron 位置（幂等水位）
     * @param tick     解码后的聚合行情
     */
    void onTick(int slot, long position, MarketDataTick tick);

    /**
     * 查询最近 N 条 K 线，按 bucket 起点升序返回。
     *
     * @param symbolId 交易对 ID
     * @param interval K 线周期
     * @param limit    条数，1..1000，超出范围按边界夹取
     */
    List<Kline> klines(int symbolId, KlineInterval interval, int limit);

    /**
     * 管理端查询最近 N 条 K 线，按 bucket 起点倒序（最新在前）。
     *
     * @param symbolId 交易对 ID；{@code null} 表示不筛选
     * @param interval K 线周期；{@code null} 表示不筛选
     * @param limit    条数，1..1000，超出范围按边界夹取
     */
    List<Kline> recentKlines(Integer symbolId, KlineInterval interval, int limit);

    /**
     * 查询各周期当前正在聚合的最新 K 线（只读进程内内存，不查 QuestDB）。
     *
     * <p>返回顺序与配置的 {@code marketdata.kline.intervals} 一致；尚未产生行情的周期
     * 不返回。适合前端轮询 / 实时推送：按 bucketStart 决定覆盖最后一根还是追加新柱子。</p>
     */
    List<Kline> latestKlines(int symbolId);

    /**
     * 管理端一键清空全部 K 线与锚点，返回清空前的 K 线记录数；
     * 同时丢弃内存中的当前 K 线与待刷新快照，避免旧数据被写回。
     */
    long clearKlines();

    /** 丢弃内存里待刷新的快照与锚点状态（管理端清空 K 线后调用）。 */
    void clearWriteState();

    /** 供 marketdata 服务 HTTP 观测聚合与刷新进度。 */
    String statusJson();

    @Override
    void close();
}
