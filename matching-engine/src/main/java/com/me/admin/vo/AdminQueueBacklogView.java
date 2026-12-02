package com.me.admin.vo;

import com.me.metrics.QueueBacklogStats;

/**
 * 管理端队列监控视图：只暴露页面展示所需的当前堆积。
 *
 * <p>首次非空 / 最后非空 / 最后一次排空等时间线，以及 Aeron position / 可写字节，
 * 属于开发测试指标，不进入管理端实时监控接口。
 *
 * @param kind            aeron / fifo / ring
 * @param unit            depth 的单位：bytes / items
 * @param depth           当前堆积（Aeron 未消费字节；FIFO / ring 条目数）
 * @param capacity        容量（Aeron 当前流控窗口字节；FIFO / ring 槽位数）
 * @param peakDepth       reset 以来观察到的最大堆积
 * @param peakAtMillis    峰值出现的墙钟时间；0 表示还没有样本
 * @param connected       Aeron 是否已有订阅 image；FIFO / ring 恒 true
 * @param sampledAtMillis 本次读取的墙钟时间
 */
public record AdminQueueBacklogView(String name, String kind, String unit, long depth,
                                    long capacity, long peakDepth, long peakAtMillis,
                                    boolean connected, long sampledAtMillis) {

    public static AdminQueueBacklogView from(QueueBacklogStats.QueueBacklogView view) {
        return new AdminQueueBacklogView(view.name(), view.kind(), view.unit(), view.depth(),
                view.capacity(), view.peakDepth(), view.peakAtMillis(), view.connected(),
                view.sampledAtMillis());
    }
}
