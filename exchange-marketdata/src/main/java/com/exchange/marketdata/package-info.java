/**
 * 行情模块：订阅共享行情队列 {@code marketdata-tick-aeron}（默认 Stream 1700），
 * 按配置的多周期聚合 K 线（移植自 Matching Engine 行情模块：两级聚合、锚点续算、
 * 平线补齐、幂等水位、定时批量落库），并把内存 K 线变化以 {@code KlineSnapshotCodec}
 * 非阻塞广播到 {@code kline-aeron}（默认 Stream 1900）供 websocket 随盘口帧推送。
 *
 * <p>同时作为只读订阅者消费各 Order Slot 的成交历史流 {@code order-slot-N-trade-aeron}
 * （默认 1400+N），维护每个交易对最新 50 笔成交的内存缓存（{@code RecentTradeCache}，
 * 移植自源模块同名实现），支撑 {@code GET /api/marketdata/trades} 与 websocket 最新成交推送；
 * 启动时可在后台从 QuestDB {@code mf_trade} 预热最近成交，成交明细持久化仍由 history 负责。</p>
 *
 * <p>通过 HTTP 提供 K 线集查询、最新 K 线、最新成交查询与管理接口。持久化实现
 * （QuestDB {@code mf_kline} / {@code mf_kline_anchor}）位于 {@code exchange-history}，
 * 模块通过 {@code com.exchange.common.kline.KlineRepository} 端口访问；核心模块，不依赖 Spring。</p>
 */
package com.exchange.marketdata;
