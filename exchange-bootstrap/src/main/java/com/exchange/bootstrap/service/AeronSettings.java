package com.exchange.bootstrap.service;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.transport.SlotStreamTopology;
import java.nio.file.Path;

/**
 * Aeron 目录/channel + 并行 Slot 的队列拓扑，bootstrap 各服务共用。
 *
 * <p>配置键（{@code config/order.properties}、{@code config/account.properties}、
 * {@code config/gateway.properties}）：</p>
 * <pre>
 *   order.slot-count             Order Slot 数（默认 2）
 *   order.insert-stream-base     Order insert 入口队列起始 ID（默认 1000，仅 newOrder）
 *   order.update-stream-base     Order update 入口队列起始 ID（默认 1200，freezeAck/cancelOrder）
 *   order.reply-stream-base      Order 结果流起始 ID（默认 1100）
 *   order.history-stream-base    Order 委托历史流起始 ID（默认 1300）
 *   order.trade-stream-base      Order 撮合成交流起始 ID（默认 1400）
 *   account.slot-count           Account Slot 数（默认 2）
 *   account.request-stream-base  Account 命令队列起始 ID（默认 2000）
 *   account.reply-stream-base    Account admin 应答流起始 ID（默认 2100）
 *   order.submit-wal-stream      Order Submit WAL 入口队列（Gateway 新单/撤单，默认 3000）
 *   order.freeze-ack-wal-stream  Order Freeze-Ack WAL 入口队列（Account 冻结回执，默认 3001）
 *   account.freeze-wal-stream    Account Freeze WAL 入口队列（Order 新单冻结，默认 3100）
 *   account.settle-wal-stream    Account Settle WAL 入口队列（Order 解冻/结算合批 + Admin 充值，默认 3101）
 *   order.settle-ack-stream      Order settle ack 控制流（Order update → WAL，只更新 consumed，默认 3102）
 *   account.funds-stream         Account 资金流水历史流（Account → history 写 mf_funds_flow，默认 1600）
 *   marketdata.stream            行情队列（Order update 线程 → marketdata 模块，默认 1700）
 *   orderbook.stream             盘口快照队列（Order update 线程 → websocket 模块，默认 1800）
 *   kline.stream                 最新 K 线队列（marketdata 模块 → websocket 模块，默认 1900）
 *   ordernotify.stream           委托通知队列（Order update 线程 → websocket 模块，默认 1950）
 * </pre>
 *
 * <p>{@code order.request-stream-base} 是拆分前旧键，未配置新键时仍作为 insert 起始值的兼容
 * 回退。兼容升级前的单 Stream 配置：只要配置里还写着 {@code order.request-stream}
 * （即 1001/1007 + 1002/1003 的老布局），就自动退化为单 Slot，
 * 保证旧配置文件/旧启动脚本不需要立刻改。</p>
 */
public record AeronSettings(Path aeronDir, String channel, SlotStreamTopology streams) {

    public AeronSettings {
        if (aeronDir == null) {
            throw new IllegalArgumentException("aeronDir must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streams == null) {
            throw new IllegalArgumentException("streams must not be null");
        }
    }

    public static AeronSettings from(ServiceConfig config) {
        return new AeronSettings(
                Path.of(config.get("aeron.dir", "./data/aeron")),
                config.get("aeron.channel", "aeron:ipc"),
                topology(config));
    }

    /** 由配置推导 Stream 拓扑（含旧版单 Stream 兼容）。 */
    static SlotStreamTopology topology(ServiceConfig config) {
        String legacyOrderRequest = config.get("order.request-stream", null);
        int orderHistoryBase = config.getInt("order.history-stream-base",
                SlotStreamTopology.DEFAULT_ORDER_HISTORY_STREAM_BASE);
        int orderTradeBase = config.getInt("order.trade-stream-base",
                SlotStreamTopology.DEFAULT_ORDER_TRADE_STREAM_BASE);
        int accountFundsStream = config.getInt("account.funds-stream",
                SlotStreamTopology.DEFAULT_ACCOUNT_FUNDS_STREAM);
        int marketDataStream = config.getInt("marketdata.stream",
                SlotStreamTopology.DEFAULT_MARKET_DATA_STREAM);
        int orderBookStream = config.getInt("orderbook.stream",
                SlotStreamTopology.DEFAULT_ORDER_BOOK_STREAM);
        int klineStream = config.getInt("kline.stream",
                SlotStreamTopology.DEFAULT_KLINE_STREAM);
        int orderNotifyStream = config.getInt("ordernotify.stream",
                SlotStreamTopology.DEFAULT_ORDER_NOTIFY_STREAM);
        if (legacyOrderRequest != null) {
            return new SlotStreamTopology(
                    1,
                    Integer.parseInt(legacyOrderRequest),
                    config.getInt("order.update-stream-base",
                            SlotStreamTopology.DEFAULT_ORDER_UPDATE_STREAM_BASE),
                    config.getInt("order.response-stream", 1_007),
                    orderHistoryBase,
                    orderTradeBase,
                    1,
                    config.getInt("account.request-stream", 1_002),
                    config.getInt("account.response-stream", 1_003),
                    stream(config, "order.submit-wal-stream", "order.wal-stream",
                            SlotStreamTopology.DEFAULT_ORDER_SUBMIT_WAL_STREAM),
                    stream(config, "order.freeze-ack-wal-stream", null,
                            SlotStreamTopology.DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM),
                    stream(config, "account.freeze-wal-stream", "account.wal-stream",
                            SlotStreamTopology.DEFAULT_ACCOUNT_FREEZE_WAL_STREAM),
                    stream(config, "account.settle-wal-stream", null,
                            SlotStreamTopology.DEFAULT_ACCOUNT_SETTLE_WAL_STREAM),
                    accountFundsStream,
                    marketDataStream,
                    orderBookStream,
                    klineStream,
                    stream(config, "order.settle-ack-stream", null,
                            SlotStreamTopology.DEFAULT_ORDER_SETTLE_ACK_STREAM),
                    orderNotifyStream);
        }
        int insertBase = config.get("order.insert-stream-base", null) != null
                ? config.getInt("order.insert-stream-base",
                        SlotStreamTopology.DEFAULT_ORDER_INSERT_STREAM_BASE)
                : config.getInt("order.request-stream-base",
                        SlotStreamTopology.DEFAULT_ORDER_INSERT_STREAM_BASE);
        int updateBase = config.getInt("order.update-stream-base",
                SlotStreamTopology.DEFAULT_ORDER_UPDATE_STREAM_BASE);
        return new SlotStreamTopology(
                config.getInt("order.slot-count", SlotStreamTopology.DEFAULT_ORDER_SLOT_COUNT),
                insertBase,
                updateBase,
                config.getInt("order.reply-stream-base",
                        SlotStreamTopology.DEFAULT_ORDER_REPLY_STREAM_BASE),
                orderHistoryBase,
                orderTradeBase,
                config.getInt("account.slot-count", SlotStreamTopology.DEFAULT_ACCOUNT_SLOT_COUNT),
                config.getInt("account.request-stream-base",
                        SlotStreamTopology.DEFAULT_ACCOUNT_REQUEST_STREAM_BASE),
                config.getInt("account.reply-stream-base",
                        SlotStreamTopology.DEFAULT_ACCOUNT_REPLY_STREAM_BASE),
                stream(config, "order.submit-wal-stream", "order.wal-stream",
                        SlotStreamTopology.DEFAULT_ORDER_SUBMIT_WAL_STREAM),
                stream(config, "order.freeze-ack-wal-stream", null,
                        SlotStreamTopology.DEFAULT_ORDER_FREEZE_ACK_WAL_STREAM),
                stream(config, "account.freeze-wal-stream", "account.wal-stream",
                        SlotStreamTopology.DEFAULT_ACCOUNT_FREEZE_WAL_STREAM),
                stream(config, "account.settle-wal-stream", null,
                        SlotStreamTopology.DEFAULT_ACCOUNT_SETTLE_WAL_STREAM),
                accountFundsStream,
                marketDataStream,
                orderBookStream,
                klineStream,
                stream(config, "order.settle-ack-stream", null,
                        SlotStreamTopology.DEFAULT_ORDER_SETTLE_ACK_STREAM),
                orderNotifyStream);
    }

    /** 读取 Stream 配置；新键缺失时兼容旧的合并队列配置键。 */
    private static int stream(
            ServiceConfig config, String key, String legacyKey, int defaultValue) {
        String value = config.get(key, null);
        if (value == null && legacyKey != null) {
            value = config.get(legacyKey, null);
        }
        return value == null ? defaultValue : Integer.parseInt(value);
    }

    public int orderSlotCount() {
        return streams.orderSlotCount();
    }

    public int accountSlotCount() {
        return streams.accountSlotCount();
    }

    public int orderInsertStream(int slot) {
        return streams.orderInsertStream(slot);
    }

    public int orderUpdateStream(int slot) {
        return streams.orderUpdateStream(slot);
    }

    public int orderReplyStream(int slot) {
        return streams.orderReplyStream(slot);
    }

    public int orderHistoryStream(int slot) {
        return streams.orderHistoryStream(slot);
    }

    public int orderTradeStream(int slot) {
        return streams.orderTradeStream(slot);
    }

    public int accountRequestStream(int slot) {
        return streams.accountRequestStream(slot);
    }

    public int accountReplyStream(int slot) {
        return streams.accountReplyStream(slot);
    }

    /** Account 资金流水历史流（各 Account Slot → history 模块，写 mf_funds_flow）。 */
    public int accountFundsStream() {
        return streams.accountFundsStream();
    }

    /** 行情队列（Order update 线程 → marketdata 模块）。 */
    public int marketDataStream() {
        return streams.marketDataStream();
    }

    /** 盘口快照队列（Order update 线程 → websocket 模块）。 */
    public int orderBookStream() {
        return streams.orderBookStream();
    }

    /** 最新 K 线队列（marketdata 模块 → websocket 模块）。 */
    public int klineStream() {
        return streams.klineStream();
    }

    /** 委托通知队列（Order update 线程 → websocket 模块）。 */
    public int orderNotifyStream() {
        return streams.orderNotifyStream();
    }

    /** Order settle ack 控制流（Order update → WAL，仅更新 consumed，不写 WAL）。 */
    public int orderSettleAckStream() {
        return streams.orderSettleAckStream();
    }

    public int orderSubmitWalStream() {
        return streams.orderSubmitWalStream();
    }

    public int orderFreezeAckWalStream() {
        return streams.orderFreezeAckWalStream();
    }

    public int accountFreezeWalStream() {
        return streams.accountFreezeWalStream();
    }

    public int accountSettleWalStream() {
        return streams.accountSettleWalStream();
    }
}
