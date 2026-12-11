package com.me.order.service.impl;

import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.aeron.PendingOffer;
import com.me.currency.vo.CurrencyView;
import com.me.currency.vo.TradingPairView;
import com.me.kafka.BatchOutput;
import com.me.kafka.DurabilityGate;
import com.me.kafka.FatalState;
import com.me.kafka.TopicIds;
import com.me.matching.dto.CancelResult;
import com.me.matching.dto.MatchResult;
import com.me.order.dto.OrderApplyResult;
import com.me.order.dto.OrderCancelApplyResult;
import com.me.order.dto.OrderCancelContext;
import com.me.order.dto.OrderCancelMatchResult;
import com.me.order.dto.OrderCancelPrepareResult;
import com.me.order.dto.OrderFreezeApplyResult;
import com.me.order.dto.OrderOffsetSeq;
import com.me.order.dto.OrderOperationResult;
import com.me.order.mq.MatchPairEventPublisher;
import com.me.order.mq.OrderHistoryPublisher;
import com.me.order.mq.OrderOffsetSeqPublisher;
import com.me.order.mq.aeron.OrderFreezeAeronPublisher;
import com.me.order.mq.aeron.OrderFreezeOfferHandler;
import com.me.order.mq.aeron.OrderFreezeOfferSender;
import com.me.order.mq.aeron.OrderQueueGate;
import com.me.order.mq.aeron.OrderSettlementAeronPublisher;
import com.me.order.mq.aeron.OrderSettlementOfferHandler;
import com.me.order.mq.aeron.OrderSettlementOfferSender;
import com.me.order.mq.aeron.PendingSettlement;
import com.me.order.service.OrderConfigCache;
import com.me.order.service.OrderMatchingService;
import com.me.order.service.OrderOutputCollector;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.event.MatchPairEvent;
import com.me.order.service.OrderEntryLocks;
import com.me.order.service.OrderSymbolLocks;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.QueueFrameCodec;
import com.me.seq.protocol.WalRecord;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCancelCommand;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderCommandBatch;
import com.me.shared.order.OrderHistoryEvent;
import com.me.shared.order.OrderPlacedEvent;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * 委托操作执行器实现。
 *
 * <p><b>批次串行 + 顺序执行</b>：下单命令、冻结回执、撤单三条链路的所有批次
 * 先竞争本批涉及的 symbol 锁。锁按操作维度拆成 insert（下单）与 update（冻结回执 /
 * 撤单）两套：同一 symbol 的 insert 与 update 可以并行，同一维度内串行。
 * 锁内各链路都在消费线程上顺序处理，不再使用线程池：
 * A/B 实测逐单/逐笔 {@code submit + Future + await} 的固定开销大于并行收益；
 * 处理完成后按 ConsumerRecord 输入顺序为每条输入记录自增
 * {@link OrderSeqWatermarks#nextOpSeq()} 并写入 offset-seq 映射：
 * <ul>
 *   <li>下单命令：逐条保存；</li>
 *   <li>冻结回执：顺序更新委托 → 引擎对象锁内聚合撮合 → 顺序清算 → 聚合输出；</li>
 *   <li>撤单：顺序查询 → 引擎对象锁内聚合撤销 → 顺序更新 → 聚合输出。</li>
 * </ul>
 *
 * <p><b>入口锁</b>：下单、撤单入口批次在进入 symbol 锁之前先获取
 * {@link OrderEntryLocks} 中对应的入口锁；快照持有全部入口锁后，新的外部输入不会再
 * 推进状态。冻结回执是内部链路，不获取入口锁，因此快照等待 Aeron 链路水位追平时仍可继续。
 *
 * <p><b>为什么整批加锁</b>：offset-seq 的价值在于「orderSeq 的顺序就是输入记录被委托
 * 模块处理的顺序」；每条 Kafka 原生 offset 都有独立序号后，快照恢复可以精确定位每条输入。
 * 如果只锁单条命令，不同 consumer 的批次会交错，seq 无法用于快照恢复后的确定性重放。
 * 代价是三条委托链路的跨链路并发退化为「批内并发」，吞吐上限由单批大小和各链路线程池决定。
 *
 * <p><b>输出发布也在 symbol 锁内</b>：冻结 / 清算账单通过 Aeron 直接发给序列号模块
 * 和账户模块；撮合对、委托历史、offset-seq 写入当前 runner 绑定的 {@link BatchOutput}，
 * 由模块 committer 按 FIFO 发送。这样「状态修改 → 分配 orderSeq → 发布输出」在同一个
 * 临界区内完成；输入 offset 只做诊断水位。
 *
 * <p><b>演示版重投语义</b>：不缓存撮合输出/重放。Kafka 事务回滚后的重投可能重复执行或
 * 丢失上一次未提交的输出；冻结回执只在委托处于 {@code ACCEPTED} 时推进为 {@code PAID}，
 * 重复成功回执被忽略，不会再次进入撮合。
 */
@Service
public class OrderOperationServiceImpl implements OrderOperationService, OrderFreezeOfferHandler,
        OrderSettlementOfferHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderOperationServiceImpl.class);

    private final OrderService orderService;
    private final OrderConfigCache configCache;
    private final OrderMatchingService orderMatchingService;
    /** 冻结账单 Aeron 发布器：先发序列号模块（只发送 WAL），再发账户模块执行。 */
    private final OrderFreezeAeronPublisher freezeAeronPublisher;
    /** 下单冻结 offer 的单线程 FIFO 发送器：保证 2002 按 linkSeq 顺序到达账户。 */
    private final OrderFreezeOfferSender freezeOfferSender;
    /** 清算账单 Aeron 发布器：先发序列号模块（只发送 WAL），再发账户模块执行。 */
    private final OrderSettlementAeronPublisher settlementAeronPublisher;
    /** 清算 offer 的单线程 FIFO 发送器：保证 2004 按 linkSeq 顺序到达账户。 */
    private final OrderSettlementOfferSender settlementOfferSender;
    private final MatchPairEventPublisher matchPairPublisher;
    private final OrderHistoryPublisher orderHistoryPublisher;
    private final OrderOffsetSeqPublisher offsetSeqPublisher;
    private final FatalState fatalState;

    /** 委托模块序列号变量；主序列号每条 Kafka 输入记录在对应 symbol 锁内自增一次。 */
    private final OrderSeqWatermarks seqWatermarks;

    /**
     * freeze / settle 产出侧与 freeze-ack 消费侧的队列开关。
     *
     * <p>生产环境由 Spring 注入单例，默认关闭；单元测试使用一个已打开的独立实例。
     */
    private final OrderQueueGate queueGate;

    /**
     * 委托模块批次锁：按交易对 symbol + 操作维度（insert / update）拆分。
     * 下单走 insert，冻结回执与撤单走 update；同一 symbol 的 insert 与 update 并行，
     * 同一维度内串行。
     */
    private final OrderSymbolLocks orderSymbolLocks;

    /**
     * 冻结链路的全局序号锁：linkSeq 分配与 2002 FIFO 入队必须在同一临界区，
     * 否则不同 symbol 并发时账户会把乱序到达的低 linkSeq 当重复丢弃。
     */
    private final ReentrantLock freezeSeqLock = new ReentrantLock(true);

    /** 清算链路的全局序号锁：settle linkSeq 分配与 2004 FIFO 入队必须全局串行。 */
    private final ReentrantLock settleSeqLock = new ReentrantLock(true);

    /**
     * 外部入口锁：下单按分区、撤单单锁。下单 consumer 先取本批分区锁（升序），
     * 再取本批 symbol insert 锁（升序）；快照先取全部分区锁，再取撤单 / 账户入口锁、
     * 账户模块锁和全部 symbol insert + update 锁。不同分区 / 不同 symbol 不再互相串行。
     */
    private final OrderEntryLocks orderEntryLocks;
    private final ReentrantLock cancelEntryLock;

    public OrderOperationServiceImpl(
            OrderService orderService,
            OrderConfigCache configCache,
            OrderMatchingService orderMatchingService,
            OrderSymbolLocks orderSymbolLocks,
            OrderEntryLocks orderEntryLocks,
            OrderFreezeAeronPublisher freezeAeronPublisher,
            OrderFreezeOfferSender freezeOfferSender,
            OrderSettlementAeronPublisher settlementAeronPublisher,
            OrderSettlementOfferSender settlementOfferSender,
            MatchPairEventPublisher matchPairPublisher,
            OrderHistoryPublisher orderHistoryPublisher,
            OrderOffsetSeqPublisher offsetSeqPublisher,
            FatalState fatalState,
            OrderSeqWatermarks seqWatermarks) {
        this(orderService, configCache, orderMatchingService, orderSymbolLocks, orderEntryLocks,
                freezeAeronPublisher, freezeOfferSender, settlementAeronPublisher,
                settlementOfferSender, matchPairPublisher, orderHistoryPublisher,
                offsetSeqPublisher, fatalState, seqWatermarks, readyQueueGate());
    }

    @Autowired
    public OrderOperationServiceImpl(
            OrderService orderService,
            OrderConfigCache configCache,
            OrderMatchingService orderMatchingService,
            OrderSymbolLocks orderSymbolLocks,
            OrderEntryLocks orderEntryLocks,
            OrderFreezeAeronPublisher freezeAeronPublisher,
            OrderFreezeOfferSender freezeOfferSender,
            OrderSettlementAeronPublisher settlementAeronPublisher,
            OrderSettlementOfferSender settlementOfferSender,
            MatchPairEventPublisher matchPairPublisher,
            OrderHistoryPublisher orderHistoryPublisher,
            OrderOffsetSeqPublisher offsetSeqPublisher,
            FatalState fatalState,
            OrderSeqWatermarks seqWatermarks,
            OrderQueueGate queueGate) {
        this.orderService = orderService;
        this.configCache = configCache;
        this.orderMatchingService = orderMatchingService;
        this.orderSymbolLocks = orderSymbolLocks;
        this.orderEntryLocks = orderEntryLocks;
        this.cancelEntryLock = orderEntryLocks.cancelLock();
        this.freezeAeronPublisher = freezeAeronPublisher;
        this.freezeOfferSender = freezeOfferSender;
        this.settlementAeronPublisher = settlementAeronPublisher;
        this.settlementOfferSender = settlementOfferSender;
        this.matchPairPublisher = matchPairPublisher;
        this.orderHistoryPublisher = orderHistoryPublisher;
        this.offsetSeqPublisher = offsetSeqPublisher;
        this.fatalState = fatalState;
        this.seqWatermarks = seqWatermarks;
        this.queueGate = queueGate;
    }

    /** 测试路径：开关默认打开，等价于队列始终可消费 / 可产出。 */
    private static OrderQueueGate readyQueueGate() {
        OrderQueueGate gate = new OrderQueueGate();
        gate.setReady(true);
        return gate;
    }

    /** 冻结 / 清算 offer 的发送逻辑留在本类；sender 只按 FIFO 顺序回调。 */
    @PostConstruct
    void registerOfferHandlers() {
        freezeOfferSender.setHandler(this);
        settlementOfferSender.setHandler(this);
    }

    // ==================================================================
    // 下单命令
    // ==================================================================

    /**
     * 下单命令批次入口（系统唯一接单方式）。
     *
     * <p>业务规则：
     * <ul>
     *   <li>一条 Kafka record 是一个 symbol 的 {@link OrderCommandBatch}，批内元素顺序
     *       就是下单顺序；下游冻结、撮合必须保持这个顺序（价格-时间优先）。</li>
     *   <li>锁顺序固定为「下单入口锁 → symbol insert 锁（升序）」，与快照的加锁顺序一致；
     *       入口锁覆盖整个批次，快照切点不会把一批订单拆成两半。</li>
     *   <li>锁内完成保存、分配 orderSeq、发布冻结命令与 offset-seq，最后入提交队列；
     *       runner 不等 Kafka 提交，输出与消费 offset 由模块 committer 原子提交。</li>
     * </ul>
     */
    @Override
    public OrderOperationResult executeCommands(
            List<ConsumerRecord<String, OrderCommandBatch>> records, BatchOutput output) {
        if (records == null || records.isEmpty()) {
            return OrderOperationResult.empty();
        }
        return executeCommandsInternal(records, output);
    }

    private OrderOperationResult executeCommandsInternal(
            List<ConsumerRecord<String, OrderCommandBatch>> records, BatchOutput output) {
        // 锁顺序固定为「下单分区入口锁（升序）→ symbol insert 锁（升序）」：快照按 0..N-1
        // 取全部入口锁、再拿模块锁；两者顺序一致，不会形成锁环。只取本批输入所在分区的锁，
        // 不同分区（不同 consumer）不再互相串行；入口锁覆盖整个批次，保证快照切点
        // 不会把一批订单拆成“一半已保存、一半未保存”。
        List<ReentrantLock> entryLocks = placementLocks(records);
        for (ReentrantLock lock : entryLocks) {
            lock.lock();
        }
        // 下单是纯 insert，只取 insert 维度；同一 symbol 的 freeze-ack / 撤单（update）
        // 可以并行。本批可能跨多个 symbol，按 symbol 升序取锁，与快照 allLocks() 的
        // insert 段顺序一致。
        List<ReentrantLock> symbolLocks = orderSymbolLocks.insertLocksFor(symbols(records));
        for (ReentrantLock lock : symbolLocks) {
            lock.lock();
        }
        try {
            // 冻结 offer 已在 symbol 锁 + freezeSeqLock 内按 linkSeq 顺序入 FIFO。
            return executeCommandsLocked(records, output);
        } finally {
            for (int index = symbolLocks.size() - 1; index >= 0; index--) {
                symbolLocks.get(index).unlock();
            }
            for (int index = entryLocks.size() - 1; index >= 0; index--) {
                entryLocks.get(index).unlock();
            }
        }
    }

    /** 本批下单记录涉及的 symbol；record.key 缺失时回退到批内第一条命令的 symbol。 */
    private static List<String> symbols(List<ConsumerRecord<String, OrderCommandBatch>> records) {
        LinkedHashSet<String> symbols = new LinkedHashSet<>();
        for (ConsumerRecord<String, OrderCommandBatch> record : records) {
            String symbol = record.key();
            if ((symbol == null || symbol.isBlank()) && record.value() != null
                    && !record.value().getMsgList().isEmpty()) {
                symbol = record.value().getMsgList().get(0).symbol();
            }
            if (symbol != null && !symbol.isBlank()) {
                symbols.add(symbol);
            }
        }
        return new ArrayList<>(symbols);
    }

    /** 本批撤单记录涉及的 symbol；record.key 缺失时回退到批内第一条命令的 symbol。 */
    private static List<String> cancelSymbols(
            List<ConsumerRecord<String, OrderCancelBatch>> records) {
        LinkedHashSet<String> symbols = new LinkedHashSet<>();
        for (ConsumerRecord<String, OrderCancelBatch> record : records) {
            String symbol = record.key();
            if ((symbol == null || symbol.isBlank()) && record.value() != null
                    && !record.value().getMsgList().isEmpty()) {
                symbol = record.value().getMsgList().get(0).symbol();
            }
            if (symbol != null && !symbol.isBlank()) {
                symbols.add(symbol);
            }
        }
        return new ArrayList<>(symbols);
    }

    /**
     * 本批输入可能来自本 consumer 的多个分区：按分区升序取各自入口锁，与快照
     * {@code placementLocks[0..N-1]} 的获取顺序一致；同一分区只取一次。
     */
    private List<ReentrantLock> placementLocks(
            List<ConsumerRecord<String, OrderCommandBatch>> records) {
        TreeSet<Integer> partitions = new TreeSet<>();
        for (ConsumerRecord<String, OrderCommandBatch> record : records) {
            partitions.add(record.partition());
        }
        LinkedHashSet<ReentrantLock> locks = new LinkedHashSet<>();
        for (int partition : partitions) {
            locks.add(orderEntryLocks.placementLock(partition));
        }
        return new ArrayList<>(locks);
    }

    /**
     * 在 symbol insert 锁内处理一个下单批次。
     *
     * <p>完整业务流程：
     * <ol>
     *   <li>展开：一条 Kafka record 是一个 symbol 的批量消息，拆成单订单；</li>
     *   <li>分配主序列号：每条输入 record 分配一个全局 orderSeq，形成 offset-seq 映射；</li>
     *   <li>保存 + 校验：按输入顺序写入内存委托表，保存成功才生成冻结命令；</li>
     *   <li>发送冻结：每条有冻结输出的输入 record 分配一个 sendFreezeSeq，先把
     *       主序列号 / 链路序号 / Kafka offset / 冻结账单发序列号模块，再发账户模块；</li>
     *   <li>入队：offset-seq 等 Kafka 输出 + 输入 offset 封装成 SendPackage，
     *       由 order-committer 按 FIFO 提交。</li>
     * </ol>
     * 任何失败都先在锁内标记 fatal 再抛出，避免下一批在脏状态上继续推进。
     */
    private OrderOperationResult executeCommandsLocked(
            List<ConsumerRecord<String, OrderCommandBatch>> records, BatchOutput output) {
        List<PendingOffer> offers = new ArrayList<>();
        try {
            if (fatalState.isFatal()) {
                // 上一批可能只完成了一部分内存修改；fatal 后状态不可信，拒绝继续消费。
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            // 1) 展开：一条 Kafka record 是一个 symbol 的 OrderCommandBatch（最多 2000 单），
            //    拆成“单订单 + 来源位置”，后续才能按原顺序保存与聚合。
            List<PendingOrder> pending = flattenCommands(records);
            // 2) 每条输入 record 先分配一个全局 orderSeq（不是每单一个）：主序列号表示
            //    “这条输入被委托模块处理”，随冻结账单一起写入 WAL。
            List<OrderOffsetSeq> offsets = offsets(records);
            // 3) 保存 + 校验：只有保存成功的订单才产生冻结命令；按输入 record 分组，
            //    同一 symbol 的冻结命令顺序与下单顺序一致。
            List<RecordFreezeBatch> freezeBatches = saveAndGroup(pending, records, offsets);
            // 4) 每条输入 record 都写一条委托 WAL：有冻结命令的写 FREEZE 记录并分配
            //    发送账户冻结序列号；全部被拒绝的写无输出记录（只有 KafkaInputRef），
            //    保证 orderSeq 在 WAL 中连续。真正的 Aeron offer 由单线程 sender 按 FIFO 发送。
            long maxFreezeLinkSeq = collectFreezeOffers(
                    records, offsets, freezeBatches, output, offers);
            // 下单链路的冻结账单已由 sendFreeze 走 Aeron；这里只剩 offset-seq。
            // 撮合对、结算命令、委托历史属于冻结回执之后的链路，保持空。
            OrderOperationResult result = new OrderOperationResult(
                    offsets, Map.of(), List.of(), List.of());
            bufferOutputs(output, result);
            // 5) offset-seq 必须先等本批 WAL 写进序列号模块（页缓存即可，按 seq 模块定义），
            //    否则恢复时 JSON/offset 会领先 WAL，起点跳过尚未落 WAL 的输入。
            //    gate 只能用 FREEZE linkSeq 表达；无冻结输出的输入 record 仍写无输出 WAL，
            //    但没有状态变化，offset-seq 不必等它。
            if (maxFreezeLinkSeq > 0L) {
                output.durabilityGate(durabilityGate(
                        ModuleId.ORDER, LinkType.FREEZE.id(), maxFreezeLinkSeq));
            }
            // 6) 输出记录 + 输入 offset + groupMetadata 在锁内封装成包，按 FIFO 进入模块提交队列；
            //    入队顺序 == orderSeq 顺序，committer 单线程按序提交输出。
            //    队列满时这里阻塞（背压），不会丢弃批次，也不会破坏顺序。
            output.enqueue();
            return result;
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        }
    }

    /**
     * 顺序保存一批订单，并按来源 Kafka 输入 record 聚合冻结命令。
     *
     * <p>按 pending 原顺序逐单执行 save，保证同一 symbol 的冻结命令顺序与下单顺序一致。
     * 只有 SAVED 且生成冻结命令的订单进入冻结账单；空命令、未知交易对、业务校验失败
     * 只记录日志，不冻结资金，也不影响同批其他订单。save 抛异常时整批进入 fatal。
     *
     * <p>返回顺序与 {@code records} 输入顺序一致；没有冻结命令的输入 record 不产生账单，
     * 也不占用发送账户冻结序列号（链路序号只给真正发出的消息）。
     */
    private List<RecordFreezeBatch> saveAndGroup(
            List<PendingOrder> pending,
            List<ConsumerRecord<String, OrderCommandBatch>> records,
            List<OrderOffsetSeq> offsets) {
        if (pending.isEmpty()) {
            return List.of();
        }
        // A/B 实测：save 线程池版本 7.80µs/单 → 顺序 4.11µs/单，
        // 逐单 submit/Future 的开销大于并行收益，故直接顺序执行。
        Map<ConsumerRecord<String, OrderCommandBatch>, List<FundsCommand>> byRecord =
                new LinkedHashMap<>();
        for (PendingOrder source : pending) {
            SaveOutcome outcome = save(source);
            switch (outcome.status()) {
                case NULL_COMMAND -> log.warn("null order command ignored: partition={}, "
                                + "offset={}, index={}, key={}",
                        source.record().partition(), source.record().offset(), source.index(),
                        source.record().key());
                case UNKNOWN_SYMBOL -> log.warn("order command rejected: unknown or offline "
                                + "symbol: partition={}, offset={}, index={}, key={}, command={}",
                        source.record().partition(), source.record().offset(), source.index(),
                        source.record().key(), source.command());
                case REJECTED -> log.warn("order command rejected: partition={}, offset={}, "
                                + "index={}, key={}, reason={}, command={}",
                        source.record().partition(), source.record().offset(), source.index(),
                        source.record().key(), outcome.result().reason(), source.command());
                case SAVED -> {
                    // 只有成功保存并拿到冻结命令的订单才进入冻结账单；
                    // 其余分支只做可观测日志，不冻结资金。
                    FundsCommand freezeCommand = outcome.result().freezeCommand();
                    if (freezeCommand != null) {
                        byRecord.computeIfAbsent(source.record(), ignored -> new ArrayList<>())
                                .add(freezeCommand);
                    }
                }
            }
        }
        List<RecordFreezeBatch> batches = new ArrayList<>(byRecord.size());
        for (int index = 0; index < records.size(); index++) {
            ConsumerRecord<String, OrderCommandBatch> record = records.get(index);
            List<FundsCommand> commands = byRecord.get(record);
            if (commands == null || commands.isEmpty()) {
                continue;
            }
            String symbol = record.key();
            if (symbol == null || symbol.isBlank()) {
                OrderCommandBatch commandBatch = record.value();
                symbol = commandBatch == null || commandBatch.getMsgList().isEmpty()
                        ? "" : commandBatch.getMsgList().get(0).symbol();
            }
            batches.add(new RecordFreezeBatch(offsets.get(index), symbol, commands));
        }
        return batches;
    }

    /**
     * 发送冻结账单，返回本批分配到的最大 freeze linkSeq（0 表示本批没有 FREEZE 输出）。
     *
     * <p>每个输入 record 必须写一条 WAL：有冻结命令的写 FREEZE 记录（带 2002 账单）；
     * 全部命令被拒绝的写一条只有 {@code KafkaInputRef}、无输出的 INPUT_APPLIED 记录。
     * 这样 orderSeq 在 WAL 中连续，快照可以直接用 {@code maxOpSeq >= orderSeq} 判断追平。
     *
     * <p>返回值用于给本批 Kafka 输出（offset-seq）挂 durability gate：gate 覆盖到该
     * linkSeq 后，committer 才发送 offset-seq，保证「WAL 先于 offset-seq」。
     */
    private long collectFreezeOffers(List<ConsumerRecord<String, OrderCommandBatch>> records,
                                     List<OrderOffsetSeq> offsets,
                                     List<RecordFreezeBatch> batches,
                                     BatchOutput output,
                                     List<PendingOffer> offers) {
        if (!output.live() || records.isEmpty()) {
            // 回放只重建状态：不分配 sendFreezeSeq、不发 2002、不写 WAL。
            return 0L;
        }
        Map<Long, RecordFreezeBatch> batchByOpSeq = new HashMap<>(batches.size() * 2);
        for (RecordFreezeBatch batch : batches) {
            batchByOpSeq.put(batch.input().orderSeq(), batch);
        }
        long maxLinkSeq = 0L;
        // 不同 symbol 可并行处理，但 linkSeq 分配 + 2002 FIFO 入队必须全局串行，
        // 否则账户侧会把乱序到达的低 linkSeq 当重复丢弃。
        freezeSeqLock.lock();
        try {
            // 队列关闭时不得分配 sendFreezeSeq / 产出 2002 账单；检查紧贴分配点，
            // 回放走 discard 不经过这里。
            requireQueueEnabled("freeze");
            for (OrderOffsetSeq input : offsets) {
                RecordFreezeBatch batch = batchByOpSeq.get(input.orderSeq());
                if (batch == null) {
                    // 全部命令被拒绝：没有冻结账单，但仍写一条无输出 WAL，保持 opSeq 连续。
                    offers.add(freezeAeronPublisher.prepareInputOnly(input));
                    continue;
                }
                long linkSeq = seqWatermarks.nextSendFreezeSeq();
                maxLinkSeq = Math.max(maxLinkSeq, linkSeq);
                // 同一份冻结账单先作为 WAL 记录发序列号模块（2001）持久化，
                // 再作为 AeronFreezeCommandsBatch 发给账户模块（2002）执行冻结；不经过 Kafka。
                // linkSeq 是本条输入 record 的出站冻结序号，账户回执与序列号回放都按它对齐。
                offers.add(freezeAeronPublisher.prepareFreeze(
                        batch.input(), linkSeq, batch.symbol(), batch.commands()));
            }
            freezeOfferSender.enqueue(offers);
            offers.clear();
        } finally {
            freezeSeqLock.unlock();
        }
        return maxLinkSeq;
    }

    /**
     * 发送冻结回执驱动的清算账单：有清算输出时分配发送账户结算序列号，把
     * 「主序列号 / 链路序号 / 原始 Kafka offset / 清算账单」先发序列号模块，
     * 再发账户模块。清算只有 Aeron 一条路径。
     */
    private void collectSettlementOffers(AeronFreezeResultBatch batch, long opSeq,
                                         List<TradeSettlementCommand> settlements,
                                         BatchOutput output) {
        if (!output.live()) {
            // 回放：不发送清算账单 / ack 输入 WAL，只重建撮合与委托状态。
            return;
        }
        // handler 并行时 settle linkSeq 分配 + 2004 FIFO 入队必须全局串行；
        // sender 单线程按入队顺序编码/发送，账户侧不会因为乱序丢弃低 linkSeq。
        settleSeqLock.lock();
        try {
            if (!settlements.isEmpty()) {
                // 队列关闭时不得分配 sendSettleSeq / 产出 2004 账单；检查紧贴分配点。
                requireQueueEnabled("settle");
            }
            long linkSeq = settlements.isEmpty() ? 0 : seqWatermarks.nextSendSettleSeq();
            // 锁内只分配 linkSeq 并按序入队；Fory / WAL / 2004 帧编码下沉到 sender 线程，
            // 避免两个 ack handler 在全局 settleSeqLock 内串行编码。
            PendingSettlement pending = new PendingSettlement(
                    PendingSettlement.Source.FREEZE_ACK, opSeq, batch.linkSeq(),
                    batch.symbol(), linkSeq, batch.kafkaTopicId(), batch.kafkaPartition(),
                    batch.kafkaOffset(), settlements);
            settlementOfferSender.enqueue(List.of(pending));
        } finally {
            settleSeqLock.unlock();
        }
    }

    /**
     * 保存单笔订单并生成冻结命令（worker 线程执行）。
     *
     * <p>下单入口只携带 symbol，这里从配置缓存补齐交易对 / 计价币精度；
     * {@link OrderService#apply} 负责业务校验和落委托表：成功时委托进入 ACCEPTED
     * 并返回冻结命令，校验失败 / orderId 重复时直接拒绝，不写委托、不冻结资金。
     */
    private SaveOutcome save(PendingOrder pending) {
        OrderCommand command = pending.command();
        if (command == null) {
            return new SaveOutcome(SaveStatus.NULL_COMMAND, null);
        }
        // 从配置缓存补齐精度；后续金额换算、撮合、清算只使用最小单位整数。
        TradingPairView pair = configCache.pair(command.symbol());
        if (pair == null) {
            return new SaveOutcome(SaveStatus.UNKNOWN_SYMBOL, null);
        }
        CurrencyView baseCurrency = configCache.currency(pair.baseCurrency());
        CurrencyView quoteCurrency = configCache.currency(pair.quoteCurrency());
        int baseRawScale = baseCurrency == null ? pair.quantityScale() : baseCurrency.rawScale();
        int quoteRawScale = quoteCurrency == null ? 0 : quoteCurrency.rawScale();
        OrderCommand scaled = command.withScales(
                pair.priceScale(), baseRawScale, quoteRawScale);

        // apply 内部完成价格/数量/冻结金额校验，并把委托写入内存委托表。
        OrderApplyResult result = orderService.apply(scaled);
        return result.success()
                ? new SaveOutcome(SaveStatus.SAVED, result)
                : new SaveOutcome(SaveStatus.REJECTED, result);
    }

    /**
     * 把 poll 到的 Kafka 批量消息展开成单订单列表。
     *
     * <p>一条 record 的 value 是一个 symbol 的 {@link OrderCommandBatch}（最多 2000 单），
     * 同一 record 内的元素顺序就是下单顺序；展开时保留 record + index，便于后面
     * 按原顺序聚合冻结命令，以及在日志中定位具体订单。
     */
    private static List<PendingOrder> flattenCommands(
            List<ConsumerRecord<String, OrderCommandBatch>> records) {
        List<PendingOrder> pending = new ArrayList<>();
        for (ConsumerRecord<String, OrderCommandBatch> record : records) {
            OrderCommandBatch batch = record.value();
            if (batch == null) {
                continue;
            }
            List<OrderCommand> commands = batch.getMsgList();
            for (int index = 0; index < commands.size(); index++) {
                pending.add(new PendingOrder(record, index, commands.get(index)));
            }
        }
        return pending;
    }

    // ==================================================================
    // 冻结回执（撮合 + 清算）
    // ==================================================================

    /**
     * Aeron 冻结回执批次：账户模块通过 Aeron 回传的账单回执。
     *
     * <p>业务流程：
     * <ol>
     *   <li>回执落地：成功冻结的委托从 ACCEPTED 推进到 PAID，失败则从内存移除；</li>
     *   <li>撮合：本批 PAID 委托按输入顺序送入撮合引擎，产生成交对；</li>
     *   <li>清算：为每笔成交生成买卖双方的结算命令，并推进委托成交量 / 状态；</li>
     *   <li>发布：撮合对 / 委托历史进 Kafka 队列，清算账单经 Aeron 发账户模块；</li>
     *   <li>入队：Kafka 输出由模块 committer 按 FIFO 发送；不发布 offset-seq。</li>
     * </ol>
     * 同一 symbol 的撮合与清算由 symbol update 锁串行，订单簿以 OrderBook 实例为锁。
     */
    @Override
    public OrderOperationResult executeFreezeResults(
            AeronFreezeResultBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return OrderOperationResult.empty();
        }
        // 单线程回放 / 直接调用路径：按到达顺序检查并推进接收水位。
        long appliedLinkSeq = seqWatermarks.recvFreezeAckSeq();
        if (batch.linkSeq() <= appliedLinkSeq) {
            log.warn("duplicate aeron freeze ack ignored: linkSeq={}, appliedLinkSeq={}",
                    batch.linkSeq(), appliedLinkSeq);
            return OrderOperationResult.empty();
        }
        if (batch.linkSeq() > appliedLinkSeq + 1) {
            log.warn("aeron freeze ack link gap: expected linkSeq={}, actual={}",
                    appliedLinkSeq + 1, batch.linkSeq());
        }
        seqWatermarks.observeRecvFreezeAckSeq(batch.linkSeq());
        return executeFreezeResultsOrdered(batch, output);
    }

    /**
     * 应用一条已排序的冻结回执：不做 linkSeq 去重，不推进接收水位。
     * 由 ack dispatcher 的 handler 调用，水位由 dispatcher 的连续完成序列器推进。
     */
    @Override
    public OrderOperationResult executeFreezeResultsOrdered(
            AeronFreezeResultBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return OrderOperationResult.empty();
        }
        return executeFreezeResultsOrderedInternal(batch, output);
    }

    private OrderOperationResult executeFreezeResultsOrderedInternal(
            AeronFreezeResultBatch batch, BatchOutput output) {
        OrderOperationResult result;
        // 冻结回执是纯 update：只更新已插入的委托并撮合，与同 symbol 的下单 insert 并行。
        ReentrantLock symbolLock = orderSymbolLocks.updateLockFor(batch.symbol());
        symbolLock.lock();
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            // 这条冻结回执作为一次委托操作，分配主序列号；清算 WAL 会带上它。
            long opSeq = seqWatermarks.nextOpSeq();
            // 写前日志：加锁 → next opSeq → opSeq WAL → 操作委托。
            // journal 只带 opSeq + 输入 Peer(ACCOUNT/FREEZE_ACK)，不携带撮合/清算参数；
            // 清算输出仍在 collectSettlementOffers 里写第二条（同 opSeq）完成记录。
            // 回放路径（replay/discard）不重写 WAL。
            if (output.live()) {
                settlementAeronPublisher.offerAckInputJournal(opSeq, batch.linkSeq());
            }

            List<OrderFreezeResultEvent> events = batch.msgList();
            List<PendingFreeze> pending = new ArrayList<>(events.size());
            for (int index = 0; index < events.size(); index++) {
                pending.add(new PendingFreeze(
                        FreezeSource.aeron(batch.symbol(), index), events.get(index)));
            }
            List<PlacedOrder> placed = applyFreezeResults(pending);

            Outputs outputs = new Outputs(Map.of(), List.of(), List.of());
            if (!placed.isEmpty()) {
                // 同一 symbol 的撮合与清算由本 symbol update 锁串行；订单簿内部以 OrderBook
                // 实例为锁，不同 symbol 的撮合可以并行，同 symbol 的下单 insert 也可并行。
                List<OrderPlacedEvent> orders = new ArrayList<>(placed.size());
                for (PlacedOrder order : placed) {
                    orders.add(order.event());
                }
                List<MatchResult> engineResults = orderMatchingService.matchBatch(orders);
                outputs = clearConcurrently(placed, engineResults);
            }
            // 输出已由 clearInto 直接落到批级列表；这里只剩 OrderOperationResult 的
            // 一次批级 copy（不再逐单建列表 / 二次 addAll）。
            result = new OrderOperationResult(List.of(),
                    outputs.matchPairsBySymbol(), outputs.settlementCommands(),
                    outputs.historyEvents());
            // 驱动本批的冻结回执 WAL 持久化确认交给 committer / 锁外清算 offer：
            // 业务线程只挂 gate，不在 symbol 批次锁内等待。
            DurabilityGate gate = output.live()
                    ? durabilityGate(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id(), batch.linkSeq())
                    : null;
            collectSettlementOffers(batch, opSeq, outputs.settlementCommands(), output);
            if (gate != null) {
                // 清算 Aeron 2004 只约束「先把 SETTLE WAL 发给序列号模块，再发账户」：
                // 锁外 offerSettle 的顺序就是 offerSeqFrame → offerSettleFrame，不等待持久化。
                // 持久化 gate 只用于本批 Kafka 输出（match-pair / order-history / offset-seq）。
                output.durabilityGate(gate);
            }
            bufferOutputs(output, result);
            output.enqueue();
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        } finally {
            symbolLock.unlock();
        }
        return result;
    }

    /**
     * 把冻结回执逐条落到内存委托：成功冻结的委托 ACCEPTED → PAID，失败的从内存移除。
     * 只返回本次由 ACCEPTED 推进为 PAID 的委托。
     *
     * <p><b>回执必须被执行</b>：冻结回执代表账户侧已经动了账（冻结成功或拒绝），
     * 任何一条回执落不到委托上（委托不存在、requestId 不匹配、状态不是 ACCEPTED）
     * 都是账实不一致，直接抛异常，由调用方进入 fatal；重复回执由 Aeron 链路的 linkSeq
     * 去重负责，不在本方法里忽略。
     *
     * <p><b>顺序执行</b>：A/B 实测逐事件线程池版本 5.62µs/event → 顺序 1.34µs/event，
     * submit/Future/await 的固定开销大于并行收益；逐事件计时保留（{@code applyTaskSum}），
     * 用于确认顺序执行后 taskSum 与墙钟基本一致。
     */
    private List<PlacedOrder> applyFreezeResults(List<PendingFreeze> pending) {
        // A/B 实测：apply 线程池版本 5.62µs/event → 顺序 1.34µs/event，
        // 线程池并发收益为负，故直接顺序执行。
        List<OrderFreezeApplyResult> applied = new ArrayList<>(pending.size());
        for (PendingFreeze source : pending) {
            applied.add(orderService.onFreezeResult(source.event(), source.source().symbol()));
        }

        List<PlacedOrder> placed = new ArrayList<>(pending.size());
        for (int index = 0; index < pending.size(); index++) {
            PendingFreeze source = pending.get(index);
            OrderFreezeApplyResult result = applied.get(index);
            if (!result.handled()) {
                // 冻结回执代表账户侧已经执行（资金已冻结 / 已拒绝），必须落到内存委托上：
                // 成功回执把委托推进到 PAID，失败回执把委托移除。落不到说明回执与委托状态
                // 已经不一致（例如资金已锁但委托不可见、委托停在 ACCEPTED 永不撮合），
                // 继续运行只会放大账实差异，按 fatal 中止，等待重启后从快照 / WAL 重放。
                throw new IllegalStateException("order freeze result not applied: index="
                        + source.source().index() + ", symbol=" + source.source().symbol()
                        + ", orderId=" + source.event().orderId()
                        + ", reason=" + result.reason() + ", event=" + source.event());
            }
            if (result.placedEvent() == null) {
                continue;
            }
            placed.add(new PlacedOrder(source, result.placedEvent()));
        }
        return placed;
    }

    /**
     * 成交清算（顺序执行；线程池并发收益为负，已移除 workerPool）。
     * 按引擎返回的撮合结果逐笔生成订单状态变化与结算命令；
     * 被跳过的撮合结果（如委托正在撤单）只记日志，不产生清算输出。
     */
    private Outputs clearConcurrently(List<PlacedOrder> placed,
                                      List<MatchResult> engineResults) {
        if (engineResults.size() != placed.size()) {
            throw new IllegalStateException("engine result count " + engineResults.size()
                    + " does not match placed order count " + placed.size());
        }
        // A/B 实测：clear 线程池版本 9.86µs/event → 顺序 7.62µs/event，
        // 逐笔 submit/Future 的开销大于并行收益，故直接顺序执行。
        // 输出直接落到批级收集器：不再逐单建 3 个列表、不再做 OrderMatchResult.copyOf，
        // 也不再有 assembleOutputs 的第二次 addAll。
        OrderOutputCollector collector = new OrderOutputCollector();
        for (int index = 0; index < placed.size(); index++) {
            PlacedOrder order = placed.get(index);
            MatchResult result = engineResults.get(index);
            if (result.duplicate()) {
                log.warn("matching duplicate ignored without replay: orderId={}, symbol={}, "
                                + "index={}",
                        order.event().orderId(), order.event().symbol(),
                        order.pending().source().index());
            }
            if (!orderMatchingService.clearInto(order.event(), result, collector)
                    && !result.duplicate()) {
                log.warn("in-process matching produced no publishable outputs: index={}, "
                                + "orderId={}",
                        order.pending().source().index(), order.event().orderId());
            }
        }
        return new Outputs(collector.matchPairsBySymbol(), collector.settlementCommands(),
                collector.historyEvents());
    }

    // ==================================================================
    // 撤单
    // ==================================================================

    /**
     * 撤单批次入口。
     *
     * <p>撤单只处理可撤状态（PAID / 进行中的 PARTIALLY_FILLED）的委托：先从撮合引擎撤掉挂单，
     * 再更新委托状态并生成解冻结算 / 委托历史。撤单入口锁与下单入口锁分开，
     * 但两者都必须先于 symbol 锁；撤单属于 update 维度，与同 symbol 的下单 insert 并行，
     * 与冻结回执共用 update 锁，锁顺序与快照保持一致。
     */
    @Override
    public OrderOperationResult executeCancels(
            List<ConsumerRecord<String, OrderCancelBatch>> records, BatchOutput output) {
        if (records == null || records.isEmpty()) {
            return OrderOperationResult.empty();
        }
        cancelEntryLock.lock();
        // 撤单与冻结回执同为 update 路径（改委托状态 + 订单簿），共用 update 锁；
        // 与同 symbol 的下单 insert 可以并行。
        List<ReentrantLock> symbolLocks = orderSymbolLocks.updateLocksFor(cancelSymbols(records));
        for (ReentrantLock lock : symbolLocks) {
            lock.lock();
        }
        try {
            return executeCancelsLocked(records, output);
        } finally {
            for (int index = symbolLocks.size() - 1; index >= 0; index--) {
                symbolLocks.get(index).unlock();
            }
            cancelEntryLock.unlock();
        }
    }

    /**
     * 在 symbol update 锁内处理一个撤单批次：
     * 展开 → 并发校验可撤状态 → 引擎撤单 → 并发更新委托 → 聚合解冻 / 历史 → 发布入队。
     */
    private OrderOperationResult executeCancelsLocked(
            List<ConsumerRecord<String, OrderCancelBatch>> records, BatchOutput output) {
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            // 1) 展开成单条撤单；批内顺序用于结果聚合与日志定位。
            List<PendingCancel> pending = flattenCancels(records);
            // 2) 并发校验委托是否存在、属于该用户 / 交易对、当前状态是否可撤。
            List<PreparedCancel> prepared = prepareConcurrently(pending);
            List<PreparedCancel> canceling = new ArrayList<>(prepared.size());
            for (PreparedCancel item : prepared) {
                if (item.prepareResult().cancellable()) {
                    canceling.add(item);
                }
            }

            List<RecordSettlement> recordSettlements = new ArrayList<>();
            List<OrderHistoryEvent> historyEvents = new ArrayList<>();
            if (!canceling.isEmpty()) {
                // 3) 引擎撤单 → 更新委托 → 生成解冻结算 / 委托历史，整个过程在 symbol update 锁内。
                cancelAndApply(canceling, recordSettlements, historyEvents);
            }
            // 4) 解冻结算按来源 record 走 Aeron（锁内只编码出站消息）；Kafka 只发布委托历史与 offset-seq。
            List<OrderOffsetSeq> offsets = offsets(records);
            long maxSettleLinkSeq = collectCancelOffers(records, offsets, recordSettlements, output);
            List<TradeSettlementCommand> settlements = new ArrayList<>();
            for (RecordSettlement item : recordSettlements) {
                settlements.addAll(item.settlements());
            }
            OrderOperationResult result = new OrderOperationResult(offsets, Map.of(),
                    settlements, historyEvents);
            bufferOutputs(output, result);
            // offset-seq / 委托历史必须晚于本批解冻结算的 WAL（P0-1）；
            // 没有解冻输出的撤单输入仍写无输出 WAL，但不改状态，无需等待。
            if (maxSettleLinkSeq > 0L) {
                output.durabilityGate(durabilityGate(
                        ModuleId.ORDER, LinkType.SETTLE.id(), maxSettleLinkSeq));
            }
            // 锁内直接路由到模块提交队列：BatchOutput.enqueue -> ModuleCommitPipeline.enqueue -> queue.put。
            output.enqueue();
            return result;
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        }
    }

    /**
     * 创建出站前的持久化 gate（纯数据）：业务线程只构造，不等待；committer 真正
     * 发送前通过 {@code DurabilityGateService} 查询水位并比较 linkSeq。
     */
    private DurabilityGate durabilityGate(ModuleId module, int linkType, long linkSeq) {
        return new DurabilityGate(module, linkType, linkSeq);
    }

    private void markFatal(BatchOutput output, RuntimeException error) {
        fatalState.markFatal(
                output == null ? getClass().getSimpleName() : output.source(), error);
    }

    /**
     * 执行一条下单冻结 offer：先发序列号模块的 WAL，再发账户模块的冻结账单。
     * 由 {@link OrderFreezeOfferSender} 的单线程按 linkSeq 顺序回调。
     */
    @Override
    public void offerFreeze(PendingOffer offer) {
        freezeAeronPublisher.offerSeqFrame(offer.seqFrame(), offer.opSeq());
        if (offer.sendsTarget()) {
            freezeAeronPublisher.offerFreezeFrame(offer.targetFrame(), offer.opSeq());
        }
    }

    /** 执行一条清算 offer：先发序列号模块的 WAL，再发账户模块的清算账单。 */
    @Override
    public void offerSettle(PendingSettlement settlement) {
        // 编码在 sender 线程完成（不在 settleSeqLock / ack handler 内）。
        PendingOffer offer = settlement.source() == PendingSettlement.Source.FREEZE_ACK
                ? settlementAeronPublisher.prepareAckInput(settlement.opSeq(),
                        settlement.ackLinkSeq(), settlement.symbol(),
                        settlement.settleLinkSeq(), settlement.kafkaTopicId(),
                        settlement.kafkaPartition(), settlement.kafkaOffset(),
                        settlement.commands())
                : settlementAeronPublisher.prepareCancel(settlement.opSeq(),
                        settlement.settleLinkSeq(), settlement.symbol(),
                        settlement.kafkaTopicId(), settlement.kafkaPartition(),
                        settlement.kafkaOffset(), settlement.commands());
        if (offer == null) {
            return;
        }
        settlementAeronPublisher.offerSeqFrame(offer.seqFrame(), offer.opSeq());
        if (offer.sendsTarget()) {
            settlementAeronPublisher.offerSettleFrame(offer.targetFrame(), offer.opSeq());
        }
    }

    /**
     * 在 symbol 锁内把本批 Kafka 输出缓冲到 {@link BatchOutput}：撮合对、委托历史、
     * offset-seq。
     *
     * <p>这里不直接发 Kafka；模块 committer 真正 send 前会执行 output 上挂的持久化 gate。
     * 冻结 / 清算账单不在这里：已通过 Aeron 发序列号模块 + 账户模块。
     */
    private void bufferOutputs(BatchOutput output, OrderOperationResult result) {
        if (!result.matchPairsBySymbol().isEmpty()) {
            matchPairPublisher.bufferMatches(output, result.matchPairsBySymbol());
        }
        if (!result.historyEvents().isEmpty()) {
            orderHistoryPublisher.bufferHistory(output, result.historyEvents());
            // 历史事件已进入本批输出（committer 发送后对外可见），终态委托可以离开内存。
            orderService.onHistoryPublished(result.historyEvents());
        }
        offsetSeqPublisher.bufferOffsets(output, result);
    }

    /**
     * 撤单核心：引擎撤单 → 委托状态更新 → 解冻结算 / 委托历史。
     *
     * <p>先调用撮合引擎把挂单从订单簿移除；只有引擎接受（accepted）的撤单才继续
     * 更新委托。更新成功的委托产生解冻结算命令（买家退剩余计价币、卖家退剩余基础币）
     * 和终态委托历史（无成交 CANCELED，有成交则 PARTIALLY_FILLED 终态）。
     * 引擎移除失败的委托（已成交 / 已不在簿）不会重复解冻。
     */
    private void cancelAndApply(List<PreparedCancel> canceling,
                                List<RecordSettlement> settlements,
                                List<OrderHistoryEvent> historyEvents) {
        List<OrderCancelContext> contexts = new ArrayList<>(canceling.size());
        for (PreparedCancel item : canceling) {
            contexts.add(item.prepareResult().context());
        }
        // 聚合撮合撤消单，调用撮合引擎（引擎对象锁），收集撤消挂单。
        List<OrderCancelMatchResult> matchResults = orderMatchingService.cancel(contexts);
        if (matchResults.size() != contexts.size()) {
            throw new IllegalStateException("cancel result count " + matchResults.size()
                    + " does not match context count " + contexts.size());
        }
        List<PreparedCancel> acceptedSources = new ArrayList<>(matchResults.size());
        List<OrderCancelContext> acceptedContexts = new ArrayList<>(matchResults.size());
        for (int index = 0; index < matchResults.size(); index++) {
            OrderCancelMatchResult result = matchResults.get(index);
            CancelResult engineResult = result.engineResult();
            if (engineResult.removed()) {
                log.debug("order cancel removed from book: orderId={}, symbol={}, quantity={}",
                        engineResult.orderId(), engineResult.symbol(),
                        engineResult.removedQuantity());
            }
            if (result.accepted()) {
                // 引擎接受才推进委托；拒绝的只记录原因，避免对已成交/已撤销委托重复解冻。
                acceptedSources.add(canceling.get(index));
                acceptedContexts.add(result.context());
            }
        }
        if (acceptedContexts.isEmpty()) {
            return;
        }

        List<OrderCancelApplyResult> applied = applyConcurrently(acceptedContexts);
        for (int index = 0; index < applied.size(); index++) {
            OrderCancelApplyResult result = applied.get(index);
            OrderCancelContext context = acceptedContexts.get(index);
            if (!result.handled()) {
                log.warn("order cancel update ignored: orderId={}, symbol={}, reason={}",
                        context.orderId(), context.symbol(), result.reason());
                continue;
            }
            if (!result.settlementCommands().isEmpty()) {
                settlements.add(new RecordSettlement(acceptedSources.get(index).source(),
                        result.settlementCommands()));
            }
            if (result.historyEvent() != null) {
                historyEvents.add(result.historyEvent());
            }
        }
    }

    /**
     * 撤单链路的出站 WAL / 清算账单：每个撤单输入 record 写一条委托 WAL。
     *
     * <p>有解冻命令时写 SETTLE 记录、分配 sendSettleSeq 并发 2004 账单；全部命令不可撤
     * 时写一条只有 {@code KafkaInputRef}、无输出的 INPUT_APPLIED 记录，保证 orderSeq
     * 在 WAL 中连续。同一 record 的多条撤单命令合并到同一个 2004 批次 / WAL 记录，
     * 避免同一 opSeq 出现多条 WAL。
     *
     * <p>与冻结回执链路不同，撤单没有对端输入 ack，inputRef 用原始撤单 Kafka 位置。
     */
    private long collectCancelOffers(List<ConsumerRecord<String, OrderCancelBatch>> records,
                                     List<OrderOffsetSeq> offsets,
                                     List<RecordSettlement> settlements,
                                     BatchOutput output) {
        if (!output.live() || records.isEmpty()) {
            // 回放只重建状态：不分配 sendSettleSeq、不发 2004 解冻账单、不写 WAL。
            return 0L;
        }
        // 同一输入 record 的多条撤单结果合并，按 record 身份索引。
        Map<ConsumerRecord<String, OrderCancelBatch>, List<TradeSettlementCommand>> byRecord =
                new IdentityHashMap<>();
        for (RecordSettlement item : settlements) {
            byRecord.computeIfAbsent(item.source().record(), ignored -> new ArrayList<>())
                    .addAll(item.settlements());
        }
        long maxLinkSeq = 0L;
        settleSeqLock.lock();
        try {
            List<PendingSettlement> pendings = new ArrayList<>(records.size());
            for (int index = 0; index < records.size(); index++) {
                ConsumerRecord<String, OrderCancelBatch> record = records.get(index);
                OrderOffsetSeq input = offsets.get(index);
                List<TradeSettlementCommand> commands = byRecord.get(record);
                boolean hasOutput = commands != null && !commands.isEmpty();
                if (hasOutput) {
                    // 队列关闭时不得分配 sendSettleSeq / 产出 2004 解冻账单；检查紧贴分配点。
                    requireQueueEnabled("settle");
                }
                long linkSeq = hasOutput ? seqWatermarks.nextSendSettleSeq() : 0L;
                maxLinkSeq = Math.max(maxLinkSeq, linkSeq);
                // 锁内只分配 linkSeq；Fory / WAL / 2004 帧编码下沉到 sender 线程。
                pendings.add(new PendingSettlement(PendingSettlement.Source.CANCEL,
                        input.orderSeq(), 0L, cancelSymbol(record), linkSeq,
                        TopicIds.topicId(input.topic()), input.partition(), input.offset(),
                        hasOutput ? commands : List.of()));
            }
            settlementOfferSender.enqueue(pendings);
        } finally {
            settleSeqLock.unlock();
        }
        return maxLinkSeq;
    }

    /** 撤单输入 record 的 symbol：优先 record key，缺失时回退批内第一条命令。 */
    private static String cancelSymbol(ConsumerRecord<String, OrderCancelBatch> record) {
        String symbol = record.key();
        if (symbol != null && !symbol.isBlank()) {
            return symbol;
        }
        OrderCancelBatch batch = record.value();
        return batch == null || batch.getMsgList().isEmpty()
                ? "" : batch.getMsgList().get(0).symbol();
    }

    private static List<PendingCancel> flattenCancels(
            List<ConsumerRecord<String, OrderCancelBatch>> records) {
        List<PendingCancel> pending = new ArrayList<>();
        for (ConsumerRecord<String, OrderCancelBatch> record : records) {
            OrderCancelBatch batch = record.value();
            if (batch == null) {
                continue;
            }
            List<OrderCancelCommand> commands = batch.getMsgList();
            for (int index = 0; index < commands.size(); index++) {
                pending.add(new PendingCancel(record, index, commands.get(index)));
            }
        }
        return pending;
    }

    private List<PreparedCancel> prepareConcurrently(List<PendingCancel> pending) {
        // 撤单链路无 1M 下单流量，未单独做 A/B；与其它链路一致顺序执行，
        // 避免逐条 submit 的固定开销。
        List<PreparedCancel> prepared = new ArrayList<>(pending.size());
        for (PendingCancel item : pending) {
            prepared.add(new PreparedCancel(item, prepare(item)));
        }
        return prepared;
    }

    private OrderCancelPrepareResult prepare(PendingCancel item) {
        OrderCancelCommand command = item.command();
        if (command == null) {
            return OrderCancelPrepareResult.rejected("CANCEL_COMMAND_IS_NULL");
        }
        return orderService.prepareCancel(command.orderId(), command.userId(), command.symbol());
    }

    private List<OrderCancelApplyResult> applyConcurrently(List<OrderCancelContext> contexts) {
        // 撤单链路无 1M 下单流量，未单独做 A/B；与其它链路一致顺序执行，
        // 避免逐条 submit 的固定开销。
        List<OrderCancelApplyResult> applied = new ArrayList<>(contexts.size());
        for (OrderCancelContext context : contexts) {
            applied.add(orderService.applyCancel(context));
        }
        return applied;
    }

    // ==================================================================
    // 公共辅助
    // ==================================================================

    @Override
    public long currentSeq() {
        return seqWatermarks.opSeq();
    }

    @Override
    public void restoreSeq(long seq) {
        seqWatermarks.restoreOpSeq(seq);
    }

    // ==================================================================
    // 队列开关 / 队列同步（供序列号模块调用）
    // ==================================================================

    @Override
    public boolean queueEnabled() {
        return queueGate.isReady();
    }

    @Override
    public void setQueueEnabled(boolean enabled) {
        queueGate.setReady(enabled);
    }

    @Override
    public int clearQueueMessages() {
        return queueGate.clearQueuedMessages();
    }

    @Override
    public void republishFreezeFrames(List<WalRecord> records) {
        republishFrames(records, LinkType.FREEZE, "FREEZE",
                freezeAeronPublisher::offerFreezeFrame);
    }

    @Override
    public void republishSettleFrames(List<WalRecord> records) {
        republishFrames(records, LinkType.SETTLE, "SETTLE",
                settlementAeronPublisher::offerSettleFrame);
    }

    /**
     * 把 WAL 里缺失的原始帧按顺序重新写回 2002 / 2004 队列。
     *
     * <p>只在队列开关关闭、序列号模块回补缺口时调用：不重新编码、不分配新 linkSeq，
     * 下游按 linkSeq 去重与推进水位。WAL 记录必须同属 ORDER 模块且链路类型匹配。
     */
    private void republishFrames(List<WalRecord> records, LinkType linkType, String queue,
                                 QueueFrameOffer offer) {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (queueGate.isReady()) {
            throw new IllegalStateException("order queue must be closed before republishing "
                    + queue + " frames");
        }
        for (WalRecord record : records) {
            if (record.module() != ModuleId.ORDER.id()
                    || record.linkType() != linkType.id()) {
                throw new IllegalArgumentException("not an ORDER/" + queue + " WAL record: "
                        + "module=" + record.module() + ", linkType=" + record.linkType()
                        + ", linkSeq=" + record.linkSeq());
            }
            offer.offer(QueueFrameCodec.encode(record), record.opSeq());
        }
    }

    /**
     * 产出前检查队列开关：关闭时不得分配 sendFreezeSeq / sendSettleSeq / 发账单。
     *
     * <p>只在 {@link BatchOutput#live()} 的正常路径调用；回放通过 {@code replay} /
     * {@code discard} 分支直接执行状态机，不经过队列，也不产出 Aeron。
     */
    private void requireQueueEnabled(String queue) {
        if (!queueGate.isReady()) {
            throw new IllegalStateException("order " + queue
                    + " queue is closed; refusing to produce link message");
        }
    }

    /** 队列帧发送函数（纯数据：帧 + opSeq），避免回补路径持有额外服务引用。 */
    @FunctionalInterface
    private interface QueueFrameOffer {

        void offer(byte[] frame, long opSeq);
    }

    /**
     * 本批每条 Kafka 输入记录与自己的全局 seq 的映射；按 ConsumerRecord 输入顺序，
     * 每条记录自增一次。任意 Kafka 原生 offset 都能反查到唯一的 orderSeq。
     */
    private List<OrderOffsetSeq> offsets(List<? extends ConsumerRecord<?, ?>> records) {
        // 注意：seq 是“每条 Kafka 输入 record 一个”，不是每单一个；
        // 同一 record 内的多笔订单共享这个 seq，快照恢复以 record 为最小重放单位。
        List<OrderOffsetSeq> offsets = new ArrayList<>(records.size());
        for (ConsumerRecord<?, ?> record : records) {
            offsets.add(new OrderOffsetSeq(
                    record.topic(), record.partition(), record.offset(),
                    seqWatermarks.nextOpSeq()));
        }
        return offsets;
    }

    /** 一条待保存订单及其在批量消息中的位置，用于按原顺序聚合与日志定位。 */
    private record PendingOrder(
            ConsumerRecord<String, OrderCommandBatch> record,
            int index,
            OrderCommand command) {
    }

    /** 一个 Kafka 输入 record 产生的冻结账单：主序列号 + symbol + 冻结命令。 */
    private record RecordFreezeBatch(OrderOffsetSeq input, String symbol,
                                     List<FundsCommand> commands) {
    }

    private enum SaveStatus {
        SAVED,
        NULL_COMMAND,
        UNKNOWN_SYMBOL,
        REJECTED
    }

    private record SaveOutcome(SaveStatus status, OrderApplyResult result) {
    }

    /** 冻结回执来源：Aeron 账单只有 symbol 与批内下标。 */
    private record FreezeSource(String symbol, int index) {

        static FreezeSource aeron(String symbol, int index) {
            return new FreezeSource(key(symbol), index);
        }

        private static String key(String value) {
            return value == null || value.isBlank() ? BatchOutput.BATCH_KEY : value;
        }
    }

    /** 一条待处理冻结回执及其来源位置。 */
    private record PendingFreeze(FreezeSource source, OrderFreezeResultEvent event) {
    }

    /** 已支付、可以进入撮合的委托及其来源位置。 */
    private record PlacedOrder(PendingFreeze pending, OrderPlacedEvent event) {
    }

    /** 冻结回执链路聚合后的输出。 */
    private record Outputs(
            Map<String, List<MatchPairEvent>> matchPairsBySymbol,
            List<TradeSettlementCommand> settlementCommands,
            List<OrderHistoryEvent> historyEvents) {
    }

    /** 一条待处理撤单及其在批量消息中的位置，仅用于日志定位。 */
    private record PendingCancel(
            ConsumerRecord<String, OrderCancelBatch> record,
            int index,
            OrderCancelCommand command) {
    }

    private record PreparedCancel(PendingCancel source, OrderCancelPrepareResult prepareResult) {
    }

    /** 一条撤单输入 record 产生的解冻清算命令。 */
    private record RecordSettlement(PendingCancel source,
                                    List<TradeSettlementCommand> settlements) {
    }
}
