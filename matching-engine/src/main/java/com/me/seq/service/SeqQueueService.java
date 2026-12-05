package com.me.seq.service;

import com.me.seq.protocol.ModuleId;

/**
 * 序列号模块的队列同步 service：负责在快照 + WAL 回放期间冻结 account / order 的
 * freeze、freeze-ack、settle 三条 Aeron 队列，并在回放完成后补齐缺口、打开就绪开关。
 *
 * <h2>回放流程中的位置</h2>
 * <ol>
 *   <li>回放开始：{@link #clearQueues()} 关闭 account / order 的队列开关，并清空三条
 *       队列中崩溃前残留的未消费消息；</li>
 *   <li>按 {@code tb_offset_seq} 选快照、加载快照、按 opSeq+1 回放 WAL；回放只改内存，
 *       不产出 Aeron；</li>
 *   <li>回放完成：各模块调用 {@link #synchronizeQueues(ModuleId)} 注销自己的标记；</li>
 *   <li>最后一个模块注销标记时触发同步任务：比较三条链路的两端水位，从 WAL 取出
 *       缺口消息写回对应队列，最后打开 account / order 的就绪开关。</li>
 * </ol>
 *
 * <h2>模块标记</h2>
 * <p>{@link #clearQueues()} 会给 account / order 各打一个标记；多个模块分别完成回放时，
 * 只有最后一个取消标记的调用会触发同步任务，避免 account 先回放完就提前打开队列。
 *
 * <p>本接口只做编排与 WAL 读取；关闭开关、清空队列、重发原始帧的实现都在
 * {@code AccountOperationService} / {@code OrderOperationService}（及各自的 impl）。
 */
public interface SeqQueueService {

    /**
     * 回放开始：先关闭 account / order 的队列开关，再清空 freeze（2002）、
     * freeze-ack（2003）、settle（2004）三条队列的存量消息，并为两个模块打上
     * “等待同步”标记。
     *
     * <p>可重复调用：每次调用都重新进入“队列关闭 + 等待同步”状态。
     */
    void clearQueues();

    /**
     * 只清除一个模块的队列并打标记；由需要分模块关闭的场景调用。
     *
     * @param module 只能为 {@link ModuleId#ACCOUNT} 或 {@link ModuleId#ORDER}
     */
    void clearQueues(ModuleId module);

    /**
     * 一个模块完成回放后注销自己的标记；全部模块都注销后触发一次队列同步任务。
     *
     * @param module 已完成回放的模块
     */
    void synchronizeQueues(ModuleId module);

    /**
     * 立即执行一次队列同步（不依赖模块标记）：补齐三条链路缺口并打开就绪开关。
     *
     * <p>用于没有 WAL 回放（例如 {@code replay-on-start=false}）时的启动兜底；
     * 已同步过则不再重复执行。
     */
    void synchronizeQueues();

    /** 本次启动的队列同步是否已经完成（就绪开关已打开）。 */
    boolean synchronizedQueues();
}
