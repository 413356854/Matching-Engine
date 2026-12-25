package com.exchange.common.api;

/**
 * WAL 重启控制请求参数（沿用原 consumed 查询的 model+slot 线格式）。
 *
 * <p>同一 {@code model+slot} 标识被申请重启/完成通知的模型 Slot；成功响应仍是
 * {@link WalConsumedQueryResult} 的 consumed 快照。</p>
 *
 * @param model 模型维度（Order Slot / Account Slot）
 * @param slot  对应模型的 Slot 编号，从 0 开始；上界由 WAL 服务端的 Slot 拓扑校验
 */
public record WalConsumedQueryRequest(WalConsumedModel model, int slot) {

    public WalConsumedQueryRequest {
        if (model == null) {
            throw new IllegalArgumentException("model must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
    }
}
