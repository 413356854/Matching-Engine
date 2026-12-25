package com.exchange.admin.rpc;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;

/** Admin -> Order 服务的实时当前委托查询端口。 */
public interface OrderQueryPort {

    OrderQueryResult query(OrderQueryRequest request);
}
