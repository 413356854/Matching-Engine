/**
 * 机器人模拟模块（演示用接入层，不是新的业务模块）。
 *
 * <p>本模块参照源项目 {@code com.me.bot} 移植：启动时为固定机器人用户补齐演示资金，
 * 通过币安 WebSocket {@code miniTicker} 流订阅 BTC / ETH 最新价，开启自动交易后
 * 按配置的间隔（默认 500ms）逐交易对提交限价单，价格取币安最新价，买卖方向交替。</p>
 *
 * <p>与源项目的区别在于下单出口：这里复用本项目 Admin 已有的 {@code GatewayTcpClient}
 * 走 <b>Gateway TCP（默认 9090，{@code [length:int][type:short][SBE payload]} 帧）</b>，
 * 与交易页 REST 兼容接口 {@code POST /api/trade/orders} 走完全相同的 TCP 下单链路，
 * 不直接创建委托、不直接修改账户。启动充值通过 {@code AccountRpcPort}（Aeron RPC 入金）
 * 进入账户服务，与 Admin 充值走同一通道。</p>
 *
 * <p>开启自动交易前先校验登录 Token（请求体 {@code {"token":"<JWT>"}}，缺省读
 * {@code Authorization: Bearer} 头）并调用币安 REST 测试接口（默认 {@code /api/v3/ping}）；
 * Token 无效 / 过期返回 {@code 401}，币安不可达时拒绝开启，前端提示需要配置可访问币安的网络
 * （代理 / 科学联网）。自动交易以 Token 中的 {@code uid} 作为下单用户，并在每个调度周期
 * 重新校验 Token；下单抛出异常时立即中止自动交易（停止调度并断开行情连接）。
 * HTTP 与 WebSocket 共用可选的 HTTP 代理；未配置代理时使用 JVM 的系统代理。</p>
 *
 * <p>自动交易状态只保存在内存中，重启后默认关闭，需要重新点击开启。</p>
 */
package com.exchange.admin.bot;
