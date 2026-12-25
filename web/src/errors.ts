import { ApiError, isAbortError } from './api';
import type { OrderStatus } from './api';

const REASON_TEXT: Record<string, string> = {
  NETWORK_ERROR: '无法连接后端服务，请确认核心服务（matching flash）与 Admin(8081) 已启动',
  HTTP_400: '请求参数有误',
  HTTP_401: '未授权',
  HTTP_403: '没有权限',
  HTTP_404: '接口不存在',
  HTTP_500: '服务端内部错误',
  HTTP_502: '网关错误',
  HTTP_503: '服务暂不可用',
  INVALID_CREDENTIALS: '用户名或密码错误',

  REQUEST_REQUIRED: '请求不能为空',
  REQUEST_ID_REQUIRED: '缺少请求标识',
  REQUEST_ID_INVALID: '请求标识无效',
  USER_ID_REQUIRED: '请填写用户 ID',
  USER_ID_INVALID: '用户 ID 必须是正整数',
  SYMBOL_REQUIRED: '请选择交易对',
  SYMBOL_NOT_FOUND: '交易对不存在或未在 config/market.properties 注册',
  SIDE_REQUIRED: '请选择买入或卖出',
  TYPE_REQUIRED: '请选择委托类型',
  ORDER_TYPE_UNSUPPORTED: '当前撮合仅支持限价委托（LIMIT）',
  QUANTITY_REQUIRED: '请填写数量',
  QUANTITY_INVALID: '数量必须大于 0',
  PRICE_REQUIRED_FOR_LIMIT: '限价单必须填写大于 0 的价格',
  BELOW_MIN_ORDER_QUANTITY: '低于交易对的最小下单量',
  AMOUNT_OVERFLOW: '金额超出可表示范围',
  INVALID_ORDER: '委托参数无效（已被撮合引擎拒绝）',
  INSUFFICIENT_FUNDS: '可用余额不足，冻结失败',
  QUEUE_FULL: '撮合队列已满，请稍后重试',
  DUPLICATE_ORDER: '委托号重复',
  UNKNOWN_ORDER: '委托不存在或尚未生效',
  ACCOUNT_MISMATCH: '账户信息不匹配',
  ORDER_REJECTED: '下单被拒绝',
  CANCEL_REJECTED: '撤单被拒绝',
  ORDER_ID_REQUIRED: '缺少委托号，无法撤单',
  ORDER_NOT_FOUND: '委托不存在',
  GATEWAY_UNAVAILABLE: '无法连接 Gateway TCP（9090），请确认 gateway 服务已启动',
  GATEWAY_TIMEOUT: 'Gateway TCP 响应超时，请确认委托状态后再操作',
  GATEWAY_PROTOCOL_ERROR: 'Gateway 响应协议异常',
  ACCOUNT_RPC_UNAVAILABLE: '账户服务不可达，请确认 account 服务已启动',
  ORDER_QUERY_UNAVAILABLE: '委托查询服务不可达，请确认 order 服务已启动',

  CURRENCY_REQUIRED: '请选择币种',
  CURRENCY_NOT_FOUND: '币种不存在',
  AMOUNT_INVALID: '充值金额必须大于 0',
  RECHARGE_REJECTED: '充值被账户服务拒绝',

  INTERVAL_INVALID: 'K 线周期无效',
  BOT_DISABLED: '机器人模块未启用（app.bot.enabled=false）',
  TOKEN_REQUIRED: '请先登录后再开启自动交易',
  INVALID_TOKEN: '登录 Token 无效或已过期，请重新登录',
  BINANCE_UNREACHABLE: '开启需要配置科学联网币安（币安测试接口不可达）',
  SYMBOL_NOT_TRADING: '机器人交易对不存在或已停止交易',
  LIMIT_INVALID: '查询条数无效',
  KLINES_REJECTED: 'K 线查询失败',
  TRADES_REJECTED: '成交查询失败',
  ORDER_BOOK_REJECTED: '订单簿查询失败',
  ORDER_LIST_REJECTED: '当前委托查询失败',
  ORDER_HISTORY_REJECTED: '历史委托查询失败',
  USER_TRADES_REJECTED: '历史成交查询失败',
  FUNDS_FLOWS_REJECTED: '历史流水查询失败',
  BALANCES_REJECTED: '余额查询失败',
  PAIRS_UNAVAILABLE: '交易对列表不可用',
  CURRENCIES_UNAVAILABLE: '币种精度不可用',

  'Bad Request': '请求参数有误',
  'Service Unavailable': '服务暂不可用（请确认 QuestDB / 行情 / 历史服务已启动）',
  'Internal Server Error': '服务端内部错误',
};

export function describeReason(reason: string): string {
  if (REASON_TEXT[reason]) {
    return REASON_TEXT[reason];
  }
  if (reason.startsWith('HTTP_')) {
    return `请求失败（HTTP ${reason.slice(5)}）`;
  }
  return `操作失败：${reason}`;
}

export function describeError(error: unknown): string {
  if (isAbortError(error)) {
    return '';
  }
  if (error instanceof ApiError) {
    return describeReason(error.reason);
  }
  if (error instanceof Error && error.message) {
    return error.message;
  }
  return '未知错误';
}

export function describeOrderStatus(status: OrderStatus): string {
  switch (status) {
    case 'FREEZE_PENDING':
      return '等待资金冻结';
    case 'NEW':
      return '撮合中';
    case 'PARTIALLY_FILLED':
      return '部分成交';
    case 'FILLED':
      return '全部成交';
    case 'CANCELED':
      return '已撤销';
    case 'REJECTED':
      return '已拒绝';
    default:
      return status;
  }
}
