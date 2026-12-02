/**
 * 后端 REST API 客户端。
 *
 * 开发环境下所有请求都走 Vite 代理（`/api` → `http://localhost:8080`），
 * 也可以通过 `VITE_API_BASE` 指定完整的 API 前缀。
 *
 * 约定：价格、数量、金额都是**最小单位整数**，展示前必须按对应的 scale 换算。
 */

export type OrderSide = 'BUY' | 'SELL';
export type OrderType = 'LIMIT' | 'MARKET';
export type OrderStatus =
  | 'ACCEPTED'
  | 'PAID'
  | 'PARTIALLY_FILLED'
  | 'FILLED'
  | 'CANCELED'
  | 'REJECTED';

export interface TradingPair {
  id: number;
  symbol: string;
  baseCurrency: string;
  quoteCurrency: string;
  /** 价格小数位数。 */
  priceScale: number;
  /** 数量小数位数。 */
  quantityScale: number;
  /** 最小下单量，基础币最小单位。 */
  minOrderQuantity: number;
  /** 最小下单金额，计价币最小单位。 */
  minOrderAmount: number;
  makerFeeBps: number;
  takerFeeBps: number;
  status: number;
  sortOrder: number;
}

export interface Currency {
  id: number;
  code: string;
  name: string;
  /** 展示小数上限，必须 <= rawScale。 */
  scale: number;
  /** 账本原始精度：1 BTC = 10^rawScale 最小单位。 */
  rawScale: number;
  status: number;
  sortOrder: number;
}

export interface AccountBalance {
  userId: number;
  currency: string;
  /** 可用余额，币种最小单位。 */
  available: number;
  /** 冻结余额，币种最小单位。 */
  frozen: number;
  seq: number;
}

interface AccountBalancesResponse {
  success: boolean;
  reason: string | null;
  userId: number;
  balances: AccountBalance[];
}

export interface Kline {
  symbol: string;
  interval: string;
  /** ISO-8601，UTC。 */
  bucketStart: string;
  openPrice: number;
  highPrice: number;
  lowPrice: number;
  closePrice: number;
  /** 基础币成交量，最小单位。 */
  volume: number;
  /** 计价币成交额，最小单位。 */
  amount: number;
  tradeCount: number;
}

interface KlineQueryResponse {
  success: boolean;
  reason: string | null;
  symbol: string;
  interval: string;
  klines: Kline[];
}

/** 订单簿中的一个价格档位（同价挂单聚合）。 */
export interface DepthLevel {
  price: number;
  quantity: number;
  orderCount: number;
}

/** 撮合引擎内存订单簿的只读快照。 */
export interface OrderBookDepth {
  symbol: string;
  depth: number;
  /** 买盘，价格降序（买一在前）。 */
  bids: DepthLevel[];
  /** 卖盘，价格升序（卖一在前）。 */
  asks: DepthLevel[];
  bestBid: number | null;
  bestAsk: number | null;
  /** ISO-8601，UTC。 */
  timestamp: string;
}

interface OrderBookQueryResponse extends OrderBookDepth {
  success: boolean;
  reason: string | null;
}

/**
 * 支持的后台 K 线周期（与后端 KlineInterval 对齐）。
 * 大小写敏感：'1m' 是 1 分钟，'1M' 是自然月（UTC 每月 1 日对齐）。
 */
export const KLINE_INTERVALS = [
  '1m',
  '5m',
  '15m',
  '30m',
  '1h',
  '4h',
  '12h',
  '1d',
  '1M',
] as const;

export type KlineInterval = (typeof KLINE_INTERVALS)[number];

export type FundsLogType =
  | 'DEPOSIT'
  | 'WITHDRAW'
  | 'ORDER_FREEZE'
  | 'ORDER_UNFREEZE'
  | 'TRADE_SETTLE_IN'
  | 'TRADE_SETTLE_OUT'
  | 'FEE'
  | 'FROZEN_ADJUST_IN'
  | 'FROZEN_ADJUST_OUT';

/** 资金日志类型及中文描述，用于后台筛选下拉框。 */
export const FUNDS_LOG_TYPES: ReadonlyArray<{ value: FundsLogType; label: string }> = [
  { value: 'DEPOSIT', label: '充值（可用入账）' },
  { value: 'WITHDRAW', label: '提现/扣账（可用扣账）' },
  { value: 'ORDER_FREEZE', label: '下单冻结（可用转冻结）' },
  { value: 'ORDER_UNFREEZE', label: '撤单解冻（冻结转可用）' },
  { value: 'TRADE_SETTLE_IN', label: '成交收入（可用入账）' },
  { value: 'TRADE_SETTLE_OUT', label: '成交支出（冻结扣账）' },
  { value: 'FEE', label: '手续费（可用扣账）' },
  { value: 'FROZEN_ADJUST_IN', label: '冻结调增（冻结入账）' },
  { value: 'FROZEN_ADJUST_OUT', label: '冻结调减（冻结扣账）' },
];

/** 一条资金流水（QuestDB funds_flow）。 */
export interface FundsFlow {
  /** 账户模块分配的全局资金流水序号（long）。 */
  eventId: number;
  requestId: string;
  userId: number;
  currency: string;
  logType: FundsLogType;
  /** 原子操作：AVAILABLE_CREDIT / AVAILABLE_DEBIT / ... */
  op: string;
  logDesc: string;
  /** 金额与余额都是币种最小单位的整数。 */
  amount: number;
  availableBefore: number;
  availableAfter: number;
  frozenBefore: number;
  frozenAfter: number;
  seq: number;
  /** ISO-8601，UTC。 */
  occurredAt: string;
}

export interface FundsFlowQuery {
  userId?: number | null;
  currency?: string;
  logType?: string;
  limit?: number;
}

interface FundsFlowQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number | null;
  currency: string | null;
  logType: string | null;
  flows: FundsFlow[];
}

interface UserFundsFlowQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number | null;
  currency: string | null;
  flows: FundsFlow[];
}

interface FundsFlowClearResponse {
  success: boolean;
  reason: string | null;
  deletedCount: number;
}

export interface AdminKlineQuery {
  symbol?: string;
  interval?: string;
  limit?: number;
}

interface AdminKlineQueryResponse {
  success: boolean;
  reason: string | null;
  symbol: string | null;
  interval: string | null;
  klines: Kline[];
}

interface AdminKlineClearResponse {
  success: boolean;
  reason: string | null;
  deletedCount: number;
}

export interface Trade {
  tradeId: number;
  symbol: string;
  price: number;
  quantity: number;
  amount: number;
  /** 吃单方向；历史数据缺失时为 null。 */
  takerSide: OrderSide | null;
  /** ISO-8601，UTC。 */
  executedAt: string;
}

interface TradeQueryResponse {
  success: boolean;
  reason: string | null;
  symbol: string;
  trades: Trade[];
}

export interface PlaceOrderRequest {
  requestId: string;
  userId: number;
  symbol: string;
  side: OrderSide;
  type: OrderType;
  /** 限价单必填（> 0），市价单传 0 或省略。 */
  price: number;
  quantity: number;
  /**
   * 市价买入必填：冻结预算（计价币最小单位）。
   * 前端按卖一价（没有则最新价）× 1.05 × 数量计算；其他委托省略。
   */
  amount?: number;
}

export interface OrderView {
  orderId: number;
  userId: number;
  symbol: string;
  side: OrderSide;
  type: OrderType;
  price: number;
  quantity: number;
  filledQuantity: number;
  frozenCurrency: string;
  frozenAmount: number;
  status: OrderStatus;
  seq: number;
  createdAt: string;
}

export interface PlaceOrderResponse {
  success: boolean;
  reason: string | null;
  requestId: string | null;
  orderId: number | null;
  symbol: string | null;
}

/** 撤单请求：symbol 与 orderId 由前端提供，orderId 定位待撤销委托。 */
export interface CancelOrderRequest {
  requestId: string;
  userId: number;
  symbol: string;
  orderId: number;
}

export interface CancelOrderResponse {
  success: boolean;
  reason: string | null;
  requestId: string | null;
  orderId: number | null;
  symbol: string | null;
}

interface OrderQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number;
  symbol: string | null;
  orders: OrderView[];
}

/**
 * 一条历史委托（QuestDB ord_history）：只包含终态——撮合完成（FILLED）、
 * 未成交撤销（CANCELED）与部分成交收尾（PARTIALLY_FILLED）。
 * 价格、数量、金额均为对应精度的最小单位整数。
 */
export interface OrderHistory {
  orderId: number;
  requestId: string;
  userId: number;
  symbol: string;
  side: OrderSide;
  type: OrderType;
  status: OrderStatus;
  price: number;
  quantity: number;
  filledQuantity: number;
  frozenCurrency: string;
  frozenAmount: number;
  priceScale: number;
  baseRawScale: number;
  quoteRawScale: number;
  seq: number;
  /** ISO-8601，UTC。 */
  createdAt: string;
  /** 委托进入终态的时间，ISO-8601，UTC。 */
  finalAt: string;
}

interface OrderHistoryQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number;
  symbol: string | null;
  orders: OrderHistory[];
}

export interface AdminOrderHistoryQuery {
  userId?: number | null;
  symbol?: string;
  status?: 'FILLED' | 'CANCELED' | 'PARTIALLY_FILLED' | 'REJECTED';
  limit?: number;
}

interface AdminOrderHistoryQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number | null;
  symbol: string | null;
  status: string | null;
  orders: OrderHistory[];
}

/** 委托历史支持的终态筛选（与后端 ord_history.status 对齐）。 */
export const ORDER_HISTORY_STATUSES: ReadonlyArray<{
  value: 'FILLED' | 'CANCELED' | 'PARTIALLY_FILLED' | 'REJECTED';
  label: string;
}> = [
  { value: 'FILLED', label: '撮合完成' },
  { value: 'PARTIALLY_FILLED', label: '部分成交' },
  { value: 'CANCELED', label: '已撤销' },
  { value: 'REJECTED', label: '已拒绝' },
];

/**
 * 后台：一条 Kafka 异步投递失败的异常订单（QuestDB ord_abnormal）。
 *
 * 表不做去重，同一 orderId 可能因重复回调出现多条记录。
 */
export interface AbnormalOrder {
  orderId: number;
  requestId: string;
  userId: number;
  symbol: string;
  side: OrderSide;
  type: OrderType;
  price: number;
  quantity: number;
  amount: number;
  priceScale: number;
  baseRawScale: number;
  quoteRawScale: number;
  error: string;
  /** producer 回调报告失败的时间，ISO-8601，UTC。 */
  failedAt: string;
}

export interface AdminAbnormalOrderQuery {
  userId?: number | null;
  symbol?: string;
  limit?: number;
}

interface AdminAbnormalOrderQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number | null;
  symbol: string | null;
  orders: AbnormalOrder[];
}

/** 用户成交记录中的角色：主动成交 / 被动成交。 */
export type UserTradeRole = 'TAKER' | 'MAKER';

/**
 * 一条用户成交记录（QuestDB user_trade）：每个撮合对拆成 taker / maker 两条。
 * 价格、数量、金额均为对应精度的最小单位整数。
 */
export interface UserTrade {
  tradeId: number;
  symbol: string;
  userId: number;
  /** 当前用户自己的委托号。 */
  orderId: number;
  role: UserTradeRole;
  /** 成交对手的委托号。 */
  counterOrderId: number;
  /** 当前用户这一侧的方向；历史数据缺失时可能为 null。 */
  side: OrderSide | null;
  price: number;
  quantity: number;
  amount: number;
  /** ISO-8601，UTC。 */
  executedAt: string;
}

export interface AdminUserTradeQuery {
  userId?: number | null;
  symbol?: string;
  role?: UserTradeRole;
  limit?: number;
}

interface AdminUserTradeQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number | null;
  symbol: string | null;
  role: string | null;
  trades: UserTrade[];
}

/** 用户成交记录支持的角色筛选（与后端 user_trade.role 对齐）。 */
export const USER_TRADE_ROLES: ReadonlyArray<{ value: UserTradeRole; label: string }> = [
  { value: 'TAKER', label: 'TAKER' },
  { value: 'MAKER', label: 'MAKER' },
];

export interface RechargeResponse {
  success: boolean;
  reason: string | null;
  requestId: string | null;
  userId: number;
  currency: string;
  /** 实际写入账本的最小单位整数。 */
  amount: number;
  /** 请求里的展示金额（币种单位，整数）。 */
  displayAmount: number;
  /** 币种精度。 */
  scale: number;
}

export class ApiError extends Error {
  readonly reason: string;
  readonly status: number;
  readonly payload: unknown;

  constructor(reason: string, status: number, payload?: unknown) {
    super(reason);
    this.name = 'ApiError';
    this.reason = reason;
    this.status = status;
    this.payload = payload;
  }
}

const API_BASE = (import.meta.env.VITE_API_BASE ?? '').replace(/\/$/, '');

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...init,
      headers: {
        Accept: 'application/json',
        ...(init.body ? { 'Content-Type': 'application/json' } : {}),
        ...init.headers,
      },
    });
  } catch (error) {
    if (isAbortError(error)) {
      throw error;
    }
    throw new ApiError('NETWORK_ERROR', 0);
  }

  const text = await response.text();
  let body: unknown = null;
  if (text) {
    try {
      body = JSON.parse(text);
    } catch {
      body = text;
    }
  }

  if (!response.ok) {
    const reason = extractReason(body) ?? `HTTP_${response.status}`;
    throw new ApiError(reason, response.status, body);
  }

  return body as T;
}

function extractReason(body: unknown): string | null {
  if (body && typeof body === 'object') {
    const source = body as { reason?: unknown; error?: unknown };
    if (typeof source.reason === 'string' && source.reason.length > 0) {
      return source.reason;
    }
    if (typeof source.error === 'string' && source.error.length > 0) {
      return source.error;
    }
  }
  return null;
}

export function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === 'AbortError';
}

export async function fetchPairs(signal?: AbortSignal): Promise<TradingPair[]> {
  const body = await request<TradingPair[] | { reason?: string }>(
    '/api/v1/pairs',
    { signal },
  );
  if (!Array.isArray(body)) {
    throw new ApiError(extractReason(body) ?? 'PAIRS_UNAVAILABLE', 200, body);
  }
  return body;
}

export async function fetchCurrencies(signal?: AbortSignal): Promise<Currency[]> {
  const body = await request<Currency[]>('/api/v1/currencies', { signal });
  if (!Array.isArray(body)) {
    throw new ApiError('CURRENCIES_UNAVAILABLE', 200, body);
  }
  return body;
}

export async function fetchBalances(
  userId: number,
  signal?: AbortSignal,
): Promise<AccountBalance[]> {
  const body = await request<AccountBalancesResponse>(
    `/api/v1/accounts/${encodeURIComponent(String(userId))}/balances`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'BALANCES_REJECTED', 200, body);
  }
  return body.balances ?? [];
}

export async function fetchKlines(
  symbol: string,
  limit = 180,
  interval: KlineInterval = '1m',
  signal?: AbortSignal,
): Promise<Kline[]> {
  const query = new URLSearchParams({
    symbol,
    interval,
    limit: String(limit),
  });
  const body = await request<KlineQueryResponse>(
    `/api/v1/marketdata/klines?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'KLINES_REJECTED', 200, body);
  }
  return body.klines ?? [];
}

/** 查询撮合引擎内存订单簿，depth 为买卖两边各自最多返回的价位数量。 */
export async function fetchOrderBook(
  symbol: string,
  depth = 20,
  signal?: AbortSignal,
): Promise<OrderBookDepth> {
  const query = new URLSearchParams({ symbol, depth: String(depth) });
  const body = await request<OrderBookQueryResponse>(
    `/api/v1/marketdata/orderbook?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ORDER_BOOK_REJECTED', 200, body);
  }
  return body;
}

export async function fetchTrades(
  symbol: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<Trade[]> {
  const query = new URLSearchParams({ symbol, limit: String(limit) });
  const body = await request<TradeQueryResponse>(
    `/api/v1/marketdata/trades?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'TRADES_REJECTED', 200, body);
  }
  return body.trades ?? [];
}

/**
 * 提交下单命令：只写入 Kafka 并返回 202 命令回执；委托状态由「当前委托」手动刷新获取。
 */
export function placeOrder(
  order: PlaceOrderRequest,
  signal?: AbortSignal,
): Promise<PlaceOrderResponse> {
  return request<PlaceOrderResponse>('/api/v1/currency/orders', {
    method: 'POST',
    body: JSON.stringify(order),
    signal,
  });
}

/**
 * 提交撤单命令：只写入独立撤单 Disruptor 并返回 202 命令回执；
 * 委托是否可撤、解冻结果由「当前委托」与「资产余额」刷新观察。
 */
export function cancelOrder(
  cancel: CancelOrderRequest,
  signal?: AbortSignal,
): Promise<CancelOrderResponse> {
  return request<CancelOrderResponse>('/api/v1/currency/orders/cancel', {
    method: 'POST',
    body: JSON.stringify(cancel),
    signal,
  });
}

/** 查询用户当前未完成委托（等待冻结 / 撮合中 / 部分成交），最新在前。 */
export async function fetchOpenOrders(
  userId: number,
  limit = 100,
  signal?: AbortSignal,
): Promise<OrderView[]> {
  const query = new URLSearchParams({ userId: String(userId), limit: String(limit) });
  const body = await request<OrderQueryResponse>(
    `/api/v1/orders?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ORDER_LIST_REJECTED', 200, body);
  }
  return body.orders ?? [];
}

/**
 * 查询当前用户的历史委托（QuestDB ord_history）：已撤单 / 已撮合完成，按最终时间倒序。
 * symbol 可选；不传时返回该用户全部交易对的历史。
 */
export async function fetchOrderHistory(
  userId: number,
  symbol?: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<OrderHistory[]> {
  const params = new URLSearchParams({
    userId: String(userId),
    limit: String(limit),
  });
  if (symbol) {
    params.set('symbol', symbol);
  }
  const body = await request<OrderHistoryQueryResponse>(
    `/api/v1/orders/history?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ORDER_HISTORY_REJECTED', 200, body);
  }
  return body.orders ?? [];
}

/**
 * 按 requestId 查询委托：先查当前委托，再查历史委托。
 *
 * <p>两处都没有时后端返回 404，`request` 会抛出 reason=ORDER_NOT_FOUND 的 ApiError；
 * 成功时 `source` 为 CURRENT 或 HISTORY。
 */
export interface OrderLookup {
  success: boolean;
  reason: string | null;
  source: 'CURRENT' | 'HISTORY' | null;
  orderId: number | null;
  requestId: string | null;
  userId: number | null;
  symbol: string | null;
  side: OrderSide | null;
  type: OrderType | null;
  status: OrderStatus | null;
  price: number;
  quantity: number;
  filledQuantity: number;
  frozenCurrency: string | null;
  frozenAmount: number;
  priceScale: number;
  baseRawScale: number;
  quoteRawScale: number;
  seq: number;
  /** ISO-8601，UTC。 */
  createdAt: string | null;
  /** 进入终态的时间；当前未完成委托为 null。 */
  finalAt: string | null;
}

export function fetchOrderByRequestId(
  userId: number,
  requestId: string,
  signal?: AbortSignal,
): Promise<OrderLookup> {
  const query = new URLSearchParams({
    userId: String(userId),
    requestId,
  });
  return request<OrderLookup>(
    `/api/v1/orders/by-request-id?${query.toString()}`,
    { signal },
  );
}

interface UserTradeHistoryQueryResponse {
  success: boolean;
  reason: string | null;
  userId: number;
  symbol: string | null;
  trades: UserTrade[];
}

/**
 * 查询当前用户的历史成交（QuestDB user_trade），按成交时间倒序（最新在前）。
 * 每个撮合对只返回当前用户自己的一侧（taker 或 maker）；symbol 可选。
 */
export async function fetchUserTrades(
  userId: number,
  symbol?: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<UserTrade[]> {
  const params = new URLSearchParams({
    userId: String(userId),
    limit: String(limit),
  });
  if (symbol) {
    params.set('symbol', symbol);
  }
  const body = await request<UserTradeHistoryQueryResponse>(
    `/api/v1/currency/user-trades?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'USER_TRADES_REJECTED', 200, body);
  }
  return body.trades ?? [];
}

/**
 * 查询当前用户的历史资金流水（QuestDB funds_flow），按发生时间倒序（最新在前）。
 * 只返回该用户的记录，供交易页面的「历史流水」面板展示。
 */
export async function fetchUserFundsFlows(
  userId: number,
  limit = 50,
  signal?: AbortSignal,
): Promise<FundsFlow[]> {
  const params = new URLSearchParams({
    userId: String(userId),
    limit: String(limit),
  });
  const body = await request<UserFundsFlowQueryResponse>(
    `/api/v1/currency/funds-flows?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'FUNDS_FLOWS_REJECTED', 200, body);
  }
  return body.flows ?? [];
}

/**
 * 模拟登录 / 充值：amount 是展示金额（币种单位，整数），后端按币种精度换算成最小单位。
 */
export function rechargeAccount(
  userId: number,
  currency: string,
  amount: number,
  signal?: AbortSignal,
): Promise<RechargeResponse> {
  return request<RechargeResponse>('/api/v1/admin/recharges', {
    method: 'POST',
    body: JSON.stringify({ userId, currency, amount }),
    signal,
  });
}

/** 后台：查询资金流水（按发生时间倒序）。 */
export async function fetchFundsFlows(
  query: FundsFlowQuery = {},
  signal?: AbortSignal,
): Promise<FundsFlow[]> {
  const params = new URLSearchParams();
  if (query.userId != null) {
    params.set('userId', String(query.userId));
  }
  if (query.currency) {
    params.set('currency', query.currency);
  }
  if (query.logType) {
    params.set('logType', query.logType);
  }
  params.set('limit', String(query.limit ?? 100));

  const body = await request<FundsFlowQueryResponse>(
    `/api/v1/admin/funds-flows?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'FUNDS_FLOWS_REJECTED', 200, body);
  }
  return body.flows ?? [];
}

/** 后台：一键清空全部资金流水，返回清空前的记录数。 */
export async function clearFundsFlows(signal?: AbortSignal): Promise<number> {
  const body = await request<FundsFlowClearResponse>('/api/v1/admin/funds-flows', {
    method: 'DELETE',
    signal,
  });
  if (!body.success) {
    throw new ApiError(body.reason ?? 'CLEAR_FAILED', 200, body);
  }
  return body.deletedCount ?? 0;
}

/** 后台：查询 K 线（按 bucket 起点倒序）。 */
export async function fetchAdminKlines(
  query: AdminKlineQuery = {},
  signal?: AbortSignal,
): Promise<Kline[]> {
  const params = new URLSearchParams();
  if (query.symbol) {
    params.set('symbol', query.symbol);
  }
  if (query.interval) {
    params.set('interval', query.interval);
  }
  params.set('limit', String(query.limit ?? 100));

  const body = await request<AdminKlineQueryResponse>(
    `/api/v1/admin/klines?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ADMIN_KLINES_REJECTED', 200, body);
  }
  return body.klines ?? [];
}

/** 后台：查询委托历史（撤单 / 撮合完成，按最终时间倒序）。 */
export async function fetchAdminOrderHistory(
  query: AdminOrderHistoryQuery = {},
  signal?: AbortSignal,
): Promise<OrderHistory[]> {
  const params = new URLSearchParams();
  if (query.userId != null) {
    params.set('userId', String(query.userId));
  }
  if (query.symbol) {
    params.set('symbol', query.symbol);
  }
  if (query.status) {
    params.set('status', query.status);
  }
  params.set('limit', String(query.limit ?? 100));

  const body = await request<AdminOrderHistoryQueryResponse>(
    `/api/v1/admin/order-history?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ORDER_HISTORY_REJECTED', 200, body);
  }
  return body.orders ?? [];
}

/** 后台：查询异常订单（Kafka 异步投递失败，按失败时间倒序）。 */
export async function fetchAdminAbnormalOrders(
  query: AdminAbnormalOrderQuery = {},
  signal?: AbortSignal,
): Promise<AbnormalOrder[]> {
  const params = new URLSearchParams();
  if (query.userId != null) {
    params.set('userId', String(query.userId));
  }
  if (query.symbol) {
    params.set('symbol', query.symbol);
  }
  params.set('limit', String(query.limit ?? 100));

  const body = await request<AdminAbnormalOrderQueryResponse>(
    `/api/v1/admin/abnormal-orders?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'ABNORMAL_ORDERS_REJECTED', 200, body);
  }
  return body.orders ?? [];
}

/** 后台：查询用户成交记录（撮合对拆分后的 taker / maker 两条，按成交时间倒序）。 */
export async function fetchAdminUserTrades(
  query: AdminUserTradeQuery = {},
  signal?: AbortSignal,
): Promise<UserTrade[]> {
  const params = new URLSearchParams();
  if (query.userId != null) {
    params.set('userId', String(query.userId));
  }
  if (query.symbol) {
    params.set('symbol', query.symbol);
  }
  if (query.role) {
    params.set('role', query.role);
  }
  params.set('limit', String(query.limit ?? 100));

  const body = await request<AdminUserTradeQueryResponse>(
    `/api/v1/admin/user-trades?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'USER_TRADES_REJECTED', 200, body);
  }
  return body.trades ?? [];
}

/** 后台：一键清空全部 K 线，返回清空前的记录数。 */
export async function clearAllKlines(signal?: AbortSignal): Promise<number> {
  const body = await request<AdminKlineClearResponse>('/api/v1/admin/klines', {
    method: 'DELETE',
    signal,
  });
  if (!body.success) {
    throw new ApiError(body.reason ?? 'CLEAR_FAILED', 200, body);
  }
  return body.deletedCount ?? 0;
}

/** 队列类型：Aeron 通道 / 单线程 FIFO / Disruptor ring / Kafka 消费 lag / 业务 gauge。 */
export type QueueKind = 'aeron' | 'fifo' | 'ring' | 'kafka' | 'gauge';

/** 队列堆积的单位：Aeron 未消费字节，FIFO / ring 条目数。 */
export type QueueUnit = 'bytes' | 'items';

/**
 * 一条主链路队列的实时堆积（GET /api/v1/admin/queues）。
 *
 * <p>`depth` 是当前堆积：Aeron 为未消费字节，FIFO / Disruptor ring 为条目数，
 * Kafka 为「分区 latest offset − 消费组已提交 offset」的未消费记录数；
 * `capacity` 是当前容量（Aeron 为流控窗口字节），Kafka lag 与未连接时为 -1。
 * `connected=false` 表示 Aeron 还没有订阅 image，或 Kafka lag 查询失败。
 * 首次非空 / 最后非空 / 最后排空等时间线属于开发测试指标，不在本接口返回。
 */
export interface QueueBacklog {
  name: string;
  kind: QueueKind;
  unit: QueueUnit;
  depth: number;
  capacity: number;
  peakDepth: number;
  peakAtMillis: number;
  connected: boolean;
  sampledAtMillis: number;
}

/** 后台：查询主链路全部队列的当前堆积；埋点关闭时返回空数组。 */
export async function fetchQueues(signal?: AbortSignal): Promise<QueueBacklog[]> {
  const body = await request<QueueBacklog[]>('/api/v1/admin/queues', { signal });
  if (!Array.isArray(body)) {
    throw new ApiError('QUEUES_UNAVAILABLE', 200, body);
  }
  return body;
}

/**
 * 后台：新增交易对。symbol 由后端按 `基础币种-计价币种` 派生，不能指定；
 * 数量精度必须等于基础币种精度。
 */
export interface AdminPairCreateInput {
  baseCurrency: string;
  quoteCurrency: string;
  priceScale: number;
  quantityScale: number;
  /** 最小下单量，基础币最小单位。 */
  minOrderQuantity: number;
  /** 最小下单金额，计价币最小单位。 */
  minOrderAmount: number;
  makerFeeBps: number;
  takerFeeBps: number;
  status: number;
  sortOrder: number;
}

/** 后台：修改交易对。symbol 与币种不可修改。 */
export type AdminPairUpdateInput = Omit<
  AdminPairCreateInput,
  'baseCurrency' | 'quoteCurrency'
>;

interface AdminPairQueryResponse {
  success: boolean;
  reason: string | null;
  pairs: TradingPair[];
}

interface AdminPairWriteResponse {
  success: boolean;
  reason: string | null;
  pair: TradingPair | null;
}

/** 后台：查询全部交易对（含下线），按展示顺序升序。 */
export async function fetchAdminPairs(signal?: AbortSignal): Promise<TradingPair[]> {
  const body = await request<AdminPairQueryResponse>('/api/v1/admin/pairs', { signal });
  if (!body.success) {
    throw new ApiError(body.reason ?? 'QUERY_FAILED', 200, body);
  }
  return body.pairs ?? [];
}

/** 后台：新增交易对，返回写入后的完整配置。 */
export async function createAdminPair(
  input: AdminPairCreateInput,
  signal?: AbortSignal,
): Promise<TradingPair> {
  const body = await request<AdminPairWriteResponse>('/api/v1/admin/pairs', {
    method: 'POST',
    body: JSON.stringify(input),
    signal,
  });
  if (!body.success || !body.pair) {
    throw new ApiError(body.reason ?? 'WRITE_FAILED', 200, body);
  }
  return body.pair;
}

/** 后台：修改交易对配置，返回写入后的完整配置。 */
export async function updateAdminPair(
  id: number,
  input: AdminPairUpdateInput,
  signal?: AbortSignal,
): Promise<TradingPair> {
  const body = await request<AdminPairWriteResponse>(
    `/api/v1/admin/pairs/${encodeURIComponent(String(id))}`,
    {
      method: 'PUT',
      body: JSON.stringify(input),
      signal,
    },
  );
  if (!body.success || !body.pair) {
    throw new ApiError(body.reason ?? 'WRITE_FAILED', 200, body);
  }
  return body.pair;
}

/** 后台：删除已下线的交易对。 */
export async function deleteAdminPair(
  id: number,
  signal?: AbortSignal,
): Promise<void> {
  const body = await request<AdminPairWriteResponse>(
    `/api/v1/admin/pairs/${encodeURIComponent(String(id))}`,
    { method: 'DELETE', signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'WRITE_FAILED', 200, body);
  }
}

/** 一条备份快照记录（MySQL snapshot_backup）。 */
export interface SnapshotBackup {
  id: number;
  formatVersion: number;
  instanceId: string;
  filePath: string;
  fileSizeBytes: number;
  checksum: string;
  /** 快照切点时间，ISO-8601 UTC。 */
  snapshotCreatedAt: string;
  accountSeq: number;
  orderSeq: number;
  accountCount: number;
  orderCount: number;
  bookCount: number;
  offsetCount: number;
  durationMs: number;
  /** 记录时间，ISO-8601 UTC。 */
  createdAt: string;
}

/** 快照恢复 offset：一条输入 topic 的一个分区。 */
export interface SnapshotBackupOffset {
  topic: string;
  group: string;
  partition: number;
  nextOffset: number;
}

export interface SnapshotBackupDetail {
  backup: SnapshotBackup;
  offsets: SnapshotBackupOffset[];
}

interface AdminSnapshotQueryResponse {
  success: boolean;
  reason: string | null;
  backups: SnapshotBackup[];
}

interface AdminSnapshotDetailResponse {
  success: boolean;
  reason: string | null;
  backup: SnapshotBackup | null;
  offsets: SnapshotBackupOffset[];
}

/** POST /api/v1/admin/snapshots 的成功响应。 */
export interface CreateSnapshotResponse {
  success: boolean;
  backupId: number | null;
  path: string | null;
  fileSizeBytes: number | null;
  createdAt: string | null;
  accountSeq: number | null;
  orderSeq: number | null;
  accountCount: number | null;
  orderCount: number | null;
  bookCount: number | null;
  offsetCount: number | null;
  durationMillis: number | null;
  checksum: string | null;
  error: string | null;
}

/** 后台：查询最近快照记录，按 id 倒序。 */
export async function fetchSnapshots(
  limit = 50,
  signal?: AbortSignal,
): Promise<SnapshotBackup[]> {
  const params = new URLSearchParams({ limit: String(limit) });
  const body = await request<AdminSnapshotQueryResponse>(
    `/api/v1/admin/snapshots?${params.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'SNAPSHOT_LIST_REJECTED', 200, body);
  }
  return body.backups ?? [];
}

/** 后台：查询单次快照详情和逐分区恢复 offset。 */
export async function fetchSnapshotDetail(
  id: number,
  signal?: AbortSignal,
): Promise<SnapshotBackupDetail> {
  const body = await request<AdminSnapshotDetailResponse>(
    `/api/v1/admin/snapshots/${id}`,
    { signal },
  );
  if (!body.success || !body.backup) {
    throw new ApiError(body.reason ?? 'SNAPSHOT_DETAIL_REJECTED', 200, body);
  }
  return { backup: body.backup, offsets: body.offsets ?? [] };
}

/**
 * 后台：立即执行一次备份快照。
 *
 * <p>同步等待快照写完并登记 MySQL；快照期间入口消费会暂停，最长可能到后端
 * `drain-timeout-ms`，调用方需要足够的 HTTP 超时。
 */
export function createSnapshot(signal?: AbortSignal): Promise<CreateSnapshotResponse> {
  return request<CreateSnapshotResponse>('/api/v1/admin/snapshots', {
    method: 'POST',
    signal,
  });
}

/** 自动备份定时任务状态（GET /api/v1/admin/snapshots/schedule）。 */
export interface SnapshotSchedule {
  /** app.snapshot.schedule.enabled。 */
  enabled: boolean;
  /** 调度线程是否已启动。 */
  running: boolean;
  /** 当前是否正在执行自动备份。 */
  backupRunning: boolean;
  /** 两次自动备份的间隔（秒），默认 28800。 */
  intervalSeconds: number;
  /** 启动后首次自动备份的延迟（秒）。 */
  initialDelaySeconds: number;
  /** 已触发的自动备份次数（含成功 / 失败 / 跳过）。 */
  runCount: number;
  /** ISO-8601，UTC；未启用时为 null。 */
  nextRunAt: string | null;
  lastStartedAt: string | null;
  lastFinishedAt: string | null;
  lastOutcome: 'SUCCESS' | 'FAILED' | 'SKIPPED' | null;
  lastBackupId: number | null;
  lastDurationMillis: number | null;
  lastError: string | null;
}

interface AdminSnapshotScheduleResponse {
  success: boolean;
  reason: string | null;
  schedule: SnapshotSchedule | null;
}

/** 后台：查询自动备份定时任务的开关、下次执行时间和上一次结果。 */
export async function fetchSnapshotSchedule(
  signal?: AbortSignal,
): Promise<SnapshotSchedule> {
  const body = await request<AdminSnapshotScheduleResponse>(
    '/api/v1/admin/snapshots/schedule',
    { signal },
  );
  if (!body.success || !body.schedule) {
    throw new ApiError(body.reason ?? 'SNAPSHOT_SCHEDULE_REJECTED', 200, body);
  }
  return body.schedule;
}

/** 机器人当前使用的币安最新价（展示单位字符串）。 */
export interface BotQuote {
  symbol: string;
  price: string;
  /** ISO-8601，UTC。 */
  updatedAt: string;
}

/** 机器人模拟模块状态（GET /api/v1/bot/status）。 */
export interface BotStatus {
  success: boolean;
  reason: string | null;
  message: string | null;
  /** 模块配置开关（app.bot.enabled）。 */
  enabled: boolean;
  /** 自动交易是否正在运行。 */
  trading: boolean;
  userId: number;
  symbols: string[];
  orderIntervalMs: number;
  /** 币安 WebSocket 是否已连接。 */
  binanceConnected: boolean;
  /** 当前网络方式：手动代理 / 系统代理。 */
  proxy: string;
  quotes: BotQuote[];
  ordersPlaced: number;
  ordersRejected: number;
  /** ISO-8601，UTC。 */
  lastOrderAt: string | null;
  lastError: string | null;
  binanceError: string | null;
}

/** 机器人状态：行情与统计随每次轮询刷新。 */
export function fetchBotStatus(signal?: AbortSignal): Promise<BotStatus> {
  return request<BotStatus>('/api/v1/bot/status', { signal });
}

/**
 * 开启自动交易：后端先调用币安测试接口，不可达时返回 503 BINANCE_UNREACHABLE，
 * 需要配置可访问币安的网络（代理）。
 */
export function enableBotTrading(signal?: AbortSignal): Promise<BotStatus> {
  return request<BotStatus>('/api/v1/bot/enable', { method: 'POST', signal });
}

/** 关闭自动交易：停止下单并断开币安行情连接。 */
export function disableBotTrading(signal?: AbortSignal): Promise<BotStatus> {
  return request<BotStatus>('/api/v1/bot/disable', { method: 'POST', signal });
}
