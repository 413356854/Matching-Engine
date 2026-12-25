/**
 * Matching Flash 币币交易页 API 适配层。
 *
 * 浏览器端通过 Vite 代理访问本项目各服务（默认配置见 vite.config.ts）：
 * - admin  8081：交易对、当前委托（Order 实时查询）、交易页兼容接口（TCP 下单/撤单/模拟充值）
 * - account 9103：账户余额查询（GET /api/account/balances）
 * - history 9106：历史委托 / 历史成交 / 历史流水（QuestDB）
 * - marketdata 9107：K 线查询
 *
 * 约定：价格、数量、金额都是**最小单位整数**，展示前必须按对应的 scale 换算。
 * Matching Flash 账本口径下，计价币 rawScale = priceScale + quantityScale，
 * 因此 amount = price × quantity 原值即为计价币最小单位（见 TradeCompatService）。
 */

export type OrderSide = 'BUY' | 'SELL';
export type OrderType = 'LIMIT' | 'MARKET';
/** Matching Flash OrderStatus（与 com.exchange.common.market.OrderStatus 对齐）。 */
export type OrderStatus =
  | 'FREEZE_PENDING'
  | 'NEW'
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
  /** 最小下单金额，计价币最小单位（本项目无该配置，恒为 0）。 */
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
  /** 账本原始精度：1 币种 = 10^rawScale 最小单位。 */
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

export interface Kline {
  symbol: string;
  interval: string;
  /** ISO-8601，UTC。 */
  bucketStart: string;
  /** 周期起点的 epoch 微秒（后端实时推送也会携带）。 */
  bucketStartMicros?: number;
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

/** 订单簿中的一个价格档位（同价挂单聚合）。 */
export interface DepthLevel {
  price: number;
  quantity: number;
  orderCount: number;
}

/** 撮合引擎内存订单簿的只读快照（当前由实时当前委托聚合得到）。 */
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

/** Matching Flash Account 的资金流水变动类型。 */
export type FundsOp = 'DEPOSIT' | 'FREEZE' | 'RELEASE' | 'SETTLE';

/** 一条资金流水（QuestDB mf_funds_flow 映射后的展示模型）。 */
export interface FundsFlow {
  eventId: number;
  requestId: string;
  userId: number;
  currency: string;
  logType: string;
  op: FundsOp;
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
  /** 成交时间的 epoch 微秒（后端接口附带）。 */
  executedAtMicros?: number;
}

export interface PlaceOrderRequest {
  requestId: string;
  userId: number;
  symbol: string;
  side: OrderSide;
  type: OrderType;
  /** 限价单必填（> 0）。 */
  price: number;
  quantity: number;
  /** 市价买入的计价币预算（最小单位）；限价单与卖单不填。 */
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

/**
 * 一条历史委托（QuestDB order_history）——只包含终态。
 * 价格、数量为对应精度的最小单位整数。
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

/** 用户成交记录中的角色：主动成交 / 被动成交。 */
export type UserTradeRole = 'TAKER' | 'MAKER';

/**
 * 一条用户成交记录：当前用户自己的一侧（taker / maker）。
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

const AUTH_TOKEN_KEY = 'mf.token';
const AUTH_USERNAME_KEY = 'mf.username';
const AUTH_USER_ID_KEY = 'mf.authUserId';

/** 登录响应（POST /api/auth/login）：JWT 与当前用户信息。 */
export interface AuthLoginResponse {
  token: string;
  tokenType: string;
  /** token 有效期（秒）。 */
  expiresIn: number;
  userId: number;
  username: string;
  displayName: string | null;
}

function readStorage(key: string): string {
  try {
    return window.localStorage.getItem(key) ?? '';
  } catch {
    return '';
  }
}

function writeStorage(key: string, value: string): void {
  try {
    if (value) {
      window.localStorage.setItem(key, value);
    } else {
      window.localStorage.removeItem(key);
    }
  } catch {
    // localStorage 不可用时按未登录处理。
  }
}

/** 当前 JWT（保存在 localStorage，请求时放在 Authorization: Bearer 头）。 */
export function getAuthToken(): string {
  return readStorage(AUTH_TOKEN_KEY);
}

/** 当前登录用户名；未登录为空字符串。 */
export function getAuthUsername(): string {
  return readStorage(AUTH_USERNAME_KEY);
}

/** 登录成功后持久化 JWT 与用户信息。 */
export function saveAuthSession(result: AuthLoginResponse): void {
  writeStorage(AUTH_TOKEN_KEY, result.token);
  writeStorage(AUTH_USERNAME_KEY, result.username);
  writeStorage(AUTH_USER_ID_KEY, String(result.userId));
}

/** 退出登录 / token 失效：清除本地登录态。 */
export function clearAuthSession(): void {
  writeStorage(AUTH_TOKEN_KEY, '');
  writeStorage(AUTH_USERNAME_KEY, '');
  writeStorage(AUTH_USER_ID_KEY, '');
}

/** 账号密码登录：POST /api/auth/login 签发 JWT。 */
export function login(
  username: string,
  password: string,
  signal?: AbortSignal,
): Promise<AuthLoginResponse> {
  return request<AuthLoginResponse>('/api/auth/login', {
    method: 'POST',
    body: JSON.stringify({ username, password }),
    signal,
  });
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getAuthToken();
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...init,
      headers: {
        Accept: 'application/json',
        ...(init.body ? { 'Content-Type': 'application/json' } : {}),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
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
    if (response.status === 401 && path !== '/api/auth/login') {
      clearAuthSession();
      window.dispatchEvent(new CustomEvent('mf:unauthorized'));
    }
    const reason = extractReason(body) ?? `HTTP_${response.status}`;
    throw new ApiError(reason, response.status, body);
  }

  return body as T;
}

function extractReason(body: unknown): string | null {
  if (body && typeof body === 'object') {
    const source = body as { reason?: unknown; error?: unknown; message?: unknown };
    if (typeof source.reason === 'string' && source.reason.length > 0) {
      return source.reason;
    }
    if (typeof source.message === 'string' && source.message.length > 0) {
      return source.message;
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

/** 历史接口的微秒时间戳 → ISO-8601 UTC 字符串。 */
function microsToIso(micros: number): string {
  if (!Number.isFinite(micros) || micros <= 0) {
    return '';
  }
  return new Date(Math.trunc(micros / 1000)).toISOString();
}

/** 交易对比较键：忽略大小写与 - / _ 分隔符（BTC-USDT === BTCUSDT）。 */
export function compactSymbol(symbol: string): string {
  return symbol.toUpperCase().replace(/[-_/\s]/g, '');
}

interface AdminSymbolView {
  id: number;
  symbol: string;
  baseAsset: string;
  quoteAsset: string;
  priceScale: number;
  qtyScale: number;
  tickSize: number;
  lotSize: number;
  status: number;
}

interface PageResponse<T> {
  items: T[];
  page: number;
  size: number;
  total: number;
}

/** GET /api/admin/symbols 分页查询 → 交易对列表。 */
export async function fetchPairs(signal?: AbortSignal): Promise<TradingPair[]> {
  const body = await request<PageResponse<AdminSymbolView>>(
    '/api/admin/symbols?page=0&size=200',
    { signal },
  );
  const items = Array.isArray(body?.items) ? body.items : [];
  return items.map((item) => ({
    id: item.id,
    symbol: item.symbol,
    baseCurrency: item.baseAsset,
    quoteCurrency: item.quoteAsset,
    priceScale: item.priceScale,
    quantityScale: item.qtyScale,
    // Matching Flash 当前 Order 仅校验 price/quantity > 0；最小下单量按 lotSize 展示校验。
    minOrderQuantity: item.lotSize > 0 ? item.lotSize : 1,
    minOrderAmount: 0,
    makerFeeBps: 0,
    takerFeeBps: 0,
    status: item.status,
    sortOrder: item.id,
  }));
}

const CURRENCY_NAMES: Record<string, string> = {
  BTC: '比特币',
  ETH: '以太坊',
  USDT: '泰达币',
  USDC: 'USD Coin',
};

/**
 * 由交易对精度推导币种精度（Matching Flash 无独立币种表）：
 * 基础币 rawScale = quantityScale；计价币 rawScale = priceScale + quantityScale
 * （Order 以 price × quantity 原值冻结/结算）。
 */
export async function fetchCurrencies(signal?: AbortSignal): Promise<Currency[]> {
  const pairs = await fetchPairs(signal);
  const scales = new Map<string, number>();
  const merge = (code: string, scale: number) => {
    const current = scales.get(code);
    scales.set(code, current === undefined ? scale : Math.max(current, scale));
  };
  for (const pair of pairs) {
    merge(pair.baseCurrency, pair.quantityScale);
    merge(pair.quoteCurrency, pair.priceScale + pair.quantityScale);
  }
  if (scales.size === 0) {
    merge('BTC', 8);
    merge('ETH', 8);
    merge('USDT', 10);
  }
  return [...scales.entries()].map(([code, rawScale], index) => ({
    id: index + 1,
    code,
    name: CURRENCY_NAMES[code] ?? code,
    scale: rawScale,
    rawScale,
    status: 1,
    sortOrder: index + 1,
  }));
}

interface AccountBalancesResponse {
  success: boolean;
  reason: string | null;
  userId: number;
  balances: AccountBalance[];
}

export async function fetchBalances(
  userId: number,
  signal?: AbortSignal,
): Promise<AccountBalance[]> {
  const query = new URLSearchParams({ userId: String(userId) });
  const body = await request<AccountBalancesResponse>(
    `/api/account/balances?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'BALANCES_REJECTED', 200, body);
  }
  return body.balances ?? [];
}

interface KlineQueryResponse {
  success: boolean;
  reason: string | null;
  symbol: string;
  interval: string | null;
  klines: Kline[];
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
    `/api/marketdata/klines?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'KLINES_REJECTED', 200, body);
  }
  // marketdata 以 history.symbols 命名（如 BTCUSDT）回显 symbol，这里统一回交易对展示名。
  return (body.klines ?? []).map((kline) => ({ ...kline, symbol }));
}

/** 查询各周期当前正在聚合的最新 K 线（marketdata 内存，不查 QuestDB）。 */
export async function fetchLatestKlines(
  symbol: string,
  signal?: AbortSignal,
): Promise<Kline[]> {
  const query = new URLSearchParams({ symbol });
  const body = await request<KlineQueryResponse>(
    `/api/marketdata/klines/latest?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'KLINES_REJECTED', 200, body);
  }
  return (body.klines ?? []).map((kline) => ({ ...kline, symbol }));
}

interface LiveOrderView {
  orderId: number;
  userId: number;
  symbolId: number;
  symbol: string;
  /** 0=BUY 1=SELL */
  side: number;
  price: number;
  quantity: number;
  filledQuantity: number;
  remainingQuantity: number;
  status: string;
  createdAtMicros: number;
}

interface LiveOrderPage extends PageResponse<LiveOrderView> {
}

/**
 * 订单簿 REST 兼容实现（调试/降级用）：由 Order 实时当前委托索引聚合价格档位。
 * 交易页正式盘口走 exchange-websocket 的 `/ws/orderbook` 推送（见 hooks/useOrderBookSocket.ts）。
 */
export async function fetchOrderBook(
  symbol: string,
  depth = 20,
  signal?: AbortSignal,
): Promise<OrderBookDepth> {
  const query = new URLSearchParams({
    symbol,
    status: 'ACTIVE',
    page: '0',
    size: '200',
  });
  const body = await request<LiveOrderPage>(
    `/api/admin/orders/live?${query.toString()}`,
    { signal },
  );
  const items = Array.isArray(body?.items) ? body.items : [];
  const bids = new Map<number, DepthLevel>();
  const asks = new Map<number, DepthLevel>();
  for (const order of items) {
    if (order.remainingQuantity <= 0) {
      continue;
    }
    const book = order.side === 0 ? bids : asks;
    const existing = book.get(order.price);
    if (existing) {
      existing.quantity += order.remainingQuantity;
      existing.orderCount += 1;
    } else {
      book.set(order.price, {
        price: order.price,
        quantity: order.remainingQuantity,
        orderCount: 1,
      });
    }
  }
  const safeDepth = Math.max(1, Math.min(200, Math.trunc(depth)));
  const bidLevels = [...bids.values()]
    .sort((left, right) => right.price - left.price)
    .slice(0, safeDepth);
  const askLevels = [...asks.values()]
    .sort((left, right) => left.price - right.price)
    .slice(0, safeDepth);
  return {
    symbol,
    depth: safeDepth,
    bids: bidLevels,
    asks: askLevels,
    bestBid: bidLevels[0]?.price ?? null,
    bestAsk: askLevels[0]?.price ?? null,
    timestamp: new Date().toISOString(),
  };
}

interface HistoryTradeItem {
  tradeId: number;
  symbol: string;
  takerSide: string;
  price: number;
  quantity: number;
  amount: number;
  takerOrderId: number;
  makerOrderId: number;
  executedAtMicros: number;
  role: string | null;
  userSide: string | null;
  userOrderId: number | null;
}

interface HistoryTradePage extends PageResponse<HistoryTradeItem> {
}

interface TradeQueryResponse {
  success: boolean;
  reason: string | null;
  symbol: string;
  trades: Trade[];
}

function toOrderSide(value: string | null | undefined): OrderSide | null {
  return value === 'BUY' || value === 'SELL' ? value : null;
}

/**
 * 查询行情服务内存缓存中的最新成交（最新在前，最多 50 笔）。
 * 交易页成交面板优先使用 WebSocket 推送的同一份数据，此函数用于 REST 降级/按需刷新。
 */
export async function fetchTrades(
  symbol: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<Trade[]> {
  const size = Math.max(1, Math.min(50, Math.trunc(limit)));
  const query = new URLSearchParams({
    symbol,
    limit: String(size),
  });
  const body = await request<TradeQueryResponse>(
    `/api/marketdata/trades?${query.toString()}`,
    { signal },
  );
  if (!body.success) {
    throw new ApiError(body.reason ?? 'TRADES_REJECTED', 200, body);
  }
  return (body.trades ?? []).map((trade) => ({
    tradeId: trade.tradeId,
    symbol,
    price: trade.price,
    quantity: trade.quantity,
    amount: trade.amount,
    takerSide: toOrderSide(trade.takerSide),
    executedAt: trade.executedAt || microsToIso(trade.executedAtMicros ?? 0),
    executedAtMicros: trade.executedAtMicros,
  }));
}

/**
 * 下单：走本项目 TCP Gateway 兼容桥（admin POST /api/trade/orders → Gateway 9090 SBE 帧）。
 * 返回 success=true 只表示 Gateway 已受理入队，冻结/撮合结果由当前委托与历史委托异步体现。
 */
export function placeOrder(
  order: PlaceOrderRequest,
  signal?: AbortSignal,
): Promise<PlaceOrderResponse> {
  return request<PlaceOrderResponse>('/api/trade/orders', {
    method: 'POST',
    body: JSON.stringify(order),
    signal,
  });
}

/** 撤单：同样经 admin 兼容桥转 TCP Gateway。 */
export function cancelOrder(
  cancel: CancelOrderRequest,
  signal?: AbortSignal,
): Promise<CancelOrderResponse> {
  return request<CancelOrderResponse>('/api/trade/orders/cancel', {
    method: 'POST',
    body: JSON.stringify(cancel),
    signal,
  });
}

/** 查询用户当前未完成委托（Order 服务实时索引，经 admin /api/admin/orders/live）。 */
export async function fetchOpenOrders(
  userId: number,
  limit = 100,
  signal?: AbortSignal,
): Promise<OrderView[]> {
  const size = Math.max(1, Math.min(200, Math.trunc(limit)));
  const query = new URLSearchParams({
    userId: String(userId),
    status: 'ACTIVE',
    page: '0',
    size: String(size),
  });
  const body = await request<LiveOrderPage>(
    `/api/admin/orders/live?${query.toString()}`,
    { signal },
  );
  return (body.items ?? []).map((item) => ({
    orderId: item.orderId,
    userId: item.userId,
    symbol: item.symbol,
    side: item.side === 0 ? 'BUY' : 'SELL',
    type: 'LIMIT',
    price: item.price,
    quantity: item.quantity,
    filledQuantity: item.filledQuantity,
    frozenCurrency: '',
    frozenAmount: 0,
    status: item.status as OrderStatus,
    seq: 0,
    createdAt: microsToIso(item.createdAtMicros),
  }));
}

interface HistoryOrderItem {
  orderId: number;
  userId: number;
  symbol: string;
  side: string;
  status: string;
  price: number;
  quantity: number;
  filledQuantity: number;
  remainingQuantity: number;
  createdAtMicros: number;
  updatedAtMicros: number;
}

interface HistoryOrderPage extends PageResponse<HistoryOrderItem> {
}

/**
 * 查询当前用户历史委托（QuestDB order_history）：终态 FILLED / CANCELED / REJECTED，
 * 按终态时间倒序。
 */
export async function fetchOrderHistory(
  userId: number,
  symbol?: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<OrderHistory[]> {
  const size = Math.max(1, Math.min(200, Math.trunc(limit)));
  const params = new URLSearchParams({
    userId: String(userId),
    page: '0',
    size: String(size),
  });
  if (symbol) {
    params.set('symbol', symbol);
  }
  const body = await request<HistoryOrderPage>(
    `/api/history/orders/user?${params.toString()}`,
    { signal },
  );
  return (body.items ?? []).map((item) => ({
    orderId: item.orderId,
    requestId: '',
    userId: item.userId,
    symbol: item.symbol,
    side: item.side === 'SELL' ? 'SELL' : 'BUY',
    type: 'LIMIT',
    status: item.status as OrderStatus,
    price: item.price,
    quantity: item.quantity,
    filledQuantity: item.filledQuantity,
    frozenCurrency: '',
    frozenAmount: 0,
    priceScale: 0,
    baseRawScale: 0,
    quoteRawScale: 0,
    seq: 0,
    createdAt: microsToIso(item.createdAtMicros),
    finalAt: microsToIso(item.updatedAtMicros),
  }));
}

/**
 * 查询当前用户的历史成交（QuestDB mf_trade 按订单历史归属），按成交时间倒序。
 * 每个撮合对只返回当前用户自己的一侧（TAKER 或 MAKER）。
 */
export async function fetchUserTrades(
  userId: number,
  symbol?: string,
  limit = 50,
  signal?: AbortSignal,
): Promise<UserTrade[]> {
  const size = Math.max(1, Math.min(200, Math.trunc(limit)));
  const params = new URLSearchParams({
    userId: String(userId),
    page: '0',
    size: String(size),
  });
  if (symbol) {
    params.set('symbol', symbol);
  }
  const body = await request<HistoryTradePage>(
    `/api/history/trades/user?${params.toString()}`,
    { signal },
  );
  return (body.items ?? []).map((item) => {
    const role: UserTradeRole = item.role === 'MAKER' ? 'MAKER' : 'TAKER';
    const orderId = item.userOrderId
      ?? (role === 'TAKER' ? item.takerOrderId : item.makerOrderId);
    const counterOrderId = role === 'TAKER' ? item.makerOrderId : item.takerOrderId;
    return {
      tradeId: item.tradeId,
      symbol: item.symbol,
      userId,
      orderId,
      role,
      counterOrderId,
      side: toOrderSide(item.userSide),
      price: item.price,
      quantity: item.quantity,
      amount: item.amount,
      executedAt: microsToIso(item.executedAtMicros),
    };
  });
}

interface HistoryFundsFlowItem {
  eventId: number;
  userId: number;
  account: string;
  op: string;
  orderId: number;
  tradeId: number;
  amount: number;
  availableAfter: number;
  frozenAfter: number;
  occurredAtMicros: number;
}

interface HistoryFundsFlowPage extends PageResponse<HistoryFundsFlowItem> {
}

const FUNDS_OP_LABELS: Record<string, string> = {
  DEPOSIT: '充值入账',
  FREEZE: '下单冻结',
  RELEASE: '撤单解冻',
  SETTLE: '成交结算',
};

/** 查询当前用户的历史资金流水（QuestDB mf_funds_flow），按发生时间倒序。 */
export async function fetchUserFundsFlows(
  userId: number,
  limit = 50,
  signal?: AbortSignal,
): Promise<FundsFlow[]> {
  const size = Math.max(1, Math.min(200, Math.trunc(limit)));
  const params = new URLSearchParams({
    userId: String(userId),
    page: '0',
    size: String(size),
  });
  const body = await request<HistoryFundsFlowPage>(
    `/api/history/funds-flow/user?${params.toString()}`,
    { signal },
  );
  // 后端已按 occurred_at desc, event_id desc 排序；前端再显式倒序一次，
  // 保证同毫秒多条流水也严格按「新 → 旧」展示。
  const sortedItems = [...(body.items ?? [])].sort(
    (left, right) =>
      right.occurredAtMicros - left.occurredAtMicros
      || right.eventId - left.eventId,
  );
  return sortedItems.map((item) => {
    const op = (item.op === 'DEPOSIT' || item.op === 'FREEZE'
      || item.op === 'RELEASE' || item.op === 'SETTLE')
      ? item.op
      : 'SETTLE';
    return {
      eventId: item.eventId,
      requestId: item.orderId > 0
        ? `order:${item.orderId}`
        : item.tradeId > 0
          ? `trade:${item.tradeId}`
          : '',
      userId: item.userId,
      currency: item.account,
      logType: op,
      op,
      logDesc: FUNDS_OP_LABELS[op] ?? op,
      amount: item.amount,
      availableBefore: item.availableAfter,
      availableAfter: item.availableAfter,
      frozenBefore: item.frozenAfter,
      frozenAfter: item.frozenAfter,
      seq: 0,
      occurredAt: microsToIso(item.occurredAtMicros),
    };
  });
}

/**
 * 模拟登录 / 充值：amount 是展示金额（币种单位，整数），
 * 后端按本项目账本口径（基础币 quantityScale / 计价币 priceScale+quantityScale）换算成最小单位。
 */
export function rechargeAccount(
  userId: number,
  currency: string,
  amount: number,
  signal?: AbortSignal,
): Promise<RechargeResponse> {
  return request<RechargeResponse>('/api/trade/recharges', {
    method: 'POST',
    body: JSON.stringify({ userId, currency, amount }),
    signal,
  });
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
 * 开启自动交易：把当前登录 JWT 作为请求体参数传给 Admin，后端校验 Token 身份并据此
 * 授权机器人以该用户下单；先调用币安测试接口，不可达时返回 503 BINANCE_UNREACHABLE。
 * 下单经 Admin → Gateway TCP（9090，SBE 帧）。
 */
export function enableBotTrading(
  token: string,
  signal?: AbortSignal,
): Promise<BotStatus> {
  return request<BotStatus>('/api/v1/bot/enable', {
    method: 'POST',
    body: JSON.stringify({ token }),
    signal,
  });
}

/** 关闭自动交易：停止下单并断开币安行情连接。 */
export function disableBotTrading(signal?: AbortSignal): Promise<BotStatus> {
  return request<BotStatus>('/api/v1/bot/disable', { method: 'POST', signal });
}
