'use strict';

/**
 * Matching Flash 管理后台「撮合成交」页面。
 *
 * 对接 Admin REST 接口（由 history 服务查询 QuestDB mf_trade 表）：
 *   GET /api/admin/history/trades?userId=&tradeId=&orderId=&symbol=&from=&to=&page=&size=
 *
 * 只把接口返回值渲染为文本节点，避免把交易对等字段当作 HTML。
 */
const API_URL = '/api/admin/history/trades';
const REQUEST_TIMEOUT_MS = 10000;

const state = {
  items: [],
  page: 0,
  size: 20,
  total: 0,
  loading: false,
  error: '',
  notice: '',
  controller: null,
  filters: emptyFilters(),
};

const dom = {
  apiStatusDot: document.getElementById('apiStatusDot'),
  apiStatusText: document.getElementById('apiStatusText'),
  refreshButton: document.getElementById('refreshButton'),
  errorBanner: document.getElementById('errorBanner'),
  noticeBanner: document.getElementById('noticeBanner'),
  tradeSub: document.getElementById('tradeSub'),
  filterForm: document.getElementById('filterForm'),
  userIdInput: document.getElementById('userIdInput'),
  tradeIdInput: document.getElementById('tradeIdInput'),
  orderIdInput: document.getElementById('orderIdInput'),
  symbolInput: document.getElementById('symbolInput'),
  fromInput: document.getElementById('fromInput'),
  toInput: document.getElementById('toInput'),
  clearFilterButton: document.getElementById('clearFilterButton'),
  pageSizeSelect: document.getElementById('pageSizeSelect'),
  tradeTable: document.getElementById('tradeTable'),
  tradeBody: document.getElementById('tradeBody'),
  emptyState: document.getElementById('emptyState'),
  pagerSummary: document.getElementById('pagerSummary'),
  pageIndicator: document.getElementById('pageIndicator'),
  prevPageButton: document.getElementById('prevPageButton'),
  nextPageButton: document.getElementById('nextPageButton'),
};

function emptyFilters() {
  return {
    userId: '',
    tradeId: '',
    orderId: '',
    symbol: '',
    from: '',
    to: '',
  };
}

/* ------------------------------------------------------------------ */
/* 登录态（JWT，由 /admin/auth.js 提供）与请求                          */
/* ------------------------------------------------------------------ */

function authHeaders() {
  if (window.MFAdminAuth) {
    return window.MFAdminAuth.authorizedHeaders();
  }
  return { Accept: 'application/json' };
}

/** 16 位及以上整数先转为字符串再解析，避免超出 Number 安全整数范围时丢失精度（如账户余额）。 */
function parseResponseJson(text) {
  if (!text) {
    return null;
  }
  try {
    const safeText = text.replace(/(:\s*)(-?\d{16,})(?=\s*[,}\]])/g, '$1"$2"');
    return JSON.parse(safeText);
  } catch (error) {
    return null;
  }
}

async function requestJson(url) {
  const controller = new AbortController();
  state.controller = controller;
  const timeout = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  try {
    const response = await fetch(url, {
      method: 'GET',
      headers: authHeaders(),
      cache: 'no-store',
      signal: controller.signal,
    });
    const text = await response.text();
    const payload = parseResponseJson(text);
    if (!response.ok) {
      if (response.status === 401) {
        if (window.MFAdminAuth) {
          window.MFAdminAuth.handleUnauthorized();
        }
        throw new Error('未授权（401）：请点击右上角「登录」使用账号密码登录');
      }
      const message = payload && (payload.message || payload.reason)
        ? String(payload.message || payload.reason)
        : `HTTP ${response.status}${response.statusText ? ' ' + response.statusText : ''}`;
      throw new Error(message);
    }
    return payload;
  } catch (error) {
    if (error && error.name === 'AbortError') {
      throw new Error(`请求超时（${REQUEST_TIMEOUT_MS / 1000} 秒）`);
    }
    throw error;
  } finally {
    clearTimeout(timeout);
    state.controller = null;
  }
}

/* ------------------------------------------------------------------ */
/* 格式化                                                              */
/* ------------------------------------------------------------------ */

function formatInteger(raw) {
  if (raw === null || raw === undefined || raw === '') {
    return '—';
  }
  const text = String(raw).trim();
  if (!/^-?\d+$/.test(text)) {
    return text || '—';
  }
  const negative = text.startsWith('-');
  const digits = negative ? text.slice(1) : text;
  return `${negative ? '-' : ''}${digits.replace(/\B(?=(\d{3})+(?!\d))/g, ',')}`;
}

function formatMicros(raw) {
  const text = raw === null || raw === undefined ? '' : String(raw).trim();
  if (!/^-?\d+$/.test(text)) {
    return text || '—';
  }
  try {
    const millis = Number(BigInt(text) / 1000n);
    const date = new Date(millis);
    if (Number.isNaN(date.getTime())) {
      return text;
    }
    const pad = (value, width = 2) => String(value).padStart(width, '0');
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} `
      + `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.`
      + pad(date.getMilliseconds(), 3);
  } catch (error) {
    return text;
  }
}

function timeCell(raw) {
  const cell = document.createElement('td');
  const span = document.createElement('span');
  span.className = 'number';
  span.textContent = formatMicros(raw);
  span.title = `epoch 微秒：${raw}（本地时间显示）`;
  cell.append(span);
  return cell;
}

function numberCell(raw) {
  const cell = document.createElement('td');
  cell.className = 'align-right';
  const span = document.createElement('span');
  span.className = 'number';
  span.textContent = formatInteger(raw);
  cell.append(span);
  return cell;
}

function idCell(raw) {
  const cell = document.createElement('td');
  if (raw === null || raw === undefined || raw === '') {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    cell.append(muted);
  } else {
    const span = document.createElement('span');
    span.className = 'number';
    span.textContent = String(raw);
    cell.append(span);
  }
  return cell;
}

function textCell(raw) {
  const cell = document.createElement('td');
  if (raw === null || raw === undefined || raw === '') {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    cell.append(muted);
  } else {
    cell.textContent = String(raw);
  }
  return cell;
}

function sideCell(raw) {
  const cell = document.createElement('td');
  const token = raw === null || raw === undefined ? '' : String(raw).toUpperCase();
  const pill = document.createElement('span');
  if (token === 'BUY') {
    pill.className = 'side-pill buy';
    pill.textContent = '买入 BUY';
  } else if (token === 'SELL') {
    pill.className = 'side-pill sell';
    pill.textContent = '卖出 SELL';
  } else {
    pill.className = 'side-pill';
    pill.textContent = token || '—';
  }
  cell.append(pill);
  return cell;
}

function roleCell(raw) {
  const cell = document.createElement('td');
  const token = raw === null || raw === undefined ? '' : String(raw).toUpperCase();
  if (!token) {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    cell.append(muted);
  } else {
    const pill = document.createElement('span');
    pill.className = token === 'TAKER' ? 'status-pill info' : 'status-pill warn';
    pill.textContent = token === 'TAKER' ? 'TAKER · 吃单' : 'MAKER · 挂单';
    cell.append(pill);
  }
  return cell;
}

/* ------------------------------------------------------------------ */
/* 渲染                                                               */
/* ------------------------------------------------------------------ */

function totalPages() {
  return Math.max(1, Math.ceil(state.total / state.size));
}

function showBanner(element, message) {
  if (message) {
    element.textContent = message;
    element.hidden = false;
  } else {
    element.textContent = '';
    element.hidden = true;
  }
}

function renderStatus() {
  if (state.error) {
    dom.apiStatusDot.className = 'status-dot error';
    dom.apiStatusText.textContent = 'Admin API 读取失败';
    return;
  }
  dom.apiStatusDot.className = state.loading ? 'status-dot pending' : 'status-dot ok';
  dom.apiStatusText.textContent = state.loading ? 'Admin API 连接中…' : 'Admin API 已连接';
}

function activeFilterLabel() {
  const parts = [];
  if (state.filters.userId) parts.push(`userId=${state.filters.userId}`);
  if (state.filters.tradeId) parts.push(`tradeId=${state.filters.tradeId}`);
  if (state.filters.orderId) parts.push(`orderId=${state.filters.orderId}`);
  if (state.filters.symbol) parts.push(`symbol=${state.filters.symbol}`);
  if (state.filters.from) parts.push(`from=${state.filters.from}`);
  if (state.filters.to) parts.push(`to=${state.filters.to}`);
  return parts.length ? ` · ${parts.join(' · ')}` : '';
}

function renderRow(item) {
  const row = document.createElement('tr');
  row.append(
    idCell(item.tradeId),
    textCell(item.symbol),
    sideCell(item.takerSide),
    numberCell(item.price),
    numberCell(item.quantity),
    numberCell(item.amount),
    idCell(item.takerOrderId),
    idCell(item.makerOrderId),
    timeCell(item.executedAtMicros),
    roleCell(item.role),
    item.userSide ? sideCell(item.userSide) : textCell(''),
    idCell(item.userOrderId),
  );
  return row;
}

function render() {
  renderStatus();
  showBanner(dom.errorBanner, state.error);
  showBanner(dom.noticeBanner, state.notice);

  dom.tradeSub.textContent = state.loading
    ? '正在加载撮合成交…'
    : `共 ${state.total} 条 · 第 ${state.page + 1} / ${totalPages()} 页（每页 ${state.size} 条）`
      + activeFilterLabel();

  dom.tradeBody.replaceChildren();
  if (state.items.length === 0) {
    dom.tradeTable.hidden = true;
    dom.emptyState.hidden = false;
    dom.emptyState.textContent = state.loading ? '正在加载撮合成交…' : '暂无撮合成交记录。';
  } else {
    dom.tradeTable.hidden = false;
    dom.emptyState.hidden = true;
    const fragment = document.createDocumentFragment();
    for (const item of state.items) {
      fragment.append(renderRow(item));
    }
    dom.tradeBody.append(fragment);
  }

  dom.pagerSummary.textContent = `共 ${state.total} 条记录`;
  dom.pageIndicator.textContent = `第 ${state.page + 1} / ${totalPages()} 页`;
  dom.prevPageButton.disabled = state.loading || state.page <= 0;
  dom.nextPageButton.disabled = state.loading || state.page >= totalPages() - 1;
  dom.refreshButton.disabled = state.loading;
  dom.pageSizeSelect.disabled = state.loading;
}

/* ------------------------------------------------------------------ */
/* 数据加载                                                            */
/* ------------------------------------------------------------------ */

function normalizeItem(raw) {
  const item = raw && typeof raw === 'object' ? raw : {};
  const text = (value) => (value === null || value === undefined ? '' : String(value));
  return {
    tradeId: text(item.tradeId),
    symbol: text(item.symbol),
    takerSide: text(item.takerSide),
    price: text(item.price),
    quantity: text(item.quantity),
    amount: text(item.amount),
    takerOrderId: text(item.takerOrderId),
    makerOrderId: text(item.makerOrderId),
    executedAtMicros: text(item.executedAtMicros),
    role: text(item.role),
    userSide: text(item.userSide),
    userOrderId: text(item.userOrderId),
  };
}

function validateId(raw, label) {
  if (!raw) {
    return '';
  }
  if (!/^\d+$/.test(raw)) {
    throw new Error(`${label} 必须为数字`);
  }
  if (/^0+$/.test(raw)) {
    throw new Error(`${label} 必须大于 0`);
  }
  return raw;
}

function readFilters() {
  return {
    userId: validateId(dom.userIdInput.value.trim(), '用户 ID'),
    tradeId: validateId(dom.tradeIdInput.value.trim(), '成交 ID'),
    orderId: validateId(dom.orderIdInput.value.trim(), '委托 ID'),
    symbol: dom.symbolInput.value.trim(),
    from: dom.fromInput.value.trim(),
    to: dom.toInput.value.trim(),
  };
}

async function loadTrades() {
  if (state.loading) {
    return;
  }
  state.loading = true;
  state.error = '';
  render();
  try {
    const params = new URLSearchParams({
      page: String(state.page),
      size: String(state.size),
    });
    for (const [key, value] of Object.entries(state.filters)) {
      if (value) {
        params.set(key, value);
      }
    }
    const payload = await requestJson(`${API_URL}?${params.toString()}`);
    const raw = payload && typeof payload === 'object' ? payload : {};
    state.items = Array.isArray(raw.items) ? raw.items.map(normalizeItem) : [];
    state.total = Number.isFinite(Number(raw.total)) ? Number(raw.total) : state.items.length;
    state.page = Number.isFinite(Number(raw.page)) ? Number(raw.page) : state.page;
    state.size = Number.isFinite(Number(raw.size)) && Number(raw.size) > 0
      ? Number(raw.size)
      : state.size;
    if (state.page > totalPages() - 1) {
      state.page = totalPages() - 1;
    }
  } catch (error) {
    state.items = [];
    state.total = 0;
    state.error = `撮合成交读取失败：${error && error.message ? error.message : String(error)}`;
  } finally {
    state.loading = false;
    render();
  }
}

/* ------------------------------------------------------------------ */
/* 事件                                                               */
/* ------------------------------------------------------------------ */

dom.refreshButton.addEventListener('click', () => {
  state.notice = '';
  loadTrades();
});

dom.filterForm.addEventListener('submit', (event) => {
  event.preventDefault();
  try {
    state.filters = readFilters();
    state.page = 0;
    state.error = '';
    state.notice = '';
    loadTrades();
  } catch (error) {
    state.error = error && error.message ? error.message : String(error);
    render();
  }
});

dom.clearFilterButton.addEventListener('click', () => {
  dom.filterForm.reset();
  state.filters = emptyFilters();
  state.page = 0;
  state.error = '';
  state.notice = '';
  loadTrades();
});

dom.prevPageButton.addEventListener('click', () => {
  if (state.page <= 0) {
    return;
  }
  state.notice = '';
  state.page -= 1;
  loadTrades();
});

dom.nextPageButton.addEventListener('click', () => {
  if (state.page >= totalPages() - 1) {
    return;
  }
  state.notice = '';
  state.page += 1;
  loadTrades();
});

dom.pageSizeSelect.addEventListener('change', () => {
  const nextSize = Number(dom.pageSizeSelect.value);
  if (Number.isFinite(nextSize) && nextSize > 0) {
    state.notice = '';
    state.size = nextSize;
    state.page = 0;
    loadTrades();
  }
});

render();
loadTrades();
