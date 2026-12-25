'use strict';

/**
 * Matching Flash 管理后台「用户账户」页面。
 *
 * 对接 Admin REST 接口：
 *   GET  /api/admin/user-accounts/currencies  币种选项集（exchange_currency）
 *   GET  /api/admin/user-accounts?currencyId=&userId=&page=&size=
 *        查询 sys_user 用户列表，并为每个用户查询账户服务中该币种的实时余额
 *        （currencyId 必选，默认 USDT=1；userId 精准匹配）
 *   POST /api/admin/users/{userId}/deposit
 *        每条用户记录「充值」按钮：输入展示金额 → 换算最小单位 → 充值流水记录为系统充值
 *
 * 只把接口返回值渲染为文本节点，避免把用户名等字段当作 HTML。
 */
const API_URL = '/api/admin/user-accounts';
const CURRENCIES_URL = `${API_URL}/currencies`;
const USERS_API_URL = '/api/admin/users';
const REQUEST_TIMEOUT_MS = 10000;
const DEFAULT_CURRENCY_CODE = 'USDT';
const DEFAULT_CURRENCY_ID = 1;
const LONG_MAX = 9223372036854775807n;
const DEPOSIT_TYPE_SYSTEM_RECHARGE = 'SYSTEM_RECHARGE';
const DEPOSIT_TYPE_SYSTEM_RECHARGE_LABEL = '系统充值';

const state = {
  currencies: [],
  currencyId: null,
  items: [],
  userIdFilter: '',
  page: 0,
  size: 20,
  total: 0,
  balancesAvailable: true,
  balancesError: '',
  loading: false,
  error: '',
  notice: '',
  controller: null,
  rechargeTarget: null,
  rechargeSubmitting: false,
};

const dom = {
  apiStatusDot: document.getElementById('apiStatusDot'),
  apiStatusText: document.getElementById('apiStatusText'),
  refreshButton: document.getElementById('refreshButton'),
  errorBanner: document.getElementById('errorBanner'),
  noticeBanner: document.getElementById('noticeBanner'),
  accountSub: document.getElementById('accountSub'),
  filterForm: document.getElementById('filterForm'),
  currencySelect: document.getElementById('currencySelect'),
  userIdInput: document.getElementById('userIdInput'),
  searchButton: document.getElementById('searchButton'),
  clearFilterButton: document.getElementById('clearFilterButton'),
  pageSizeSelect: document.getElementById('pageSizeSelect'),
  accountTable: document.getElementById('accountTable'),
  accountBody: document.getElementById('accountBody'),
  emptyState: document.getElementById('emptyState'),
  pagerSummary: document.getElementById('pagerSummary'),
  pageIndicator: document.getElementById('pageIndicator'),
  prevPageButton: document.getElementById('prevPageButton'),
  nextPageButton: document.getElementById('nextPageButton'),
  rechargeDialog: document.getElementById('rechargeDialog'),
  rechargeForm: document.getElementById('rechargeForm'),
  rechargeTargetText: document.getElementById('rechargeTargetText'),
  rechargeAmountLabel: document.getElementById('rechargeAmountLabel'),
  rechargeAmountInput: document.getElementById('rechargeAmountInput'),
  rechargePreview: document.getElementById('rechargePreview'),
  rechargeError: document.getElementById('rechargeError'),
  cancelRechargeButton: document.getElementById('cancelRechargeButton'),
  submitRechargeButton: document.getElementById('submitRechargeButton'),
};

/* ------------------------------------------------------------------ */
/* 登录态（JWT，由 /admin/auth.js 提供）与请求                          */
/* ------------------------------------------------------------------ */

function authHeaders() {
  if (window.MFAdminAuth) {
    return window.MFAdminAuth.authorizedHeaders();
  }
  return { Accept: 'application/json' };
}

async function requestJson(url, options = {}) {
  const headers = authHeaders();
  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  const controller = new AbortController();
  state.controller = controller;
  const timeout = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  try {
    const response = await fetch(url, {
      method: options.method || 'GET',
      headers,
      body: options.body === undefined
        ? undefined
        : (typeof options.body === 'string' ? options.body : JSON.stringify(options.body)),
      cache: 'no-store',
      signal: controller.signal,
    });
    const text = await response.text();
    let payload = null;
    if (text) {
      try {
        payload = JSON.parse(text);
      } catch (error) {
        payload = null;
      }
    }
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
/* 余额格式化                                                          */
/* ------------------------------------------------------------------ */

function selectedCurrency() {
  return state.currencies.find((currency) => currency.id === state.currencyId) || null;
}

/** 最小单位整数 -> 按币种 rawScale 展示的十进制金额（BigInt 避免大数精度丢失）。 */
function formatUnits(raw, rawScale) {
  if (raw === null || raw === undefined) {
    return null;
  }
  const text = String(raw).trim();
  if (!/^-?\d+$/.test(text)) {
    return String(raw);
  }
  const value = BigInt(text);
  const negative = value < 0n;
  const abs = negative ? -value : value;
  const scale = Number.isInteger(rawScale) && rawScale > 0 ? rawScale : 0;
  const base = 10n ** BigInt(scale);
  const whole = abs / base;
  const fraction = abs % base;
  const wholeText = whole.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  const fractionText = scale > 0
    ? fraction.toString().padStart(scale, '0').replace(/0+$/, '')
    : '';
  return `${negative ? '-' : ''}${wholeText}${fractionText ? '.' + fractionText : ''}`;
}

function formatRaw(raw) {
  if (raw === null || raw === undefined) {
    return '—';
  }
  return String(raw).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

/**
 * 展示单位金额文本 → 币种最小单位 BigInt（支持最多 scale 位小数）。
 * 返回 { rawAmount, displayText } 或 { error }。
 */
function parseRechargeAmount(raw, scale, rawScale) {
  const text = String(raw == null ? '' : raw).trim().replace(/,/g, '');
  if (!text) {
    return { error: '请输入充值金额' };
  }
  const match = /^(\d+)(?:\.(\d+))?$/.exec(text);
  if (!match) {
    return { error: '充值金额格式无效（仅支持非负数字，最多一个小数点）' };
  }
  const wholePart = match[1];
  const fractionPart = match[2] || '';
  const displayScale = Number.isInteger(scale) && scale >= 0 ? scale : 0;
  const ledgerScale = Number.isInteger(rawScale) && rawScale >= 0 ? rawScale : 0;
  if (fractionPart.length > displayScale) {
    return { error: `充值金额最多 ${displayScale} 位小数` };
  }
  if (fractionPart.length > ledgerScale) {
    return { error: `充值金额最多 ${ledgerScale} 位小数` };
  }
  const whole = BigInt(wholePart);
  const fraction = fractionPart ? BigInt(fractionPart.padEnd(ledgerScale, '0')) : 0n;
  const rawAmount = whole * (10n ** BigInt(ledgerScale)) + fraction;
  if (rawAmount <= 0n) {
    return { error: '充值金额必须大于 0' };
  }
  if (rawAmount > LONG_MAX) {
    return { error: '充值金额超出可表示范围' };
  }
  const trimmedFraction = fractionPart.replace(/0+$/, '');
  return {
    rawAmount,
    displayText: `${wholePart}${trimmedFraction ? '.' + trimmedFraction : ''}`,
  };
}

function newRequestId() {
  if (window.crypto && typeof window.crypto.randomUUID === 'function') {
    return window.crypto.randomUUID();
  }
  return `system-recharge-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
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

function balanceCell(raw, rawScale, currency) {
  const cell = document.createElement('td');
  cell.className = 'align-right';
  const formatted = formatUnits(raw, rawScale);
  if (formatted === null) {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    cell.append(muted);
    return cell;
  }
  const value = document.createElement('span');
  value.className = 'number';
  value.textContent = formatted;
  value.title = `${currency ? currency.code + ' ' : ''}${formatRaw(raw)} 最小单位`
    + (currency ? `（rawScale=${currency.rawScale}）` : '');
  cell.append(value);
  return cell;
}

function renderRow(item) {
  const row = document.createElement('tr');
  const currency = selectedCurrency();

  const idCell = document.createElement('td');
  const idValue = document.createElement('span');
  idValue.className = 'number';
  idValue.textContent = String(item.userId);
  idCell.append(idValue);
  row.append(idCell);

  const nameCell = document.createElement('td');
  nameCell.textContent = item.username;
  row.append(nameCell);

  const displayCell = document.createElement('td');
  if (item.displayName) {
    displayCell.textContent = item.displayName;
  } else {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    displayCell.append(muted);
  }
  row.append(displayCell);

  const statusCell = document.createElement('td');
  const pill = document.createElement('span');
  pill.className = item.status === 1 ? 'status-pill active' : 'status-pill disabled';
  pill.textContent = item.status === 1 ? '正常' : '禁用';
  statusCell.append(pill);
  row.append(statusCell);

  const currencyCell = document.createElement('td');
  const code = document.createElement('span');
  code.className = 'service-tag';
  code.dataset.service = 'account';
  code.textContent = item.currencyCode || '';
  code.title = item.currencyName || '';
  currencyCell.append(code);
  row.append(currencyCell);

  const rawScale = currency ? currency.rawScale : 0;
  row.append(
    balanceCell(item.available, rawScale, currency),
    balanceCell(item.frozen, rawScale, currency),
    balanceCell(item.total, rawScale, currency),
  );

  const actionCell = document.createElement('td');
  actionCell.className = 'col-actions';
  const rechargeButton = document.createElement('button');
  rechargeButton.type = 'button';
  rechargeButton.className = 'btn primary small';
  rechargeButton.dataset.action = 'recharge';
  rechargeButton.dataset.userId = String(item.userId);
  rechargeButton.dataset.username = item.username;
  rechargeButton.textContent = '充值';
  rechargeButton.title = `为用户 ${item.username}（ID=${item.userId}）记录一笔系统充值`;
  actionCell.append(rechargeButton);
  row.append(actionCell);
  return row;
}

function emptyMessage() {
  if (state.loading) {
    return '正在加载用户账户…';
  }
  if (state.userIdFilter) {
    return `未找到用户 ID = ${state.userIdFilter} 的用户（精准匹配）。`;
  }
  return '暂无用户，请先在「用户管理」中创建用户。';
}

function render() {
  renderStatus();
  const bannerMessage = state.error
    || (!state.balancesAvailable && state.balancesError
      ? `账户服务余额暂不可用：${state.balancesError}（用户列表仍可查看）`
      : '');
  showBanner(dom.errorBanner, bannerMessage);
  showBanner(dom.noticeBanner, state.notice);

  const currency = selectedCurrency();
  const currencyLabel = currency ? `${currency.code}（${currency.name}）` : '—';
  const filterLabel = state.userIdFilter ? ` · userId = ${state.userIdFilter}` : '';
  dom.accountSub.textContent = state.loading
    ? '正在加载用户账户…'
    : `币种 ${currencyLabel}${filterLabel} · 共 ${state.total} 个用户 · 第 ${state.page + 1} / ${totalPages()} 页（每页 ${state.size} 条）`;

  dom.accountBody.replaceChildren();
  if (state.items.length === 0) {
    dom.accountTable.hidden = true;
    dom.emptyState.hidden = false;
    dom.emptyState.textContent = emptyMessage();
  } else {
    dom.accountTable.hidden = false;
    dom.emptyState.hidden = true;
    const fragment = document.createDocumentFragment();
    for (const item of state.items) {
      fragment.append(renderRow(item));
    }
    dom.accountBody.append(fragment);
  }

  dom.pagerSummary.textContent = state.userIdFilter
    ? `精准匹配 userId=${state.userIdFilter} · 共 ${state.total} 条记录`
    : `共 ${state.total} 条记录`;
  dom.pageIndicator.textContent = `第 ${state.page + 1} / ${totalPages()} 页`;
  dom.prevPageButton.disabled = state.loading || state.page <= 0;
  dom.nextPageButton.disabled = state.loading || state.page >= totalPages() - 1;
  dom.refreshButton.disabled = state.loading;
  dom.pageSizeSelect.disabled = state.loading;
  dom.currencySelect.disabled = state.loading || state.currencies.length === 0;
  dom.searchButton.disabled = state.loading || state.currencies.length === 0;
}

/* ------------------------------------------------------------------ */
/* 数据加载                                                            */
/* ------------------------------------------------------------------ */

function normalizeCurrency(raw) {
  const currency = raw && typeof raw === 'object' ? raw : {};
  return {
    id: Number(currency.id),
    code: currency.code == null ? '' : String(currency.code),
    name: currency.name == null ? '' : String(currency.name),
    scale: Number(currency.scale),
    rawScale: Number(currency.rawScale),
    status: Number(currency.status),
    sortOrder: Number(currency.sortOrder),
  };
}

function normalizeAccount(raw) {
  const item = raw && typeof raw === 'object' ? raw : {};
  const longOrNull = (value) => (value === null || value === undefined ? null : String(value));
  return {
    userId: Number(item.userId),
    username: item.username == null ? '' : String(item.username),
    displayName: item.displayName == null ? '' : String(item.displayName),
    status: Number(item.status),
    currencyId: Number(item.currencyId),
    currencyCode: item.currencyCode == null ? '' : String(item.currencyCode),
    currencyName: item.currencyName == null ? '' : String(item.currencyName),
    available: longOrNull(item.available),
    frozen: longOrNull(item.frozen),
    total: longOrNull(item.total),
  };
}

function fillCurrencySelect() {
  dom.currencySelect.replaceChildren();
  for (const currency of state.currencies) {
    const option = document.createElement('option');
    option.value = String(currency.id);
    option.textContent = `${currency.code} · ${currency.name}`;
    dom.currencySelect.append(option);
  }
  if (state.currencyId !== null) {
    dom.currencySelect.value = String(state.currencyId);
  }
}

async function loadCurrencies() {
  try {
    const payload = await requestJson(CURRENCIES_URL);
    const rawList = Array.isArray(payload) ? payload : [];
    state.currencies = rawList.map(normalizeCurrency).filter((currency) => currency.code);
    if (state.currencies.length === 0) {
      throw new Error('币种选项集为空（exchange_currency 未配置）');
    }
    const preferred = state.currencies.find(
      (currency) => currency.code.toUpperCase() === DEFAULT_CURRENCY_CODE,
    ) || state.currencies.find((currency) => currency.id === DEFAULT_CURRENCY_ID)
      || state.currencies[0];
    state.currencyId = preferred.id;
    state.error = '';
    fillCurrencySelect();
    await loadAccounts();
  } catch (error) {
    state.error = `币种选项读取失败：${error && error.message ? error.message : String(error)}`;
    dom.currencySelect.replaceChildren();
    const option = document.createElement('option');
    option.value = '';
    option.textContent = '币种加载失败';
    dom.currencySelect.append(option);
    render();
  }
}

async function loadAccounts() {
  if (state.loading) {
    return;
  }
  if (state.currencyId === null) {
    return;
  }
  state.loading = true;
  state.error = '';
  render();
  try {
    const params = new URLSearchParams({
      currencyId: String(state.currencyId),
      page: String(state.page),
      size: String(state.size),
    });
    if (state.userIdFilter) {
      params.set('userId', state.userIdFilter);
    }
    const payload = await requestJson(`${API_URL}?${params.toString()}`);
    const raw = payload && typeof payload === 'object' ? payload : {};
    state.items = Array.isArray(raw.items) ? raw.items.map(normalizeAccount) : [];
    state.total = Number.isFinite(Number(raw.total)) ? Number(raw.total) : state.items.length;
    state.page = Number.isFinite(Number(raw.page)) ? Number(raw.page) : state.page;
    state.size = Number.isFinite(Number(raw.size)) && Number(raw.size) > 0
      ? Number(raw.size)
      : state.size;
    state.balancesAvailable = raw.balancesAvailable !== false;
    state.balancesError = raw.balancesError == null ? '' : String(raw.balancesError);
    if (state.page > totalPages() - 1) {
      state.page = totalPages() - 1;
    }
  } catch (error) {
    state.items = [];
    state.total = 0;
    state.balancesAvailable = true;
    state.balancesError = '';
    state.error = `用户账户读取失败：${error && error.message ? error.message : String(error)}`;
  } finally {
    state.loading = false;
    render();
  }
}

/* ------------------------------------------------------------------ */
/* 弹窗                                                               */
/* ------------------------------------------------------------------ */

function openDialog(dialog) {
  if (typeof dialog.showModal === 'function') {
    dialog.showModal();
  } else {
    dialog.setAttribute('open', '');
  }
}

function closeDialog(dialog) {
  if (typeof dialog.close === 'function') {
    dialog.close();
  } else {
    dialog.removeAttribute('open');
  }
}

function showFormError(element, message) {
  if (message) {
    element.textContent = message;
    element.hidden = false;
  } else {
    element.textContent = '';
    element.hidden = true;
  }
}

function openRechargeDialog(target) {
  const currency = selectedCurrency();
  if (!currency) {
    state.error = '未选择币种，无法充值';
    render();
    return;
  }
  state.rechargeTarget = {
    userId: target.userId,
    username: target.username,
    currencyId: currency.id,
    currencyCode: currency.code,
    currencyName: currency.name,
    scale: Number.isInteger(currency.scale) ? currency.scale : 0,
    rawScale: Number.isInteger(currency.rawScale) ? currency.rawScale : 0,
  };
  dom.rechargeForm.reset();
  dom.rechargeAmountInput.value = '';
  showFormError(dom.rechargeError, '');
  dom.rechargeTargetText.textContent =
    `为用户 ${target.username || '—'}（ID: ${target.userId}）充值 ${currency.code} · ${currency.name}，`
    + `本次充值流水将记录为「${DEPOSIT_TYPE_SYSTEM_RECHARGE_LABEL}」。`;
  dom.rechargeAmountLabel.textContent =
    `充值金额（${currency.code}，最多 ${state.rechargeTarget.scale} 位小数）`;
  dom.rechargeAmountInput.placeholder = `请输入 ${currency.code} 金额，如 1000`;
  updateRechargePreview();
  openDialog(dom.rechargeDialog);
  dom.rechargeAmountInput.focus();
}

function updateRechargePreview() {
  const target = state.rechargeTarget;
  if (!target) {
    return;
  }
  const parsed = parseRechargeAmount(
    dom.rechargeAmountInput.value, target.scale, target.rawScale);
  if (parsed.error) {
    dom.rechargePreview.textContent = '入账金额：—';
    return;
  }
  dom.rechargePreview.textContent =
    `入账金额：${formatRaw(parsed.rawAmount.toString())} 最小单位`
    + `（${target.currencyCode} rawScale=${target.rawScale}）`;
}

/* ------------------------------------------------------------------ */
/* 事件                                                               */
/* ------------------------------------------------------------------ */

dom.refreshButton.addEventListener('click', () => {
  state.notice = '';
  loadAccounts();
});

dom.filterForm.addEventListener('submit', (event) => {
  event.preventDefault();
  const raw = dom.userIdInput.value.trim();
  if (raw && !/^\d+$/.test(raw)) {
    state.error = '用户 ID 必须为正整数（精准匹配）';
    render();
    return;
  }
  if (raw && Number(raw) <= 0) {
    state.error = '用户 ID 必须大于 0';
    render();
    return;
  }
  state.notice = '';
  state.userIdFilter = raw;
  state.page = 0;
  loadAccounts();
});

dom.clearFilterButton.addEventListener('click', () => {
  dom.userIdInput.value = '';
  state.notice = '';
  state.userIdFilter = '';
  state.page = 0;
  loadAccounts();
});

dom.currencySelect.addEventListener('change', () => {
  const next = Number(dom.currencySelect.value);
  if (!Number.isFinite(next)) {
    return;
  }
  state.notice = '';
  state.currencyId = next;
  state.page = 0;
  loadAccounts();
});

dom.prevPageButton.addEventListener('click', () => {
  if (state.page <= 0) {
    return;
  }
  state.notice = '';
  state.page -= 1;
  loadAccounts();
});

dom.nextPageButton.addEventListener('click', () => {
  if (state.page >= totalPages() - 1) {
    return;
  }
  state.notice = '';
  state.page += 1;
  loadAccounts();
});

dom.pageSizeSelect.addEventListener('change', () => {
  const nextSize = Number(dom.pageSizeSelect.value);
  if (Number.isFinite(nextSize) && nextSize > 0) {
    state.notice = '';
    state.size = nextSize;
    state.page = 0;
    loadAccounts();
  }
});

dom.accountBody.addEventListener('click', (event) => {
  const button = event.target.closest('button[data-action="recharge"]');
  if (!button || !dom.accountBody.contains(button)) {
    return;
  }
  state.notice = '';
  openRechargeDialog({
    userId: Number(button.dataset.userId),
    username: button.dataset.username || '',
  });
});

dom.rechargeAmountInput.addEventListener('input', updateRechargePreview);

dom.cancelRechargeButton.addEventListener('click', () => {
  if (!state.rechargeSubmitting) {
    closeDialog(dom.rechargeDialog);
  }
});

dom.rechargeDialog.addEventListener('cancel', (event) => {
  if (state.rechargeSubmitting) {
    event.preventDefault();
  }
});

dom.rechargeDialog.addEventListener('click', (event) => {
  if (event.target === dom.rechargeDialog && !state.rechargeSubmitting) {
    closeDialog(dom.rechargeDialog);
  }
});

dom.rechargeForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  if (state.rechargeSubmitting) {
    return;
  }
  const target = state.rechargeTarget;
  if (!target) {
    return;
  }
  const parsed = parseRechargeAmount(
    dom.rechargeAmountInput.value, target.scale, target.rawScale);
  if (parsed.error) {
    showFormError(dom.rechargeError, parsed.error);
    dom.rechargeAmountInput.focus();
    return;
  }
  showFormError(dom.rechargeError, '');
  state.rechargeSubmitting = true;
  dom.submitRechargeButton.disabled = true;
  dom.cancelRechargeButton.disabled = true;
  dom.rechargeAmountInput.disabled = true;
  dom.submitRechargeButton.textContent = '提交中…';
  try {
    // amount 是最小单位整数，可能超出 Number 安全整数范围（如 USDT rawScale=10），
    // 因此手工拼 JSON 让数字字面量保持精确位数。
    const requestId = newRequestId();
    const body = `{"accountId":${target.currencyId},`
      + `"amount":${parsed.rawAmount.toString()},`
      + `"requestId":${JSON.stringify(requestId)}}`;
    const deposit = await requestJson(`${USERS_API_URL}/${target.userId}/deposit`, {
      method: 'POST',
      body,
    });
    if (!deposit || deposit.status !== 'APPLIED') {
      throw new Error(`充值流水状态异常：${deposit && deposit.status ? deposit.status : 'UNKNOWN'}`);
    }
    const depositType = deposit.depositType == null ? '' : String(deposit.depositType);
    const depositTypeLabel = depositType === DEPOSIT_TYPE_SYSTEM_RECHARGE
      ? DEPOSIT_TYPE_SYSTEM_RECHARGE_LABEL
      : (depositType || DEPOSIT_TYPE_SYSTEM_RECHARGE_LABEL);
    closeDialog(dom.rechargeDialog);
    state.error = '';
    state.notice =
      `${depositTypeLabel}成功：用户 ${target.username}（ID=${target.userId}）`
      + `${target.currencyCode} ${parsed.displayText}，`
      + `入账 ${formatRaw(String(deposit.amount))} 最小单位，`
      + `流水 #${deposit.depositId}（记录类型：${depositTypeLabel}）`;
    render();
    await loadAccounts();
  } catch (error) {
    showFormError(
      dom.rechargeError,
      `充值失败：${error && error.message ? error.message : String(error)}`);
  } finally {
    state.rechargeSubmitting = false;
    dom.submitRechargeButton.disabled = false;
    dom.cancelRechargeButton.disabled = false;
    dom.rechargeAmountInput.disabled = false;
    dom.submitRechargeButton.textContent = '确认充值';
  }
});

function bindBackdropClose(dialog) {
  dialog.addEventListener('click', (event) => {
    if (event.target === dialog) {
      closeDialog(dialog);
    }
  });
}

render();
loadCurrencies();
