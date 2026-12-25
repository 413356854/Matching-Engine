'use strict';

/**
 * Matching Flash 管理后台「用户管理」页面。
 *
 * 对接 MySQL sys_user 表对应的 Admin REST 接口：
 *   GET  /api/admin/users?page=&size=     分页查询用户
 *   POST /api/admin/users                 新增用户 { username, password, displayName }
 *   POST /api/admin/users/{id}/reset-password  重置密码 { password }
 *
 * 只把接口返回值渲染为文本节点，避免把用户名等字段当作 HTML。
 */
const API_URL = '/api/admin/users';
const REQUEST_TIMEOUT_MS = 10000;
const PASSWORD_MIN_LENGTH = 8;
const PASSWORD_MAX_LENGTH = 72;

const state = {
  items: [],
  page: 0,
  size: 20,
  total: 0,
  loading: false,
  error: '',
  notice: '',
  controller: null,
  resetTarget: null,
};

const dom = {
  apiStatusDot: document.getElementById('apiStatusDot'),
  apiStatusText: document.getElementById('apiStatusText'),
  refreshButton: document.getElementById('refreshButton'),
  createUserButton: document.getElementById('createUserButton'),
  errorBanner: document.getElementById('errorBanner'),
  noticeBanner: document.getElementById('noticeBanner'),
  userSub: document.getElementById('userSub'),
  pageSizeSelect: document.getElementById('pageSizeSelect'),
  userTable: document.getElementById('userTable'),
  userBody: document.getElementById('userBody'),
  emptyState: document.getElementById('emptyState'),
  pagerSummary: document.getElementById('pagerSummary'),
  pageIndicator: document.getElementById('pageIndicator'),
  prevPageButton: document.getElementById('prevPageButton'),
  nextPageButton: document.getElementById('nextPageButton'),
  createUserDialog: document.getElementById('createUserDialog'),
  createUserForm: document.getElementById('createUserForm'),
  createUsernameInput: document.getElementById('createUsernameInput'),
  createDisplayNameInput: document.getElementById('createDisplayNameInput'),
  createPasswordInput: document.getElementById('createPasswordInput'),
  createError: document.getElementById('createError'),
  cancelCreateButton: document.getElementById('cancelCreateButton'),
  submitCreateButton: document.getElementById('submitCreateButton'),
  resetPasswordDialog: document.getElementById('resetPasswordDialog'),
  resetPasswordForm: document.getElementById('resetPasswordForm'),
  resetTargetText: document.getElementById('resetTargetText'),
  resetPasswordInput: document.getElementById('resetPasswordInput'),
  resetConfirmInput: document.getElementById('resetConfirmInput'),
  resetError: document.getElementById('resetError'),
  cancelResetButton: document.getElementById('cancelResetButton'),
  submitResetButton: document.getElementById('submitResetButton'),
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
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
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
      const message = payload && payload.message
        ? String(payload.message)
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

function showFormError(element, message) {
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

function renderRow(user) {
  const row = document.createElement('tr');

  const idCell = document.createElement('td');
  const idValue = document.createElement('span');
  idValue.className = 'number';
  idValue.textContent = String(user.id);
  idCell.append(idValue);
  row.append(idCell);

  const nameCell = document.createElement('td');
  nameCell.textContent = user.username;
  row.append(nameCell);

  const displayCell = document.createElement('td');
  if (user.displayName) {
    displayCell.textContent = user.displayName;
  } else {
    const muted = document.createElement('span');
    muted.className = 'muted-value';
    muted.textContent = '—';
    displayCell.append(muted);
  }
  row.append(displayCell);

  const statusCell = document.createElement('td');
  const pill = document.createElement('span');
  pill.className = user.status === 1 ? 'status-pill active' : 'status-pill disabled';
  pill.textContent = user.status === 1 ? '正常' : '禁用';
  statusCell.append(pill);
  row.append(statusCell);

  const actionCell = document.createElement('td');
  const resetButton = document.createElement('button');
  resetButton.type = 'button';
  resetButton.className = 'btn ghost small';
  resetButton.dataset.action = 'reset-password';
  resetButton.dataset.userId = String(user.id);
  resetButton.dataset.username = user.username;
  resetButton.textContent = '重置密码';
  actionCell.append(resetButton);
  row.append(actionCell);

  return row;
}

function render() {
  renderStatus();
  showBanner(dom.errorBanner, state.error);
  showBanner(dom.noticeBanner, state.notice);

  dom.userSub.textContent = state.loading
    ? '正在加载用户…'
    : `共 ${state.total} 个用户 · 第 ${state.page + 1} / ${totalPages()} 页（每页 ${state.size} 条）`;

  dom.userBody.replaceChildren();
  if (state.items.length === 0) {
    dom.userTable.hidden = true;
    dom.emptyState.hidden = false;
    dom.emptyState.textContent = state.loading ? '正在加载用户…' : '暂无用户，点击右上角「新增用户」创建。';
  } else {
    dom.userTable.hidden = false;
    dom.emptyState.hidden = true;
    const fragment = document.createDocumentFragment();
    for (const user of state.items) {
      fragment.append(renderRow(user));
    }
    dom.userBody.append(fragment);
  }

  dom.pagerSummary.textContent = `共 ${state.total} 条记录`;
  dom.pageIndicator.textContent = `第 ${state.page + 1} / ${totalPages()} 页`;
  dom.prevPageButton.disabled = state.loading || state.page <= 0;
  dom.nextPageButton.disabled = state.loading || state.page >= totalPages() - 1;
  dom.refreshButton.disabled = state.loading;
  dom.pageSizeSelect.disabled = state.loading;
}

/* ------------------------------------------------------------------ */
/* 数据加载与操作                                                       */
/* ------------------------------------------------------------------ */

function normalizeUser(raw) {
  const user = raw && typeof raw === 'object' ? raw : {};
  return {
    id: Number(user.id),
    username: user.username == null ? '' : String(user.username),
    displayName: user.displayName == null ? '' : String(user.displayName),
    status: Number(user.status),
  };
}

async function loadUsers() {
  if (state.loading) {
    return;
  }
  state.loading = true;
  state.error = '';
  render();
  try {
    const payload = await requestJson(
      `${API_URL}?page=${state.page}&size=${state.size}`,
    );
    const raw = payload && typeof payload === 'object' ? payload : {};
    state.items = Array.isArray(raw.items) ? raw.items.map(normalizeUser) : [];
    state.total = Number.isFinite(Number(raw.total)) ? Number(raw.total) : state.items.length;
    state.page = Number.isFinite(Number(raw.page)) ? Number(raw.page) : state.page;
    state.size = Number.isFinite(Number(raw.size)) && Number(raw.size) > 0
      ? Number(raw.size)
      : state.size;
    if (state.page > totalPages() - 1) {
      state.page = totalPages() - 1;
    }
  } catch (error) {
    state.error = `用户列表读取失败：${error && error.message ? error.message : String(error)}`;
  } finally {
    state.loading = false;
    render();
  }
}

async function createUser(payload) {
  const created = await requestJson(API_URL, {
    method: 'POST',
    body: payload,
  });
  const user = normalizeUser(created);
  state.notice = `用户 ${user.username} 已创建（ID=${user.id}）`;
  state.page = 0;
  await loadUsers();
}

async function resetPassword(userId, password) {
  return requestJson(`${API_URL}/${userId}/reset-password`, {
    method: 'POST',
    body: { password },
  });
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

function bindBackdropClose(dialog) {
  dialog.addEventListener('click', (event) => {
    if (event.target === dialog) {
      closeDialog(dialog);
    }
  });
}

function openCreateDialog() {
  dom.createUserForm.reset();
  showFormError(dom.createError, '');
  openDialog(dom.createUserDialog);
  dom.createUsernameInput.focus();
}

function openResetDialog(userId, username) {
  state.resetTarget = { id: Number(userId), username };
  dom.resetPasswordForm.reset();
  showFormError(dom.resetError, '');
  dom.resetTargetText.textContent = `将重置用户 ${username}（ID: ${userId}）的登录密码。`;
  openDialog(dom.resetPasswordDialog);
  dom.resetPasswordInput.focus();
}

/* ------------------------------------------------------------------ */
/* 事件                                                               */
/* ------------------------------------------------------------------ */

dom.refreshButton.addEventListener('click', () => {
  state.notice = '';
  loadUsers();
});

dom.prevPageButton.addEventListener('click', () => {
  if (state.page <= 0) {
    return;
  }
  state.page -= 1;
  loadUsers();
});

dom.nextPageButton.addEventListener('click', () => {
  if (state.page >= totalPages() - 1) {
    return;
  }
  state.page += 1;
  loadUsers();
});

dom.pageSizeSelect.addEventListener('change', () => {
  const nextSize = Number(dom.pageSizeSelect.value);
  if (Number.isFinite(nextSize) && nextSize > 0) {
    state.size = nextSize;
    state.page = 0;
    loadUsers();
  }
});

dom.createUserButton.addEventListener('click', openCreateDialog);
dom.cancelCreateButton.addEventListener('click', () => closeDialog(dom.createUserDialog));

dom.createUserForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  showFormError(dom.createError, '');
  const username = dom.createUsernameInput.value.trim();
  const displayName = dom.createDisplayNameInput.value.trim();
  const password = dom.createPasswordInput.value;
  if (!username) {
    showFormError(dom.createError, '请输入用户名');
    dom.createUsernameInput.focus();
    return;
  }
  if (password.length < PASSWORD_MIN_LENGTH || password.length > PASSWORD_MAX_LENGTH) {
    showFormError(dom.createError, `密码长度需为 ${PASSWORD_MIN_LENGTH}~${PASSWORD_MAX_LENGTH} 位`);
    dom.createPasswordInput.focus();
    return;
  }
  dom.submitCreateButton.disabled = true;
  try {
    await createUser({
      username,
      password,
      displayName: displayName || null,
    });
    closeDialog(dom.createUserDialog);
  } catch (error) {
    showFormError(dom.createError, `创建失败：${error && error.message ? error.message : String(error)}`);
  } finally {
    dom.submitCreateButton.disabled = false;
  }
});

dom.userBody.addEventListener('click', (event) => {
  const button = event.target.closest('button[data-action="reset-password"]');
  if (!button || !dom.userBody.contains(button)) {
    return;
  }
  state.notice = '';
  openResetDialog(button.dataset.userId, button.dataset.username || '');
});

dom.cancelResetButton.addEventListener('click', () => closeDialog(dom.resetPasswordDialog));

dom.resetPasswordForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  showFormError(dom.resetError, '');
  const target = state.resetTarget;
  if (!target) {
    return;
  }
  const password = dom.resetPasswordInput.value;
  const confirm = dom.resetConfirmInput.value;
  if (password.length < PASSWORD_MIN_LENGTH || password.length > PASSWORD_MAX_LENGTH) {
    showFormError(dom.resetError, `密码长度需为 ${PASSWORD_MIN_LENGTH}~${PASSWORD_MAX_LENGTH} 位`);
    dom.resetPasswordInput.focus();
    return;
  }
  if (password !== confirm) {
    showFormError(dom.resetError, '两次输入的新密码不一致');
    dom.resetConfirmInput.focus();
    return;
  }
  dom.submitResetButton.disabled = true;
  try {
    await resetPassword(target.id, password);
    closeDialog(dom.resetPasswordDialog);
    state.notice = `已重置用户 ${target.username}（ID=${target.id}）的密码`;
    state.error = '';
    await loadUsers();
  } catch (error) {
    showFormError(dom.resetError, `重置失败：${error && error.message ? error.message : String(error)}`);
  } finally {
    dom.submitResetButton.disabled = false;
  }
});

bindBackdropClose(dom.createUserDialog);
bindBackdropClose(dom.resetPasswordDialog);

render();
loadUsers();
