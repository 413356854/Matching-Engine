'use strict';

/**
 * Matching Flash 管理后台登录态（JWT）。
 *
 * 登录接口：POST /api/auth/login { username, password }
 * 响应：{ token, tokenType, expiresIn, userId, username, displayName }
 * token 保存在本机浏览器 localStorage（matchingFlash.adminToken），接口请求放在
 * Authorization: Bearer <token> 头里。页面右上角「登录」按钮与登录弹窗由本文件统一绑定，
 * 各页面脚本通过 window.MFAdminAuth.authorizedHeaders() 取请求头。
 */
(function () {
  const TOKEN_KEY = 'matchingFlash.adminToken';
  const USERNAME_KEY = 'matchingFlash.adminUsername';
  const USER_ID_KEY = 'matchingFlash.adminUserId';
  // 管理后台登录框默认填充的内置账号（与 docs/mysql/V4__seed_login_accounts.sql 对齐）
  const DEFAULT_USERNAME = 'admin';
  const DEFAULT_PASSWORD = 'admin';

  let showLoginDialog = null;

  function readStorage(key) {
    try {
      return window.localStorage.getItem(key) || '';
    } catch (error) {
      return '';
    }
  }

  function writeStorage(key, value) {
    try {
      if (value) {
        window.localStorage.setItem(key, value);
      } else {
        window.localStorage.removeItem(key);
      }
    } catch (error) {
      // localStorage 不可用时保持页面可读；未登录由接口 401 提示。
    }
  }

  function token() {
    return readStorage(TOKEN_KEY);
  }

  function username() {
    return readStorage(USERNAME_KEY);
  }

  function userId() {
    return readStorage(USER_ID_KEY);
  }

  function isLoggedIn() {
    return Boolean(token());
  }

  function authorizedHeaders(extra) {
    const headers = Object.assign({ Accept: 'application/json' }, extra || {});
    const value = token();
    if (value) {
      headers.Authorization = `Bearer ${value}`;
    }
    return headers;
  }

  function clearSession() {
    writeStorage(TOKEN_KEY, '');
    writeStorage(USERNAME_KEY, '');
    writeStorage(USER_ID_KEY, '');
  }

  async function login(user, password) {
    const response = await fetch('/api/auth/login', {
      method: 'POST',
      headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: user, password }),
      cache: 'no-store',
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
      const message = payload && (payload.message || payload.error)
        ? String(payload.message || payload.error)
        : `登录失败（HTTP ${response.status}）`;
      throw new Error(message);
    }
    if (!payload || typeof payload.token !== 'string' || !payload.token) {
      throw new Error('登录响应缺少 token');
    }
    writeStorage(TOKEN_KEY, payload.token);
    writeStorage(USERNAME_KEY, payload.username || user);
    writeStorage(USER_ID_KEY, payload.userId ? String(payload.userId) : '');
    return payload;
  }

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

  function initAuthDialog() {
    const dialog = document.getElementById('loginDialog');
    if (!dialog) {
      return;
    }
    const form = document.getElementById('loginForm');
    const authButton = document.getElementById('authButton');
    const usernameInput = document.getElementById('loginUsernameInput');
    const passwordInput = document.getElementById('loginPasswordInput');
    const errorEl = document.getElementById('loginError');
    const statusEl = document.getElementById('loginStatusText');
    const submitButton = document.getElementById('submitLoginButton');
    const cancelButton = document.getElementById('cancelLoginButton');
    const logoutButton = document.getElementById('logoutButton');

    function showError(message) {
      if (message) {
        errorEl.textContent = message;
        errorEl.hidden = false;
      } else {
        errorEl.textContent = '';
        errorEl.hidden = true;
      }
    }

    function renderButton() {
      if (!authButton) {
        return;
      }
      const loggedIn = isLoggedIn();
      const name = username();
      authButton.textContent = loggedIn ? (name || '账户') : '登录';
      authButton.title = loggedIn
        ? `当前登录：${name || '已登录'}（点击切换账号/退出）`
        : '登录管理后台';
      authButton.classList.toggle('has-token', loggedIn);
    }

    function renderDialog() {
      const loggedIn = isLoggedIn();
      if (statusEl) {
        statusEl.textContent = loggedIn ? `当前登录：${username() || '已登录'}` : '';
      }
      if (logoutButton) {
        logoutButton.hidden = !loggedIn;
      }
      renderButton();
    }

    showLoginDialog = function (message) {
      showError(message || '');
      usernameInput.value = username() || DEFAULT_USERNAME;
      passwordInput.value = DEFAULT_PASSWORD;
      renderDialog();
      const alreadyOpen = typeof dialog.showModal === 'function'
        ? dialog.open
        : dialog.hasAttribute('open');
      if (!alreadyOpen) {
        openDialog(dialog);
      }
      if (usernameInput.value.trim()) {
        passwordInput.focus();
      } else {
        usernameInput.focus();
      }
    };

    form.addEventListener('submit', async (event) => {
      event.preventDefault();
      showError('');
      const user = usernameInput.value.trim();
      const password = passwordInput.value;
      if (!user || !password) {
        showError('请输入用户名和密码');
        return;
      }
      submitButton.disabled = true;
      submitButton.textContent = '登录中…';
      try {
        await login(user, password);
        closeDialog(dialog);
        window.location.reload();
      } catch (error) {
        showError(error && error.message ? error.message : String(error));
        passwordInput.focus();
        passwordInput.select();
      } finally {
        submitButton.disabled = false;
        submitButton.textContent = '登录';
      }
    });

    if (authButton) {
      authButton.addEventListener('click', () => showLoginDialog(''));
    }
    if (cancelButton) {
      cancelButton.addEventListener('click', () => closeDialog(dialog));
    }
    if (logoutButton) {
      logoutButton.addEventListener('click', () => {
        clearSession();
        closeDialog(dialog);
        window.location.reload();
      });
    }
    dialog.addEventListener('click', (event) => {
      if (event.target === dialog) {
        closeDialog(dialog);
      }
    });
    renderButton();
  }

  window.MFAdminAuth = {
    token,
    username,
    userId,
    isLoggedIn,
    authorizedHeaders,
    clearSession,
    login,
    openLoginDialog: (message) => {
      if (showLoginDialog) {
        showLoginDialog(message);
      }
    },
    handleUnauthorized: () => {
      const dialog = document.getElementById('loginDialog');
      const alreadyOpen = dialog
        && (typeof dialog.showModal === 'function'
          ? dialog.open
          : dialog.hasAttribute('open'));
      // 轮询会持续收到 401：登录框已打开时不要重复清空正在输入的密码。
      if (alreadyOpen) {
        return;
      }
      clearSession();
      const button = document.getElementById('authButton');
      if (button) {
        button.textContent = '登录';
        button.classList.remove('has-token');
      }
      if (showLoginDialog) {
        showLoginDialog('登录已过期或未登录，请重新登录');
      }
    },
  };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initAuthDialog);
  } else {
    initAuthDialog();
  }
})();
