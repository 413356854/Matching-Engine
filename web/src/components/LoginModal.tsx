import { useEffect, useRef, useState, type FormEvent, type MouseEvent } from 'react';
import { ApiError } from '../api';
import { describeError } from '../errors';

interface LoginModalProps {
  open: boolean;
  currentUserId: number;
  currentUsername: string | null;
  onClose: () => void;
  /** 账号密码登录（成功由 App 保存 JWT 并关闭弹框）；失败抛错。 */
  onLogin: (username: string, password: string) => Promise<void>;
  /** 退出登录：清除本地 JWT。 */
  onLogout: () => void;
}

// 交易页登录框默认填充的内置账号（与 docs/mysql/V4__seed_login_accounts.sql 对齐）
const DEFAULT_LOGIN_USERNAME = 'dev007';
const DEFAULT_LOGIN_PASSWORD = 'Aa123456';

/** 交易页登录 / 退出登录弹框（只保留登录功能，不提供充值）。 */
export function LoginModal({
  open,
  currentUserId,
  currentUsername,
  onClose,
  onLogin,
  onLogout,
}: LoginModalProps) {
  const loggedIn = Boolean(currentUsername);
  const [usernameInput, setUsernameInput] = useState(
    currentUsername ?? DEFAULT_LOGIN_USERNAME,
  );
  const [passwordInput, setPasswordInput] = useState(DEFAULT_LOGIN_PASSWORD);
  const [authSubmitting, setAuthSubmitting] = useState(false);
  const [authError, setAuthError] = useState<string | null>(null);
  const usernameInputRef = useRef<HTMLInputElement>(null);
  const passwordInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (!open) {
      return;
    }
    setUsernameInput(currentUsername ?? DEFAULT_LOGIN_USERNAME);
    setPasswordInput(DEFAULT_LOGIN_PASSWORD);
    setAuthError(null);
    setAuthSubmitting(false);
    const focusTimer = window.setTimeout(() => {
      if (currentUsername) {
        passwordInputRef.current?.focus();
      } else {
        usernameInputRef.current?.focus();
      }
    }, 60);
    return () => window.clearTimeout(focusTimer);
    // 只在打开弹框时重置表单；避免登录态轮询更新打断用户输入。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    const onKeyDown = (event: globalThis.KeyboardEvent) => {
      if (event.key === 'Escape' && !authSubmitting) {
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => {
      document.body.style.overflow = previousOverflow;
      window.removeEventListener('keydown', onKeyDown);
    };
  }, [authSubmitting, onClose, open]);

  if (!open) {
    return null;
  }

  const handleBackdrop = (event: MouseEvent<HTMLDivElement>) => {
    if (event.target === event.currentTarget && !authSubmitting) {
      onClose();
    }
  };

  const handleLogin = async () => {
    const name = usernameInput.trim();
    if (!name || !passwordInput) {
      setAuthError('请输入用户名和密码');
      return;
    }
    setAuthSubmitting(true);
    setAuthError(null);
    try {
      await onLogin(name, passwordInput);
    } catch (loginError) {
      if (loginError instanceof ApiError) {
        setAuthError(describeError(loginError));
      } else {
        setAuthError(
          loginError instanceof Error && loginError.message ? loginError.message : '登录失败',
        );
      }
    } finally {
      setAuthSubmitting(false);
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!authSubmitting) {
      void handleLogin();
    }
  };

  return (
    <div className="modal-backdrop" onMouseDown={handleBackdrop}>
      <div
        className="modal-card"
        role="dialog"
        aria-modal="true"
        aria-labelledby="login-modal-title"
      >
        <div className="modal-head">
          <div>
            <h2 id="login-modal-title">登录</h2>
            <p className="modal-sub">
              使用 sys_user 账号密码登录获取 JWT，登录身份用于下单、撤单与自动交易授权。
            </p>
          </div>
          <button
            type="button"
            className="modal-close"
            onClick={onClose}
            disabled={authSubmitting}
            aria-label="关闭"
          >
            ×
          </button>
        </div>

        <div className="modal-body">
          <div className="modal-section">
            <div className="modal-section-title">账号登录</div>
            {loggedIn ? (
              <>
                <div className="modal-summary">
                  <span>当前登录</span>
                  <b>
                    {currentUsername ?? '已登录'} <small>用户 ID {currentUserId}</small>
                  </b>
                </div>
                <div className="modal-actions">
                  <button
                    type="button"
                    className="modal-cancel"
                    onClick={onLogout}
                    disabled={authSubmitting}
                  >
                    退出登录
                  </button>
                </div>
              </>
            ) : (
              <form className="modal-section" onSubmit={handleSubmit}>
                <label className="modal-field">
                  <span>用户名</span>
                  <input
                    ref={usernameInputRef}
                    value={usernameInput}
                    onChange={(event) => setUsernameInput(event.target.value)}
                    maxLength={64}
                    autoComplete="username"
                    placeholder="dev007"
                    disabled={authSubmitting}
                  />
                </label>
                <label className="modal-field">
                  <span>密码</span>
                  <input
                    ref={passwordInputRef}
                    type="password"
                    value={passwordInput}
                    onChange={(event) => setPasswordInput(event.target.value)}
                    maxLength={72}
                    autoComplete="current-password"
                    placeholder="Aa123456"
                    disabled={authSubmitting}
                  />
                </label>
                {authError && <div className="modal-error">{authError}</div>}
                <div className="modal-actions">
                  <button
                    type="submit"
                    className="modal-login"
                    disabled={authSubmitting}
                  >
                    {authSubmitting ? '登录中…' : '登录'}
                  </button>
                </div>
              </form>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
