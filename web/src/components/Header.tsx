import { LogoMark } from './icons';

interface HeaderProps {
  userId: number;
  username: string | null;
  online: boolean | null;
  onOpenLogin: () => void;
}

export function Header({ userId, username, online, onOpenLogin }: HeaderProps) {
  const statusText = online === null ? '连接中' : online ? 'API 在线' : 'API 离线';

  return (
    <header className="topbar">
      <div className="brand">
        <LogoMark />
        <div className="brand-text">
          <strong>Matching Flash</strong>
          <span>Spot Matching Engine</span>
        </div>
      </div>

      <nav className="topnav" aria-label="主导航">
        <button
          type="button"
          className="nav-item active"
          aria-current="page"
        >
          币币交易
        </button>
      </nav>

      <div className="topbar-right">
        <span className={`conn-state ${online === null ? 'pending' : online ? 'online' : 'offline'}`}>
          <i aria-hidden="true" />
          {statusText}
        </span>

        <span className="user-chip" title={username ? `当前登录：${username}` : '当前用户'}>
          <span className="user-chip-label">用户</span>
          <b>{username ? `${username} · ${userId}` : userId}</b>
        </span>

        <button type="button" className="login-button" onClick={onOpenLogin}>
          {username ? '账户 / 退出' : '登录'}
        </button>
      </div>
    </header>
  );
}
