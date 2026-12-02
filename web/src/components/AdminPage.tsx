import { useState } from 'react';
import type { Currency, TradingPair } from '../api';
import { AbnormalOrderAdmin } from './AbnormalOrderAdmin';
import { FundsFlowAdmin } from './FundsFlowAdmin';
import { KlineAdmin } from './KlineAdmin';
import { OrderHistoryAdmin } from './OrderHistoryAdmin';
import { PairAdmin } from './PairAdmin';
import { RealtimeMonitorAdmin } from './RealtimeMonitorAdmin';
import { SnapshotAdmin } from './SnapshotAdmin';
import { UserTradeAdmin } from './UserTradeAdmin';
import {
  CandleIcon,
  FlowIcon,
  MonitorIcon,
  OrderIcon,
  PairIcon,
  SnapshotIcon,
  TradeIcon,
} from './icons';
import type { ToastKind } from './ToastStack';

export type AdminSection =
  | 'monitor'
  | 'pairs'
  | 'flows'
  | 'orders'
  | 'abnormal'
  | 'trades'
  | 'klines'
  | 'snapshots';

interface AdminPageProps {
  pairs: TradingPair[];
  currencies: Currency[];
  currencyScales: Record<string, number>;
  online: boolean | null;
  notify: (kind: ToastKind, text: string) => void;
  /** 交易对增删改后刷新交易页使用的 `/api/v1/pairs` 列表。 */
  onPairsChanged: () => void;
}

const SECTIONS = [
  { id: 'monitor' as const, label: '实时监控', hint: 'queue_live', Icon: MonitorIcon },
  { id: 'pairs' as const, label: '交易对', hint: 'pair_symbol', Icon: PairIcon },
  { id: 'flows' as const, label: '流水', hint: 'funds_flow', Icon: FlowIcon },
  { id: 'orders' as const, label: '委托历史', hint: 'ord_history', Icon: OrderIcon },
  { id: 'abnormal' as const, label: '异常订单', hint: 'ord_abnormal', Icon: OrderIcon },
  { id: 'trades' as const, label: '成交记录', hint: 'user_trade', Icon: TradeIcon },
  { id: 'klines' as const, label: 'K 线', hint: 'md_kline', Icon: CandleIcon },
  { id: 'snapshots' as const, label: '备份', hint: 'snapshot_backup', Icon: SnapshotIcon },
];

export function AdminPage({
  pairs,
  currencies,
  currencyScales,
  online,
  notify,
  onPairsChanged,
}: AdminPageProps) {
  const [section, setSection] = useState<AdminSection>('flows');

  return (
    <div className="admin-shell">
      <aside className="admin-sidebar panel">
        <div className="admin-sidebar-head">
          <h2>后台管理</h2>
          <span>交易对配置 / 查询投影 / 备份快照</span>
        </div>

        <nav className="admin-nav" aria-label="后台管理子栏目">
          {SECTIONS.map(({ id, label, hint, Icon }) => (
            <button
              key={id}
              type="button"
              className={`admin-nav-item ${section === id ? 'active' : ''}`}
              aria-current={section === id ? 'page' : undefined}
              onClick={() => setSection(id)}
            >
              <Icon />
              <span>{label}</span>
              <em>{hint}</em>
            </button>
          ))}
        </nav>

        <div className="admin-sidebar-foot">
          <i className={online === false ? 'offline' : online === null ? 'pending' : 'online'} />
          {online === null ? 'REST API 连接中' : online ? 'REST API 已连接' : 'REST API 未连接'}
        </div>
      </aside>

      <main className="admin-content">
        {section === 'monitor' ? (
          <RealtimeMonitorAdmin />
        ) : section === 'pairs' ? (
          <PairAdmin
            currencies={currencies}
            notify={notify}
            onPairsChanged={onPairsChanged}
          />
        ) : section === 'flows' ? (
          <FundsFlowAdmin
            currencies={currencies}
            currencyScales={currencyScales}
            notify={notify}
          />
        ) : section === 'orders' ? (
          <OrderHistoryAdmin />
        ) : section === 'abnormal' ? (
          <AbnormalOrderAdmin />
        ) : section === 'trades' ? (
          <UserTradeAdmin pairs={pairs} currencyScales={currencyScales} />
        ) : section === 'klines' ? (
          <KlineAdmin pairs={pairs} currencyScales={currencyScales} notify={notify} />
        ) : (
          <SnapshotAdmin notify={notify} />
        )}
      </main>
    </div>
  );
}
