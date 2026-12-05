import { Fragment, useEffect, useMemo, useState } from 'react';
import { fetchQueues, isAbortError, type QueueBacklog } from '../api';
import { describeError } from '../errors';
import { usePolling } from '../hooks/usePolling';
import { FlowIcon, RefreshIcon } from './icons';

/** 后端只在接口调用时读取队列，不在后台采样；页面按 5s 拉取一次。 */
const POLL_INTERVAL_MS = 5000;

type QueueState = 'missing' | 'offline' | 'empty' | 'active' | 'busy' | 'full';

const STATE_LABEL: Record<QueueState, string> = {
  missing: '未注册',
  offline: '未连接',
  empty: '空闲',
  active: '占用',
  busy: '较高',
  full: '高水位',
};

const KIND_LABEL: Record<QueueBacklog['kind'], string> = {
  aeron: 'Aeron',
  fifo: 'FIFO',
  ring: 'Disruptor',
  kafka: 'Kafka',
  gauge: '在途',
};

/**
 * 队列明细的中文主描述：后端注册名保持原样，只在小字里展示；
 * 未收录的队列回退为原名，前后端新增队列时仍能看到。
 */
const QUEUE_DESCRIPTIONS: Record<string, string> = {
  'me.order.commands-batch': '委托命令未消费数',
  'account-freeze-inflight': '冻结在途批次',
  'account-settle-inflight': '清算在途批次',
  'order-ingress-ring': '下单入口队列',
  'cancel-ingress-ring': '撤单入口队列',
  'freeze-sender': '冻结发送队列',
  'freeze-2002': '冻结账单 Aeron 通道',
  'freeze-ack-2003': '冻结回执 Aeron 通道',
  'settle-sender': '清算发送队列',
  'settle-2004': '清算账单 Aeron 通道',
  'account-committer': '账户提交队列',
  'order-committer': '委托提交队列',
  'seq-freeze-2001': '冻结 WAL 追加',
  'seq-settle-2001': '清算 WAL 追加',
  'seq-ack-2007': '回执 WAL 追加',
  'seq-admin-2008': '充提 WAL 追加',
  'seq-query-2005': '序列号水位查询',
  'seq-query-resp-2006': '序列号水位响应',
  'deposit-2009': '充提命令 Aeron 通道',
};

/** 按前缀展开的并行队列：主描述后追加分片序号（#0..#7）。 */
const QUEUE_DESCRIPTION_PREFIXES: Array<[prefix: string, description: string]> = [
  ['account-slot-ring-', '账户 apply 分片'],
  ['order-ack-ring-', '撮合 Disruptor 分片'],
];

function queueDescription(name: string): string {
  const exact = QUEUE_DESCRIPTIONS[name];
  if (exact) {
    return exact;
  }
  for (const [prefix, description] of QUEUE_DESCRIPTION_PREFIXES) {
    if (name.startsWith(prefix)) {
      return `${description} #${name.slice(prefix.length)}`;
    }
  }
  return name;
}

/**
 * 队列明细按「一笔委托经过的队列」排序：两个入口 ring → 委托命令 → 冻结 →
 * 账户 apply → 回执/撮合 → 清算 → 提交 → 序列号水位。撤单入口排在第二，
 * 与下单入口并列；撤单后续复用清算链路。
 * 以 {@code -} 结尾的条目按前缀匹配并行队列（account-slot-ring-* / order-ack-ring-*），
 * 同组内按分片号排序；未收录的队列排在末尾。
 */
const QUEUE_ORDER = [
  'order-ingress-ring',
  'cancel-ingress-ring',
  'me.order.commands-batch',
  'freeze-sender',
  'seq-freeze-2001',
  'freeze-2002',
  'account-slot-ring-',
  'account-freeze-inflight',
  'account-settle-inflight',
  'seq-ack-2007',
  'seq-admin-2008',
  'freeze-ack-2003',
  'order-ack-ring-',
  'settle-sender',
  'seq-settle-2001',
  'settle-2004',
  'deposit-2009',
  'account-committer',
  'order-committer',
  'seq-query-2005',
  'seq-query-resp-2006',
];

function queueOrderRank(name: string): number {
  for (let index = 0; index < QUEUE_ORDER.length; index++) {
    const entry = QUEUE_ORDER[index];
    if (name === entry || (entry.endsWith('-') && name.startsWith(entry))) {
      return index;
    }
  }
  return QUEUE_ORDER.length;
}

/** 并行队列的分片号：account-slot-ring-3 → 3；非分片队列返回 0。 */
function queueShard(name: string): number {
  const dash = name.lastIndexOf('-');
  const suffix = dash >= 0 ? Number(name.slice(dash + 1)) : 0;
  return Number.isFinite(suffix) ? suffix : 0;
}

interface QueueGroup {
  entries: QueueBacklog[];
  depth: number;
  capacity: number;
  peakDepth: number;
  unit: QueueBacklog['unit'] | null;
  connected: boolean;
}

function sumQueues(entries: QueueBacklog[]): QueueGroup {
  return {
    entries,
    depth: entries.reduce((total, queue) => total + Math.max(0, queue.depth), 0),
    capacity: entries.reduce((total, queue) => total + Math.max(0, queue.capacity), 0),
    peakDepth: entries.reduce((total, queue) => total + Math.max(0, queue.peakDepth), 0),
    unit: entries[0]?.unit ?? null,
    connected: entries.length > 0 && entries.every((queue) => queue.connected),
  };
}

function queueState(group: QueueGroup): QueueState {
  if (group.entries.length === 0) {
    return 'missing';
  }
  if (!group.connected) {
    return 'offline';
  }
  if (group.depth <= 0) {
    return 'empty';
  }
  if (group.capacity > 0) {
    const ratio = group.depth / group.capacity;
    if (ratio >= 0.85) {
      return 'full';
    }
    if (ratio >= 0.5) {
      return 'busy';
    }
  }
  return 'active';
}

function formatCount(value: number): string {
  if (!Number.isFinite(value) || value < 0) {
    return '--';
  }
  return value.toLocaleString('zh-CN');
}

function formatBytes(value: number): string {
  if (!Number.isFinite(value) || value < 0) {
    return '--';
  }
  if (value < 1024) {
    return `${value} B`;
  }
  if (value < 1024 * 1024) {
    return `${(value / 1024).toFixed(1)} KB`;
  }
  return `${(value / (1024 * 1024)).toFixed(2)} MB`;
}

function formatDepth(value: number, unit: QueueBacklog['unit'] | null): string {
  if (unit === null) {
    return '--';
  }
  return unit === 'bytes' ? formatBytes(value) : `${formatCount(value)} 条`;
}

function timeOfDay(millis: number): string {
  if (!millis) {
    return '--';
  }
  return new Date(millis).toLocaleTimeString('zh-CN', { hour12: false });
}

/** 占比展示：非空但不足 1% 时显示 <1%，避免读成没有堆积。 */
function percentText(group: QueueGroup): string | null {
  if (!group.connected || group.capacity <= 0) {
    return null;
  }
  const ratio = (group.depth / group.capacity) * 100;
  if (ratio > 0 && ratio < 1) {
    return '<1%';
  }
  return `${Math.min(100, Math.round(ratio))}%`;
}

function ratioPercent(group: QueueGroup): number | null {
  if (!group.connected || group.capacity <= 0) {
    return null;
  }
  return Math.min(100, Math.round((group.depth / group.capacity) * 100));
}

type FlowTone = 'order' | 'account' | 'seq';

interface FlowStageStep {
  kind: 'stage';
  label: string;
  sub: string;
}

interface FlowQueueStep {
  kind: 'queue';
  label: string;
  /** 精确队列名；与 prefix 二选一。 */
  names?: string[];
  /** 按前缀展开并行队列（例如 account-slot-ring-0..7）。 */
  prefix?: string;
  /** 预期路数，用于提示缺失分片。 */
  expect?: number;
}

/** 模块边界上的 Aeron 端口（队列卡片画在模块之间的通道上）。 */
interface FlowPortStep {
  kind: 'port';
  dir: 'in' | 'out';
  label: string;
  sub: string;
  /** 对端模块色调；缺省为序列号蓝。 */
  tone?: FlowTone;
}

/** HTTP / Kafka 等进程外接口。 */
interface FlowIoStep {
  kind: 'io';
  dir: 'in' | 'out';
  label: string;
  sub: string;
}

/** 同一级的并行步骤（例如冻结 / 清算两路在途批次）。 */
interface FlowRowStep {
  kind: 'row';
  items: FlowStep[];
}

type FlowStep = FlowStageStep | FlowQueueStep | FlowPortStep | FlowIoStep | FlowRowStep;

interface FlowSection {
  id: string;
  title: string;
  note?: string;
  items: FlowStep[];
}

interface FlowModuleColumn {
  id: string;
  title?: string;
  sections: FlowSection[];
}

interface FlowModuleSpec {
  id: string;
  tone: FlowTone;
  title: string;
  role: string;
  note: string;
  columns: FlowModuleColumn[];
}

/** 两个业务模块之间的 Aeron 通道；队列卡片就是通道本身。 */
interface FlowChannelSpec {
  id: string;
  /** to-account：委托 → 账户；to-order：账户 → 委托。 */
  dir: 'to-account' | 'to-order';
  queue: FlowQueueStep;
}

/**
 * 订单撮合流程图：按「委托 / 撮合」「账户」「序列号」三个对象模块组织。
 *
 * <p>队列卡片放在实际位置：模块内的是进程内队列（ring / FIFO / gauge），
 * 两个业务模块之间的是 Aeron 通道（2002 / 2003 / 2004），序列号模块内的是
 * WAL 追加与水位查询通道（2001 / 2007 / 2008 / 2005 / 2006）。渲染时从当前队列
 * 数据中取实际存在的分片和实时值；未映射的队列汇总到最后的「其他队列」。
 */
const ORDER_MODULE: FlowModuleSpec = {
  id: 'order',
  tone: 'order',
  title: '委托 / 撮合模块',
  role: 'order',
  note: '入口聚合、冻结发送、回执撮合、清算发送、委托提交',
  columns: [
    {
      id: 'order-entry',
      title: '下单 / 冻结 / 撤单',
      sections: [
        {
          id: 'order-ingress',
          title: '下单与冻结',
          note: '冻结发送先追加 WAL 2001，再转发 2002',
          items: [
            { kind: 'io', dir: 'in', label: 'HTTP / WS 下单', sub: 'POST /currency/orders' },
            { kind: 'queue', label: '下单入口队列', names: ['order-ingress-ring'] },
            { kind: 'stage', label: '入口聚合', sub: 'order-ingress-handler（单线程）' },
            { kind: 'queue', label: '委托命令积压', names: ['me.order.commands-batch'] },
            { kind: 'stage', label: '委托消费', sub: 'kafka-consumer-order-command ×8' },
            { kind: 'queue', label: '冻结发送队列', names: ['freeze-sender'] },
            { kind: 'stage', label: '冻结发送', sub: 'order-freeze-sender（单线程 FIFO）' },
            {
              kind: 'row',
              items: [
                { kind: 'port', dir: 'out', label: '2001 WAL 追加', sub: '→ 序列号', tone: 'seq' },
                { kind: 'port', dir: 'out', label: '2002 冻结账单', sub: '→ 账户', tone: 'account' },
              ],
            },
          ],
        },
        {
          id: 'order-cancel',
          title: '撤单入口',
          note: '只投递命令，解冻复用清算链路',
          items: [
            { kind: 'io', dir: 'in', label: 'HTTP / WS 撤单', sub: 'POST /currency/orders/cancel' },
            { kind: 'queue', label: '撤单入口队列', names: ['cancel-ingress-ring'] },
            { kind: 'stage', label: '撤单聚合', sub: 'order-cancel-ingress-handler（单线程）' },
            { kind: 'stage', label: '撤单命令 Kafka', sub: 'me.order.cancels-batch · 8 分区' },
            { kind: 'stage', label: '撤单消费', sub: 'OrderCancelListener ×8' },
            { kind: 'port', dir: 'out', label: '复用 settle-sender', sub: '→ 2004 清算账单', tone: 'account' },
          ],
        },
      ],
    },
    {
      id: 'order-match',
      title: '回执 / 撮合 / 提交',
      sections: [
        {
          id: 'order-ack',
          title: '冻结回执与撮合',
          items: [
            { kind: 'port', dir: 'in', label: '2003 冻结回执', sub: '← 账户', tone: 'account' },
            { kind: 'stage', label: '回执 poller', sub: 'order-freeze-ack-poller（linkSeq 去重）' },
            { kind: 'queue', label: '撮合 Disruptor 分片', prefix: 'order-ack-ring-', expect: 8 },
            { kind: 'stage', label: '撮合', sub: 'order-ack-match-0..7（按 symbol 固定分片）' },
          ],
        },
        {
          id: 'order-output',
          title: '清算发送与委托提交',
          note: '清算发送先追加 WAL 2001，再转发 2004',
          items: [
            { kind: 'queue', label: '清算发送队列', names: ['settle-sender'] },
            { kind: 'stage', label: '清算发送', sub: 'order-settlement-sender（单线程 FIFO）' },
            {
              kind: 'row',
              items: [
                { kind: 'port', dir: 'out', label: '2001 WAL 追加', sub: '→ 序列号', tone: 'seq' },
                { kind: 'port', dir: 'out', label: '2004 清算账单', sub: '→ 账户', tone: 'account' },
              ],
            },
            { kind: 'queue', label: '委托提交队列', names: ['order-committer'] },
            { kind: 'stage', label: '委托提交', sub: 'order-committer-thread（gate 后 send）' },
            { kind: 'io', dir: 'out', label: 'Kafka 输出', sub: '撮合对 / 委托历史 / offset-seq' },
          ],
        },
      ],
    },
  ],
};

const ACCOUNT_MODULE: FlowModuleSpec = {
  id: 'account',
  tone: 'account',
  title: '账户模块',
  role: 'account',
  note: '冻结 / 清算两路 apply，epilogue 聚合回执与资金流水',
  columns: [
    {
      id: 'account-main',
      sections: [
        {
          id: 'account-in',
          title: '接收（Aeron 2002 / 2004 / 2009）',
          note: '冻结 / 清算共用 poller 与 8 路 slot；充提只走 poller',
          items: [
            {
              kind: 'row',
              items: [
                { kind: 'port', dir: 'in', label: '2002 冻结账单', sub: '← 委托', tone: 'order' },
                { kind: 'port', dir: 'in', label: '2004 清算账单', sub: '← 委托', tone: 'order' },
                { kind: 'port', dir: 'in', label: '2009 充提命令', sub: '← admin', tone: 'seq' },
              ],
            },
            { kind: 'queue', label: '充提命令通道', names: ['deposit-2009'] },
            { kind: 'stage', label: '账户 poller', sub: 'aeron-account-poller（解 2002 / 2004 / 2009）' },
            {
              kind: 'row',
              items: [
                { kind: 'queue', label: '冻结在途批次', names: ['account-freeze-inflight'] },
                { kind: 'queue', label: '清算在途批次', names: ['account-settle-inflight'] },
              ],
            },
          ],
        },
        {
          id: 'account-apply',
          title: '8 路并行 apply',
          note: '冻结与清算共用同一组 slot ring',
          items: [
            { kind: 'queue', label: '账户 apply 分片', prefix: 'account-slot-ring-', expect: 8 },
            { kind: 'stage', label: '账户 apply', sub: 'account-slot-0..7（按 userId 分片）' },
            { kind: 'stage', label: 'account-epilogue', sub: '按 linkSeq 连续完成聚合' },
          ],
        },
        {
          id: 'account-out',
          title: '输出',
          note: '先追加 WAL 2007，再发 2003；Kafka 提交前查 2005/2006',
          items: [
            {
              kind: 'row',
              items: [
                { kind: 'port', dir: 'out', label: '2007 WAL 追加', sub: '→ 序列号', tone: 'seq' },
                { kind: 'port', dir: 'out', label: '2003 冻结回执', sub: '→ 委托', tone: 'order' },
              ],
            },
            { kind: 'queue', label: '账户提交队列', names: ['account-committer'] },
            { kind: 'stage', label: '账户提交', sub: 'account-committer-thread（gate 后 send）' },
            { kind: 'io', dir: 'out', label: 'Kafka 输出', sub: '资金流水 / offset-seq / seq-info' },
          ],
        },
      ],
    },
  ],
};

const SEQ_MODULE: FlowModuleSpec = {
  id: 'seq',
  tone: 'seq',
  title: '序列号模块',
  role: 'seq-receiver',
  note: '演示版内嵌启动；生产可独立部署，业务侧只经 Aeron 2001 / 2007 / 2008 / 2005 / 2006 访问',
  columns: [
    {
      id: 'seq-order',
      title: '来自委托模块',
      sections: [
        {
          id: 'seq-order-wal',
          title: '2001 WAL 追加',
          note: '冻结 / 清算共用同一 stream',
          items: [
            { kind: 'queue', label: '冻结 WAL 追加', names: ['seq-freeze-2001'] },
            { kind: 'queue', label: '清算 WAL 追加', names: ['seq-settle-2001'] },
          ],
        },
      ],
    },
    {
      id: 'seq-core',
      title: 'SeqReceiver 核心',
      sections: [
        {
          id: 'seq-wal',
          title: '写入与刷盘',
          items: [
            { kind: 'stage', label: 'WAL 页缓存', sub: '写入即推进水位' },
            { kind: 'stage', label: 'fsync / force', sub: '后台刷盘，不阻塞水位' },
          ],
        },
        {
          id: 'seq-query',
          title: '持久化水位查询',
          note: '委托 / 账户 committer 共用',
          items: [
            {
              kind: 'row',
              items: [
                { kind: 'queue', label: '2005 水位查询', names: ['seq-query-2005'] },
                { kind: 'queue', label: '2006 水位响应', names: ['seq-query-resp-2006'] },
              ],
            },
          ],
        },
      ],
    },
    {
      id: 'seq-account',
      title: '来自账户 / admin 模块',
      sections: [
        {
          id: 'seq-account-wal',
          title: '2007 WAL 追加',
          note: '冻结回执 / APPLY_ORDER journal 先落 WAL',
          items: [{ kind: 'queue', label: '回执 WAL 追加', names: ['seq-ack-2007'] }],
        },
        {
          id: 'seq-admin-wal',
          title: '2008 WAL 追加',
          note: 'admin 充提先落 WAL 再发 2009',
          items: [{ kind: 'queue', label: '充提 WAL 追加', names: ['seq-admin-2008'] }],
        },
      ],
    },
  ],
};

const FLOW_CHANNELS: FlowChannelSpec[] = [
  {
    id: 'freeze-2002',
    dir: 'to-account',
    queue: { kind: 'queue', label: '冻结账单', names: ['freeze-2002'] },
  },
  {
    id: 'freeze-ack-2003',
    dir: 'to-order',
    queue: { kind: 'queue', label: '冻结回执', names: ['freeze-ack-2003'] },
  },
  {
    id: 'settle-2004',
    dir: 'to-account',
    queue: { kind: 'queue', label: '清算账单', names: ['settle-2004'] },
  },
];

const FLOW_LEGS = [
  {
    id: 'order-seq',
    tone: 'order' as const,
    from: '委托模块',
    to: '序列号模块',
    detail: 'WAL 2001 追加 ↓ · 水位查询 2005 ↓ / 响应 2006 ↑',
  },
  {
    id: 'account-seq',
    tone: 'account' as const,
    from: '账户模块',
    to: '序列号模块',
    detail: 'WAL 2007 追加 ↓ · 水位查询 2005 ↓ / 响应 2006 ↑',
  },
];

function matchFlowQueues(
  item: FlowQueueStep,
  byName: Map<string, QueueBacklog>,
): QueueBacklog[] {
  if (item.prefix) {
    return [...byName.values()].filter((queue) => queue.name.startsWith(item.prefix!));
  }
  return (item.names ?? [])
    .map((name) => byName.get(name))
    .filter((queue): queue is QueueBacklog => queue !== undefined);
}

function flowQueueTooltip(entries: QueueBacklog[]): string {
  if (entries.length === 0) {
    return '队列未注册：主链路埋点可能未开启，或后端尚未启动。';
  }
  return entries
    .map(
      (queue) =>
        `${queue.name}（${KIND_LABEL[queue.kind]} · ${
          queue.unit === 'bytes' ? '字节' : '条目'
        }）\n当前 ${formatDepth(queue.depth, queue.unit)} / ${
          queue.capacity > 0 ? formatDepth(queue.capacity, queue.unit) : '容量 --'
        }\n峰值 ${formatDepth(queue.peakDepth, queue.unit)} @ ${timeOfDay(
          queue.peakAtMillis,
        )}${queue.connected ? '' : '\n未连接：Aeron 还没有订阅 image。'}`,
    )
    .join('\n\n');
}

function FlowStepNode({
  item,
  byName,
}: {
  item: FlowStep;
  byName: Map<string, QueueBacklog>;
}) {
  if (item.kind === 'stage') {
    return (
      <div className="monitor-flow-stage-chip">
        <b>{item.label}</b>
        <em title={item.sub}>{item.sub}</em>
      </div>
    );
  }
  if (item.kind === 'port') {
    return (
      <div className={`monitor-flow-port dir-${item.dir} tone-${item.tone ?? 'seq'}`}>
        <span className="monitor-flow-port-arrow" aria-hidden="true">
          {item.dir === 'in' ? '←' : '→'}
        </span>
        <b>{item.label}</b>
        <em>{item.sub}</em>
      </div>
    );
  }
  if (item.kind === 'io') {
    return (
      <div className={`monitor-flow-io dir-${item.dir}`}>
        <span className="monitor-flow-io-dot" aria-hidden="true" />
        <b>{item.label}</b>
        <em>{item.sub}</em>
      </div>
    );
  }
  if (item.kind === 'row') {
    return (
      <div className="monitor-flow-step-row">
        {item.items.map((child, index) => (
          <FlowStepNode item={child} byName={byName} key={`row-${index}`} />
        ))}
      </div>
    );
  }
  return <FlowQueueNode item={item} byName={byName} variant="compact" />;
}

function FlowQueueNode({
  item,
  byName,
  variant,
}: {
  item: FlowQueueStep;
  byName: Map<string, QueueBacklog>;
  variant: 'compact' | 'channel';
}) {
  const entries = matchFlowQueues(item, byName);
  const group = sumQueues(entries);
  const state = queueState(group);
  const variantClass = variant === 'channel' ? 'is-channel' : 'is-compact';

  if (item.prefix && entries.length > 1) {
    const missing = Math.max(0, (item.expect ?? entries.length) - entries.length);
    const percent = percentText(group);
    const ratio = ratioPercent(group);
    return (
      <div
        className={`monitor-flow-queue-group ${variantClass} state-${state}`}
        title={flowQueueTooltip(entries)}
      >
        <div className="monitor-flow-queue-group-head">
          <b>{item.label}</b>
          <span className="monitor-flow-queue-group-total">
            {group.connected ? formatDepth(group.depth, group.unit) : '未连接'}
            {percent !== null && <em>{percent}</em>}
          </span>
        </div>
        <span className="monitor-flow-queue-group-note">
          {item.prefix}* ×{entries.length}
          {missing > 0 ? `（缺 ${missing} 路）` : ''}
        </span>
        <span className="monitor-flow-bar">
          <i style={{ width: `${ratio ?? 0}%` }} />
        </span>
        <div className="monitor-flow-queue-list">
          {entries.map((queue) => {
            const queueStatus = queueState(sumQueues([queue]));
            return (
              <div className="monitor-flow-queue-row" key={queue.name}>
                <i className={`monitor-flow-dot ${queueStatus}`} aria-hidden="true" />
                <span className="mono">{queue.name}</span>
                <span className="monitor-flow-queue-row-depth">
                  {queue.connected ? formatDepth(queue.depth, queue.unit) : '未连接'}
                </span>
              </div>
            );
          })}
        </div>
      </div>
    );
  }

  const queue = entries[0];
  const single = queue ? sumQueues([queue]) : group;
  const percent = queue ? percentText(single) : null;
  const ratio = queue ? ratioPercent(single) : null;
  return (
    <div
      className={`monitor-flow-queue ${variantClass} state-${state}`}
      title={
        queue
          ? flowQueueTooltip([queue])
          : `${item.label}：未注册，队列明细中也未返回该队列。`
      }
    >
      <div className="monitor-flow-queue-head">
        <b>{item.label}</b>
        <span className="monitor-flow-queue-depth">
          <strong>
            {queue
              ? queue.connected
                ? formatDepth(queue.depth, queue.unit)
                : '未连接'
              : '--'}
          </strong>
          {percent !== null && <span>{percent}</span>}
        </span>
      </div>
      <span className="monitor-flow-bar">
        <i style={{ width: `${ratio ?? 0}%` }} />
      </span>
      <div className="monitor-flow-queue-foot">
        <span className="mono">{queue ? queue.name : '未注册'}</span>
        <span>
          {queue
            ? `${KIND_LABEL[queue.kind]} · ${STATE_LABEL[state]}`
            : STATE_LABEL.missing}
        </span>
      </div>
    </div>
  );
}

function FlowSectionBlock({
  section,
  byName,
}: {
  section: FlowSection;
  byName: Map<string, QueueBacklog>;
}) {
  return (
    <section className="monitor-flow-section">
      <div className="monitor-flow-section-head">
        <h5>{section.title}</h5>
        {section.note && <span>{section.note}</span>}
      </div>
      <div className="monitor-flow-steps">
        {section.items.map((item, index) => (
          <Fragment key={`${section.id}-${index}`}>
            {index > 0 && (
              <span className="monitor-flow-step-arrow" aria-hidden="true">
                ↓
              </span>
            )}
            <FlowStepNode item={item} byName={byName} />
          </Fragment>
        ))}
      </div>
    </section>
  );
}

function FlowModuleCard({
  module,
  byName,
  horizontal = false,
}: {
  module: FlowModuleSpec;
  byName: Map<string, QueueBacklog>;
  horizontal?: boolean;
}) {
  return (
    <article className={`monitor-flow-module tone-${module.tone}`}>
      <header className="monitor-flow-module-head">
        <span className="monitor-flow-module-badge">模块</span>
        <h3>{module.title}</h3>
        <em>{module.role}</em>
        <p>{module.note}</p>
      </header>
      <div
        className={`monitor-flow-module-body ${
          horizontal ? 'is-horizontal' : `cols-${module.columns.length}`
        }`}
      >
        {module.columns.map((column, columnIndex) => (
          <Fragment key={column.id}>
            {horizontal && columnIndex > 0 && (
              <span className="monitor-flow-column-arrow" aria-hidden="true">
                {columnIndex === 1 ? '→' : '←'}
              </span>
            )}
            <section className="monitor-flow-module-column">
              {column.title && (
                <h4 className="monitor-flow-column-title">{column.title}</h4>
              )}
              {column.sections.map((section) => (
                <FlowSectionBlock section={section} byName={byName} key={section.id} />
              ))}
            </section>
          </Fragment>
        ))}
      </div>
    </article>
  );
}

function FlowChannelNode({
  channel,
  byName,
}: {
  channel: FlowChannelSpec;
  byName: Map<string, QueueBacklog>;
}) {
  const toAccount = channel.dir === 'to-account';
  return (
    <div className={`monitor-flow-channel ${toAccount ? 'to-account' : 'to-order'}`}>
      <div className="monitor-flow-channel-route">
        <b>委托 / 撮合</b>
        <i aria-hidden="true">{toAccount ? '⟶' : '⟵'}</i>
        <b>账户</b>
      </div>
      <FlowQueueNode item={channel.queue} byName={byName} variant="channel" />
    </div>
  );
}

function FlowDiagram({ queues }: { queues: QueueBacklog[] }) {
  const byName = useMemo(() => {
    const map = new Map<string, QueueBacklog>();
    for (const queue of queues) {
      map.set(queue.name, queue);
    }
    return map;
  }, [queues]);

  const extraQueues = useMemo(() => {
    const placed = new Set<string>();
    const collect = (steps: FlowStep[]) => {
      for (const step of steps) {
        if (step.kind === 'queue') {
          for (const queue of matchFlowQueues(step, byName)) {
            placed.add(queue.name);
          }
        } else if (step.kind === 'row') {
          collect(step.items);
        }
      }
    };
    for (const module of [ORDER_MODULE, ACCOUNT_MODULE, SEQ_MODULE]) {
      for (const column of module.columns) {
        for (const section of column.sections) {
          collect(section.items);
        }
      }
    }
    for (const channel of FLOW_CHANNELS) {
      collect([channel.queue]);
    }
    return [...byName.values()]
      .filter((queue) => !placed.has(queue.name))
      .map(
        (queue): FlowQueueStep => ({
          kind: 'queue',
          label: queueDescription(queue.name),
          names: [queue.name],
        }),
      );
  }, [byName]);

  return (
    <>
      <div className="monitor-flow-legend">
        <span>
          <i className="monitor-flow-dot empty" aria-hidden="true" />
          空闲
        </span>
        <span>
          <i className="monitor-flow-dot active" aria-hidden="true" />
          占用
        </span>
        <span>
          <i className="monitor-flow-dot busy" aria-hidden="true" />
          较高
        </span>
        <span>
          <i className="monitor-flow-dot full" aria-hidden="true" />
          高水位
        </span>
        <span>
          <i className="monitor-flow-dot offline" aria-hidden="true" />
          未连接
        </span>
        <span className="monitor-flow-legend-note">
          卡片位置即队列实际所在：模块内为进程内队列，模块之间为 Aeron 通道，序列号模块内为 WAL / 水位通道
        </span>
      </div>

      <div className="monitor-flow-board">
        <div className="monitor-flow-board-top">
          <FlowModuleCard module={ORDER_MODULE} byName={byName} />
          <div className="monitor-flow-channels">
            <span className="monitor-flow-channels-title">跨模块 Aeron 通道</span>
            {FLOW_CHANNELS.map((channel) => (
              <FlowChannelNode channel={channel} byName={byName} key={channel.id} />
            ))}
          </div>
          <FlowModuleCard module={ACCOUNT_MODULE} byName={byName} />
        </div>

        <div className="monitor-flow-board-legs">
          {FLOW_LEGS.map((leg) => (
            <div className={`monitor-flow-leg tone-${leg.tone}`} key={leg.id}>
              <span className="monitor-flow-leg-route">
                <b>{leg.from}</b>
                <i aria-hidden="true">▼</i>
                <b>{leg.to}</b>
              </span>
              <span className="monitor-flow-leg-detail">{leg.detail}</span>
            </div>
          ))}
        </div>

        <FlowModuleCard module={SEQ_MODULE} byName={byName} horizontal />

        {extraQueues.length > 0 && (
          <section className="monitor-flow-extra">
            <div className="monitor-flow-extra-head">
              <b>其他队列</b>
              <span>未在上方模块 / 通道中映射，仍然实时采样</span>
            </div>
            <div className="monitor-flow-extra-list">
              {extraQueues.map((item) => (
                <FlowQueueNode
                  item={item}
                  byName={byName}
                  variant="compact"
                  key={item.names?.[0]}
                />
              ))}
            </div>
          </section>
        )}
      </div>
    </>
  );
}

/** 队列明细第一列：中文描述为主标题，后端注册名缩小到下一行。 */
function QueueNameCell({ name }: { name: string }) {
  const description = queueDescription(name);
  return (
    <div className="monitor-queue-name">
      <b>{description}</b>
      {description !== name && <em>{name}</em>}
    </div>
  );
}

export function RealtimeMonitorAdmin() {
  const [queues, setQueues] = useState<QueueBacklog[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [loadedAt, setLoadedAt] = useState<Date | null>(null);
  const [paused, setPaused] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [flowOpen, setFlowOpen] = useState(false);

  usePolling(
    async (signal) => {
      setLoading(true);
      try {
        const list = await fetchQueues(signal);
        if (!signal.aborted) {
          setQueues(list);
          setError(null);
          setLoadedAt(new Date());
        }
      } catch (loadError) {
        if (!signal.aborted && !isAbortError(loadError)) {
          setError(describeError(loadError));
        }
      } finally {
        if (!signal.aborted) {
          setLoading(false);
        }
      }
    },
    paused ? null : POLL_INTERVAL_MS,
    [paused, refreshNonce],
  );

  useEffect(() => {
    if (!flowOpen) {
      return;
    }
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setFlowOpen(false);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [flowOpen]);

  const orderedQueues = useMemo(
    () =>
      [...queues].sort(
        (left, right) =>
          queueOrderRank(left.name) - queueOrderRank(right.name) ||
          queueShard(left.name) - queueShard(right.name) ||
          left.name.localeCompare(right.name),
      ),
    [queues],
  );

  const activeCount = queues.filter((queue) => queue.connected && queue.depth > 0).length;
  const offlineCount = queues.filter((queue) => !queue.connected).length;
  const sampledAt = queues.reduce(
    (latest, queue) => Math.max(latest, queue.sampledAtMillis),
    0,
  );

  return (
    <section className="panel admin-panel monitor-panel">
      <div className="panel-header admin-panel-header">
        <div>
          <h2>实时监控</h2>
          <span className="panel-sub">
            主链路队列堆积 · GET /api/v1/admin/queues ·{' '}
            {paused ? '已暂停自动刷新' : `${POLL_INTERVAL_MS / 1000}s 自动刷新`}
          </span>
        </div>
        <div className="admin-header-actions">
          <button
            type="button"
            className={`admin-button ${paused ? 'primary' : ''}`}
            onClick={() => setPaused((value) => !value)}
          >
            {paused ? '继续刷新' : '暂停刷新'}
          </button>
          <button
            type="button"
            className="icon-button"
            title="立即刷新队列"
            aria-label="立即刷新队列"
            disabled={loading}
            onClick={() => setRefreshNonce((value) => value + 1)}
          >
            <RefreshIcon spinning={loading} />
          </button>
        </div>
      </div>

      {error && <div className="admin-error">队列数据读取失败：{error}</div>}

      <div className="admin-summary monitor-summary">
        <span>
          <i
            className={`monitor-live-dot ${paused ? 'paused' : error ? 'error' : ''}`}
          />
          {paused ? '已暂停' : '实时刷新中'}
        </span>
        <span>
          队列 <b>{queues.length}</b> 条
        </span>
        <span>
          非空 <b>{activeCount}</b> 条
        </span>
        <span>
          Aeron 未连接 <b>{offlineCount}</b> 条
        </span>
        <span className="admin-summary-note">
          {sampledAt ? `采样 ${timeOfDay(sampledAt)}` : '尚无采样'}
          {loadedAt ? ` · 刷新 ${loadedAt.toLocaleTimeString('zh-CN', { hour12: false })}` : ''}
        </span>
      </div>

      <div className="monitor-body">
        {queues.length === 0 && (
          <div className="admin-empty">
            {loading
              ? '读取队列数据…'
              : '未获取到队列数据：确认后端已启动，且 app.metrics.queues.enabled=true。'}
          </div>
        )}

        {queues.length > 0 && (
          <>
            <div className="monitor-table-block">
              <div className="monitor-table-head">
                <h3>队列明细</h3>
                <span>按主链路顺序 · 逐队列当前值 / 容量 / 峰值 / 最后活动时间</span>
                <button
                  type="button"
                  className="admin-button monitor-flow-button"
                  aria-haspopup="dialog"
                  onClick={() => setFlowOpen(true)}
                >
                  <FlowIcon />
                  查看撮合流程图
                </button>
              </div>
              <div className="admin-table-wrap monitor-table-wrap">
                <table className="admin-table monitor-table">
                  <thead>
                    <tr>
                      <th className="align-right">序号</th>
                      <th>队列</th>
                      <th>类型</th>
                      <th className="align-right">当前</th>
                      <th className="align-right">占比</th>
                      <th className="align-right">容量</th>
                      <th className="align-right">峰值</th>
                      <th>峰值时间</th>
                      <th>状态</th>
                    </tr>
                  </thead>
                  <tbody>
                    {orderedQueues.map((queue, rowIndex) => {
                      const group = sumQueues([queue]);
                      const state = queueState(group);
                      const percent = percentText(group);
                      return (
                        <tr key={queue.name}>
                          <td className="mono align-right muted">{rowIndex + 1}</td>
                          <td>
                            <QueueNameCell name={queue.name} />
                          </td>
                          <td>
                            <span className="admin-type">{KIND_LABEL[queue.kind]}</span>
                          </td>
                          <td className="mono align-right">
                            {formatDepth(queue.depth, queue.unit)}
                          </td>
                          <td className="mono align-right muted">
                            {percent ?? '--'}
                          </td>
                          <td className="mono align-right muted">
                            {queue.capacity > 0
                              ? formatDepth(queue.capacity, queue.unit)
                              : '--'}
                          </td>
                          <td className="mono align-right">
                            {formatDepth(queue.peakDepth, queue.unit)}
                          </td>
                          <td className="mono muted">{timeOfDay(queue.peakAtMillis)}</td>
                          <td>
                            <span className={`monitor-state ${state}`}>
                              {STATE_LABEL[state]}
                            </span>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          </>
        )}
      </div>

      {flowOpen && (
        <div
          className="modal-backdrop"
          role="presentation"
          onClick={() => setFlowOpen(false)}
        >
          <div
            className="modal-card monitor-flow-card"
            role="dialog"
            aria-modal="true"
            aria-labelledby="monitor-flow-title"
            onClick={(event) => event.stopPropagation()}
          >
            <div className="modal-head">
              <div>
                <h2 id="monitor-flow-title">订单撮合流程图</h2>
                <p className="modal-sub">
                  三个对象模块：委托 / 撮合、账户、序列号；箭头为模块之间的
                  Aeron 流，队列卡片放在队列实际所在位置。当前值、占比和颜色随
                  5s 轮询刷新；按 Esc 或点击遮罩关闭。
                </p>
              </div>
              <button
                type="button"
                className="modal-close"
                aria-label="关闭流程图"
                onClick={() => setFlowOpen(false)}
              >
                ×
              </button>
            </div>
            <div className="modal-body monitor-flow-body">
              <FlowDiagram queues={queues} />
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
