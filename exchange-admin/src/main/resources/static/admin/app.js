'use strict';

/**
 * Matching Flash 管理后台「实时监控」页面。
 *
 * 数据来自 admin 聚合接口 GET /api/admin/queues：
 *   { enabled, timestamp, sources: [{ service, url, reachable, error,
 *     queues: [{ name, records, capacity, utilization }] }] }
 *
 * 页面按 5 秒自动刷新；只把接口返回值渲染为文本节点，避免把队列名/错误信息当作 HTML。
 */
const POLL_INTERVAL_MS = 5000;
const REQUEST_TIMEOUT_MS = 10000;
const API_URL = '/api/admin/queues';

const SERVICE_ORDER = ['wal', 'gateway', 'order', 'account'];
const SERVICE_LABELS = {
  wal: 'WAL',
  gateway: 'Gateway',
  order: 'Order',
  account: 'Account',
};

/** 队列中文说明（未收录的队列回退为接口返回的注册名）。 */
const EXACT_DESCRIPTIONS = {
  'order-submit-wal-aeron': 'Order Submit WAL Aeron 入口队列（Gateway 新单/撤单 → WAL）',
  'order-freeze-ack-wal-aeron': 'Order Freeze-Ack WAL Aeron 入口队列（Account 冻结回执 → WAL → Order update）',
  'account-freeze-wal-aeron': 'Account Freeze WAL Aeron 入口队列（Order insert 新单冻结 → WAL）',
  'account-settle-wal-aeron': 'Account Settle WAL Aeron 入口队列（Order update 解冻/结算 + Admin 充值 → WAL）',
  'wal-order-queue-records': 'Order WAL 入口已消费记录（累计）',
  'wal-order-queue-persisted-records': 'Order WAL 已落盘记录（累计）',
  'wal-order-queue-distributed-records': 'Order WAL 已分发记录（累计）',
  'wal-account-queue-records': 'Account WAL 入口已消费记录（累计）',
  'wal-account-queue-persisted-records': 'Account WAL 已落盘记录（累计）',
  'wal-account-queue-distributed-records': 'Account WAL 已分发记录（累计）',
  'wal-freeze-ack-watermark-records': 'WAL freeze-ack 水位平衡计数器（当前剩余 Account 命令配额，可为负）',
  'wal-freeze-watermark-records': 'WAL freeze 水位平衡计数器（当前剩余可占位 newOrder 记录数）',
  'wal-settle-watermark-records': 'WAL settle 水位平衡计数器（当前剩余可占位 FREEZE_ACK/cancel 记录数）',
  'account-funds-flow-aeron': 'Account 资金流水 Aeron 队列（Account → History）',
  'marketdata-tick-aeron': '行情 Aeron 队列（Order update → MarketData）',
  'history-questdb': 'QuestDB 历史写入 RingBuffer',
  'history-kafka': 'Kafka 历史写入 RingBuffer',
  'wal-errors': 'WAL 错误数（累计）',
  'gateway-batch-http-active': 'batchTest HTTP 活跃请求',
  'gateway-batch-http-queue': 'batchTest HTTP 排队请求',
};

const PATTERN_DESCRIPTIONS = [
  [/^order-insert-slot-(\d+)-aeron$/, (match) => `Order Slot ${match[1]} insert 入口 Aeron 队列（WAL → Order，newOrder）`],
  [/^order-update-slot-(\d+)-aeron$/, (match) => `Order Slot ${match[1]} update 入口 Aeron 队列（WAL → Order，freezeAck/cancelOrder）`],
  [/^account-slot-(\d+)-aeron$/, (match) => `Account Slot ${match[1]} 命令 Aeron 队列（WAL → Account）`],
  [/^order-result-(\d+)-aeron$/, (match) => `Order Slot ${match[1]} 结果 Aeron 队列（Order → Gateway）`],
  [/^order-slot-(\d+)-history-aeron$/, (match) => `Order Slot ${match[1]} 委托终态历史 Aeron 队列（Order → History）`],
  [/^order-slot-(\d+)-trade-aeron$/, (match) => `Order Slot ${match[1]} 撮合成交历史 Aeron 队列（Order → History）`],
  [/^wal-order-slot-(\d+)-writer-pending-records$/, (match) => `Order Slot ${match[1]} 待 force 记录`],
  [/^wal-order-slot-(\d+)-records$/, (match) => `Order Slot ${match[1]} 已分配 WAL 序列号（累计）`],
  [/^wal-order-slot-(\d+)-ring$/, (match) => `Order Slot ${match[1]} WAL Ring 占用`],
  [/^wal-account-slot-(\d+)-writer-pending-records$/, (match) => `Account Slot ${match[1]} 待 force 记录`],
  [/^wal-account-slot-(\d+)-records$/, (match) => `Account Slot ${match[1]} 已分配 WAL 序列号（累计）`],
  [/^wal-account-slot-(\d+)-ring$/, (match) => `Account Slot ${match[1]} WAL Ring 占用`],
  [/^order-slot-(\d+)-freeze-pending$/, (match) => `Order Slot ${match[1]} 冻结在途请求`],
  [/^order-slot-(\d+)-consumed-records$/, (match) => `Order Slot ${match[1]} 已消费记录（累计）`],
  [/^account-slot-(\d+)-consumed-records$/, (match) => `Account Slot ${match[1]} 已消费记录（累计）`],
  [/^account-slot-(\d+)$/, (match) => `Account Slot ${match[1]} apply Ring（仅独立使用 AccountEventLoop 时）`],
  [/^wal-(\d+)$/, (match) => `业务 WAL 待提交记录（旧 WalWriter，shard ${match[1]}）`],
  [/^order-matching-(.+)$/, (match) => `撮合 Disruptor Ring（${match[1]}，仅独立使用 MatchingEventLoop 时）`],
];

const state = {
  data: null,
  filter: 'all',
  paused: false,
  loading: false,
  error: '',
  lastUpdated: null,
  timer: null,
  controller: null,
};

const dom = {
  apiStatusDot: document.getElementById('apiStatusDot'),
  apiStatusText: document.getElementById('apiStatusText'),
  pauseButton: document.getElementById('pauseButton'),
  refreshButton: document.getElementById('refreshButton'),
  errorBanner: document.getElementById('errorBanner'),
  noticeBanner: document.getElementById('noticeBanner'),
  statTotal: document.getElementById('statTotal'),
  statBounded: document.getElementById('statBounded'),
  statHigh: document.getElementById('statHigh'),
  statServices: document.getElementById('statServices'),
  monitorSub: document.getElementById('monitorSub'),
  serviceFilters: document.getElementById('serviceFilters'),
  sourceStrip: document.getElementById('sourceStrip'),
  queueTable: document.getElementById('queueTable'),
  queueBody: document.getElementById('queueBody'),
  emptyState: document.getElementById('emptyState'),
  cumulativeTable: document.getElementById('cumulativeTable'),
  cumulativeBody: document.getElementById('cumulativeBody'),
  cumulativeEmptyState: document.getElementById('cumulativeEmptyState'),
};

/* ------------------------------------------------------------------ */
/* 格式化与计算                                                        */
/* ------------------------------------------------------------------ */

function serviceLabel(service) {
  return SERVICE_LABELS[service] || service || '未知服务';
}

function queueServiceRank(service) {
  const index = SERVICE_ORDER.indexOf(service);
  return index < 0 ? SERVICE_ORDER.length : index;
}

function compareQueueNames(left, right) {
  return left.localeCompare(right, 'en', { numeric: true, sensitivity: 'base' });
}

/**
 * 队列按下单主链的流转顺序排列：
 * Gateway 入口 → Order Submit / Freeze-Ack WAL Aeron 入口 → Order WAL 落盘/分发
 * → Order insert/update 入口 Aeron 队列 → Order Slot 接收与冻结
 * → Account Freeze / Settle WAL Aeron 入口 → Account WAL 落盘/分发
 * → Account Slot 入口 Aeron 队列 → Account Slot 处理 → 水位线读数
 * → Order/Account 结果、历史与行情输出 → 诊断。
 *
 * 同一阶段下的并行 Slot 相邻展示，组内按自然序号排序；回执与结算会再次经过
 * Order/Account WAL，但同一队列只展示一条，放在首次经过的位置。
 * 必须与后端 QueueMonitorService.QUEUE_FLOW_ORDER 保持一致。
 * 未匹配的队列排在末尾（按服务、名称排序），新增队列仍可被看到。
 */
const QUEUE_FLOW_ORDER = [
  /^gateway-batch-http-queue$/,
  /^gateway-batch-http-active$/,
  /^order-submit-wal-aeron$/,
  /^order-freeze-ack-wal-aeron$/,
  /^wal-order-queue-records$/,
  /^wal-order-slot-\d+-ring$/,
  /^wal-order-slot-\d+-writer-pending-records$/,
  /^wal-order-slot-\d+-records$/,
  /^wal-order-queue-persisted-records$/,
  /^wal-order-queue-distributed-records$/,
  /^order-insert-slot-\d+-aeron$/,
  /^order-update-slot-\d+-aeron$/,
  /^order-slot-\d+-consumed-records$/,
  /^order-slot-\d+-freeze-pending$/,
  /^account-freeze-wal-aeron$/,
  /^account-settle-wal-aeron$/,
  /^wal-account-queue-records$/,
  /^wal-account-slot-\d+-ring$/,
  /^wal-account-slot-\d+-writer-pending-records$/,
  /^wal-account-slot-\d+-records$/,
  /^wal-account-queue-persisted-records$/,
  /^wal-account-queue-distributed-records$/,
  /^account-slot-\d+-aeron$/,
  /^account-slot-\d+-consumed-records$/,
  /^wal-freeze-ack-watermark-records$/,
  /^wal-freeze-watermark-records$/,
  /^wal-settle-watermark-records$/,
  /^account-funds-flow-aeron$/,
  /^order-result-\d+-aeron$/,
  /^order-slot-\d+-history-aeron$/,
  /^order-slot-\d+-trade-aeron$/,
  /^marketdata-tick-aeron$/,
  /^history-questdb$/,
  /^history-kafka$/,
  /^wal-errors$/,
  /^wal-\d+$/,
  /^order-matching-.+$/,
  /^account-slot-\d+$/,
];

const UNKNOWN_QUEUE_FLOW_RANK = QUEUE_FLOW_ORDER.length;

function queueFlowRank(name) {
  for (let index = 0; index < QUEUE_FLOW_ORDER.length; index++) {
    if (QUEUE_FLOW_ORDER[index].test(name)) {
      return index;
    }
  }
  return UNKNOWN_QUEUE_FLOW_RANK;
}

function compareQueueRows(left, right) {
  return queueFlowRank(left.queue.name) - queueFlowRank(right.queue.name)
    || queueServiceRank(left.service) - queueServiceRank(right.service)
    || compareQueueNames(left.queue.name, right.queue.name);
}

/**
 * 只增不减的累计计数指标：显示在独立列表中，不参与容量占用比例。
 * 当前用于 WAL 入口/落盘/分发累计、Slot WAL 序列号与已消费记录、WAL 错误数。
 * capacity 缺失但在途的指标（待冻结、HTTP 排队等）不在此列，仍留在队列表。
 */
const CUMULATIVE_METRIC_PATTERNS = [
  /^wal-(?:order|account)-queue-(?:records|persisted-records|distributed-records)$/,
  /^wal-(?:order|account)-slot-\d+-records$/,
  /^wal-errors$/,
  /^(?:order|account)-slot-\d+-consumed-records$/,
];

function isCumulativeMetric(name) {
  return CUMULATIVE_METRIC_PATTERNS.some((pattern) => pattern.test(name));
}

/** 三条 WAL 水位线的当前读数指标（值可为负，表示对应配额已透支）。 */
const WATERMARK_METRIC_PATTERN = /^wal-(?:freeze-ack|freeze|settle)-watermark-records$/;

function isWatermarkMetric(name) {
  return WATERMARK_METRIC_PATTERN.test(name);
}

/** 无定义容量、但表示当前值的指标在队列表中的标签。 */
function unboundedMetricLabel(name) {
  if (isWatermarkMetric(name)) {
    return '剩余';
  }
  return /^order-slot-\d+-freeze-pending$/.test(name) ? '在途' : '无界';
}

function describeQueue(name) {
  if (Object.prototype.hasOwnProperty.call(EXACT_DESCRIPTIONS, name)) {
    return EXACT_DESCRIPTIONS[name];
  }
  for (const [pattern, describe] of PATTERN_DESCRIPTIONS) {
    const match = pattern.exec(name);
    if (match) {
      return describe(match);
    }
  }
  return name;
}

function ratioOf(queue) {
  if (!Number.isFinite(queue.capacity) || queue.capacity <= 0) {
    return null;
  }
  if (!Number.isFinite(queue.records) || queue.records < 0) {
    return null;
  }
  if (Number.isFinite(queue.utilization) && queue.utilization >= 0) {
    return queue.utilization;
  }
  return queue.records / queue.capacity;
}

function ratioTone(ratio) {
  if (ratio === null) {
    return 'none';
  }
  if (ratio >= 1) {
    return 'danger';
  }
  if (ratio >= 0.8) {
    return 'warn';
  }
  return ratio > 0 ? 'ok' : 'idle';
}

function trimZeros(text) {
  if (!text.includes('.')) {
    return text;
  }
  return text.replace(/0+$/, '').replace(/\.$/, '');
}

function formatPercent(ratio) {
  if (ratio === null || !Number.isFinite(ratio)) {
    return '—';
  }
  const percent = ratio * 100;
  if (percent > 0 && percent < 0.1) {
    return '<0.1%';
  }
  const digits = percent < 10 ? 2 : 1;
  return `${trimZeros(percent.toFixed(digits))}%`;
}

function formatInteger(value) {
  if (!Number.isFinite(value) || value < 0) {
    return '—';
  }
  return Math.round(value).toLocaleString('zh-CN');
}

/** 允许负数的整数展示（水位线读数可能为负）。 */
function formatSignedInteger(value) {
  if (!Number.isFinite(value)) {
    return '—';
  }
  return Math.round(value).toLocaleString('zh-CN');
}

/** Aeron 传输队列的名称统一以 -aeron 结尾，展示和采样单位都是字节。 */
function isAeronQueue(name) {
  return /-aeron$/.test(name);
}

function formatByteSize(value) {
  if (!Number.isFinite(value) || value < 0) {
    return '—';
  }
  if (value < 1024) {
    return `${Math.round(value)} B`;
  }
  if (value < 1024 * 1024) {
    return `${trimZeros((value / 1024).toFixed(1))} KB`;
  }
  if (value < 1024 * 1024 * 1024) {
    return `${trimZeros((value / (1024 * 1024)).toFixed(2))} MB`;
  }
  return `${trimZeros((value / (1024 * 1024 * 1024)).toFixed(2))} GB`;
}

function formatClock(date) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
    return '';
  }
  return date.toLocaleTimeString('zh-CN', { hour12: false });
}

function colorClock(value) {
  if (!value) {
    return '';
  }
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '' : formatClock(date);
}

function stripScheme(url) {
  if (!url) {
    return '未配置';
  }
  return url.replace(/^https?:\/\//i, '');
}

function flattenQueues(data, filter) {
  if (!data || !data.enabled) {
    return [];
  }
  const rows = [];
  for (const source of data.sources) {
    if (filter !== 'all' && source.service !== filter) {
      continue;
    }
    for (const queue of source.queues) {
      rows.push({ service: source.service, source, queue });
    }
  }
  rows.sort(compareQueueRows);
  return rows;
}

function totalQueueCount(data) {
  if (!data) {
    return 0;
  }
  return data.sources.reduce((sum, source) => sum + source.queues.length, 0);
}

/* ------------------------------------------------------------------ */
/* 登录态（JWT，由 /admin/auth.js 提供）                               */
/* ------------------------------------------------------------------ */

function authHeaders() {
  if (window.MFAdminAuth) {
    return window.MFAdminAuth.authorizedHeaders();
  }
  return { Accept: 'application/json' };
}

/* ------------------------------------------------------------------ */
/* 渲染                                                               */
/* ------------------------------------------------------------------ */

function render() {
  ensureValidFilter();
  renderApiStatus();
  renderBanners();
  renderSummary();
  renderFilters();
  renderSourceStrip();
  renderTable();
  renderMeta();
  renderControls();
}

function ensureValidFilter() {
  if (state.filter === 'all' || !state.data) {
    return;
  }
  if (!state.data.sources.some((source) => source.service === state.filter)) {
    state.filter = 'all';
  }
}

function renderApiStatus() {
  dom.apiStatusDot.className = 'status-dot';
  if (state.error) {
    dom.apiStatusDot.classList.add('error');
    dom.apiStatusText.textContent = 'Admin API 读取失败';
    return;
  }
  if (state.data && state.data.enabled) {
    dom.apiStatusDot.classList.add('ok');
    dom.apiStatusText.textContent = 'Admin API 已连接';
    return;
  }
  if (state.data) {
    dom.apiStatusDot.classList.add('ok');
    dom.apiStatusText.textContent = 'Admin API 已连接（监控关闭）';
    return;
  }
  dom.apiStatusDot.classList.add('pending');
  dom.apiStatusText.textContent = state.loading ? 'Admin API 连接中…' : '等待队列数据…';
}

function renderBanners() {
  if (state.error) {
    dom.errorBanner.textContent = state.error;
    dom.errorBanner.hidden = false;
  } else {
    dom.errorBanner.hidden = true;
  }

  if (state.data && !state.data.enabled) {
    dom.noticeBanner.textContent =
      '队列监控未启用（exchange.admin.queue-monitor.enabled=false），页面不会查询各服务队列。';
    dom.noticeBanner.hidden = false;
  } else {
    dom.noticeBanner.hidden = true;
  }
}

function renderSummary() {
  dom.statHigh.classList.remove('is-warn', 'is-danger');
  dom.statServices.classList.remove('is-warn', 'is-danger');

  if (!state.data || !state.data.enabled) {
    dom.statTotal.textContent = '—';
    dom.statBounded.textContent = '—';
    dom.statHigh.textContent = '—';
    dom.statServices.textContent = '—';
    return;
  }

  let bounded = 0;
  let high = 0;
  let critical = 0;
  let reachable = 0;
  for (const source of state.data.sources) {
    if (source.reachable) {
      reachable += 1;
    }
    for (const queue of source.queues) {
      const ratio = ratioOf(queue);
      if (ratio !== null) {
        bounded += 1;
        if (ratio >= 0.8) {
          high += 1;
        }
        if (ratio >= 1) {
          critical += 1;
        }
      }
    }
  }

  dom.statTotal.textContent = formatInteger(totalQueueCount(state.data));
  dom.statBounded.textContent = formatInteger(bounded);
  dom.statHigh.textContent = formatInteger(high);
  dom.statServices.textContent = `${reachable} / ${state.data.sources.length}`;
  dom.statHigh.classList.toggle('is-warn', high > 0 && critical === 0);
  dom.statHigh.classList.toggle('is-danger', critical > 0);
  dom.statServices.classList.toggle(
    'is-warn',
    reachable < state.data.sources.length && reachable > 0,
  );
  dom.statServices.classList.toggle(
    'is-danger',
    state.data.sources.length > 0 && reachable === 0,
  );
}

function createFilterButton(service, label, count, reachable) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = `filter-btn${state.filter === service ? ' active' : ''}`;
  button.dataset.service = service;
  button.setAttribute('aria-pressed', state.filter === service ? 'true' : 'false');
  if (reachable === false) {
    button.classList.add('down');
    button.title = `${label} 不可达`;
  }

  const dot = document.createElement('i');
  dot.className = `filter-dot${reachable === false ? ' down' : ' ok'}`;
  dot.setAttribute('aria-hidden', 'true');
  if (reachable !== null) {
    button.append(dot);
  }

  const text = document.createElement('span');
  text.textContent = label;
  const badge = document.createElement('em');
  badge.textContent = formatInteger(count);
  button.append(text, badge);
  return button;
}

function renderFilters() {
  dom.serviceFilters.replaceChildren();
  if (!state.data || !state.data.enabled || state.data.sources.length === 0) {
    return;
  }
  dom.serviceFilters.append(
    createFilterButton('all', '全部', totalQueueCount(state.data), null),
  );
  const sources = [...state.data.sources].sort(
    (left, right) => queueServiceRank(left.service) - queueServiceRank(right.service),
  );
  for (const source of sources) {
    dom.serviceFilters.append(
      createFilterButton(
        source.service,
        serviceLabel(source.service),
        source.queues.length,
        source.reachable,
      ),
    );
  }
}

function renderSourceStrip() {
  dom.sourceStrip.replaceChildren();
  if (!state.data || !state.data.enabled || state.data.sources.length === 0) {
    dom.sourceStrip.hidden = true;
    return;
  }
  dom.sourceStrip.hidden = false;
  const sources = [...state.data.sources].sort(
    (left, right) => queueServiceRank(left.service) - queueServiceRank(right.service),
  );
  for (const source of sources) {
    const pill = document.createElement('div');
    pill.className = `source-pill${source.reachable ? ' ok' : ' down'}`;

    const dot = document.createElement('i');
    dot.className = `source-dot ${source.reachable ? 'ok' : 'down'}`;
    dot.setAttribute('aria-hidden', 'true');
    pill.append(dot);

    const name = document.createElement('strong');
    name.textContent = serviceLabel(source.service);
    pill.append(name);

    const meta = document.createElement('span');
    meta.className = 'source-meta';
    if (source.reachable) {
      meta.textContent = `${stripScheme(source.url)} · ${source.queues.length} 条`;
      pill.title = `${source.url} · 可达`;
    } else {
      meta.textContent = `不可达${source.error ? ' · ' + source.error : ''}`;
      pill.title = `${source.url || '未配置地址'} · ${source.error || '服务不可达'}`;
    }
    pill.append(meta);
    dom.sourceStrip.append(pill);
  }
}

function createCell(className) {
  const cell = document.createElement('td');
  if (className) {
    cell.className = className;
  }
  return cell;
}

function createIndexCell(index) {
  const indexCell = createCell('align-right col-index');
  const indexValue = document.createElement('span');
  indexValue.className = 'queue-index';
  indexValue.textContent = String(index);
  indexCell.append(indexValue);
  return indexCell;
}

function createNameCell(queue) {
  const nameCell = createCell();
  const nameWrap = document.createElement('div');
  nameWrap.className = 'queue-name';
  const description = describeQueue(queue.name);
  if (description !== queue.name) {
    const label = document.createElement('span');
    label.className = 'queue-label';
    label.textContent = description;
    const code = document.createElement('code');
    code.className = 'queue-code';
    code.textContent = queue.name;
    nameWrap.append(label, code);
  } else {
    const code = document.createElement('code');
    code.className = 'queue-code only';
    code.textContent = queue.name;
    nameWrap.append(code);
  }
  nameCell.append(nameWrap);
  return nameCell;
}

function createServiceCell(service) {
  const serviceCell = createCell();
  const serviceTag = document.createElement('span');
  serviceTag.className = 'service-tag';
  serviceTag.dataset.service = service;
  serviceTag.textContent = serviceLabel(service);
  serviceCell.append(serviceTag);
  return serviceCell;
}

function createQueueRow(service, queue, index) {
  const row = document.createElement('tr');
  const capacity = queue.capacity;
  const byteQueue = isAeronQueue(queue.name);
  const hasCapacity = Number.isFinite(capacity) && capacity > 0;
  if (!hasCapacity) {
    row.classList.add('is-unbounded');
  }

  const capacityCell = createCell('align-right');
  if (hasCapacity) {
    const capacityValue = document.createElement('span');
    capacityValue.className = 'number';
    capacityValue.textContent = byteQueue
      ? formatByteSize(capacity)
      : formatInteger(capacity);
    if (byteQueue) {
      capacityValue.title = `当前 Aeron 流控窗口：${formatInteger(capacity)} 字节`;
    }
    capacityCell.append(capacityValue);
  } else {
    const marker = document.createElement('span');
    marker.className = 'tag-soft';
    if (byteQueue) {
      marker.textContent = '未连接';
      marker.title = '未检测到该 Aeron 流的发布与订阅计数器，可能服务未启动或尚未连接';
    } else {
      const label = unboundedMetricLabel(queue.name);
      marker.textContent = label;
      marker.title = label === '在途'
        ? '当前在途请求数，未定义容量'
        : label === '剩余'
          ? '水位线当前读数（剩余可占位/可消费配额），可为负；未定义容量'
          : '该指标没有定义容量，因此不计算占用比例';
    }
    capacityCell.append(marker);
  }

  const watermark = isWatermarkMetric(queue.name);
  const usedCell = createCell('align-right');
  if (Number.isFinite(queue.records) && (queue.records >= 0 || watermark)) {
    const usedValue = document.createElement('span');
    usedValue.className = 'number';
    usedValue.textContent = byteQueue
      ? formatByteSize(queue.records)
      : watermark
        ? formatSignedInteger(queue.records)
        : formatInteger(queue.records);
    if (byteQueue) {
      usedValue.title = `未消费字节：${formatInteger(queue.records)} 字节`;
    } else if (watermark) {
      usedValue.title = `水位线当前读数：${formatSignedInteger(queue.records)}`;
    }
    usedCell.append(usedValue);
  } else {
    const unavailable = document.createElement('span');
    unavailable.className = 'muted-value';
    unavailable.textContent = '—';
    usedCell.append(unavailable);
  }

  const ratioCell = createCell('align-right');
  const ratio = ratioOf(queue);
  if (ratio === null) {
    const unavailable = document.createElement('span');
    unavailable.className = 'muted-value';
    unavailable.textContent = '—';
    unavailable.title = hasCapacity
      ? '使用大小不可用，无法计算占比'
      : (byteQueue ? 'Aeron 流未连接，无法计算占比' : '该指标没有定义容量，因此不计算占用比例');
    ratioCell.append(unavailable);
  } else {
    const tone = ratioTone(ratio);
    const ratioWrap = document.createElement('div');
    ratioWrap.className = 'ratio-cell';

    const bar = document.createElement('div');
    bar.className = 'ratio-bar';
    bar.setAttribute('aria-hidden', 'true');
    const fill = document.createElement('div');
    fill.className = `ratio-fill ${tone}`;
    fill.style.width = `${Math.min(100, Math.max(0, ratio * 100))}%`;
    bar.append(fill);

    const text = document.createElement('span');
    text.className = `ratio-text ${tone}`;
    text.textContent = formatPercent(ratio);
    if (ratio > 1) {
      const usedText = byteQueue
        ? formatByteSize(queue.records)
        : formatInteger(queue.records);
      const capacityText = byteQueue
        ? formatByteSize(capacity)
        : formatInteger(capacity);
      text.title = `使用大小 ${usedText} / 定义大小 ${capacityText}，已超过定义容量`;
    }

    ratioWrap.append(bar, text);
    ratioCell.append(ratioWrap);
  }

  row.append(
    createIndexCell(index),
    createNameCell(queue),
    createServiceCell(service),
    capacityCell,
    usedCell,
    ratioCell);
  return row;
}

function createCumulativeRow(service, queue, index) {
  const row = document.createElement('tr');
  const valueCell = createCell('align-right');
  if (Number.isFinite(queue.records) && queue.records >= 0) {
    const value = document.createElement('span');
    value.className = 'number';
    value.textContent = formatInteger(queue.records);
    valueCell.append(value);
  } else {
    const unavailable = document.createElement('span');
    unavailable.className = 'muted-value';
    unavailable.textContent = '—';
    valueCell.append(unavailable);
  }
  row.append(
    createIndexCell(index),
    createNameCell(queue),
    createServiceCell(service),
    valueCell);
  return row;
}

function emptyMessage(kind) {
  if (!state.data) {
    return state.loading ? '正在读取队列数据…' : '暂无队列数据。';
  }
  if (!state.data.enabled) {
    return '队列监控未启用：exchange.admin.queue-monitor.enabled=false。';
  }
  if (state.data.sources.length === 0) {
    return '已启用队列监控，但未配置监控来源，请检查 exchange.admin.queue-monitor.* 配置。';
  }
  if (state.filter !== 'all') {
    const source = state.data.sources.find((item) => item.service === state.filter);
    if (source && !source.reachable) {
      return `服务 ${serviceLabel(source.service)} 不可达${source.error ? '：' + source.error : ''}。`;
    }
    return kind === 'cumulative'
      ? `服务 ${serviceLabel(state.filter)} 暂无累计计数指标。`
      : `服务 ${serviceLabel(state.filter)} 暂无可展示的队列指标。`;
  }
  const anyReachable = state.data.sources.some((source) => source.reachable);
  if (!anyReachable) {
    return '所有监控服务均不可达，请确认 WAL / Gateway / Order / Account 服务已启动。';
  }
  return kind === 'cumulative'
    ? '暂未获取到累计计数指标。'
    : '暂未获取到队列占用指标。';
}

function renderQueueTable(rows) {
  dom.queueBody.replaceChildren();
  if (rows.length === 0) {
    dom.queueTable.hidden = true;
    dom.emptyState.hidden = false;
    dom.emptyState.textContent = emptyMessage('queue');
    return;
  }
  dom.emptyState.hidden = true;
  dom.queueTable.hidden = false;
  const fragment = document.createDocumentFragment();
  for (const [index, { service, queue }] of rows.entries()) {
    fragment.append(createQueueRow(service, queue, index + 1));
  }
  dom.queueBody.append(fragment);
}

function renderCumulativeTable(rows) {
  dom.cumulativeBody.replaceChildren();
  if (rows.length === 0) {
    dom.cumulativeTable.hidden = true;
    dom.cumulativeEmptyState.hidden = false;
    dom.cumulativeEmptyState.textContent = emptyMessage('cumulative');
    return;
  }
  dom.cumulativeEmptyState.hidden = true;
  dom.cumulativeTable.hidden = false;
  const fragment = document.createDocumentFragment();
  for (const [index, { service, queue }] of rows.entries()) {
    fragment.append(createCumulativeRow(service, queue, index + 1));
  }
  dom.cumulativeBody.append(fragment);
}

function renderTable() {
  const allRows = flattenQueues(state.data, state.filter);
  const rows = [];
  const cumulativeRows = [];
  for (const row of allRows) {
    if (isCumulativeMetric(row.queue.name)) {
      cumulativeRows.push(row);
    } else {
      rows.push(row);
    }
  }
  renderQueueTable(rows);
  renderCumulativeTable(cumulativeRows);
}

function renderMeta() {
  const parts = [];
  if (state.data) {
    const sampled = colorClock(state.data.timestamp);
    if (sampled) {
      parts.push(`后端采样 ${sampled}`);
    }
    if (state.lastUpdated) {
      parts.push(`页面刷新 ${formatClock(state.lastUpdated)}`);
    }
    parts.push(state.paused ? '自动刷新已暂停' : `${POLL_INTERVAL_MS / 1000} 秒自动刷新`);
    if (state.loading) {
      parts.push('刷新中…');
    }
  } else if (state.loading) {
    parts.push('正在读取队列数据…');
  } else {
    parts.push('尚无数据');
  }
  dom.monitorSub.textContent = parts.join(' · ');
}

function renderControls() {
  dom.pauseButton.textContent = state.paused ? '继续刷新' : '暂停刷新';
  dom.pauseButton.setAttribute('aria-pressed', state.paused ? 'true' : 'false');

  dom.refreshButton.disabled = state.loading;
  dom.refreshButton.classList.toggle('is-loading', state.loading);
  dom.refreshButton.setAttribute('aria-busy', state.loading ? 'true' : 'false');
}

/* ------------------------------------------------------------------ */
/* 请求与轮询                                                          */
/* ------------------------------------------------------------------ */

function normalizePayload(payload) {
  if (!payload || typeof payload !== 'object' || !Array.isArray(payload.sources)) {
    throw new Error('响应格式无效：缺少 sources 数组');
  }
  return {
    enabled: payload.enabled !== false,
    timestamp: typeof payload.timestamp === 'string' ? payload.timestamp : '',
    sources: payload.sources.map((rawSource) => {
      const raw = rawSource && typeof rawSource === 'object' ? rawSource : {};
      return {
        service: raw.service == null ? '' : String(raw.service),
        url: raw.url == null ? '' : String(raw.url),
        reachable: Boolean(raw.reachable),
        error: raw.error == null ? '' : String(raw.error),
        queues: Array.isArray(raw.queues)
          ? raw.queues.map((rawQueue) => {
            const queue = rawQueue && typeof rawQueue === 'object' ? rawQueue : {};
            return {
              name: queue.name == null ? '' : String(queue.name),
              records: Number(queue.records),
              capacity: Number(queue.capacity),
              utilization: Number(queue.utilization),
            };
          })
          : [],
      };
    }),
  };
}

async function loadQueues() {
  if (state.loading) {
    return;
  }
  state.loading = true;
  clearTimeout(state.timer);
  state.timer = null;
  render();

  const controller = new AbortController();
  state.controller = controller;
  let timedOut = false;
  const timeout = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, REQUEST_TIMEOUT_MS);

  try {
    const headers = authHeaders();
    const response = await fetch(API_URL, {
      method: 'GET',
      headers,
      cache: 'no-store',
      signal: controller.signal,
    });
    if (!response.ok) {
      if (response.status === 401) {
        if (window.MFAdminAuth) {
          window.MFAdminAuth.handleUnauthorized();
        }
        throw new Error('未授权（401）：请点击右上角「登录」使用账号密码登录');
      }
      throw new Error(`HTTP ${response.status}${response.statusText ? ' ' + response.statusText : ''}`);
    }
    const payload = await response.json();
    state.data = normalizePayload(payload);
    state.lastUpdated = new Date();
    state.error = '';
  } catch (error) {
    if (timedOut) {
      state.error = `队列数据读取超时（${REQUEST_TIMEOUT_MS / 1000} 秒），请检查 admin 与各服务是否运行。`;
    } else if (error && error.name === 'AbortError') {
      state.error = '队列数据读取已取消。';
    } else {
      const message = error && error.message ? error.message : String(error);
      state.error = `队列数据读取失败：${message}`;
    }
  } finally {
    clearTimeout(timeout);
    state.controller = null;
    state.loading = false;
    render();
    if (!state.paused) {
      state.timer = setTimeout(loadQueues, POLL_INTERVAL_MS);
    }
  }
}

/* ------------------------------------------------------------------ */
/* 事件                                                               */
/* ------------------------------------------------------------------ */

dom.pauseButton.addEventListener('click', () => {
  state.paused = !state.paused;
  if (state.paused) {
    clearTimeout(state.timer);
    state.timer = null;
    render();
  } else {
    render();
    loadQueues();
  }
});

dom.refreshButton.addEventListener('click', () => {
  loadQueues();
});

dom.serviceFilters.addEventListener('click', (event) => {
  const button = event.target.closest('button[data-service]');
  if (!button || !dom.serviceFilters.contains(button)) {
    return;
  }
  const next = button.dataset.service;
  if (next === state.filter) {
    return;
  }
  state.filter = next;
  renderFilters();
  renderTable();
});

render();
loadQueues();
