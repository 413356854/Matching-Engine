export type StreamStatus = 'connecting' | 'open' | 'closed';

interface StreamBadgeProps {
  status: StreamStatus;
  /** 已连接时展示的推送/刷新周期。 */
  intervalLabel?: string;
}

/** 行情刷新状态徽标：绿色=正常，黄色=加载中，红色=断开/失败。 */
export function StreamBadge({ status, intervalLabel = 'WS 200ms' }: StreamBadgeProps) {
  if (status === 'open') {
    return (
      <span className="refresh-badge" title="服务端通过 WebSocket 定时推送盘口快照">
        <span className="live-dot" />
        {intervalLabel}
      </span>
    );
  }
  if (status === 'connecting') {
    return (
      <span className="refresh-badge" title="正在加载行情">
        <span className="live-dot pending" />
        加载中
      </span>
    );
  }
  return (
    <span className="refresh-badge" title="行情刷新失败，等待下次重试">
      <span className="live-dot offline" />
      已断开
    </span>
  );
}
