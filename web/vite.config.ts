import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';

/**
 * 开发代理：币币交易页的 REST 请求按服务分发到 Matching Flash 各进程。
 * /ws 代理到 exchange-websocket 的盘口推送端点（默认 9108，路径 /ws/orderbook）。
 */
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');
  const adminTarget = env.VITE_PROXY_TARGET_ADMIN || env.VITE_PROXY_TARGET || 'http://127.0.0.1:8081';
  const accountTarget = env.VITE_PROXY_TARGET_ACCOUNT || 'http://127.0.0.1:9103';
  const historyTarget = env.VITE_PROXY_TARGET_HISTORY || 'http://127.0.0.1:9106';
  const marketDataTarget = env.VITE_PROXY_TARGET_MARKETDATA || 'http://127.0.0.1:9107';
  const wsTarget = env.VITE_PROXY_TARGET_WS || 'http://127.0.0.1:9108';

  return {
    plugins: [react()],
    server: {
      host: '0.0.0.0',
      port: 5173,
      proxy: {
        // Admin 8081：后台管理页面（/admin、/admin/、/admin/app.js、/admin/styles.css）
        '/admin': {
          target: adminTarget,
          changeOrigin: true,
        },
        // Admin 8081：登录认证（/api/auth/login 签发 JWT，/api/auth/me 查询当前用户）
        '/api/auth': {
          target: adminTarget,
          changeOrigin: true,
        },
        // Admin 8081：交易对（/api/admin/symbols）、当前委托（/api/admin/orders/live）、
        // 交易页兼容接口（/api/trade/orders、/api/trade/orders/cancel、/api/trade/recharges）
        '/api/admin': {
          target: adminTarget,
          changeOrigin: true,
        },
        '/api/trade': {
          target: adminTarget,
          changeOrigin: true,
        },
        // Admin 8081：机器人模拟模块（状态 / 开启 / 关闭自动交易）
        '/api/v1/bot': {
          target: adminTarget,
          changeOrigin: true,
        },
        // Account 9103：余额查询 GET /api/account/balances?userId=
        '/api/account': {
          target: accountTarget,
          changeOrigin: true,
        },
        // History 9106：历史委托 / 历史成交 / 历史流水
        '/api/history': {
          target: historyTarget,
          changeOrigin: true,
        },
        // MarketData 9107：K 线
        '/api/marketdata': {
          target: marketDataTarget,
          changeOrigin: true,
        },
        // WebSocket 盘口推送（exchange-websocket 9108：/ws/orderbook）
        '/ws': {
          target: wsTarget,
          changeOrigin: true,
          ws: true,
        },
      },
    },
  };
});
