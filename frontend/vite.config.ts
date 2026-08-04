import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// https://vite.dev/config/
const proxyTarget = process.env.VITE_PROXY_TARGET ?? 'http://127.0.0.1:8000'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      '/auth': proxyTarget,
      '/workflows': proxyTarget,
      '/executions': proxyTarget,
      '/credentials': proxyTarget,
      '/nodes': proxyTarget,
      '/audit': proxyTarget,
      '/webhooks': proxyTarget,
      '/health': proxyTarget,
      '/metrics': proxyTarget,
      '/ws': {
        target: proxyTarget.startsWith('https') ? proxyTarget : `ws${proxyTarget.slice(4)}`,
        ws: true,
      },
    },
  },
})
