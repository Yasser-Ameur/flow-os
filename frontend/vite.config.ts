import type { IncomingMessage } from 'node:http'

import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// https://vite.dev/config/
const proxyTarget = process.env.VITE_PROXY_TARGET ?? 'http://127.0.0.1:8000'

// A full page load of an SPA route (refresh, pasted link, typed URL) is a
// document request for a path this proxy also owns for API calls (e.g.
// /executions). Without this, the dev server proxies the document request
// straight to the API and the browser renders its JSON instead of the app.
// Bypass back to the SPA shell for document requests; fetch/XHR calls (no
// text/html in Accept) still reach the API.
function spaBypass(req: IncomingMessage) {
  if (req.headers.accept?.includes('text/html')) return '/index.html'
}

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      '/auth': proxyTarget,
      '/workflows': { target: proxyTarget, bypass: spaBypass },
      '/executions': { target: proxyTarget, bypass: spaBypass },
      '/credentials': { target: proxyTarget, bypass: spaBypass },
      '/oauth2': proxyTarget,
      '/nodes': proxyTarget,
      '/audit': proxyTarget,
      '/webhooks': proxyTarget,
      '/schedules': { target: proxyTarget, bypass: spaBypass },
      '/plugins': { target: proxyTarget, bypass: spaBypass },
      '/health': proxyTarget,
      '/metrics': proxyTarget,
      '/ws': {
        target: proxyTarget.startsWith('https') ? proxyTarget : `ws${proxyTarget.slice(4)}`,
        ws: true,
      },
    },
  },
})
