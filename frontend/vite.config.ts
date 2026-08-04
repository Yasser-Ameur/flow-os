import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      '/auth': 'http://127.0.0.1:8000',
      '/workflows': 'http://127.0.0.1:8000',
      '/executions': 'http://127.0.0.1:8000',
      '/credentials': 'http://127.0.0.1:8000',
      '/nodes': 'http://127.0.0.1:8000',
      '/audit': 'http://127.0.0.1:8000',
      '/webhooks': 'http://127.0.0.1:8000',
      '/health': 'http://127.0.0.1:8000',
      '/metrics': 'http://127.0.0.1:8000',
      '/ws': { target: 'ws://127.0.0.1:8000', ws: true },
    },
  },
})
