import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    host: '0.0.0.0',
    port: 5173,
    proxy: {
      // Proxy API calls to FastAPI so we avoid CORS issues in dev
      '/api': {
        target: 'http://api:8000',
        changeOrigin: true,
      },
    },
  },
})
