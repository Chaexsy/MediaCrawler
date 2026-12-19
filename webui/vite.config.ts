import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import path from 'path'

export default defineConfig({
  plugins: [react(), {
    name: 'mobile-verification-assets',
    apply: 'build',
    transformIndexHtml: {
      order: 'post',
      handler(html, context) {
        // Keep the public verification page independent of the workbench's /assets route.
        if (path.basename(context.filename) === 'verify.html') {
          return html.replaceAll('"/assets/', '"/verify/assets/')
        }
      },
    },
  }],
  resolve: {
    alias: {
      '@': path.resolve(__dirname, './src'),
    },
  },
  build: {
    outDir: '../api/webui',
    emptyOutDir: true,
    rollupOptions: { input: ['index.html', 'verify.html'] },
  },
  server: {
    port: 5173,
    proxy: {
      '/ws': { target: 'ws://127.0.0.1:8080', ws: true },
      '/api': {
        target: 'http://127.0.0.1:8080',
        changeOrigin: false,
        ws: true,  // 启用 WebSocket 代理
      },
    },
  },
})
