import { defineConfig } from 'vite';

export default defineConfig({
  build: { target: 'es2022', chunkSizeWarningLimit: 10_000 },
  // For work on the page: `npm run dev` next to a running pg-sheet-app
  server: { proxy: { '/api': 'http://127.0.0.1:8765' } },
});
