/// <reference types="vitest/config" />
import { fileURLToPath, URL } from 'node:url';

import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

import { thirdPartyNotice } from './scripts/third-party.ts';

/**
 * The SPA is served from an arbitrary mount path (`/`, `/monitoring`, …), so
 * asset URLs are emitted relative and resolve against the `<base href>` the
 * server injects alongside the config (`src/lib/config.ts`).
 */
export default defineConfig({
  base: './',
  plugins: [react(), tailwindcss(), thirdPartyNotice(fileURLToPath(new URL('.', import.meta.url)))],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  build: {
    // Ignored by git. `scripts/write-core-dist.mjs` brings the committed build
    // that perennial-core embeds, `core/webui-dist`, to the same content.
    outDir: 'dist',
  },
  server: {
    port: 5273,
    proxy: {
      // `perennial web --database-url …` running alongside the dev server.
      '/api': {
        target: 'http://127.0.0.1:8600',
        changeOrigin: true,
      },
    },
  },
  test: {
    environment: 'jsdom',
    globals: false,
    setupFiles: ['./src/test/setup.ts'],
    // Above the bound of one wait (`src/test/setup.ts`), so that a hang names the text that it waited for.
    testTimeout: 30_000,
    include: [
      'src/**/*.test.ts',
      'src/**/*.test.tsx',
      'scripts/**/*.test.mjs',
      'scripts/**/*.test.ts',
    ],
  },
});
