// The tests of the page that run it in a browser. They are not among those of the TypeScript package, which need no
// server: `npx vitest run --config cpp/tests/view/vitest.config.ts`, with the server built.
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

export default defineConfig({
  root: fileURLToPath(new URL('.', import.meta.url)),
  test: { include: ['*.browser.ts'], testTimeout: 60_000, hookTimeout: 120_000 },
});
