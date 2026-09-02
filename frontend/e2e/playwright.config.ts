import { defineConfig, devices } from '@playwright/test'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const configDir = dirname(fileURLToPath(import.meta.url))

// Golden-path e2e suite for the FlowOS editor. Run against a live API + Vite
// dev server; see docs/developer.md for the exact local commands.
//
// webServer fallback note: Playwright's `webServer` array is not used here to
// start the API. `uv run --package flowforge uvicorn ...` needs a working
// directory at the repo root (one level above `frontend/`) and depends on
// `uv` being resolvable on PATH, which is not portable across the machines
// and CI runners this suite targets. Rather than fight webServer's command
// quoting/cwd handling for a command that is not a simple npm script, both
// the API and the Vite dev server are started manually before `npm run e2e`:
//
//   uv run --package flowforge uvicorn flowforge.presentation.main:app --host 127.0.0.1 --port 8000
//   npm run dev -- --host 127.0.0.1 --port 5173      (from frontend/)
//
// Set E2E_BASE_URL to point at a different origin (e.g. when using
// 8001/5174 because 8000/5173 are already taken).
const baseURL = process.env.E2E_BASE_URL ?? 'http://127.0.0.1:5173'

export default defineConfig({
  testDir: './specs',
  // Named *.e2e.ts (not the usual *.spec.ts) so vitest's default test glob —
  // which this repo does not override, see frontend/vite.config.ts — never
  // tries to pick these up and run them under vitest by mistake.
  testMatch: '**/*.e2e.ts',
  fullyParallel: false,
  // One worker: every spec shares one dev-mode API process with one in-memory
  // store, so running spec files concurrently both starves Monaco's chunk
  // load (observed to cause spurious dialog-button timeouts under 5-way
  // browser contention against a single Vite/uvicorn pair) and risks
  // cross-spec data races in that shared store.
  workers: 1,
  retries: 0,
  reporter: [['html', { outputFolder: '../playwright-report', open: 'never' }]],
  globalSetup: './global-setup.ts',
  use: {
    baseURL,
    trace: 'on-first-retry',
    storageState: join(configDir, '.auth/admin.json'),
    ...devices['Desktop Chrome'],
  },
  projects: [
    {
      name: 'chromium',
      use: { ...devices['Desktop Chrome'] },
    },
  ],
})
