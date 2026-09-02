import { chromium, request as playwrightRequest } from '@playwright/test'
import { mkdirSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = dirname(fileURLToPath(import.meta.url))

// FlowOS's in-memory dev store allows exactly ONE `/auth/bootstrap` call for
// the whole process lifetime — the second caller gets a 409. So the admin
// account is created here, once, for the entire test run, and every spec
// file reuses it (either through the saved storageState, or — for the one
// spec that exercises the sign-in screen itself — through the credentials
// file written alongside it).
const ADMIN_EMAIL = `e2e-admin-${Date.now()}@flowos.test`
const ADMIN_PASSWORD = 'correct horse battery staple 1!'

const STORAGE_STATE_PATH = `${__dirname}/.auth/admin.json`
const CREDENTIALS_PATH = `${__dirname}/.auth/admin-credentials.json`

export default async function globalSetup(): Promise<void> {
  const baseURL = process.env.E2E_BASE_URL ?? 'http://127.0.0.1:5173'

  const api = await playwrightRequest.newContext({ baseURL })
  const bootstrapResponse = await api.post('/auth/bootstrap', {
    data: { email: ADMIN_EMAIL, password: ADMIN_PASSWORD },
  })
  if (!bootstrapResponse.ok()) {
    throw new Error(`admin bootstrap failed: ${bootstrapResponse.status()} ${await bootstrapResponse.text()}`)
  }
  await api.dispose()

  mkdirSync(dirname(CREDENTIALS_PATH), { recursive: true })
  writeFileSync(CREDENTIALS_PATH, JSON.stringify({ email: ADMIN_EMAIL, password: ADMIN_PASSWORD }, null, 2))

  const browser = await chromium.launch()
  const page = await browser.newPage({ baseURL })
  await page.goto('/login')
  await page.getByLabel('Email').fill(ADMIN_EMAIL)
  await page.getByLabel('Password').fill(ADMIN_PASSWORD)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await page.waitForURL('**/workflows')
  await page.context().storageState({ path: STORAGE_STATE_PATH })
  await browser.close()
}
