import { test, expect } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = dirname(fileURLToPath(import.meta.url))

// The in-memory dev API only accepts one `/auth/bootstrap` call for the whole test run
// (global-setup.ts makes it, once, before any spec runs — see that file's comment for
// why). So this spec does not repeat the bootstrap call itself; it verifies the sign-in
// half of the golden path — the bootstrapped admin's credentials sign in and land on the
// Workflows page — using the credentials global setup wrote out for this purpose. It
// runs unauthenticated (no storageState) so it genuinely exercises the sign-in form.
test.use({ storageState: { cookies: [], origins: [] } })

test('signs in with the bootstrapped admin and lands on the Workflows page', async ({ page }) => {
  const credentials = JSON.parse(readFileSync(`${__dirname}/../.auth/admin-credentials.json`, 'utf-8')) as {
    email: string
    password: string
  }

  await page.goto('/login')
  await expect(page.getByRole('heading', { name: 'Welcome back' })).toBeVisible()

  await page.getByLabel('Email').fill(credentials.email)
  await page.getByLabel('Password').fill(credentials.password)
  await page.getByRole('button', { name: 'Sign in' }).click()

  await page.waitForURL('**/workflows')
  await expect(page.getByRole('heading', { name: 'Workflows' })).toBeVisible()
})
