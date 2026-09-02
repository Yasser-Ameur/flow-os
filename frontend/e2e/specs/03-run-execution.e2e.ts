import { test, expect } from '@playwright/test'

import { createWorkflow } from './helpers'

test('runs a workflow from the editor and inspects the successful execution', async ({ page }) => {
  const name = `e2e run ${Date.now()}`
  await createWorkflow(page, name)

  // The freshly created workflow (Seed -> Format) is already valid and saved; run it
  // straight from the editor with the default (empty) payload.
  await page.getByRole('button', { name: 'Run', exact: true }).click()
  const runDialog = page.getByRole('dialog', { name: 'Run workflow' })
  await expect(runDialog).toBeVisible()
  await runDialog.getByRole('button', { name: 'Run', exact: true }).click()

  await page.waitForURL(/\/executions\/[^/]+$/)
  await expect(page.getByRole('heading', { name: 'Execution detail' })).toBeVisible()
  await expect(page.getByText('Succeeded').first()).toBeVisible({ timeout: 15_000 })

  // Now the Executions list: the run shows up there too.
  await page.goto('/executions')
  await expect(page.getByRole('heading', { name: 'Executions' })).toBeVisible()
  const row = page.locator('tbody tr', { hasText: 'Succeeded' }).first()
  await expect(row).toBeVisible()

  // Open the run/execution viewer from the list.
  await row.getByRole('link').click()
  await expect(page.getByRole('heading', { name: 'Execution detail' })).toBeVisible()
  await expect(page.getByText('Succeeded').first()).toBeVisible()
})
