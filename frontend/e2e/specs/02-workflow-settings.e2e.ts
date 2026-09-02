import { test, expect } from '@playwright/test'

import { createWorkflow } from './helpers'

test('creates a workflow, saves it, and configures a webhook secret plus a schedule trigger', async ({ page }) => {
  const name = `e2e workflow ${Date.now()}`
  await createWorkflow(page, name)

  // Make an edit so Save has something to persist, then save.
  await page.getByLabel('workflow name').fill(`${name} (renamed)`)
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(page.locator('.save-state')).not.toHaveClass(/dirty/)

  // Open Workflow settings.
  await page.getByRole('button', { name: 'Settings' }).click()
  const drawer = page.getByRole('dialog', { name: 'Workflow settings' })
  await expect(drawer).toBeVisible()

  // Generate a webhook secret.
  await expect(drawer.getByText('Unknown — not shown until changed')).toBeVisible()
  await drawer.getByRole('button', { name: 'Generate' }).click()
  await expect(drawer.locator('span.mono', { hasText: '••••' })).toBeVisible()

  // Add an every-minute schedule trigger.
  await drawer.getByRole('button', { name: 'Every minute' }).click()
  await drawer.getByRole('button', { name: 'Add schedule' }).click()

  const scheduleRow = drawer.locator('tbody tr', { hasText: '* * * * *' })
  await expect(scheduleRow).toBeVisible()

  // Persist the webhook secret + schedule from the drawer's own Save button.
  await drawer.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(drawer.getByRole('button', { name: 'Save', exact: true })).toBeEnabled()
  await drawer.getByRole('button', { name: 'Close', exact: true }).click()
  await expect(drawer).toBeHidden()
})
