import { test, expect } from '@playwright/test'

test('creates an api_key credential and sees it in the credentials list', async ({ page }) => {
  const name = `e2e credential ${Date.now()}`

  await page.goto('/credentials')
  await expect(page.getByRole('heading', { name: 'Credentials' })).toBeVisible()

  await page.getByRole('button', { name: 'New credential' }).click()
  const dialog = page.getByRole('dialog', { name: 'New credential' })
  await expect(dialog).toBeVisible()

  await dialog.getByLabel('Name').fill(name)
  // "API key" is the type select's default value already.
  await expect(dialog.getByLabel('Type')).toHaveValue('api_key')
  await dialog.getByRole('textbox', { name: 'API key', exact: true }).fill('sk-e2e-test-000000000000')
  await dialog.getByRole('button', { name: 'Create' }).click()

  await expect(dialog).toBeHidden()
  const row = page.locator('tbody tr', { hasText: name })
  await expect(row).toBeVisible()
  await expect(row.getByText('api_key')).toBeVisible()
})
