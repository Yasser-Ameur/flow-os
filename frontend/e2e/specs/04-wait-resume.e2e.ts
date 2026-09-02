import { test, expect } from '@playwright/test'

import { createWorkflow, waitInsertedDraft } from './helpers'

test('pauses on a core.wait node and completes after resuming', async ({ page }) => {
  const name = `e2e wait ${Date.now()}`
  await createWorkflow(page, name)

  // Splice a core.wait node between the default Seed and Format nodes via the editor's
  // JSON transfer dialog (see helpers.ts's waitInsertedDraft for why this route is used
  // instead of a canvas drag).
  await page.getByRole('button', { name: 'JSON' }).click()
  const transferDialog = page.getByRole('dialog', { name: 'Transfer workflow JSON' })
  await transferDialog.getByRole('tab', { name: 'Import' }).click()
  await transferDialog.getByLabel('Workflow JSON to import').fill(waitInsertedDraft(name))
  await transferDialog.getByRole('button', { name: 'Replace local draft' }).click()
  await expect(transferDialog).toBeHidden()

  await expect(page.getByTestId('workflow-node-core.wait')).toBeVisible()

  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(page.locator('.save-state')).not.toHaveClass(/dirty/)

  // Run it: Seed feeds Wait, which suspends immediately (default mode is "webhook").
  await page.getByRole('button', { name: 'Run', exact: true }).click()
  const runDialog = page.getByRole('dialog', { name: 'Run workflow' })
  await runDialog.getByRole('button', { name: 'Run', exact: true }).click()

  await page.waitForURL(/\/executions\/[^/]+$/)
  await expect(page.getByText('Paused').first()).toBeVisible({ timeout: 15_000 })
  await expect(page.getByRole('heading', { name: 'Waiting for a decision' })).toBeVisible()

  // Resume with a payload that satisfies the Format node's $greeting template — the
  // Wait node's resume payload becomes its output directly, which Format then renders.
  await page.getByRole('button', { name: 'Resume' }).click()
  const resumeDialog = page.getByRole('dialog', { name: 'Resume execution' })
  await resumeDialog.getByLabel('Resume payload (JSON object)').fill('{"greeting": "Resumed from FlowOS"}')
  await resumeDialog.getByRole('button', { name: 'Resume', exact: true }).click()

  await expect(page.getByText('Succeeded').first()).toBeVisible({ timeout: 15_000 })
})
