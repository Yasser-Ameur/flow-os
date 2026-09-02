import type { Page } from '@playwright/test'

/** Matches store/workflows.ts's DEFAULT_WORKFLOW_SEED / DEFAULT_WORKFLOW_TEMPLATE — every
 * new workflow starts with these two nodes (a `core.constant` named Seed feeding a
 * `core.template` named Format), so specs that need the default graph, or need to
 * insert a node into it, build off these same values. */
export const DEFAULT_SEED = { greeting: 'Hello from FlowOS' }
export const DEFAULT_TEMPLATE = '$greeting'

/** Creates a workflow through the real "New workflow" dialog on the Workflows page and
 * waits for the editor to open. Returns the new workflow's id (from the URL) so a spec
 * can navigate straight back to it later without depending on list ordering. */
export async function createWorkflow(page: Page, name: string): Promise<string> {
  await page.goto('/workflows')
  await page.getByRole('button', { name: 'New workflow' }).click()
  await page.getByLabel('Name').fill(name)
  await page.getByRole('button', { name: 'Create' }).click()
  await page.waitForURL(/\/workflows\/[^/]+$/)
  // The editor route is lazy-loaded; React keeps the outgoing Workflows list painted
  // until the editor chunk is ready to commit, so the URL can update before the editor
  // itself is on screen. Wait for an element unique to the editor before proceeding.
  await page.getByLabel('workflow name').waitFor()
  const url = new URL(page.url())
  const workflowId = url.pathname.split('/').pop()
  if (workflowId === undefined || workflowId === '') {
    throw new Error(`could not read workflow id from ${page.url()}`)
  }
  return workflowId
}

/** A `flowos.workflow-draft` (see lib/workflowDraft.ts) with a `core.wait` node spliced
 * between the default Seed and Format nodes: Seed -> Wait -> Format. Used through the
 * editor's "JSON" transfer dialog's Import tab.
 *
 * Why this route and not a palette drag onto the canvas edge: the editor's NodePalette
 * (components/editor/NodePalette.tsx) only supports "click to add at the viewport
 * center" (see addNode in pages/WorkflowEditorPage.tsx) — there is no drop-on-edge or
 * insert-on-edge affordance anywhere in the ReactFlow canvas or edge components. Wiring
 * the inserted node in by hand would mean dragging between two connection handles
 * rendered on an SVG bezier path, which is exactly the kind of pixel-fragile
 * interaction Playwright best practice avoids. The JSON transfer dialog
 * (components/editor/WorkflowTransferDialog.tsx) is a first-class, already-shipped part
 * of the editor for building an exact graph, so it is used here to reach the same end
 * state — Wait sitting between the two default nodes — deterministically.
 */
export function waitInsertedDraft(name: string): string {
  return JSON.stringify(
    {
      format: 'flowos.workflow-draft',
      format_version: 1,
      name,
      description: null,
      nodes: [
        { id: 'seed', node_type: 'core.constant', name: 'Seed', config: { value: DEFAULT_SEED }, join_policy: 'all', join_threshold: null },
        { id: 'wait', node_type: 'core.wait', name: 'Wait', config: {}, join_policy: 'all', join_threshold: null },
        { id: 'format', node_type: 'core.template', name: 'Format', config: { template: DEFAULT_TEMPLATE }, join_policy: 'all', join_threshold: null },
      ],
      edges: [
        { id: 'seed-wait', source: 'seed', target: 'wait', condition: null, data_key: null, input_key: null, aggregation: null, loop: null },
        { id: 'wait-format', source: 'wait', target: 'format', condition: null, data_key: null, input_key: null, aggregation: null, loop: null },
      ],
      editor: { positions: {} },
    },
    null,
    2,
  )
}

/** Saves the editor's current draft: clicks Save and waits for the dirty indicator to clear. */
export async function saveEditor(page: Page): Promise<void> {
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await page.locator('.save-state:not(.dirty)').waitFor()
}
