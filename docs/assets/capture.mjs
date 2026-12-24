// Produces every image under docs/assets from a running dev API and editor.
//
//   node docs/assets/capture.mjs            # BASE defaults to http://127.0.0.1:5173
//   BASE=http://127.0.0.1:5174 node docs/assets/capture.mjs
//
// Seeds a demo administrator and four workflows from examples/workflows, runs
// three of them (one pauses on a wait node), then screenshots the editor at 1x
// and 2x as the hero, copies the 1x hero to site/assets/editor-dark.png for the
// landing page, and writes five scenes of one task for docs/assets/gif.py.
// Then creates and runs a fifth workflow and writes editor.png and
// execution.png, the two windows make_art.py composes into the README hero.
// Requires the frontend's node_modules (Playwright) to be installed.

import { createRequire } from 'node:module'
import { copyFileSync, mkdirSync, readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const repo = join(here, '..', '..')
const require = createRequire(join(repo, 'frontend', 'package.json'))
const { chromium, request } = require('@playwright/test')

const BASE = process.env.BASE ?? 'http://127.0.0.1:5173'
const ADMIN = { email: 'ops@flowos.example', password: 'frontier tick checkpoint 4' }
const OUT = here
const SCENES = join(OUT, 'scenes')
mkdirSync(SCENES, { recursive: true })

function example(name) {
  const body = JSON.parse(readFileSync(join(repo, 'examples', 'workflows', name), 'utf8'))
  return { name: body.name, description: body.description, nodes: body.nodes, edges: body.edges }
}

// A release gate that pauses on a wait node, so the executions list shows a paused run.
const releaseGate = {
  name: 'Release gate',
  description: 'Builds the release note, then waits for an operator to approve it.',
  nodes: [
    { id: 'n1', node_type: 'core.constant', name: 'release', config: { value: { version: '0.4.0', notes: 'declarative connectors, wait modes' } } },
    { id: 'n2', node_type: 'core.template', name: 'draft note', config: { template: 'Release $version: $notes' } },
    { id: 'n3', node_type: 'core.wait', name: 'operator approval', config: { mode: 'form', timeout_seconds: 86400 } },
    { id: 'n4', node_type: 'core.template', name: 'announce', config: { template: 'Approved: $version' } },
  ],
  edges: [
    { id: 'e1', source: 'n1', target: 'n2' },
    { id: 'e2', source: 'n2', target: 'n3' },
    { id: 'e3', source: 'n3', target: 'n4' },
  ],
}

// Two columns by three layers, so the nodes stay readable. The order is invented.
const orderIntake = {
  name: 'Order intake',
  description: 'Checks an order, reserves stock and approves or holds it.',
  nodes: [
    { id: 'n1', node_type: 'core.constant', name: 'new order', config: { value: { amount: 240, id: 'A-1042' } } },
    { id: 'n2', node_type: 'core.condition', name: 'check total', config: { expression: 'input.amount >= 100' } },
    { id: 'n3', node_type: 'core.delay', name: 'reserve stock', config: { seconds: 1 } },
    { id: 'n4', node_type: 'core.template', name: 'approve', config: { template: 'Approved' } },
    { id: 'n5', node_type: 'core.template', name: 'hold', config: { template: 'Held for review' } },
  ],
  edges: [
    { id: 'e1', source: 'n1', target: 'n2' },
    { id: 'e2', source: 'n1', target: 'n3' },
    { id: 'e3', source: 'n2', target: 'n4', condition: 'output.result == true' },
    { id: 'e4', source: 'n2', target: 'n5', condition: 'output.result == false' },
    { id: 'e5', source: 'n3', target: 'n4' },
  ],
}

async function main() {
  const api = await request.newContext({ baseURL: BASE })
  const boot = await api.post('/auth/bootstrap', { data: ADMIN })
  if (!boot.ok() && boot.status() !== 409) throw new Error(`bootstrap: ${boot.status()} ${await boot.text()}`)
  const login = await api.post('/auth/login', { data: ADMIN })
  if (!login.ok()) throw new Error(`login: ${login.status()} ${await login.text()}`)
  const { token } = await login.json()
  const auth = { Authorization: `Bearer ${token}` }

  const created = {}
  for (const wf of [example('order_gate.json'), example('hello.json'), example('http_request.json'), releaseGate]) {
    const res = await api.post('/workflows', { data: wf, headers: auth })
    if (!res.ok()) throw new Error(`create ${wf.name}: ${res.status()} ${await res.text()}`)
    created[wf.name] = (await res.json()).id
  }
  const runs = {}
  for (const [name, payload] of [['Order gate', { user: 'Grace', amount: 1450 }], ['Hello template', { user: 'Grace' }], ['Release gate', { user: 'Grace' }]]) {
    const res = await api.post(`/workflows/${created[name]}/runs`, { data: { payload }, headers: auth })
    if (!res.ok()) throw new Error(`run ${name}: ${res.status()} ${await res.text()}`)
    runs[name] = (await res.json()).execution_id
    await new Promise((r) => setTimeout(r, 1500))
  }
  const browser = await chromium.launch()
  const shots = []
  let intake
  for (const scale of [1, 2]) {
    const context = await browser.newContext({ baseURL: BASE, viewport: { width: 1280, height: 800 }, deviceScaleFactor: scale, colorScheme: 'dark' })
    const page = await context.newPage()
    await page.goto('/login')
    await page.getByLabel('Email').fill(ADMIN.email)
    await page.getByLabel('Password').fill(ADMIN.password)
    await page.getByRole('button', { name: 'Sign in' }).click()
    await page.waitForURL('**/workflows')
    const suffix = scale === 2 ? '@2x' : ''
    const shot = async (path, name) => {
      await page.goto(path)
      await page.waitForLoadState('networkidle')
      await page.waitForTimeout(900)
      const file = join(scale === 1 ? SCENES : OUT, `${name}${suffix}.png`)
      await page.screenshot({ path: file })
      shots.push(file)
    }
    if (scale === 1) {
      await shot('/workflows', '01-workflows')
      await shot(`/workflows/${created['Order gate']}`, '02-editor')
      await page.getByRole('button', { name: 'Run', exact: true }).click()
      await page.getByRole('dialog', { name: 'Run workflow' }).waitFor()
      await page.waitForTimeout(400)
      const dialogShot = join(SCENES, '03-run-dialog.png')
      await page.screenshot({ path: dialogShot })
      shots.push(dialogShot)
      await page.keyboard.press('Escape')
      await shot(`/executions/${runs['Order gate']}`, '04-execution')
      await shot('/executions', '05-executions')
      await page.goto(`/workflows/${created['Order gate']}`)
      await page.waitForLoadState('networkidle')
      await page.waitForTimeout(900)
      await page.screenshot({ path: join(OUT, 'hero-dark.png') })
      shots.push(join(OUT, 'hero-dark.png'))
      // The landing page under site/ carries its own copy so it can be hosted alone.
      mkdirSync(join(repo, 'site', 'assets'), { recursive: true })
      copyFileSync(join(OUT, 'hero-dark.png'), join(repo, 'site', 'assets', 'editor-dark.png'))
      shots.push(join(repo, 'site', 'assets', 'editor-dark.png'))
    } else {
      await page.goto(`/workflows/${created['Order gate']}`)
      await page.waitForLoadState('networkidle')
      await page.waitForTimeout(900)
      await page.screenshot({ path: join(OUT, 'hero-dark@2x.png') })
      shots.push(join(OUT, 'hero-dark@2x.png'))
    }

    if (!intake) {
      const res = await api.post('/workflows', { data: orderIntake, headers: auth })
      if (!res.ok()) throw new Error(`create ${orderIntake.name}: ${res.status()} ${await res.text()}`)
      const { id } = await res.json()
      const run = await api.post(`/workflows/${id}/runs`, { data: { payload: {} }, headers: auth })
      if (!run.ok()) throw new Error(`run ${orderIntake.name}: ${run.status()} ${await run.text()}`)
      intake = { workflow: id, execution: (await run.json()).execution_id }
      await new Promise((r) => setTimeout(r, 3000))
    }
    await page.setViewportSize({ width: 1440, height: 760 })
    await page.goto(`/workflows/${intake.workflow}`)
    await page.waitForLoadState('networkidle')
    await page.waitForTimeout(900)
    await page.locator('.react-flow__node').filter({ hasText: 'check total' }).click()
    await page.waitForTimeout(600)
    await page.screenshot({ path: join(OUT, `editor${suffix}.png`) })
    await page.setViewportSize({ width: 1280, height: 800 })
    await page.goto(`/executions/${intake.execution}`)
    await page.waitForLoadState('networkidle')
    await page.waitForTimeout(900)
    await page.locator('.execution-flow .react-flow__node').filter({ hasText: 'approve' }).click()
    await page.waitForTimeout(400)
    await page.locator('.execution-map-card').screenshot({ path: join(OUT, `execution${suffix}.png`) })
    shots.push(join(OUT, `editor${suffix}.png`), join(OUT, `execution${suffix}.png`))
    await context.close()
  }
  await browser.close()
  await api.dispose()
  console.log(shots.join('\n'))
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
