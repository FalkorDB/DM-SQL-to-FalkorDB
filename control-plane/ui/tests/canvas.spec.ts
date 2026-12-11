import { expect, test } from '@playwright/test'
import type { FalkorDBCanvas } from '@falkordb/canvas'

const graph = {
  nodes: [
    { id: 1, labels: ['Person'], color: '#3182ce', visible: true,
      data: { node_label: 'Person', mapping_name: 'people', source_table: 'people' } },
    { id: 2, labels: ['Company'], color: '#38a169', visible: true,
      data: { node_label: 'Company', mapping_name: 'companies' } },
  ],
  links: [
    { id: 3, relationship: 'WORKS_AT', source: 1, target: 2,
      color: '#888888', visible: true,
      data: { mapping_name: 'employment', relationship: 'WORKS_AT' } },
  ],
}

test.beforeEach(async ({ page }) => {
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname
    let body: unknown
    if (path === '/api/tools') {
      body = [{ id: 'postgres', display_name: 'PostgreSQL', capabilities: {} }]
    } else if (path === '/api/configs/canvas-test') {
      body = { id: 'canvas-test', tool_id: 'postgres', name: 'Canvas test',
        content: 'nodes: []\nedges: []' }
    } else if (path === '/api/tools/postgres/schema-graph-preview') {
      expect(route.request().method()).toBe('POST')
      expect(route.request().postDataJSON().config_content).toContain('nodes:')
      body = { canvas_data: graph, warnings: [], source: 'config' }
    } else if (path === '/api/health') {
      body = { ok: true, version: 'test' }
    } else {
      throw new Error(`Unexpected API request: ${path}`)
    }
    await route.fulfill({ json: body })
  })
})

test('renders preview, mapping popups, theme changes and remounts', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  await page.goto('/configs/canvas-test')
  await page.getByRole('button', { name: 'Preview graph', exact: true }).click()
  const canvas = page.locator('falkordb-canvas')
  await expect(canvas.locator('canvas').first()).toBeVisible()
  await expect.poll(() => canvas.evaluate((element) =>
    (element as FalkorDBCanvas).getData().nodes.length)).toBe(2)
  await expect(page.getByText('Source: config')).toBeVisible()

  await expect(async () => {
    const nodePosition = await canvas.evaluate((element) => {
      const renderer = (element as FalkorDBCanvas).getGraph()!
      const node = renderer.graphData().nodes[0]
      const position = renderer.graph2ScreenCoords(node.x!, node.y!)
      const bounds = element.shadowRoot!.querySelector('canvas')!.getBoundingClientRect()
      return { x: bounds.x + position.x, y: bounds.y + position.y }
    })
    await page.mouse.move(nodePosition.x, nodePosition.y)
    await page.evaluate(() => new Promise(requestAnimationFrame))
    await page.mouse.click(nodePosition.x, nodePosition.y)
    await expect(page.getByText('Node label properties', { exact: true })).toBeVisible({ timeout: 250 })
  }).toPass({ timeout: 5000 })
  await expect(page.getByText('Labels: Person', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page.getByText('Node label properties', { exact: true })).toBeHidden()

  await expect(async () => {
    const linkPosition = await canvas.evaluate((element) => {
      const renderer = (element as FalkorDBCanvas).getGraph()!
      const link = renderer.graphData().links[0]
      const position = renderer.graph2ScreenCoords(
        (link.source.x! + link.target.x!) / 2,
        (link.source.y! + link.target.y!) / 2,
      )
      const bounds = element.shadowRoot!.querySelector('canvas')!.getBoundingClientRect()
      return { x: bounds.x + position.x, y: bounds.y + position.y }
    })
    await page.mouse.move(linkPosition.x, linkPosition.y)
    await page.evaluate(() => new Promise(requestAnimationFrame))
    await page.mouse.click(linkPosition.x, linkPosition.y, { button: 'right' })
    await expect(page.getByText('Edge properties', { exact: true })).toBeVisible({ timeout: 250 })
  }).toPass({ timeout: 5000 })
  await page.getByRole('button', { name: 'Close', exact: true }).click()

  await page.evaluate(() => document.documentElement.classList.toggle('dark'))
  await expect.poll(() => canvas.evaluate((element) =>
    (element as FalkorDBCanvas).getData().links.length)).toBe(1)
  await page.getByRole('button', { name: 'Config file', exact: true }).click()
  await expect(canvas).toHaveCount(0)
  await page.getByRole('button', { name: 'Graph visualization', exact: true }).click()
  await expect(canvas.locator('canvas').first()).toBeVisible()
  await page.getByRole('button', { name: 'Clear', exact: true }).click()
  await expect(canvas).toHaveCount(0)
  await page.getByRole('button', { name: 'Preview graph', exact: true }).click()
  await expect(canvas.locator('canvas').first()).toBeVisible()
  expect(errors).toEqual([])
})

test('loads the production 3D chunk and switches back to 2D', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  await page.goto('/configs/canvas-test')
  await page.getByRole('button', { name: 'Preview graph', exact: true }).click()
  const canvas = page.locator('falkordb-canvas')
  await expect(canvas.locator('canvas').first()).toBeVisible()
  const chunk = page.waitForResponse((response) =>
    /\/assets\/canvas-3d-.*\.js$/.test(response.url()) && response.ok())
  await page.getByRole('button', { name: '3D', exact: true }).click()
  await chunk
  await expect(canvas.locator('canvas[data-engine]')).toBeVisible()
  await expect.poll(() => canvas.evaluate((element) =>
    (element as FalkorDBCanvas).getDimension())).toBe('3d')
  await page.getByRole('button', { name: '2D', exact: true }).click()
  await expect(canvas.locator('canvas[data-engine]')).toHaveCount(0)
  await expect.poll(() => canvas.evaluate((element) =>
    (element as FalkorDBCanvas).getDimension())).toBe('2d')
  expect(errors).toEqual([])
})

test('falls back to 2D when WebGL is unavailable', async ({ page }) => {
  await page.addInitScript(() => {
    const original = HTMLCanvasElement.prototype.getContext
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, type, ...args) {
      if (String(type).includes('webgl')) return null
      return Reflect.apply(original, this, [type, ...args])
    } as typeof original
  })
  await page.goto('/configs/canvas-test')
  await page.getByRole('button', { name: 'Preview graph', exact: true }).click()
  const canvas = page.locator('falkordb-canvas')
  await expect(canvas.locator('canvas').first()).toBeVisible()
  await page.getByRole('button', { name: '3D', exact: true }).click()
  await expect(page.getByRole('button', { name: '2D', exact: true })).toHaveClass(/text-primary/)
  await expect.poll(() => canvas.evaluate((element) =>
    (element as FalkorDBCanvas).getDimension())).toBe('2d')
  await expect(canvas.locator('canvas').first()).toBeVisible()
})
