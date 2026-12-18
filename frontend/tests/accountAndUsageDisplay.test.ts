import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Component rendering uses the native Node runner.
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { createSSRApp, h } from 'vue'
import { renderToString } from 'vue/server-renderer'

test('account controls and model timing details', async (t) => {
  const server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)),
    server: { middlewareMode: true, hmr: false, watch: null },
    appType: 'custom',
  })
  t.after(() => server.close())

  await t.test('show only fresh proxy locations and keep the column opt-in', async () => {
    const { accountColumns } = await server.ssrLoadModule('/src/views/accounts/constants.ts')
    const columns = Object.fromEntries(accountColumns.map((column: { key: string }) => [column.key, column]))
    assert.equal(columns.groups.sortable, true)
    assert.equal(columns.outboundProxy.defaultHidden, true)
    const { default: Cell } = await server.ssrLoadModule('/src/views/accounts/components/AccountProxyCell.vue')
    for (const success of [true, false, null]) {
      const proxy = { name: 'office', lastTestSuccess: success, exitIp: '192.0.2.3', location: { country: 'JP' } }
      const html = await renderToString(createSSRApp({ render: () => h(Cell, { proxy, endpoint: null }) }))
      assert.ok(html.includes('aria-label="office"'))
      assert.equal(html.includes('🇯🇵'), success === true)
    }
  })

  await t.test('offer the five image model presets only for OpenAI', async () => {
    const { default: Access } = await server.ssrLoadModule('/src/views/accounts/components/AccountModelAccessField.vue')
    for (const provider of ['openai', 'xai', undefined]) {
      const modelValue = { mode: 'allowlist', models: [] }
      const html = await renderToString(createSSRApp({ render: () => h(Access, { provider, modelValue }) }))
      for (const id of ['gpt-image-2.6-sunburst', 'gpt-image-2.6-flare', 'gpt-image-2.5-sunburst', 'gpt-image-2.5-flare', 'gpt-image-2'])
        assert.equal(html.includes(id), provider === 'openai')
    }
  })

  await t.test('keep model measurements separate from user-visible first token latency', async () => {
    const { usageLatencyDetails } = await server.ssrLoadModule('/src/views/usage/utils/records.ts')
    const record = { tokenDetails: { outputTokens: 50 }, latencyMs: 1500, firstTokenLatencyMs: 500 }
    const latencyDetails = {
      upstreamApiOverheadMs: 10,
      upstreamEngineMs: 1000,
      upstreamModelTtftMs: 101,
      upstreamModelGenerationMs: 999,
      upstreamPreVisibleInferenceMs: 32,
    }
    const result = usageLatencyDetails({ ...record, latencyDetails })
    assert.equal(result.firstTokenDisplay, '500 ms')
    assert.equal(result.generationRateCompactDisplay, '50 tok/s')
    assert.deepEqual(result.transportItems.map((row: { value: string }) => row.value), ['10 ms', '1 s', '101 ms', '999 ms', '32 ms'])
    assert.deepEqual(usageLatencyDetails(record).transportItems, [])
  })
})
