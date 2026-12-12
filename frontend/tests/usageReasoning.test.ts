import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Use the existing native Node test runner.
import test from 'node:test'
import { usageReasoningEffort } from '../src/views/usage/utils/reasoning.ts'

test('Codex main requests show the selected preset and retain the wire effort', () => {
  for (const [reasoningPreset, reasoningEffort] of [['persistent', 'disabled'], ['ultra', 'xhigh'], ['ultra', 'max']] as const) {
    const record = Object.freeze({ reasoningPreset, reasoningEffort, subagentKind: null })
    assert.equal(usageReasoningEffort(record), reasoningPreset)
    assert.equal(usageReasoningEffort({ ...record, subagentKind: 'review' }), reasoningEffort)
  }
})

test('a missing preset never reclassifies disabled or unknown effort', () => {
  const record = { reasoningPreset: null, subagentKind: null }
  assert.equal(usageReasoningEffort({ ...record, reasoningEffort: 'disabled' }), 'disabled')
  assert.equal(usageReasoningEffort({ ...record, reasoningEffort: 'future' }), 'future')
  assert.equal(usageReasoningEffort({ ...record, reasoningEffort: null }), '—')
})
