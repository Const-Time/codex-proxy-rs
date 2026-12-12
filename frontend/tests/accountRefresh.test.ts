/* eslint-disable test/no-import-node-test */
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { needsTimedAccountRefresh } from '../src/views/accounts/utils/accountRefresh.ts'

const now = Date.parse('2026-12-10T10:00:00Z')
const since = now - 600_000
const expired = new Date(now).toISOString()
const future = new Date(now + 20_000).toISOString()

test('model cooldown expiry refreshes the page independently of the provider', () => {
  for (const until of [expired, future, 'broken']) {
    const quota = { modelRateLimits: [{ model: 'm', until, untilDisplay: until }], windows: [] }
    assert.equal(needsTimedAccountRefresh({ provider: 'openai', quota }, since, now), until === expired)
  }
})

test('only recently reset Antigravity windows with evidence of use trigger refresh', () => {
  for (const [usedPercent, limitReached, resetAt, expected] of [
    [20, false, expired, true],
    [0, false, expired, false],
    [null, true, expired, true],
    [100, true, future, false],
    [100, true, new Date(since - 1).toISOString(), false],
  ] as const) {
    const quota = { windows: [{ usedPercent, limitReached, resetAt }] }
    assert.equal(needsTimedAccountRefresh({ provider: 'antigravity', quota }, since, now), expected)
    assert.equal(needsTimedAccountRefresh({ provider: 'openai', quota }, since, now), false)
  }
})
