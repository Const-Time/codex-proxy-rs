import type { Account, AccountListResponse, AccountQuotaResponse } from '../src/api/modules/accounts.ts'
import type { UsageState } from '../src/views/accounts/composables/useAccountUsage.ts'
import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Use the existing native Node test runner.
import test from 'node:test'
import { effectScope, nextTick, shallowReactive } from 'vue'
import { useAccountForecast } from '../src/views/accounts/composables/useAccountForecast.ts'
import { useAccountUsage } from '../src/views/accounts/composables/useAccountUsage.ts'

const params = { page: 2, pageSize: 20, search: 'sample', groupId: 'team', sortBy: 'name', sortDirection: 'desc' }

function row(id: string, tokens?: number): Account {
  return {
    id,
    name: id,
    provider: 'openai',
    authenticationKind: 'oauth',
    usage: { totalTokens: tokens ?? null },
    quota: { windows: [{ key: 'week', usedPercent: 40 }] },
  } as Account
}

function page(...items: Account[]): AccountListResponse {
  return { items } as AccountListResponse
}

test('usage is batched once for the displayed page and cannot overwrite refreshed rows', async (t) => {
  const scope = effectScope()
  t.after(() => scope.stop())
  const requests: unknown[] = []
  const pending = Promise.withResolvers<AccountListResponse>()
  const stats = scope.run(() => useAccountUsage((query) => {
    requests.push(query)
    return pending.promise
  }))!
  const a = row('a')
  const b = row('b')
  const load = stats.loadUsage(params, [a, b], 22)
  assert.deepEqual(requests, [{ ...params, view: 'usage' }])
  assert.equal(stats.usageState(a), 'loading')
  assert.equal(stats.withUsage(a), a)
  const refreshed = row('a', 999)
  pending.resolve(page(row('b', 12), { ...row('a', 23), name: 'stale' }))
  await load
  assert.equal(stats.withUsage(a).usage.totalTokens, 23)
  assert.equal(stats.withUsage(a).name, 'a')
  assert.equal(stats.usageState(stats.withUsage(b)), 'ready')
  assert.equal(stats.withUsage(b).usage.totalTokens, 12)
  assert.equal(stats.withUsage(refreshed), refreshed)
  assert.equal(stats.usageState(refreshed), 'ready')
})

test('history sorting can be skipped only when the directory contains the entire result', async (t) => {
  const scope = effectScope()
  t.after(() => scope.stop())
  const queries: unknown[] = []
  const stats = scope.run(() => useAccountUsage(async (query) => {
    queries.push(query)
    return page(row('b', 10), row('a', 30))
  }))!
  for (const sortBy of ['usage', 'lastUsedAt']) {
    const query = { ...params, sortBy, page: 1 }
    const rows = [row('a'), row('b')]
    await stats.loadUsage(query, rows, 2)
    assert.deepEqual(queries.pop(), { ...query, view: 'usage', sortBy: undefined, sortDirection: undefined })
    assert.deepEqual(rows.map(stats.withUsage).map(item => item.usage.totalTokens), [30, 10])
    await stats.loadUsage(query, rows, 21)
    assert.deepEqual(queries.pop(), { ...query, view: 'usage' })
  }
})

test('switching pages and leaving the menu abort old reads even for the same account ID', async () => {
  const scope = effectScope()
  const reads = Array.from({ length: 3 }, () => Promise.withResolvers<AccountListResponse>())
  const signals: AbortSignal[] = []
  const stats = scope.run(() => useAccountUsage((_, signal) => {
    signals.push(signal!)
    return reads[signals.length - 1]!.promise
  }))!
  const current = row('a')
  const oldLoad = stats.loadUsage(params, [row('a')], 21)
  const load = stats.loadUsage({ ...params, page: 1 }, [current], 1)
  assert.equal(signals[0]?.aborted, true)
  reads[1]!.resolve(page(row('a', 50)))
  await load
  reads[0]!.resolve(page(row('a', 3)))
  await oldLoad
  assert.equal(stats.withUsage(current).usage.totalTokens, 50)
  await stats.loadUsage(params, [], 0)
  assert.equal(signals.length, 2)
  const last = stats.loadUsage(params, [current], 21)
  scope.stop()
  assert.equal(signals[2]?.aborted, true)
  reads[2]!.resolve(page(row('a', 99)))
  await last
  assert.equal(stats.withUsage(current), current)
})

test('usage errors and missing IDs preserve directory rows and allow a targeted retry', async (t) => {
  const scope = effectScope()
  t.after(() => scope.stop())
  let calls = 0
  const stats = scope.run(() => useAccountUsage(async () => {
    if (++calls === 1)
      throw new Error('store timeout')
    if (calls === 2)
      return page(row('a', 4), row('other', 100))
    return page(row('a', 0), row('b', 8))
  }))!
  const a = row('a')
  const b = row('b')
  await stats.loadUsage(params, [a, b], 22)
  assert.equal(stats.usageState(a), 'failed')
  assert.equal(stats.withUsage(a), a)
  await stats.retryUsage()
  assert.equal(stats.usageState(a), 'ready')
  assert.equal(stats.usageState(b), 'failed')
  await stats.retryUsage()
  assert.equal(stats.withUsage(a).usage.totalTokens, 4)
  assert.equal(stats.withUsage(b).usage.totalTokens, 8)
})

test('expanded forecasts wait for usage, skip unsupported accounts and yield to manual refresh', async () => {
  const scope = effectScope()
  const props = shallowReactive({ account: row('a'), usageState: 'loading' as UsageState, refreshing: false })
  const pending = Promise.withResolvers<AccountQuotaResponse>()
  const calls: string[] = []
  const signals: AbortSignal[] = []
  const forecast = scope.run(() => useAccountForecast(props, ({ accountId }, signal) => {
    signals.push(signal!)
    calls.push(accountId)
    return pending.promise
  }))!
  assert.equal(calls.length, 0)
  props.account = { ...row('key'), authenticationKind: 'api_key' }
  props.usageState = 'ready'
  await nextTick()
  props.account = { ...row('provider'), provider: 'antigravity' }
  await nextTick()
  assert.equal(calls.length, 0)
  props.account = row('a', 20)
  await nextTick()
  assert.deepEqual(calls, ['a'])
  assert.equal(forecast.loading.value, true)
  props.refreshing = true
  await nextTick()
  assert.equal(signals[0]?.aborted, true)
  const refreshed = row('a', 60)
  refreshed.quota.windows[0]!.estimateHint = 'new estimate'
  props.account = refreshed
  props.refreshing = false
  pending.resolve({ account: row('a', 1) })
  await nextTick()
  assert.equal(forecast.account.value, refreshed)
  assert.equal(calls.length, 1)
  props.account = row('b', 32)
  await nextTick()
  scope.stop()
  assert.equal(signals[1]?.aborted, true)
})

test('a failed forecast keeps usage visible and retries the read on demand', async (t) => {
  const scope = effectScope()
  t.after(() => scope.stop())
  const props = { account: row('a', 21), usageState: 'ready' as const, refreshing: false }
  let calls = 0
  const forecast = scope.run(() => useAccountForecast(props, async () => {
    if (++calls === 1)
      throw new Error('unavailable')
    const account = row('a', 22)
    account.quota.windows[0]!.estimateHint = 'available'
    return { account }
  }))!
  await nextTick()
  assert.equal(forecast.failed.value, true)
  assert.equal(forecast.account.value, props.account)
  forecast.retry()
  await nextTick()
  assert.equal(forecast.failed.value, false)
  assert.equal(forecast.account.value.quota.windows[0]?.estimateHint, 'available')
})
