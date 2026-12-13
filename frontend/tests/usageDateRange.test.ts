import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Native Node test runner.
import { test } from 'node:test'
import { useUsageTimeRange } from '../src/views/usage/composables/useUsageTimeRange.ts'
import { customUsageRange, usageDateBounds, usageRange } from '../src/views/usage/utils/dateRange.ts'

test('custom usage dates include the full Beijing end day and clamp today to now', () => {
  const now = new Date('2026-10-19T04:30:00.000Z')
  assert.deepEqual(usageDateBounds(now), { min: '2026-09-19', max: '2026-10-19' })
  assert.deepEqual(customUsageRange('2026-10-10', '2026-10-15', now), {
    startTime: '2026-10-09T16:00:00.000Z',
    endTime: '2026-10-15T16:00:00.000Z',
  })
  assert.equal(customUsageRange('2026-10-19', '2026-10-19', now)?.endTime, now.toISOString())
})

test('invalid, reversed, expired and future dates do not produce queries', () => {
  const now = new Date('2026-03-10T04:00:00.000Z')
  for (const [start, end] of [['2026-02-30', '2026-03-01'], ['2026-03-02', '2026-03-01'], ['2026-01-01', '2026-03-01'], ['2026-03-01', '2026-03-11'], ['', '2026-03-01']])
    assert.equal(customUsageRange(start!, end!, now), null)
})

test('the browser timezone and its DST transitions cannot shift the usage day', () => {
  const previous = process.env.TZ
  try {
    for (const zone of ['America/Los_Angeles', 'America/Denver', 'UTC', 'Asia/Shanghai', 'Asia/Tokyo', 'Pacific/Auckland']) {
      process.env.TZ = zone
      const now = new Date('2026-12-13T10:24:35.271Z')
      const today = usageRange('today', now)
      assert.deepEqual(today, {
        startTime: '2026-12-12T16:00:00.000Z',
        endTime: now.toISOString(),
      }, zone)
      assert.deepEqual(customUsageRange('2026-12-13', '2026-12-13', now), today, zone)
      assert.equal(usageRange('7d', now).startTime, '2026-12-06T16:00:00.000Z', zone)
      assert.equal(usageRange('30d', now).startTime, '2026-11-13T16:00:00.000Z', zone)
      for (const day of ['2026-03-08', '2026-11-01']) {
        const end = new Date(`${day}T16:00:00Z`)
        const range = customUsageRange(day, day, end)!
        assert.equal(range.endTime, end.toISOString(), zone)
        assert.equal(Date.parse(range.endTime) - Date.parse(range.startTime), 24 * 60 * 60 * 1000, zone)
      }
    }
  }
  finally {
    if (previous === undefined)
      delete process.env.TZ
    else process.env.TZ = previous
  }
})

test('the last 31 selectable dates change exactly at Beijing midnight', () => {
  const before = new Date('2026-12-31T15:59:59.999Z')
  const after = new Date('2026-12-31T16:00:00.000Z')
  assert.deepEqual(usageDateBounds(before), { min: '2026-12-01', max: '2026-12-31' })
  assert.deepEqual(usageDateBounds(after), { min: '2026-12-02', max: '2027-01-01' })
  assert.equal(customUsageRange('2027-01-01', '2027-01-01', before), null)
  assert.equal(customUsageRange('2026-12-01', '2026-12-31', after), null)
  assert.deepEqual(usageRange('today', after), {
    startTime: '2026-12-31T16:00:00.000Z',
    endTime: '2026-12-31T16:00:00.001Z',
  })
})

test('the usage header describes the same snapshot as the query across Beijing midnight', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-13T10:24:35.271Z') })
  const view = useUsageTimeRange()
  assert.equal(view.timeRangeLabel.value, '北京时间 · 2026-12-13 00:00 至 18:24')
  const first = view.timeRangeParams.value
  t.mock.timers.setTime(Date.parse('2026-12-13T15:59:59Z'))
  assert.equal(view.refreshOnNewDay(), false)
  assert.equal(view.timeRangeParams.value, first)
  t.mock.timers.setTime(Date.parse('2026-12-13T16:10:00Z'))
  assert.equal(view.refreshOnNewDay(), true)
  assert.equal(view.refreshOnNewDay(), false)
  assert.deepEqual(view.timeRangeParams.value, {
    startTime: '2026-12-13T16:00:00.000Z',
    endTime: '2026-12-13T16:10:00.000Z',
  })
  assert.equal(view.timeRangeLabel.value, '北京时间 · 2026-12-14 00:00 至 00:10')
  view.timeRange.value = 'custom'
  view.setCustomRange(['2026-12-13', '2026-12-13'])
  assert.equal(view.timeRangeLabel.value, '北京时间 · 2026-12-13 全天')
  assert.equal(view.timeRangeParams.value.startTime, first.startTime)
  assert.equal(view.timeRangeParams.value.endTime, '2026-12-13T16:00:00.000Z')
  view.setCustomRange(['2026-12-10', '2026-12-12'])
  assert.equal(view.timeRangeLabel.value, '北京时间 · 2026-12-10 至 2026-12-12（含首尾两天）')
  const historical = view.timeRangeParams.value
  t.mock.timers.setTime(Date.parse('2026-12-14T16:10:00Z'))
  assert.equal(view.refreshOnNewDay(), false)
  view.refreshTimeRangeEnd()
  assert.deepEqual(view.timeRangeParams.value, historical)
})

test('a custom range ending today completes once instead of following the next day', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-31T15:58:00Z') })
  const view = useUsageTimeRange('custom')
  view.setCustomRange(['2026-12-30', '2026-12-31'])
  assert.equal(view.timeRangeLabel.value, '北京时间 · 2026-12-30 00:00 至 2026-12-31 23:58')
  t.mock.timers.setTime(Date.parse('2026-12-31T16:01:00Z'))
  assert.equal(view.refreshOnNewDay(), true)
  assert.deepEqual(view.timeRangeParams.value, {
    startTime: '2026-12-29T16:00:00.000Z',
    endTime: '2026-12-31T16:00:00.000Z',
  })
  t.mock.timers.setTime(Date.parse('2027-01-01T16:01:00Z'))
  assert.equal(view.refreshOnNewDay(), false)
})
