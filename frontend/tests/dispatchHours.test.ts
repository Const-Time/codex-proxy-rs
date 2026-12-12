/* eslint-disable test/no-import-node-test */
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { copyDispatchHours, dayPosition, dispatchHoursError, dispatchHoursPreview, dispatchHoursSummary } from '../src/views/accounts/utils/dispatchHours.ts'

test('account and group schedules default to unrestricted and edit a private copy', () => {
  const defaults = copyDispatchHours()
  assert.equal(defaults.enabled, false)
  assert.equal(dispatchHoursError(defaults), null)
  defaults.enabled = true
  assert.ok(dispatchHoursError(defaults))
  defaults.windows = [{ start: '22:00', end: '03:00' }, { start: '08:00', end: '09:30' }]
  const draft = copyDispatchHours(defaults)
  assert.equal(dispatchHoursError(draft), null)
  assert.equal(dispatchHoursSummary(draft), '22:00–次日 03:00、08:00–09:30 · Asia/Shanghai')
  draft.windows[0]!.end = '22:00'
  assert.equal(defaults.windows[0]!.end, '03:00')
  assert.ok(dispatchHoursError(draft))
})

test('schedules reject invalid times and more than sixteen windows', () => {
  const hours = copyDispatchHours()
  for (const start of ['9:05', '24:00', '23:60', '']) {
    hours.windows = [{ start, end: '03:00' }]
    assert.ok(dispatchHoursError(hours))
  }
  hours.windows = Array.from({ length: 17 }, () => ({ start: '01:00', end: '02:00' }))
  assert.ok(dispatchHoursError(hours))
  hours.windows.pop()
  assert.equal(dispatchHoursError(hours), null)
})

test('dispatch preview joins overlapping shifts locally and excludes the end minute', () => {
  const hours = copyDispatchHours()
  const preview = (iso: string) => dispatchHoursPreview(hours, new Date(iso))
  const midnight = '2026-12-12T16:00:00Z'
  assert.equal(preview(midnight), null)
  hours.enabled = true
  hours.windows = [
    { start: '22:00', end: '02:00' },
    { start: '01:30', end: '03:00' },
    { start: '21:00', end: '22:00' },
  ]
  const result = preview(midnight)!
  assert.equal(result.localTime, '00:00')
  assert.equal(result.active, true)
  assert.deepEqual(result.spans, [{ start: 0, end: 180 }, { start: 1260, end: 1440 }])
  assert.equal(dayPosition(result.spans[1]!.start), '87.5%')
  assert.equal(preview('2026-12-12T19:00:00Z')!.active, false)
  assert.equal(preview('2026-12-12T13:00:00Z')!.active, true)
  hours.windows = [{ start: '23:00', end: '00:00' }]
  assert.deepEqual(preview(midnight)!.spans, [{ start: 1380, end: 1440 }])
  assert.equal(preview(midnight)!.active, false)
  hours.timeZone = 'Invalid/Zone'
  assert.equal(preview(midnight), null)
})

test('both occurrences of the repeated local hour are covered by the preview', () => {
  const hours = { enabled: true, timeZone: 'America/Los_Angeles', windows: [{ start: '01:00', end: '02:00' }] }
  for (const hour of ['08', '09']) {
    const result = dispatchHoursPreview(hours, new Date(`2026-11-01T${hour}:30:00Z`))
    assert.equal(result?.localTime, '01:30')
    assert.equal(result?.active, true)
  }
})
