// Match the gateway's UTC+8 chart labels, record timestamps and quota reset.
const beijingOffsetMs = 8 * 60 * 60 * 1000
const dayMs = 24 * 60 * 60 * 1000
const presetDays = { 'today': 1, '7d': 7, '30d': 30 }
export type UsagePreset = keyof typeof presetDays

function beijingClock(timestamp: number) {
  return new Date(timestamp + beijingOffsetMs).toISOString().slice(0, 16)
}

function midnight(date: string) {
  return Date.parse(`${date}T00:00:00Z`) - beijingOffsetMs
}

export function calendarDate(date: Date): string {
  return beijingClock(date.getTime()).slice(0, 10)
}

export function usageDateBounds(now = new Date()) {
  return {
    min: calendarDate(new Date(now.getTime() - 30 * dayMs)),
    max: calendarDate(now),
  }
}

/** Custom dates have already been validated when the user applied them. */
export function usageRange(selection: UsagePreset | [string, string], now: Date) {
  const start = typeof selection === 'string'
    ? midnight(calendarDate(now)) - (presetDays[selection] - 1) * dayMs
    : midnight(selection[0])
  const end = typeof selection === 'string' ? now.getTime() : Math.min(midnight(selection[1]) + dayMs, now.getTime())
  return {
    startTime: new Date(start).toISOString(),
    // At exactly midnight the API still requires a non-empty half-open interval.
    endTime: new Date(Math.max(start + 1, end)).toISOString(),
  }
}

export function customUsageRange(start: string, end: string, now = new Date()) {
  const bounds = usageDateBounds(now)
  for (const value of [start, end]) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(value) || value < bounds.min || value > bounds.max)
      return null
    const time = midnight(value)
    if (!Number.isFinite(time) || calendarDate(new Date(time)) !== value)
      return null
  }
  return start <= end ? usageRange([start, end], now) : null
}

export function usageRangeLabel({ startTime, endTime }: { startTime: string, endTime: string }) {
  const first = calendarDate(new Date(startTime))
  const end = Date.parse(endTime)
  const last = calendarDate(new Date(end - 1))
  if (end === midnight(last) + dayMs)
    return first === last ? `北京时间 · ${first} 全天` : `北京时间 · ${first} 至 ${last}（含首尾两天）`

  const until = beijingClock(end).slice(11)
  return `北京时间 · ${first} 00:00 至 ${first === last ? '' : `${last} `}${until}`
}
