import type { AccountDispatchHours } from '@/api'

export function copyDispatchHours(hours?: AccountDispatchHours): AccountDispatchHours {
  return hours
    ? { ...hours, windows: hours.windows.map(window => ({ ...window })) }
    : { enabled: false, timeZone: 'Asia/Shanghai', windows: [] }
}

const timePattern = /^(?:[01]\d|2[0-3]):[0-5]\d$/

export function dispatchHoursError({ enabled, timeZone, windows }: AccountDispatchHours) {
  if (!timeZone)
    return '请选择调度时区'
  if ((enabled && !windows.length) || windows.length > 16)
    return '请设置 1 至 16 个调度时段'
  if (windows.some(({ start, end }) => !timePattern.test(start) || !timePattern.test(end) || start === end))
    return '请设置有效的调度时段，开始和结束时间不能相同'
  return null
}

export function dispatchHoursSummary(hours: AccountDispatchHours) {
  return `${hours.windows.map(({ start, end }) => `${start}–${end < start ? '次日 ' : ''}${end}`).join('、')} · ${hours.timeZone}`
}

const dayMinutes = 24 * 60

function minuteOfDay(value: string) {
  return Number(value.slice(0, 2)) * 60 + Number(value.slice(3, 5))
}

/** 跨午夜拆为两段，合并重叠和相邻时段。起点包含，终点不包含。 */
export function dispatchHoursPreview(hours: AccountDispatchHours, now: Date) {
  if (!hours.enabled || dispatchHoursError(hours))
    return null

  const slots = hours.windows.flatMap((window) => {
    const start = minuteOfDay(window.start)
    const end = minuteOfDay(window.end)
    return start < end ? [{ start, end }] : [{ start, end: dayMinutes }, { start: 0, end }]
  }).sort((a, b) => a.start - b.start)
  const spans: typeof slots = []
  for (const slot of slots) {
    if (slot.start === slot.end)
      continue
    const last = spans.at(-1)
    if (last && slot.start <= last.end)
      last.end = Math.max(last.end, slot.end)
    else
      spans.push(slot)
  }

  let localTime: string
  try {
    localTime = new Intl.DateTimeFormat('en-GB', {
      timeZone: hours.timeZone,
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    }).format(now)
  }
  catch {
    return null
  }
  const minute = minuteOfDay(localTime)
  return {
    localTime,
    active: spans.some(({ start, end }) => start <= minute && minute < end),
    minute,
    spans,
  }
}

export function dayPosition(minutes: number) {
  return `${minutes / dayMinutes * 100}%`
}
