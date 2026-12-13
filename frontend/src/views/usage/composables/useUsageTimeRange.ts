import type { UsagePreset } from '../utils/dateRange.ts'
import { computed, shallowRef } from 'vue'
import { calendarDate, customUsageRange, usageRange, usageRangeLabel } from '../utils/dateRange.ts'

export type UsageTimeRange = UsagePreset | 'custom'

export interface UsageTimeRangeParams extends Record<string, string> {
  startTime: string
  endTime: string
}

export function useUsageTimeRange(initialRange: UsageTimeRange = 'today') {
  const timeRange = shallowRef<UsageTimeRange>(initialRange)
  const rangeEnd = shallowRef(new Date())
  const today = calendarDate(rangeEnd.value)
  const customDates = shallowRef<[string, string]>([today, today])
  function rangeParams(end: Date): UsageTimeRangeParams {
    return usageRange(timeRange.value === 'custom' ? customDates.value : timeRange.value, end)
  }
  const timeRangeParams = computed(() => rangeParams(rangeEnd.value))
  const timeRangeLabel = computed(() => usageRangeLabel(timeRangeParams.value))

  function setCustomRange(range: [string, string]) {
    if (customUsageRange(...range))
      customDates.value = range
  }

  function refreshTimeRangeEnd() {
    rangeEnd.value = new Date()
  }

  function refreshOnNewDay() {
    const now = new Date()
    const previousDay = calendarDate(rangeEnd.value)
    if (calendarDate(now) === previousDay)
      return false
    // Finish the last partial day once, then leave historical queries and pagination alone.
    if (timeRange.value === 'custom' && customDates.value[1] < previousDay)
      return false
    rangeEnd.value = now
    return true
  }

  return {
    timeRange,
    timeRangeParams,
    timeRangeLabel,
    customDates,
    setCustomRange,
    refreshTimeRangeEnd,
    refreshOnNewDay,
  }
}
